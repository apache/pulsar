/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.common.allocator;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.experimental.UtilityClass;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.common.allocator.ByteBufAllocatorBuilder;
import org.apache.bookkeeper.common.allocator.LeakDetectionPolicy;
import org.apache.bookkeeper.common.allocator.OutOfMemoryPolicy;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.pulsar.common.util.ShutdownUtil;

/**
 * Holder of a ByteBuf allocator.
 */
@UtilityClass
@Slf4j
public class PulsarByteBufAllocator {

    public static final String PULSAR_ALLOCATOR_POOLED = "pulsar.allocator.pooled";
    public static final String PULSAR_ALLOCATOR_EXIT_ON_OOM = "pulsar.allocator.exit_on_oom";
    public static final String PULSAR_ALLOCATOR_LEAK_DETECTION = "pulsar.allocator.leak_detection";
    public static final String PULSAR_ALLOCATOR_OUT_OF_MEMORY_POLICY = "pulsar.allocator.out_of_memory_policy";

    // the highest level of leak detection policy will be used when it is set by any of the following property names
    private static final String[] LEAK_DETECTION_PROPERTY_NAMES = {
            PULSAR_ALLOCATOR_LEAK_DETECTION,
            "io.netty.leakDetection.level", // io.netty.util.ResourceLeakDetector.PROP_LEVEL
            "io.netty.leakDetectionLevel" // io.netty.util.ResourceLeakDetector.PROP_LEVEL_OLD
    };

    public static final ByteBufAllocator DEFAULT;

    private static final List<Consumer<OutOfMemoryError>> LISTENERS = new CopyOnWriteArrayList<>();

    // An allocator rethrows the error that it reported, and Netty passes it to exceptionCaught() on the same thread
    private static final FastThreadLocal<OutOfMemoryError> REPORTED_BY_ALLOCATOR = new FastThreadLocal<>();

    private static final boolean EXIT_ON_OUT_OF_MEMORY = isExitOnOutOfMemory(System::getProperty);

    public static void registerOOMListener(Consumer<OutOfMemoryError> listener) {
        LISTENERS.add(listener);
    }

    static {
        DEFAULT = createByteBufAllocator();
    }

    /**
     * Reports an {@link OutOfMemoryError} that no allocation through an allocator of this class raised.
     *
     * <p>An allocator notifies the OOM listeners only when a new allocation fails. Netty also throws the error
     * from other places, for example when a buffer fails to grow. Code that catches such an error reports it here.
     * The error then has the same effect as a failed allocation through {@link #DEFAULT}.
     *
     * <p>The method does nothing for an error that an allocator of this class already reported on the calling
     * thread, so that the OOM listeners receive each error once.
     */
    public static void notifyOutOfMemory(OutOfMemoryError oomException) {
        notifyOutOfMemory(oomException, EXIT_ON_OUT_OF_MEMORY);
    }

    @VisibleForTesting
    static void notifyOutOfMemory(OutOfMemoryError oomException, boolean isExitOnOutOfMemory) {
        if (REPORTED_BY_ALLOCATOR.get() == oomException) {
            REPORTED_BY_ALLOCATOR.remove();
            return;
        }
        handleOutOfMemory(oomException, isExitOnOutOfMemory);
    }

    @VisibleForTesting
    static boolean isExitOnOutOfMemory(Function<String, String> propertyResolver) {
        return "true".equalsIgnoreCase(propertyResolver.apply(PULSAR_ALLOCATOR_EXIT_ON_OOM));
    }

    @VisibleForTesting
    static ByteBufAllocator createByteBufAllocator() {
        return createByteBufAllocator(System::getProperty, PooledByteBufAllocator.DEFAULT);
    }

    /**
     * Creates an allocator like {@link #DEFAULT} from the given properties and pooled Netty allocator.
     */
    @VisibleForTesting
    public static ByteBufAllocator createByteBufAllocator(Function<String, String> propertyResolver,
                                                          ByteBufAllocator pooledAllocator) {
        final boolean isPooled = "true".equalsIgnoreCase(
                getProperty(propertyResolver, PULSAR_ALLOCATOR_POOLED, "true"));
        final boolean isExitOnOutOfMemory = isExitOnOutOfMemory(propertyResolver);
        final OutOfMemoryPolicy outOfMemoryPolicy = OutOfMemoryPolicy.valueOf(
                getProperty(propertyResolver, PULSAR_ALLOCATOR_OUT_OF_MEMORY_POLICY, "FallbackToHeap"));

        final LeakDetectionPolicy leakDetectionPolicy = resolveLeakDetectionPolicyWithHighestLevel(propertyResolver);
        if (log.isDebugEnabled()) {
            log.debug("Is Pooled: {} -- Exit on OOM: {}", isPooled, isExitOnOutOfMemory);
        }

        ByteBufAllocatorBuilder builder = ByteBufAllocatorBuilder.create()
                .leakDetectionPolicy(leakDetectionPolicy)
                .pooledAllocator(pooledAllocator)
                .outOfMemoryListener(oomException -> {
                    handleOutOfMemory(oomException, isExitOnOutOfMemory);
                    REPORTED_BY_ALLOCATOR.set(oomException);
                });

        if (isPooled) {
            builder.poolingPolicy(PoolingPolicy.PooledDirect);
        } else {
            builder.poolingPolicy(PoolingPolicy.UnpooledHeap);
        }
        builder.outOfMemoryPolicy(outOfMemoryPolicy);
        return builder.build();

    }

    private static String getProperty(Function<String, String> propertyResolver, String name, String defaultValue) {
        String value = propertyResolver.apply(name);
        return value != null ? value : defaultValue;
    }

    private static void handleOutOfMemory(OutOfMemoryError oomException, boolean isExitOnOutOfMemory) {
        LISTENERS.forEach(c -> {
            try {
                c.accept(oomException);
            } catch (Throwable t) {
                log.warn("Exception during OOM listener: {}", t.getMessage(), t);
            }
        });

        if (isExitOnOutOfMemory) {
            log.info("Exiting JVM process for OOM error: {}", oomException.getMessage(), oomException);
            ShutdownUtil.triggerImmediateForcefulShutdown();
        }
    }

    /**
     * Resolve the leak detection policy. The value is resolved from the system properties in
     * the order of LEAK_DETECTION_PROPERTY_NAMES.
     * @return parsed leak detection policy
     */
    @VisibleForTesting
    static LeakDetectionPolicy resolveLeakDetectionPolicyWithHighestLevel(Function<String, String> propertyResolver) {
        return Arrays.stream(LEAK_DETECTION_PROPERTY_NAMES)
                .map(propertyResolver)
                .filter(Objects::nonNull)
                .map(LeakDetectionPolicy::parseLevel)
                .max(Comparator.comparingInt(Enum::ordinal))
                .orElse(LeakDetectionPolicy.Disabled);
    }
}
