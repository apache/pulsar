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
import io.netty.buffer.AdaptiveByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetric;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.util.ResourceLeakDetector;
import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.internal.SystemPropertyUtil;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Function;
import lombok.CustomLog;
import lombok.experimental.UtilityClass;
import org.apache.bookkeeper.common.allocator.ByteBufAllocatorBuilder;
import org.apache.bookkeeper.common.allocator.LeakDetectionPolicy;
import org.apache.bookkeeper.common.allocator.OutOfMemoryPolicy;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.pulsar.common.util.ShutdownUtil;

/**
 * Registry of named ByteBuf allocators.
 *
 * <p>Settings under {@code pulsar.allocator.<id>.} override settings under {@code pulsar.allocator.}.
 * Supported settings are {@code type}, {@code exit_on_oom}, and {@code out_of_memory_policy}.
 * The default allocator has the identifier {@code default}. Each identifier owns a separate allocator.
 * Leak detection is configured globally through Netty's {@code io.netty.leakDetection.level} property.
 */
@CustomLog
@UtilityClass
public class PulsarByteBufAllocator {

    public static final String DEFAULT_ALLOCATOR_NAME = "default";
    public static final String ML_CACHE_ALLOCATOR_NAME = "ml-cache";
    private static final String PROPERTY_PREFIX = "pulsar.allocator.";

    public static final String PULSAR_ALLOCATOR_TYPE = "pulsar.allocator.type";
    /**
     * @deprecated Use {@link #PULSAR_ALLOCATOR_TYPE}. Ignored when the new property is set.
     */
    @Deprecated
    public static final String PULSAR_ALLOCATOR_POOLED = "pulsar.allocator.pooled";
    public static final String PULSAR_ALLOCATOR_EXIT_ON_OOM = "pulsar.allocator.exit_on_oom";
    public static final String PULSAR_ALLOCATOR_OUT_OF_MEMORY_POLICY = "pulsar.allocator.out_of_memory_policy";

    public static final ByteBufAllocator DEFAULT;

    private static final List<Consumer<OutOfMemoryError>> LISTENERS = new CopyOnWriteArrayList<>();

    // An allocator rethrows the error that it reported, and Netty passes it to exceptionCaught() on the same thread
    private static final FastThreadLocal<OutOfMemoryError> REPORTED_BY_ALLOCATOR = new FastThreadLocal<>();

    public static void registerOOMListener(Consumer<OutOfMemoryError> listener) {
        LISTENERS.add(listener);
    }

    private static final AllocatorRegistry REGISTRY = new AllocatorRegistry(System::getProperty);

    static {
        DEFAULT = getOrCreate(DEFAULT_ALLOCATOR_NAME);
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
        REGISTRY.notifyOutOfMemory(oomException);
    }

    /** Returns the registered allocator, creating it atomically on first use. Settings are read once per identifier. */
    public static ByteBufAllocator getOrCreate(String id) {
        return REGISTRY.getOrCreate(id);
    }

    /** Returns the allocator's metrics, or {@code null} if the identifier has not been registered. */
    public static ByteBufAllocatorMetric getAllocatorMetric(String id) {
        return REGISTRY.getAllocatorMetric(id);
    }

    /** Returns the metrics of the allocator backing {@link #DEFAULT}. */
    public static ByteBufAllocatorMetric getDefaultAllocatorMetric() {
        return getAllocatorMetric(DEFAULT_ALLOCATOR_NAME);
    }

    @VisibleForTesting
    static final class AllocatorRegistry {
        private final ConcurrentMap<String, RegisteredAllocator> allocators = new ConcurrentHashMap<>();
        private final Function<String, String> propertyResolver;

        AllocatorRegistry(Function<String, String> propertyResolver) {
            this.propertyResolver = propertyResolver;
        }

        ByteBufAllocator getOrCreate(String id) {
            return register(id).allocator();
        }

        void notifyOutOfMemory(OutOfMemoryError oomException) {
            if (REPORTED_BY_ALLOCATOR.get() == oomException) {
                REPORTED_BY_ALLOCATOR.remove();
                return;
            }
            handleOutOfMemory(oomException, register(DEFAULT_ALLOCATOR_NAME).exitOnOutOfMemory());
        }

        private RegisteredAllocator register(String id) {
            if (id == null || !id.matches("[a-zA-Z0-9_-]+")) {
                throw new IllegalArgumentException("Invalid allocator identifier: " + id);
            }
            return allocators.computeIfAbsent(id, name -> {
                Function<String, String> resolver = key -> {
                    String override = propertyResolver.apply(PROPERTY_PREFIX + name
                            + "." + key.substring(PROPERTY_PREFIX.length()));
                    return override != null ? override : propertyResolver.apply(key);
                };
                AllocatorType type = resolveAllocatorType(resolver, name);
                ByteBufAllocator nettyAllocator = createNettyAllocator(type, name);
                boolean exitOnOutOfMemory = "true".equalsIgnoreCase(resolver.apply(PULSAR_ALLOCATOR_EXIT_ON_OOM));
                return new RegisteredAllocator(
                        createByteBufAllocator(name, type, nettyAllocator, exitOnOutOfMemory,
                                OutOfMemoryPolicy.valueOf(Objects.requireNonNullElse(
                                        resolver.apply(PULSAR_ALLOCATOR_OUT_OF_MEMORY_POLICY), "FallbackToHeap"))),
                        ((ByteBufAllocatorMetricProvider) nettyAllocator).metric(), exitOnOutOfMemory);
            });
        }

        ByteBufAllocatorMetric getAllocatorMetric(String id) {
            RegisteredAllocator allocator = allocators.get(id);
            return allocator == null ? null : allocator.metric();
        }
    }

    private record RegisteredAllocator(ByteBufAllocator allocator, ByteBufAllocatorMetric metric,
                                       boolean exitOnOutOfMemory) {
    }

    @VisibleForTesting
    static AllocatorType resolveAllocatorType(Function<String, String> propertyResolver) {
        return resolveAllocatorType(propertyResolver, DEFAULT_ALLOCATOR_NAME);
    }

    private static AllocatorType resolveAllocatorType(Function<String, String> propertyResolver, String id) {
        String type = propertyResolver.apply(PULSAR_ALLOCATOR_TYPE);
        if (type != null) {
            return AllocatorType.fromString(type);
        }
        String pooled = propertyResolver.apply(PULSAR_ALLOCATOR_POOLED);
        if (pooled != null) {
            return "true".equalsIgnoreCase(pooled) ? AllocatorType.POOLED : AllocatorType.UNPOOLED;
        }
        if (DEFAULT_ALLOCATOR_NAME.equals(id)) {
            return AllocatorType.POOLED;
        }
        // Cache copies are commonly small, similarly sized entries. Adaptive reuses freed size-class slots
        // within smaller chunks, limiting fragmentation from entries with different cache lifetimes.
        return ML_CACHE_ALLOCATOR_NAME.equals(id) ? AllocatorType.ADAPTIVE : AllocatorType.POOLED;
    }

    private static ByteBufAllocator createNettyAllocator(AllocatorType type, String id) {
        return switch (type) {
            case POOLED -> DEFAULT_ALLOCATOR_NAME.equals(id)
                    ? PooledByteBufAllocator.DEFAULT : new PooledByteBufAllocator(true);
            case UNPOOLED -> DEFAULT_ALLOCATOR_NAME.equals(id)
                    ? UnpooledByteBufAllocator.DEFAULT : new UnpooledByteBufAllocator(false);
            case ADAPTIVE -> new AdaptiveByteBufAllocator();
        };
    }

    @VisibleForTesting
    static ByteBufAllocator createByteBufAllocator() {
        return new AllocatorRegistry(System::getProperty).getOrCreate(DEFAULT_ALLOCATOR_NAME);
    }

    @VisibleForTesting
    static ByteBufAllocator createByteBufAllocator(Function<String, String> propertyResolver) {
        return new AllocatorRegistry(propertyResolver).getOrCreate(DEFAULT_ALLOCATOR_NAME);
    }

    /** The channel-facing OOM policy wrapper and the pool whose counters cover its allocations. */
    public record RequestPool(ByteBufAllocator allocator, PooledByteBufAllocator backend) {
    }

    public static RequestPool createRequestPool() {
        if (!SystemPropertyUtil.getBoolean("io.netty.trackPinnedMemory", true)) {
            throw new IllegalArgumentException(
                    "Plaintext request memory accounting requires io.netty.trackPinnedMemory=true");
        }
        var pool = new PooledByteBufAllocator(true, PooledByteBufAllocator.defaultNumHeapArena(),
                PooledByteBufAllocator.defaultNumDirectArena(), PooledByteBufAllocator.defaultPageSize(),
                PooledByteBufAllocator.defaultMaxOrder(), PooledByteBufAllocator.defaultSmallCacheSize() / 2,
                PooledByteBufAllocator.defaultNormalCacheSize() / 2,
                PooledByteBufAllocator.defaultUseCacheForAllThreads());
        if (!pool.isDirectBufferPooled()) {
            throw new IllegalArgumentException("Plaintext request memory accounting requires a pooled direct arena");
        }
        boolean exitOnOom = Boolean.parseBoolean(System.getProperty("pulsar.allocator.broker-request.exit_on_oom",
                System.getProperty(PULSAR_ALLOCATOR_EXIT_ON_OOM)));
        ByteBufAllocator allocator = createByteBufAllocator("broker-request", AllocatorType.POOLED, pool, exitOnOom,
                OutOfMemoryPolicy.ThrowException);
        long baseline = pool.pinnedDirectMemory();
        ByteBuf probe = allocator.ioBuffer(64, 64);
        try {
            if (!probe.isDirect() || baseline < 0 || pool.pinnedDirectMemory() <= baseline
                    || pool.metric().usedDirectMemory() < 0) {
                throw new IllegalStateException("Plaintext request pool probe failed; enable Netty pinned tracking");
            }
        } finally {
            probe.release();
        }
        if (pool.pinnedDirectMemory() != baseline) {
            throw new IllegalStateException("Plaintext request pool probe did not restore pinned memory on release");
        }
        log.info().attr("directArenas", pool.metric().numDirectArenas()).attr("chunkSize", pool.metric().chunkSize())
                .attr("smallCache", pool.metric().smallCacheSize()).attr("normalCache", pool.metric().normalCacheSize())
                .log("Validated plaintext pooled direct allocator with halved thread caches and no heap fallback");
        return new RequestPool(allocator, pool);
    }

    private static ByteBufAllocator createByteBufAllocator(String id, AllocatorType allocatorType,
                                                           ByteBufAllocator nettyAllocator, boolean isExitOnOutOfMemory,
                                                           OutOfMemoryPolicy outOfMemoryPolicy) {
        // BookKeeper's builder sets Netty's global level. Preserve the current level instead of configuring it per ID.
        final LeakDetectionPolicy leakDetectionPolicy =
                LeakDetectionPolicy.parseLevel(ResourceLeakDetector.getLevel().name());
        log.debug().attr("allocator", id).attr("type", allocatorType).attr("exitOnOOM", isExitOnOutOfMemory)
                .log("Allocator configuration");

        ByteBufAllocatorBuilder builder = ByteBufAllocatorBuilder.create()
                .leakDetectionPolicy(leakDetectionPolicy)
                .pooledAllocator(nettyAllocator)
                .outOfMemoryListener(oomException -> {
                    handleOutOfMemory(oomException, isExitOnOutOfMemory);
                    REPORTED_BY_ALLOCATOR.set(oomException);
                });

        if (allocatorType != AllocatorType.UNPOOLED) {
            builder.poolingPolicy(PoolingPolicy.PooledDirect);
        } else {
            builder.poolingPolicy(PoolingPolicy.UnpooledHeap).unpooledAllocator(nettyAllocator);
        }
        builder.outOfMemoryPolicy(outOfMemoryPolicy);
        return builder.build();
    }

    private static void handleOutOfMemory(OutOfMemoryError oomException, boolean isExitOnOutOfMemory) {
        LISTENERS.forEach(c -> {
            try {
                c.accept(oomException);
            } catch (Throwable t) {
                log.warn().exception(t).log("Exception during OOM listener");
            }
        });

        if (isExitOnOutOfMemory) {
            log.info().exception(oomException).log("Exiting JVM process for OOM error");
            ShutdownUtil.triggerImmediateForcefulShutdown();
        }
    }
}
