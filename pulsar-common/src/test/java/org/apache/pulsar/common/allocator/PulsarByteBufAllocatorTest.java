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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocatorMetric;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.bookkeeper.common.allocator.LeakDetectionPolicy;
import org.apache.pulsar.common.util.ShutdownUtil;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PulsarByteBufAllocatorTest {

    @Test
    public void testResolveLeakDetectionPolicyWithHighestLevel() {
        Properties properties = new Properties();
        properties.setProperty("io.netty.leakDetectionLevel", "paranoid");
        properties.setProperty("io.netty.leakDetection.level", "advanced");
        properties.setProperty("pulsar.allocator.leak_detection", "simple");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Paranoid);

        properties.setProperty("io.netty.leakDetectionLevel", "advanced");
        properties.setProperty("io.netty.leakDetection.level", "simple");
        properties.setProperty("pulsar.allocator.leak_detection", "paranoid");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Paranoid);

        properties.setProperty("io.netty.leakDetectionLevel", "simple");
        properties.setProperty("io.netty.leakDetection.level", "paranoid");
        properties.setProperty("pulsar.allocator.leak_detection", "advanced");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Paranoid);

        properties.setProperty("io.netty.leakDetectionLevel", "disabled");
        properties.setProperty("io.netty.leakDetection.level", "simple");
        properties.setProperty("pulsar.allocator.leak_detection", "disabled");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Simple);

        properties.setProperty("io.netty.leakDetectionLevel", "invalid");
        properties.setProperty("io.netty.leakDetection.level", "invalid");
        properties.setProperty("pulsar.allocator.leak_detection", "invalid");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Disabled);

        properties.clear();
        properties.setProperty("pulsar.allocator.leak_detection", "Paranoid");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Paranoid);

        properties.clear();
        properties.setProperty("io.netty.leakDetectionLevel", "Advanced");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Advanced);

        properties.clear();
        properties.setProperty("io.netty.leakDetection.level", "Simple");
        assertEquals(PulsarByteBufAllocator.resolveLeakDetectionPolicyWithHighestLevel(properties::getProperty),
                LeakDetectionPolicy.Simple);
    }

    @Test
    public void testNotifyOutOfMemoryCallsRegisteredListeners() {
        List<OutOfMemoryError> notified = new CopyOnWriteArrayList<>();
        PulsarByteBufAllocator.registerOOMListener(notified::add);
        OutOfMemoryError failure = new OutOfMemoryError("test buffer growth failure");

        PulsarByteBufAllocator.notifyOutOfMemory(failure);

        assertThat(notified).as("errors that the OOM listener received").containsExactly(failure);
    }

    @Test
    public void testNotifyOutOfMemorySkipsErrorThatAnAllocatorReported() {
        List<OutOfMemoryError> notified = new CopyOnWriteArrayList<>();
        PulsarByteBufAllocator.registerOOMListener(notified::add);
        Properties properties = new Properties();
        OutOfMemoryError allocationFailure = new OutOfMemoryError("test allocation failure");
        OutOfMemoryError growthFailure = new OutOfMemoryError("test buffer growth failure");
        PooledByteBufAllocator pooledAllocator = Mockito.mock(PooledByteBufAllocator.class);
        Mockito.when(pooledAllocator.directBuffer(Mockito.anyInt(), Mockito.anyInt())).thenThrow(allocationFailure);
        ByteBufAllocator allocator =
                PulsarByteBufAllocator.createByteBufAllocator(properties::getProperty, pooledAllocator);
        assertThatThrownBy(() -> allocator.directBuffer(128)).isSameAs(allocationFailure);

        PulsarByteBufAllocator.notifyOutOfMemory(allocationFailure, false);

        assertThat(notified).as("errors that the OOM listener received for the failed allocation")
                .containsExactly(allocationFailure);

        PulsarByteBufAllocator.notifyOutOfMemory(growthFailure, false);

        assertThat(notified).as("errors that the OOM listener received after the failed buffer growth")
                .containsExactly(allocationFailure, growthFailure);
    }

    @DataProvider
    public Object[][] exitOnOutOfMemorySettings() {
        return new Object[][]{
                {null, false},
                {"true", true},
                {"false", false}
        };
    }

    @Test(dataProvider = "exitOnOutOfMemorySettings")
    public void testNotifyOutOfMemoryExitsLikeDefaultAllocator(String globalExit, boolean expectedExit) {
        Properties properties = new Properties();
        if (globalExit != null) {
            properties.setProperty("pulsar.allocator.exit_on_oom", globalExit);
        }
        // Like the listener of the broker with skipBrokerShutdownOnOOM=true, this listener does not end the process
        List<OutOfMemoryError> notified = new CopyOnWriteArrayList<>();
        PulsarByteBufAllocator.registerOOMListener(notified::add);
        OutOfMemoryError failure = new OutOfMemoryError("test buffer growth failure");
        try (MockedStatic<ShutdownUtil> shutdown = Mockito.mockStatic(ShutdownUtil.class)) {
            PulsarByteBufAllocator.notifyOutOfMemory(failure,
                    PulsarByteBufAllocator.isExitOnOutOfMemory(properties::getProperty));

            assertThat(notified).as("errors that the OOM listener received").containsExactly(failure);
            if (expectedExit) {
                shutdown.verify(ShutdownUtil::triggerImmediateForcefulShutdown);
            } else {
                shutdown.verifyNoInteractions();
            }
        }
    }

    @Test
    public void requestPoolCountsLiveAllocationsIncludingRetainedViewsAndHugeBuffers() {
        PulsarByteBufAllocator.RequestPool pool = PulsarByteBufAllocator.createRequestPool();
        PooledByteBufAllocator backend = pool.backend();
        PooledByteBufAllocatorMetric metric = backend.metric();
        assertThat(metric.smallCacheSize()).isEqualTo(PooledByteBufAllocator.defaultSmallCacheSize() / 2);
        assertThat(metric.normalCacheSize()).isEqualTo(PooledByteBufAllocator.defaultNormalCacheSize() / 2);
        assertThat(metric.chunkSize()).isEqualTo(PooledByteBufAllocator.DEFAULT.metric().chunkSize());
        assertThat(metric.numDirectArenas()).isEqualTo(PooledByteBufAllocator.defaultNumDirectArena());
        ByteBuf root = pool.allocator().ioBuffer(1 << 20);
        ByteBuf small = root.retainedSlice(0, 8192);
        root.release();
        long baseline = backend.pinnedDirectMemory();
        try {
            assertThat(baseline).isGreaterThanOrEqualTo(1L << 20);
            int hugeSize = metric.chunkSize() + 1;
            ByteBuf huge = pool.allocator().directBuffer(hugeSize);
            try {
                assertThat(backend.pinnedDirectMemory()).isGreaterThanOrEqualTo(baseline + hugeSize);
                assertThat(metric.usedDirectMemory()).isGreaterThanOrEqualTo(backend.pinnedDirectMemory());
            } finally {
                huge.release();
            }
            assertThat(backend.pinnedDirectMemory()).isEqualTo(baseline);
        } finally {
            small.release();
        }
        assertThat(backend.pinnedDirectMemory()).isZero();
    }
}
