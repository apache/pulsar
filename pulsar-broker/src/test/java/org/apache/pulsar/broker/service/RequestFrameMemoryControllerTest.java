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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocatorMetric;
import io.netty.buffer.Unpooled;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.broker.stats.BrokerPrometheusMetrics;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator.RequestPool;
import org.apache.pulsar.common.util.SimpleTextOutputStream;
import org.testng.annotations.Test;

public class RequestFrameMemoryControllerTest {
    private static final long MIB = 1L << 20;
    private static final String PREFIX = "pulsar.broker.publish.in.progress.buffer.memory.";

    @Test
    public void boundariesFailuresRecoveryRoundsAndMetrics() throws Exception {
        var backend = mock(PooledByteBufAllocator.class);
        var metric = mock(PooledByteBufAllocatorMetric.class);
        when(backend.metric()).thenReturn(metric);
        AtomicLong pinned = new AtomicLong(-1);
        AtomicLong reserved = new AtomicLong(19 * MIB);
        when(backend.pinnedDirectMemory()).thenAnswer(__ -> pinned.get());
        when(metric.usedDirectMemory()).thenAnswer(__ -> reserved.get());
        AtomicInteger limit = new AtomicInteger(6);
        AtomicLong global = new AtomicLong(0);
        AtomicLong max = new AtomicLong(10 * MIB);
        AtomicInteger cleared = new AtomicInteger();
        AtomicInteger transitions = new AtomicInteger();

        var executor = mock(ScheduledExecutorService.class);
        var normal = mock(ScheduledFuture.class);
        var recovery = mock(ScheduledFuture.class);
        doReturn(normal).when(executor).scheduleWithFixedDelay(any(), eq(0L), eq(1L), eq(TimeUnit.SECONDS));
        doReturn(recovery).when(executor).scheduleWithFixedDelay(any(), eq(300L), eq(300L), eq(TimeUnit.MILLISECONDS));
        doAnswer(call -> {
            call.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(any());
        try (var reader = InMemoryMetricReader.create();
             var sdk = SdkMeterProvider.builder().registerMetricReader(reader).build()) {
            var controller = new RequestFrameMemoryController(RequestFrameMemoryMode.ENABLED,
                    new RequestPool(null, backend), limit::get, global::get, max::get, sdk.get("test"),
                    transitions::incrementAndGet, cleared::incrementAndGet, executor);
            var prometheus = new BrokerPrometheusMetrics("test");
            controller.start(prometheus);
            controller.check(false);
            assertThat(gauges(reader)).containsExactlyEntriesOf(Map.of(PREFIX + "throttled", 0L));
            assertThat(gauges(prometheus)).containsExactlyEntriesOf(Map.of("throttled", 0L));

            long activation = (6 * MIB * 13 + 9) / 10;
            pinned.set(activation - 1);
            global.set(9 * MIB);
            controller.check(false);
            assertThat(controller.isThrottled()).isFalse();
            pinned.incrementAndGet();
            global.decrementAndGet();
            controller.check(false);
            assertThat(controller.isThrottled()).isFalse();
            global.incrementAndGet();
            controller.check(false);
            assertThat(gauges(reader)).containsEntry(PREFIX + "throttled", 1L)
                    .containsEntry(PREFIX + "usage", activation).containsEntry(PREFIX + "reserved", 19 * MIB);
            // A scrape must not read the allocator again between controller checks.
            pinned.set(6 * MIB);
            reserved.set(20 * MIB);
            assertThat(gauges(prometheus)).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "usage_bytes", activation, "reserved_bytes", 19 * MIB, "throttled", 1L));
            global.set(7 * MIB);
            for (int i = 1; i <= 9; i++) {
                controller.check(false); // Normal sampling and limit updates must not advance the recovery counter.
                controller.limitChanged();
                controller.check(true);
            }
            assertThat(cleared.get()).isZero();
            pinned.set(-1);
            reserved.set(21 * MIB);
            global.set(-1);
            for (int i = 10; i <= 29; i++) {
                controller.check(true);
                assertThat(cleared.get()).isEqualTo(i / 10);
            }
            assertThat(gauges(reader)).containsEntry(PREFIX + "usage", 6 * MIB);
            global.set(7 * MIB - 1);
            controller.check(true);
            assertThat(controller.isThrottled()).isFalse();
            assertThat(gauges(prometheus)).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "usage_bytes", 6 * MIB, "reserved_bytes", 20 * MIB, "throttled", 0L));
            assertThat(cleared.get()).isEqualTo(2);

            // The old low global sample cannot be used when a new limit is applied.
            global.set(9 * MIB);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isFalse();
            pinned.set(activation);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isTrue();
            global.set(-1);
            pinned.set(6 * MIB - 1);
            controller.check(true);
            assertThat(controller.isThrottled()).isFalse();

            global.set(9 * MIB);
            pinned.set(activation);
            controller.check(false);
            limit.set(7);
            global.set(-1);
            pinned.set(-1);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isFalse();
            global.set(10 * MIB);
            pinned.set(100 * MIB);
            controller.check(false);
            assertThat(controller.isThrottled()).isFalse();
            limit.set(6);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isTrue();
            limit.set(0);
            max.set(0);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isFalse();

            // Compare arbitrary positive long counters without overflow or floating-point rounding.
            max.set(Long.MAX_VALUE);
            global.set(Long.MAX_VALUE / 10 * 9 + 6);
            limit.set(1);
            controller.limitChanged();
            assertThat(controller.isThrottled()).isFalse();
            global.incrementAndGet();
            controller.check(false);
            assertThat(controller.isThrottled()).isTrue();
            controller.closeAsync().join();
            controller.limitChanged();
            controller.check(true);
            assertThat(controller.isThrottled()).isFalse();
            assertThat(gauges(reader)).isEmpty();
            assertThat(gauges(prometheus)).isEmpty();
            verify(normal).cancel(false);
            verify(executor).shutdown();
            assertThat(transitions.get()).isEqualTo(9);
        }
    }

    private static Map<String, Long> gauges(InMemoryMetricReader reader) {
        return reader.collectAllMetrics().stream().collect(Collectors.toMap(m -> m.getName(),
                m -> m.getLongGaugeData().getPoints().iterator().next().getValue()));
    }

    private static Map<String, Long> gauges(BrokerPrometheusMetrics prometheus) {
        var buffer = Unpooled.buffer();
        try {
            prometheus.generate(new SimpleTextOutputStream(buffer));
            var metrics = PrometheusMetricsClient.parseMetrics(buffer.toString(StandardCharsets.UTF_8));
            String prefix = "pulsar_broker_publish_in_progress_buffer_memory_";
            return metrics.entries().stream().filter(e -> e.getKey().startsWith(prefix))
                    .collect(Collectors.toMap(e -> e.getKey().substring(prefix.length()),
                            e -> (long) e.getValue().value));
        } finally {
            buffer.release();
        }
    }

    @Test
    public void slowClearingPassFinishesBeforeLimitUpdateAndShutdown() throws Exception {
        var executor = Executors.newSingleThreadScheduledExecutor();
        var backend = mock(PooledByteBufAllocator.class);
        var metric = mock(PooledByteBufAllocatorMetric.class);
        when(backend.metric()).thenReturn(metric);
        when(backend.pinnedDirectMemory()).thenReturn(2 * MIB);
        when(metric.usedDirectMemory()).thenReturn(4 * MIB);
        var clearing = new CountDownLatch(1);
        var release = new CompletableFuture<Void>();
        var limit = new AtomicInteger(1);
        var passes = new AtomicInteger();
        var controller = new RequestFrameMemoryController(RequestFrameMemoryMode.ENABLED,
                new RequestPool(null, backend), limit::get, () -> 9 * MIB, () -> 10 * MIB,
                OpenTelemetry.noop().getMeter("test"), () -> { }, () -> {
                    passes.incrementAndGet();
                    clearing.countDown();
                    release.join();
                }, executor);
        controller.start(new BrokerPrometheusMetrics("test"));
        try {
            assertThat(clearing.await(10, TimeUnit.SECONDS)).isTrue();
            limit.set(0);
            controller.limitChanged();
            var close = controller.closeAsync();
            assertThat(close).isNotDone();
            assertThat(controller.isThrottled()).isTrue();
            release.complete(null);
            close.get(5, TimeUnit.SECONDS);
            assertThat(controller.isClosed()).isTrue();
            assertThat(controller.isThrottled()).isFalse();
            assertThat(passes.get()).isOne();
        } finally {
            release.complete(null);
            controller.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void enabledRequiresGlobalAccountingRegardlessOfPublishLimit() {
        for (int limit : new int[]{-1, 1, 100}) {
            for (long[] counters : new long[][]{{-1, 100}, {0, 0}}) {
                assertThatThrownBy(() -> new RequestFrameMemoryController(RequestFrameMemoryMode.ENABLED,
                        null, () -> limit, () -> counters[0], () -> counters[1],
                        OpenTelemetry.noop().getMeter("test"), () -> { }, () -> { },
                        mock(ScheduledExecutorService.class)))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("inProgressRequestFrameMemoryLimitEnabled=ENABLED")
                        .hasMessageContaining("usage=" + counters[0]).hasMessageContaining("limit=" + counters[1])
                        .hasMessageContaining("io.netty.maxDirectMemory").hasMessageContaining("TRACKING or DISABLED");
            }
        }
    }
}
