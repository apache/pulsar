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

import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.internal.PlatformDependent;
import io.opentelemetry.api.metrics.BatchCallback;
import io.opentelemetry.api.metrics.Meter;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.ObjLongConsumer;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator.RequestPool;

/** One control thread serializes samples, throttle transitions, cache clearing and shutdown. */
@Slf4j
final class RequestFrameMemoryController {
    private static final String PREFIX = "pulsar.broker.publish.in.progress.buffer.memory.";
    private static final String PROMETHEUS_PREFIX = "pulsar_broker_publish_in_progress_buffer_memory_";
    private static final int ROUNDS_BEFORE_CLEAR = 10;

    record Sample(long usage, long reserved, long nanoTime) { }

    @Getter
    private final RequestPool pool;
    private final RequestFrameMemoryMode mode;
    private final IntSupplier limitMiB;
    private final LongSupplier globalUsage;
    private final LongSupplier globalLimit;
    private final ScheduledExecutorService executor;
    private final Runnable notifyConnections;
    private final Runnable clearCaches;
    private final BatchCallback metrics;
    private ScheduledFuture<?> normalTask;
    private ScheduledFuture<?> recoveryTask;
    private int rounds;
    private long knownGlobalLimit;
    private boolean aboveEnforcementRange;
    private boolean updatePending;
    private long nextNormalCheckNanos;
    private long lastCheckNanos;
    private boolean sampled;
    private CompletableFuture<Void> closeFuture;

    @Getter
    private volatile boolean throttled;
    @Getter
    private volatile boolean closed;
    private volatile Sample lastSample;

    static RequestFrameMemoryController create(RequestFrameMemoryMode mode, IntSupplier limitMiB, Meter meter,
                                              Runnable notifyConnections, Runnable clearCaches) {
        var pool = PulsarByteBufAllocator.createRequestPool();
        return new RequestFrameMemoryController(mode, pool, limitMiB, PlatformDependent::usedDirectMemory,
                PlatformDependent::maxDirectMemory, meter, notifyConnections, clearCaches,
                Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory("broker-request-memory")));
    }

    RequestFrameMemoryController(RequestFrameMemoryMode mode, RequestPool pool, IntSupplier limitMiB,
                                 LongSupplier globalUsage, LongSupplier globalLimit, Meter meter,
                                 Runnable notifyConnections, Runnable clearCaches, ScheduledExecutorService executor) {
        this.pool = pool;
        this.mode = mode;
        this.limitMiB = limitMiB;
        this.globalUsage = globalUsage;
        this.globalLimit = globalLimit;
        this.notifyConnections = notifyConnections;
        this.clearCaches = clearCaches;
        this.executor = executor;
        if (mode == RequestFrameMemoryMode.ENABLED) {
            long used = globalUsage.getAsLong();
            knownGlobalLimit = globalLimit.getAsLong();
            if (used < 0 || knownGlobalLimit <= 0) {
                throw new IllegalArgumentException("inProgressRequestFrameMemoryLimitEnabled=ENABLED requires Netty "
                        + "global direct memory accounting: usage=" + used + ", limit=" + knownGlobalLimit
                        + ", io.netty.maxDirectMemory=" + System.getProperty("io.netty.maxDirectMemory")
                        + ", io.netty.noUnsafe=" + System.getProperty("io.netty.noUnsafe")
                        + ". Correct conflicting Netty settings and restart, or select TRACKING or DISABLED.");
            }
        }
        var usage = meter.gaugeBuilder(PREFIX + "usage").ofLongs().setUnit("By")
                .setDescription("Direct memory pinned by live plaintext channel allocations").buildObserver();
        var reserved = meter.gaugeBuilder(PREFIX + "reserved").ofLongs().setUnit("By")
                .setDescription("Direct memory reserved by the plaintext channel allocator").buildObserver();
        var decision = meter.gaugeBuilder(PREFIX + "throttled").ofLongs().setUnit("1")
                .setDescription("Whether plaintext reads are throttled by allocator memory pressure").buildObserver();
        metrics = meter.batchCallback(() -> {
            Sample sample = lastSample;
            if (sample != null) {
                usage.record(sample.usage());
                reserved.record(sample.reserved());
            }
            decision.record(throttled ? 1 : 0);
        }, usage, reserved, decision);
    }

    void collectPrometheusMetrics(ObjLongConsumer<String> consumer) {
        if (closed) {
            return;
        }
        // Both byte counts come from one successful sample. The throttle decision can change independently.
        Sample sample = lastSample;
        if (sample != null) {
            consumer.accept(PROMETHEUS_PREFIX + "usage_bytes", sample.usage());
            consumer.accept(PROMETHEUS_PREFIX + "reserved_bytes", sample.reserved());
        }
        consumer.accept(PROMETHEUS_PREFIX + "throttled", throttled ? 1 : 0);
    }

    void start() {
        int seconds = mode == RequestFrameMemoryMode.ENABLED ? 1 : 5;
        nextNormalCheckNanos = System.nanoTime();
        normalTask = executor.scheduleWithFixedDelay(() -> {
            // A recovery/configuration check may already have sampled after this tick was due.
            if (!sampled || lastCheckNanos - nextNormalCheckNanos < 0) {
                check(false);
            }
            nextNormalCheckNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        }, 0, seconds, TimeUnit.SECONDS);
    }

    synchronized void limitChanged() {
        if (!updatePending && closeFuture == null) {
            updatePending = true;
            executor.execute(() -> {
                synchronized (this) {
                    if (!updatePending) {
                        return;
                    }
                }
                check(false);
            });
        }
    }

    private Sample samplePool() {
        try {
            long used = pool.backend().pinnedDirectMemory();
            long reserved = pool.backend().metric().usedDirectMemory();
            if (used < 0 || reserved < 0) {
                throw new IllegalStateException("Unavailable pool counters: usage=" + used + ", reserved=" + reserved);
            }
            Sample sample = new Sample(used, reserved, System.nanoTime());
            lastSample = sample;
            return sample;
        } catch (RuntimeException e) {
            log.warn("Failed to sample plaintext request allocator", e);
            return null;
        }
    }

    void check(boolean recoveryRound) {
        if (closed || (recoveryRound && !throttled)) {
            return;
        }
        synchronized (this) {
            // This check also covers any limit update already queued. A later update schedules a fresh check.
            updatePending = false;
        }
        sampled = true;
        lastCheckNanos = System.nanoTime();
        Sample sample = samplePool();
        if (mode != RequestFrameMemoryMode.ENABLED) {
            return;
        }
        long limit = limitMiB.getAsInt() * (1L << 20);
        long used = -1;
        long max = -1;
        try {
            max = globalLimit.getAsLong();
            if (max > 0) {
                knownGlobalLimit = max;
            }
            used = globalUsage.getAsLong();
            if (used < 0 || max <= 0) {
                throw new IllegalStateException("Unavailable Netty direct memory counters: usage=" + used
                        + ", limit=" + max);
            }
        } catch (RuntimeException e) {
            log.warn("Failed to sample Netty global direct memory", e);
        }
        // L comes from an int in MiB. Compare thresholds in integer bytes without multiplying M.
        boolean aboveRange = limit > (knownGlobalLimit / 10 * 6 + knownGlobalLimit % 10 * 6 / 10);
        if (aboveRange && !aboveEnforcementRange) {
            log.warn("Publish limit {} exceeds the enforcement range for Netty direct memory limit {};"
                    + " observing plaintext request memory only", limit, knownGlobalLimit);
        }
        aboveEnforcementRange = aboveRange;
        boolean globalAvailable = used >= 0 && max > 0;
        if (throttled) {
            if (limit <= 0 || aboveRange || (sample != null && sample.usage() < limit)
                    || (globalAvailable && used < tenthsRoundedUp(max, 7))) {
                throttled = false;
                recoveryTask.cancel(false);
                recoveryTask = null;
                rounds = 0;
                notifyConnections.run();
            } else if (recoveryRound && ++rounds == ROUNDS_BEFORE_CLEAR) {
                rounds = 0;
                try {
                    clearCaches.run();
                } catch (RuntimeException e) {
                    log.warn("Failed to clear shared publish cache entries", e);
                }
            }
        } else if (limit > 0 && !aboveRange && sample != null && sample.usage() >= (limit * 13 + 9) / 10
                && globalAvailable && used >= tenthsRoundedUp(max, 9)) {
            throttled = true;
            recoveryTask = executor.scheduleWithFixedDelay(() -> check(true), 300, 300, TimeUnit.MILLISECONDS);
            notifyConnections.run();
        }
    }

    private static long tenthsRoundedUp(long bytes, int numerator) {
        return bytes / 10 * numerator + (bytes % 10 * numerator + 9) / 10;
    }

    synchronized CompletableFuture<Void> closeAsync() {
        if (closeFuture == null) {
            closeFuture = CompletableFuture.runAsync(() -> {
                closed = true;
                if (normalTask != null) {
                    normalTask.cancel(false);
                }
                if (recoveryTask != null) {
                    recoveryTask.cancel(false);
                }
                throttled = false;
                rounds = 0;
                metrics.close();
            }, executor).whenComplete((__, error) -> executor.shutdown());
        }
        return closeFuture;
    }
}
