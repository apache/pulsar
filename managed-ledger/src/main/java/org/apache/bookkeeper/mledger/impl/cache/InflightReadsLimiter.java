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
package org.apache.bookkeeper.mledger.impl.cache;

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.ObservableLongCounter;
import io.prometheus.metrics.core.metrics.Gauge;
import java.util.ArrayDeque;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.common.stats.BrokerMetrics;
import org.apache.pulsar.opentelemetry.Constants;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.InflightReadLimiterUtilization;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;

@CustomLog
public class InflightReadsLimiter implements AutoCloseable {

    /**
     * The highest fraction of the limit that may be in use after {@link #tryAcquireWhenBelowUtilizationThreshold(long)}
     * acquires permits. The rest of the limit is left for {@link #acquire(long, Consumer)}.
     */
    static final double TRY_ACQUIRE_UTILIZATION_THRESHOLD = 0.7;

    public static final String INFLIGHT_READS_LIMITER_LIMIT_METRIC_NAME =
            "pulsar.broker.managed_ledger.inflight.read.limit";
    private final ObservableLongCounter inflightReadsLimitCounter;

    // Nothing exports exemplars, so the gauges skip the sampling that 1.x gauges do by default.
    @PulsarDeprecatedMetric(newMetricName = INFLIGHT_READS_LIMITER_LIMIT_METRIC_NAME)
    @Deprecated
    @VisibleForTesting
    static final Gauge PULSAR_ML_READS_BUFFER_SIZE = Gauge
            .builder()
            .name("pulsar_ml_reads_inflight_bytes")
            .help("Estimated number of bytes retained by data read from storage or cache")
            .withoutExemplars()
            .register();

    public static final String INFLIGHT_READS_LIMITER_USAGE_METRIC_NAME =
            "pulsar.broker.managed_ledger.inflight.read.usage";
    private final ObservableLongCounter inflightReadsUsageCounter;

    public static final String INFLIGHT_READS_LIMITER_ACQUIRE_COUNT_METRIC_NAME =
            "pulsar.broker.managed_ledger.inflight.read.acquire.count";
    private final LongCounter inflightReadsAcquireCountCounter;

    public static final String INFLIGHT_READS_LIMITER_RELEASE_COUNT_METRIC_NAME =
            "pulsar.broker.managed_ledger.inflight.read.release.count";
    private final LongCounter inflightReadsReleaseCountCounter;

    private final BrokerMetrics brokerMetrics;
    private final int maxReadsInFlightAcquireQueueSize;

    @PulsarDeprecatedMetric(newMetricName = INFLIGHT_READS_LIMITER_USAGE_METRIC_NAME)
    @Deprecated
    @VisibleForTesting
    static final Gauge PULSAR_ML_READS_AVAILABLE_BUFFER_SIZE = Gauge
            .builder()
            .name("pulsar_ml_reads_available_inflight_bytes")
            .help("Available space for inflight data read from storage or cache")
            .withoutExemplars()
            .register();

    private final long maxReadsInFlightSize;
    private final long utilizationThresholdBytes;
    private long remainingBytes;
    private final long acquireTimeoutMillis;
    private final ScheduledExecutorService timeOutExecutor;
    private final boolean enabled;

    record Handle(long permits, long creationTime, boolean success) {
    }

    record QueuedHandle(Handle handle, Consumer<Handle> callback) {
    }

    private final Queue<QueuedHandle> queuedHandles;
    private boolean timeoutCheckRunning = false;

    public InflightReadsLimiter(long maxReadsInFlightSize, int maxReadsInFlightAcquireQueueSize,
                                long acquireTimeoutMillis, ScheduledExecutorService timeOutExecutor,
                                OpenTelemetry openTelemetry) {
        this.maxReadsInFlightSize = maxReadsInFlightSize;
        this.utilizationThresholdBytes = (long) (maxReadsInFlightSize * TRY_ACQUIRE_UTILIZATION_THRESHOLD);
        this.remainingBytes = maxReadsInFlightSize;
        this.acquireTimeoutMillis = acquireTimeoutMillis;
        this.timeOutExecutor = timeOutExecutor;
        this.maxReadsInFlightAcquireQueueSize = maxReadsInFlightAcquireQueueSize;
        if (maxReadsInFlightSize > 0) {
            enabled = true;
            this.queuedHandles = new ArrayDeque<>();
            updateMetrics();
        } else {
            enabled = false;
            this.queuedHandles = null;
            // set it to -1 in order to show in the metrics that the metric is not available
            PULSAR_ML_READS_BUFFER_SIZE.set(-1);
            PULSAR_ML_READS_AVAILABLE_BUFFER_SIZE.set(-1);
        }
        this.brokerMetrics = BrokerMetrics.from(openTelemetry);
        var meter = openTelemetry.getMeter(Constants.BROKER_INSTRUMENTATION_SCOPE_NAME);
        inflightReadsLimitCounter = meter.counterBuilder(INFLIGHT_READS_LIMITER_LIMIT_METRIC_NAME)
                .setDescription("Maximum number of bytes that can be retained by managed ledger data read from storage "
                        + "or cache.")
                .setUnit("By")
                .buildWithCallback(measurement -> {
                    if (!isDisabled()) {
                        measurement.record(maxReadsInFlightSize);
                    }
                });
        inflightReadsUsageCounter = meter.counterBuilder(INFLIGHT_READS_LIMITER_USAGE_METRIC_NAME)
                .setDescription("Estimated number of bytes retained by managed ledger data read from storage or cache.")
                .setUnit("By")
                .buildWithCallback(measurement -> {
                    if (!isDisabled()) {
                        var freeBytes = getRemainingBytes();
                        var usedBytes = maxReadsInFlightSize - freeBytes;
                        measurement.record(freeBytes, InflightReadLimiterUtilization.FREE.attributes);
                        measurement.record(usedBytes, InflightReadLimiterUtilization.USED.attributes);
                    }
                });
        inflightReadsAcquireCountCounter = meter
                .counterBuilder(INFLIGHT_READS_LIMITER_ACQUIRE_COUNT_METRIC_NAME)
                .setDescription("The number of times inflight read permits were acquired, "
                        + "decreasing the remaining bytes.")
                .setUnit("{event}")
                .build();
        inflightReadsReleaseCountCounter = meter
                .counterBuilder(INFLIGHT_READS_LIMITER_RELEASE_COUNT_METRIC_NAME)
                .setDescription("The number of times inflight read permits were released, "
                        + "increasing the remaining bytes.")
                .setUnit("{event}")
                .build();
    }

    private void recordAcquire() {
        inflightReadsAcquireCountCounter.add(1);
        brokerMetrics.readPermitsAcquired();
    }

    @VisibleForTesting
    public synchronized long getRemainingBytes() {
        return remainingBytes;
    }

    public long getMaxReadsInFlightSize() {
        return maxReadsInFlightSize;
    }

    @Override
    public void close() {
        inflightReadsLimitCounter.close();
        inflightReadsUsageCounter.close();
    }

    private static final Handle DISABLED = new Handle(0, 0, true);
    private static final Optional<Handle> DISABLED_OPTIONAL = Optional.of(DISABLED);

    /**
     * Acquires permits from the limiter. If the limiter is disabled, it will immediately return a successful handle.
     * If permits are available, it will return a handle with the acquired permits. If no permits are available,
     * it will return an empty optional and the callback will be called when permits become available or when the
     * acquire timeout is reached. The success field in the handle passed to the callback will be false if the acquire
     * operation times out. The callback should be non-blocking and run on a desired executor handled within the
     * callback itself.
     *
     * A successful handle will have the success field set to true, and the caller must call release with the handle
     * when the permits are no longer needed.
     *
     * If an unsuccessful handle is returned immediately, it means that the queue limit has been reached and the
     * callback will not be called. The caller should fail the read operation in this case to apply backpressure.
     *
     * @param permits  the number of permits to acquire
     * @param callback the callback to be called when the permits are acquired or timed out
     * @return an optional handle that contains the permits if acquired, otherwise an empty optional
     */
    public Optional<Handle> acquire(long permits, Consumer<Handle> callback) {
        if (isDisabled()) {
            return DISABLED_OPTIONAL;
        }
        return internalAcquire(permits, callback);
    }

    /**
     * A replay passes this reservation as the context of its individual cache reads so they do not acquire
     * permits again. Each requested position accounts for one release, on failure or on entry deallocation.
     */
    public static final class ReplayPermits {
        private final InflightReadsLimiter limiter;
        private final Handle handle;
        private final AtomicInteger remaining;

        private ReplayPermits(InflightReadsLimiter limiter, Handle handle, int entries) {
            this.limiter = limiter;
            this.handle = handle;
            this.remaining = new AtomicInteger(entries);
        }

        public void releaseOne() {
            if (remaining.decrementAndGet() == 0) {
                limiter.release(handle);
            }
        }
    }

    boolean hasReplayPermits(Object ctx) {
        return ctx instanceof ReplayPermits permits && permits.limiter == this;
    }

    /** Queue once for the whole replay, before any of its reads can hold permits. */
    public void acquireForReplay(long bytes, int entries, Executor executor, Consumer<ReplayPermits> acquired,
                                 Consumer<ManagedLedgerException> failed) {
        Consumer<Handle> complete = handle -> {
            if (handle.success()) {
                acquired.accept(new ReplayPermits(this, handle, entries));
            } else {
                failed.accept(new ManagedLedgerException.TooManyRequestsException(
                        "Couldn't acquire enough permits on the max reads in flight limiter to replay "
                                + entries + " entries, estimated read size " + bytes + " bytes (check "
                                + "managedLedgerMaxReadsInFlightPermitsAcquireQueueSize, "
                                + "managedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis and "
                                + "managedLedgerMaxReadsInFlightSizeInMB)"));
            }
        };
        acquire(bytes, handle -> {
            // Queued acquires complete under the limiter lock. Issue the reads on the ledger executor.
            try {
                executor.execute(() -> complete.accept(handle));
            } catch (RejectedExecutionException e) {
                if (handle.success()) {
                    release(handle);
                }
                failed.accept(ManagedLedgerException.getManagedLedgerException(e));
            }
        }).ifPresent(complete);
    }

    /**
     * Acquires permits only if they are available right away, no acquire is waiting for permits, and the permits in
     * use after them stay within {@link #TRY_ACQUIRE_UTILIZATION_THRESHOLD} of the limit. It's meant for reads that
     * the caller can skip, so that they never delay or queue ahead of the acquires that wait, nor take the permits that
     * the next acquires need. Returns an empty optional when the permits weren't acquired; nothing is queued then.
     */
    public Optional<Handle> tryAcquireWhenBelowUtilizationThreshold(long permits) {
        if (isDisabled()) {
            return DISABLED_OPTIONAL;
        }
        return internalTryAcquire(permits);
    }

    /**
     * Non-queueing acquire for reads that must not wait for permits (the later ranges of a batched
     * skip-read: the permits they would wait for can be held by the same batch's buffered entries).
     * Returns a successful handle when the permits are immediately available (or when the request
     * exceeds the limiter size while it is completely idle, matching {@link #acquire}), and
     * {@link Optional#empty()} when the acquire would queue — the caller is expected to fail the read
     * with {@link ManagedLedgerException.TooManyRequestsException}.
     * <p>
     * Unlike {@link #acquire}, this never grants permits while other acquires are queued, even if the
     * permits requested are available: the caller would otherwise overtake the queued acquires. For a
     * batched skip-read whose first range is queued, that would let a later range of the batch take
     * permits the first range then waits for, while the batch waits for the first range.
     */
    public Optional<Handle> tryAcquire(long permits) {
        if (isDisabled()) {
            return DISABLED_OPTIONAL;
        }
        return internalTryAcquireWithoutQueueing(permits);
    }

    private synchronized Optional<Handle> internalTryAcquire(long permits) {
        if (!queuedHandles.isEmpty() || maxReadsInFlightSize - remainingBytes + permits > utilizationThresholdBytes) {
            return Optional.empty();
        }
        remainingBytes -= permits;
        recordAcquire();
        updateMetrics();
        return Optional.of(new Handle(permits, System.currentTimeMillis(), true));
    }

    private synchronized Optional<Handle> internalTryAcquireWithoutQueueing(long permits) {
        if (!queuedHandles.isEmpty()) {
            return Optional.empty();
        }
        return tryImmediateAcquire(permits, "Acquired permits without queueing");
    }

    /**
     * Grants the permits when they are immediately available, or - when the request exceeds the limiter
     * size while the limiter is completely idle - grants the whole limiter size. Returns
     * {@link Optional#empty()} when neither applies, leaving the limiter state untouched.
     */
    private synchronized Optional<Handle> tryImmediateAcquire(long permits, String acquiredLogMessage) {
        Handle handle = new Handle(permits, System.currentTimeMillis(), true);
        if (remainingBytes >= permits) {
            remainingBytes -= permits;
            recordAcquire();
            log.debug().attr("permits", permits)
                    .attr("creationTime", handle.creationTime)
                    .attr("remainingBytes", remainingBytes).log(acquiredLogMessage);
            updateMetrics();
            return Optional.of(handle);
        } else if (permits > maxReadsInFlightSize && remainingBytes == maxReadsInFlightSize) {
            remainingBytes = 0;
            recordAcquire();
            log.info().attr("permits", permits)
                    .attr("maxReadsInFlightSize", maxReadsInFlightSize)
                    .attr("creationTime", handle.creationTime)
                    .attr("remainingBytes", remainingBytes)
                    .log("Requested permits exceeded maxReadsInFlightSize."
                            + " Allowing request with permits set to maxReadsInFlightSize.");
            updateMetrics();
            return Optional.of(new Handle(maxReadsInFlightSize, handle.creationTime, true));
        }
        return Optional.empty();
    }

    private synchronized Optional<Handle> internalAcquire(long permits, Consumer<Handle> callback) {
        Optional<Handle> immediate = tryImmediateAcquire(permits, "Acquired permits");
        if (immediate.isPresent()) {
            return immediate;
        }
        Handle handle = new Handle(permits, System.currentTimeMillis(), true);
        if (queuedHandles.size() >= maxReadsInFlightAcquireQueueSize) {
            log.warn().attr("permits", permits)
                    .attr("creationTime", handle.creationTime)
                    .attr("remainingBytes", remainingBytes)
                    .attr("maxReadsInFlightAcquireQueueSize",
                            maxReadsInFlightAcquireQueueSize)
                    .attr("pendingQueueSize", queuedHandles.size())
                    .log("Failed to queue handle for acquiring permits");
            return Optional.of(new Handle(0, handle.creationTime, false));
        } else {
            queuedHandles.offer(new QueuedHandle(handle, callback));
            scheduleTimeOutCheck(acquireTimeoutMillis);
            return Optional.empty();
        }
    }

    /**
     * The exception the cache read paths fail a read with when this limiter's permits were not
     * acquired; built in one place so the wording and the configuration hint cannot drift between
     * the queue-timeout and fail-fast call sites.
     */
    static ManagedLedgerException.TooManyRequestsException permitsNotAcquiredException(long ledgerId,
            String cacheName, long estimatedReadSize, int numberOfEntries) {
        return new ManagedLedgerException.TooManyRequestsException(
                "Couldn't acquire permits on the max reads in flight limiter to read from ledger "
                        + ledgerId + ", " + cacheName + ", estimated read size " + estimatedReadSize
                        + " bytes for " + numberOfEntries
                        + " entries (check managedLedgerMaxReadsInFlightSizeInMB)");
    }

    private synchronized void scheduleTimeOutCheck(long delayMillis) {
        if (acquireTimeoutMillis <= 0) {
            return;
        }
        if (!timeoutCheckRunning) {
            timeoutCheckRunning = true;
            timeOutExecutor.schedule(this::timeoutCheck, delayMillis, TimeUnit.MILLISECONDS);
        }
    }

    private synchronized void timeoutCheck() {
        timeoutCheckRunning = false;
        long delay = 0;
        while (true) {
            QueuedHandle queuedHandle = queuedHandles.peek();
            if (queuedHandle != null) {
                long age = System.currentTimeMillis() - queuedHandle.handle.creationTime;
                if (age >= acquireTimeoutMillis) {
                    // remove the peeked handle from the queue
                    queuedHandles.poll();
                    handleTimeout(queuedHandle);
                } else {
                    delay = acquireTimeoutMillis - age;
                    break;
                }
            } else {
                break;
            }
        }
        if (delay > 0) {
            scheduleTimeOutCheck(delay);
        }
    }

    private void handleTimeout(QueuedHandle queuedHandle) {
        log.warn().attr("permits", queuedHandle.handle.permits)
                .attr("creationTime", queuedHandle.handle.creationTime)
                .attr("remainingBytes", remainingBytes)
                .attr("acquireTimeoutMillis", acquireTimeoutMillis)
                .log("Timed out queued permits");
        try {
            queuedHandle.callback.accept(new Handle(0, queuedHandle.handle.creationTime, false));
        } catch (Exception e) {
            log.error().attr("permits", queuedHandle.handle.permits)
                    .attr("creationTime", queuedHandle.handle.creationTime)
                    .attr("remainingBytes", remainingBytes)
                    .attr("acquireTimeoutMillis", acquireTimeoutMillis)
                    .exception(e)
                    .log("Error in callback of timed out queued permits");
        }
    }

    /**
     * Releases permits back to the limiter. If the handle is disabled, this method will be a no-op.
     *
     * @param handle the handle containing the permits to release
     */
    public void release(Handle handle) {
        if (handle == DISABLED) {
            return;
        }
        internalRelease(handle);
    }

    private synchronized void internalRelease(Handle handle) {
        log.debug().attr("permits", handle.permits)
                .attr("creationTime", handle.creationTime)
                .attr("remainingBytes", getRemainingBytes())
                .log("Release permits");
        remainingBytes += handle.permits;
        inflightReadsReleaseCountCounter.add(1);
        brokerMetrics.readPermitsReleased();
        while (true) {
            QueuedHandle queuedHandle = queuedHandles.peek();
            if (queuedHandle != null) {
                boolean timedOut = acquireTimeoutMillis > 0
                        && System.currentTimeMillis() - queuedHandle.handle.creationTime > acquireTimeoutMillis;
                if (timedOut) {
                    // remove the peeked handle from the queue
                    queuedHandles.poll();
                    handleTimeout(queuedHandle);
                } else if (remainingBytes >= queuedHandle.handle.permits
                        || queuedHandle.handle.permits > maxReadsInFlightSize
                        && remainingBytes == maxReadsInFlightSize) {
                    // remove the peeked handle from the queue
                    queuedHandles.poll();
                    handleQueuedHandle(queuedHandle);
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        updateMetrics();
    }

    private void handleQueuedHandle(QueuedHandle queuedHandle) {
        long permits = queuedHandle.handle.permits;
        Handle handleForCallback = queuedHandle.handle;
        if (permits > maxReadsInFlightSize && remainingBytes == maxReadsInFlightSize) {
            remainingBytes = 0;
            recordAcquire();
            log.info().attr("permits", permits)
                    .attr("maxReadsInFlightSize", maxReadsInFlightSize)
                    .attr("creationTime", queuedHandle.handle.creationTime)
                    .attr("remainingBytes", remainingBytes)
                    .log("Requested permits exceeded maxReadsInFlightSize."
                            + " Allowing request with permits set to"
                            + " maxReadsInFlightSize.");
            handleForCallback = new Handle(maxReadsInFlightSize, queuedHandle.handle.creationTime, true);
        } else {
            remainingBytes -= permits;
            recordAcquire();
            log.debug().attr("permits", permits)
                    .attr("creationTime", queuedHandle.handle.creationTime)
                    .attr("remainingBytes", remainingBytes)
                    .log("Acquired queued permits");
        }
        try {
            queuedHandle.callback.accept(handleForCallback);
        } catch (Exception e) {
            log.error().attr("permits", handleForCallback.permits)
                    .attr("creationTime", handleForCallback.creationTime)
                    .attr("remainingBytes", remainingBytes).exception(e)
                    .log("Error in callback of acquired queued permits");
        }
    }

    private synchronized void updateMetrics() {
        PULSAR_ML_READS_BUFFER_SIZE.set(maxReadsInFlightSize - remainingBytes);
        PULSAR_ML_READS_AVAILABLE_BUFFER_SIZE.set(remainingBytes);
    }

    public boolean isDisabled() {
        return !enabled;
    }
}