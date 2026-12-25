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
package org.apache.pulsar.broker.delayed;

import static org.apache.bookkeeper.mledger.util.Futures.executeWithRetry;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.commons.collections4.MapUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.bucket.BookkeeperBucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.bucket.BucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.bucket.RecoverDelayedDeliveryTrackerException;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.common.util.FutureUtil;

@CustomLog
public class BucketDelayedDeliveryTrackerFactory implements DelayedDeliveryTrackerFactory {
    private static final int MaxRetryTimes = 3;

    BucketSnapshotStorage bucketSnapshotStorage;

    private Timer timer;

    private long tickTimeMillis;

    private boolean isDelayedDeliveryDeliverAtTimeStrict;

    private int delayedDeliveryMaxNumBuckets;

    private long delayedDeliveryMinIndexCountPerBucket;

    private int delayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds;

    private int delayedDeliveryMaxIndexesPerBucketSnapshotSegment;

    @Override
    public void initialize(PulsarService pulsarService) throws Exception {
        ServiceConfiguration config = pulsarService.getConfig();
        bucketSnapshotStorage = new BookkeeperBucketSnapshotStorage(pulsarService);
        bucketSnapshotStorage.start();
        this.timer = new HashedWheelTimer(new DefaultThreadFactory("pulsar-delayed-delivery"),
                config.getDelayedDeliveryTickTimeMillis(), TimeUnit.MILLISECONDS);
        this.tickTimeMillis = config.getDelayedDeliveryTickTimeMillis();
        this.isDelayedDeliveryDeliverAtTimeStrict = config.isDelayedDeliveryDeliverAtTimeStrict();
        this.delayedDeliveryMinIndexCountPerBucket = config.getDelayedDeliveryMinIndexCountPerBucket();
        this.delayedDeliveryMaxNumBuckets = config.getDelayedDeliveryMaxNumBuckets();
        this.delayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds =
                config.getDelayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds();
        this.delayedDeliveryMaxIndexesPerBucketSnapshotSegment =
                config.getDelayedDeliveryMaxIndexesPerBucketSnapshotSegment();
    }

    @Override
    public DelayedDeliveryTracker newTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher) {
        // A non-durable cursor loses the only references to snapshot ledgers when it closes.
        if (!dispatcher.getCursor().isDurable()) {
            return newInMemoryTracker(dispatcher);
        }
        try {
            BucketDelayedDeliveryTracker tracker = newTracker0(dispatcher);
            tracker.recoverBucketSnapshot();
            return tracker;
        } catch (RecoverDelayedDeliveryTrackerException ex) {
            return newFallbackTracker(dispatcher, ex);
        }
    }

    @Override
    public CompletableFuture<DelayedDeliveryTracker> newTrackerAsync(
            AbstractPersistentDispatcherMultipleConsumers dispatcher) {
        return newTrackerAsync(dispatcher, null);
    }

    /**
     * The signal may skip recovery once the cursor backlog has been cleared. Snapshot cleanup is still required.
     */
    public CompletableFuture<DelayedDeliveryTracker> newTrackerAsync(
            AbstractPersistentDispatcherMultipleConsumers dispatcher, CompletableFuture<Void> skipRecovery) {
        CompletableFuture<BucketDelayedDeliveryTracker> recoverFuture;
        try {
            if (!dispatcher.getCursor().isDurable()) {
                return CompletableFuture.completedFuture(newInMemoryTracker(dispatcher));
            }
            BucketDelayedDeliveryTracker tracker = newTracker0(dispatcher);
            var executor = dispatcher.getTopic().getBrokerService().executor();
            recoverFuture = skipRecovery == null ? tracker.recoverBucketSnapshotAsync(executor)
                    : tracker.recoverBucketSnapshotAsync(executor, skipRecovery);
        } catch (Throwable t) {
            recoverFuture = FutureUtil.failedFuture(t);
        }
        return recoverFuture.<DelayedDeliveryTracker>thenApply(tracker -> tracker)
                .exceptionally(ex -> newFallbackTracker(dispatcher, FutureUtil.unwrapCompletionException(ex)));
    }

    private DelayedDeliveryTracker newFallbackTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher,
                                                      Throwable ex) {
        log.warn()
                .attr("topic", dispatcher.getTopic().getName())
                .attr("subscription", dispatcher.getSubscription().getName())
                .exception(ex)
                .log("Failed to recover BucketDelayedDeliveryTracker, fallback to InMemoryDelayedDeliveryTracker");
        return newInMemoryTracker(dispatcher);
    }

    private DelayedDeliveryTracker newInMemoryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher) {
        BrokerService brokerService = dispatcher.getTopic().getBrokerService();
        brokerService.initializeFallbackDelayedDeliveryTrackerFactory();
        return brokerService.getFallbackDelayedDeliveryTrackerFactory().newTracker(dispatcher);
    }

    @VisibleForTesting
    BucketDelayedDeliveryTracker newTracker0(AbstractPersistentDispatcherMultipleConsumers dispatcher)
            throws RecoverDelayedDeliveryTrackerException {
        return new BucketDelayedDeliveryTracker(new DispatcherDelayedDeliveryContext(dispatcher), timer,
                tickTimeMillis, Clock.systemUTC(), isDelayedDeliveryDeliverAtTimeStrict,
                bucketSnapshotStorage, delayedDeliveryMinIndexCountPerBucket,
                TimeUnit.SECONDS.toMillis(delayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds),
                delayedDeliveryMaxIndexesPerBucketSnapshotSegment, delayedDeliveryMaxNumBuckets, false);
    }

    /**
     * Clean up residual snapshot data.
     * If tracker has not been created or has been closed, then we can't clean up the snapshot with `tracker.clear`,
     * this method can clean up the residual snapshots without creating a tracker.
     */
    public CompletableFuture<Void> cleanResidualSnapshots(ManagedCursor cursor) {
        Map<String, String> cursorProperties = cursor.getCursorProperties();
        if (MapUtils.isEmpty(cursorProperties)) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        FutureUtil.Sequencer<Void> sequencer = FutureUtil.Sequencer.create();
        cursorProperties.forEach((k, v) -> {
            if (k != null && v != null && k.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)) {
                CompletableFuture<Void> future = sequencer.sequential(() ->
                        bucketSnapshotStorage.deleteBucketSnapshot(Long.parseLong(v))
                                .thenCompose(__ -> executeWithRetry(() -> {
                                    // The removal is conditional, so a retry after a concurrent
                                    // property write re-checks the value instead of removing a
                                    // replacement's only durable reference.
                                    return cursor.updateCursorProperties(properties -> {
                                        if (v.equals(properties.get(k))) {
                                            properties.remove(k);
                                        }
                                        return properties;
                                    });
                                }, ManagedLedgerException.BadVersionException.class, MaxRetryTimes)));
                futures.add(future);
            }
        });

        return FutureUtil.waitForAll(futures);
    }

    @Override
    public void close() throws Exception {
        if (bucketSnapshotStorage != null) {
            bucketSnapshotStorage.close();
        }
        if (timer != null) {
            timer.stop();
        }
    }
}
