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
package org.apache.pulsar.broker.loadbalance.impl;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import lombok.Builder;
import lombok.CustomLog;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;

/**
 * Paces leader load data writes. The manager shares the bundle data lock so that removals can
 * drop queued keys or order deletion after the write in flight for that key.
 */
@CustomLog
final class LoadDataWriter {
    private final Object bundleDataLock;
    private final LoadData data;
    private final LoadBalanceResources resources;
    private final Executor worker;
    // Runs the next batch on the worker, after the configured delay in production.
    private final Executor nextBatchExecutor;
    private final int batchSize;
    private final SequencedSet<String> bundles = new LinkedHashSet<>();
    private final SequencedSet<String> brokers = new LinkedHashSet<>();
    // The writes of the latest batch by key. A deletion waits only for the write of its own key, so a stale write
    // cannot recreate the data and an unrelated slow write does not delay the deletion. A batch starts only after
    // the previous one completes, so the previous batch's entries can be dropped.
    private final Map<String, CompletableFuture<Void>> bundleWrites = new HashMap<>();
    private final Map<String, CompletableFuture<Void>> brokerWrites = new HashMap<>();
    // A periodic tick must never wait for aggregation holding bundleDataLock.
    private final Object roundLock = new Object();
    private CompletableFuture<Void> current = CompletableFuture.completedFuture(null);
    private volatile boolean stopped;

    // A batch size of zero or less submits the whole round at once.
    @Builder
    private LoadDataWriter(LoadData data, LoadBalanceResources resources, Object bundleDataLock, Executor worker,
                           Executor nextBatchExecutor, int batchSize) {
        this.bundleDataLock = bundleDataLock;
        this.data = data;
        this.resources = resources;
        this.worker = worker;
        this.nextBatchExecutor = nextBatchExecutor;
        this.batchSize = batchSize > 0 ? batchSize : Integer.MAX_VALUE;
    }

    /**
     * Returns an executor that runs a task on the worker after the delay. The JDK waits on its shared timer thread.
     * The worker rejects tasks only after stop(), which has already completed the round.
     */
    static Executor delayed(Executor worker, long delayMillis) {
        return delayMillis > 0 ? CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS, worker)
                : worker;
    }

    CompletableFuture<Void> write(BooleanSupplier isLeader, Supplier<List<String>> selectBundles) {
        CompletableFuture<Void> round;
        synchronized (roundLock) {
            if (stopped) {
                return CompletableFuture.completedFuture(null);
            }
            if (!current.isDone()) {
                log.debug().log("Skipping load data refresh while the previous round is still running");
                return current.copy();
            }
            // Register before enqueueing so stop() can release callers even if shutdown discards the task.
            round = new CompletableFuture<>();
            current = round;
        }
        try {
            worker.execute(() -> runBatch(round, isLeader, null, () -> {
                bundles.clear();
                brokers.clear();
                if (!isLeader.getAsBoolean()) {
                    return;
                }
                List<String> selected = selectBundles.get();
                // Aggregation may have waited on the metadata store since the leader check.
                if (isLeader.getAsBoolean()) {
                    bundles.addAll(selected);
                    brokers.addAll(data.getBrokerData().keySet());
                }
            }));
        } catch (RuntimeException error) {
            round.completeExceptionally(error);
        }
        return round.copy();
    }

    // Prepares and submits one batch under bundleDataLock, then handles its completion outside the lock.
    private void runBatch(CompletableFuture<Void> round, BooleanSupplier isLeader, Throwable firstFailure,
                          Runnable prepare) {
        CompletableFuture<Void> writes;
        boolean lastBatch;
        try {
            synchronized (bundleDataLock) {
                if (stopped) {
                    return;
                }
                prepare.run();
                writes = submitBatch(isLeader);
                lastBatch = bundles.isEmpty() && brokers.isEmpty();
            }
        } catch (Throwable error) {
            round.completeExceptionally(error);
            return;
        }
        writes.whenComplete((ignored, error) -> {
            Throwable failure = firstFailure != null ? firstFailure : error;
            if (lastBatch) {
                if (failure == null) {
                    round.complete(null);
                } else {
                    round.completeExceptionally(failure);
                }
                return;
            }
            // A failed write must not starve the remaining bundles or the broker time averages.
            try {
                nextBatchExecutor.execute(() -> runBatch(round, isLeader, failure, () -> { }));
            } catch (RuntimeException e) {
                round.completeExceptionally(e);
            }
        });
    }

    // Called with bundleDataLock held.
    private CompletableFuture<Void> submitBatch(BooleanSupplier isLeader) {
        bundleWrites.clear();
        brokerWrites.clear();
        List<CompletableFuture<Void>> writes = new ArrayList<>();
        Iterator<String> bundleKeys = bundles.iterator();
        Iterator<String> brokerKeys = brokers.iterator();
        while (writes.size() < batchSize && (bundleKeys.hasNext() || brokerKeys.hasNext())) {
            if (!isLeader.getAsBoolean()) {
                bundles.clear();
                brokers.clear();
                break;
            }
            if (bundleKeys.hasNext()) {
                String bundle = bundleKeys.next();
                bundleKeys.remove();
                BundleData value = data.getBundleData().get(bundle);
                if (value != null) {
                    // Aggregation mutates these averages in place while the store may still be serializing them.
                    CompletableFuture<Void> write = FutureUtil.supplySafely(() ->
                            resources.getBundleDataResources().updateBundleData(bundle, new BundleData(value)));
                    bundleWrites.put(bundle, write);
                    writes.add(write);
                }
            } else {
                String broker = brokerKeys.next();
                brokerKeys.remove();
                BrokerData value = data.getBrokerData().get(broker);
                if (value != null) {
                    CompletableFuture<Void> write = FutureUtil.supplySafely(() -> resources
                            .getBrokerTimeAverageDataResources().updateTimeAverageBrokerData(
                                    broker, value.getTimeAverageData()));
                    brokerWrites.put(broker, write);
                    writes.add(write);
                }
            }
        }
        return FutureUtil.waitForAll(writes);
    }

    /**
     * Stops further batches and releases the callers waiting for the current round. A batch that is already
     * being submitted finishes its submission.
     */
    void stop() {
        stopped = true;
        CompletableFuture<Void> round;
        synchronized (roundLock) {
            round = current;
        }
        round.complete(null);
    }

    CompletableFuture<Void> deleteBundle(String bundle) {
        synchronized (bundleDataLock) {
            bundles.remove(bundle);
            return deleteAfter(bundleWrites.get(bundle),
                    () -> resources.getBundleDataResources().deleteBundleData(bundle));
        }
    }

    CompletableFuture<Void> deleteBroker(String broker) {
        synchronized (bundleDataLock) {
            brokers.remove(broker);
            return deleteAfter(brokerWrites.get(broker),
                    () -> resources.getBrokerTimeAverageDataResources().deleteTimeAverageBrokerData(broker));
        }
    }

    // Deletes after the key's write in flight, even a failed one. A key without one is deleted right away.
    private static CompletableFuture<Void> deleteAfter(CompletableFuture<Void> write,
                                                       Supplier<CompletableFuture<Void>> delete) {
        if (write == null || write.isDone()) {
            return FutureUtil.supplySafely(delete);
        }
        return write.handle((ignored, error) -> null).thenCompose(ignored -> delete.get());
    }
}
