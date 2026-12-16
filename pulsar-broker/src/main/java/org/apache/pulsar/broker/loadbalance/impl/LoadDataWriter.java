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

import com.google.common.annotations.VisibleForTesting;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;

/**
 * Paces leader load data writes. The manager shares the bundle data lock so that removals can
 * drop queued keys or order deletion after the batch in flight.
 */
@CustomLog
final class LoadDataWriter {
    private final Object bundleDataLock;
    private final LoadData data;
    private final LoadBalanceResources resources;
    private final Executor worker;
    // Runs the next batch on the worker after the configured delay.
    private final Executor nextBatchExecutor;
    private final int batchSize;
    private final LinkedHashSet<String> bundles = new LinkedHashSet<>();
    private final LinkedHashSet<String> brokers = new LinkedHashSet<>();
    // The writes of the latest batch. A deletion waits for them, so a stale write cannot recreate the data.
    private CompletableFuture<Void> inFlight = CompletableFuture.completedFuture(null);
    // A periodic tick must never wait for aggregation holding bundleDataLock.
    private final Object roundLock = new Object();
    private CompletableFuture<Void> current = CompletableFuture.completedFuture(null);
    private volatile boolean stopped;

    LoadDataWriter(LoadData data, LoadBalanceResources resources, Executor worker, ServiceConfiguration conf,
                   Object bundleDataLock) {
        this(data, resources, worker, delayed(worker, conf.getLoadBalancerLoadDataWriteBatchDelayMillis()),
                conf.getLoadBalancerLoadDataWriteBatchSize(), bundleDataLock);
    }

    @VisibleForTesting
    LoadDataWriter(LoadData data, LoadBalanceResources resources, Executor worker, Executor nextBatchExecutor,
                   int batchSize, Object bundleDataLock) {
        this.bundleDataLock = bundleDataLock;
        this.data = data;
        this.resources = resources;
        this.worker = worker;
        this.nextBatchExecutor = nextBatchExecutor;
        this.batchSize = batchSize > 0 ? batchSize : Integer.MAX_VALUE;
    }

    private static Executor delayed(Executor worker, long delayMillis) {
        // The JDK waits on its shared timer thread, then hands the batch to the worker. The worker rejects tasks
        // only after stop(), which has already completed the round.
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
            worker.execute(batchTask(round, () -> {
                if (!isLeader.getAsBoolean()) {
                    round.complete(null);
                    return;
                }
                bundles.clear();
                brokers.clear();
                List<String> selected = selectBundles.get();
                // Aggregation may have waited on the metadata store since the initial leader check.
                if (isLeader.getAsBoolean()) {
                    bundles.addAll(selected);
                    brokers.addAll(data.getBrokerData().keySet());
                }
                writeBatch(round, isLeader, null);
            }));
        } catch (RuntimeException error) {
            round.completeExceptionally(error);
        }
        return round.copy();
    }

    private Runnable batchTask(CompletableFuture<Void> round, Runnable action) {
        return () -> {
            try {
                synchronized (bundleDataLock) {
                    if (!stopped) {
                        action.run();
                    }
                }
            } catch (Throwable error) {
                round.completeExceptionally(error);
            }
        };
    }

    // Called with bundleDataLock held for both the initial batch and each continuation.
    private void writeBatch(CompletableFuture<Void> round, BooleanSupplier isLeader, Throwable firstFailure) {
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
                    writes.add(FutureUtil.supplySafely(() ->
                            resources.getBundleDataResources().updateBundleData(bundle, new BundleData(value))));
                }
            } else {
                String broker = brokerKeys.next();
                brokerKeys.remove();
                BrokerData value = data.getBrokerData().get(broker);
                if (value != null) {
                    writes.add(FutureUtil.supplySafely(() -> resources.getBrokerTimeAverageDataResources()
                            .updateTimeAverageBrokerData(broker, value.getTimeAverageData())));
                }
            }
        }

        boolean lastBatch = bundles.isEmpty() && brokers.isEmpty();
        inFlight = FutureUtil.waitForAll(writes);
        inFlight.whenComplete((ignored, error) -> {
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
                nextBatchExecutor.execute(batchTask(round, () -> writeBatch(round, isLeader, failure)));
            } catch (RuntimeException e) {
                round.completeExceptionally(e);
            }
        });
    }

    void stop() {
        synchronized (bundleDataLock) {
            stopped = true;
        }
        CompletableFuture<Void> round;
        synchronized (roundLock) {
            round = current;
        }
        round.complete(null);
    }

    CompletableFuture<Void> deleteBundle(String bundle) {
        synchronized (bundleDataLock) {
            return delete(bundles.remove(bundle), () -> resources.getBundleDataResources().deleteBundleData(bundle));
        }
    }

    CompletableFuture<Void> deleteBroker(String broker) {
        synchronized (bundleDataLock) {
            return delete(brokers.remove(broker),
                    () -> resources.getBrokerTimeAverageDataResources().deleteTimeAverageBrokerData(broker));
        }
    }

    // A key still queued has no write in flight. Any other key may be in the batch in flight.
    private CompletableFuture<Void> delete(boolean wasQueued, Supplier<CompletableFuture<Void>> delete) {
        if (wasQueued || inFlight.isDone()) {
            return FutureUtil.supplySafely(delete);
        }
        return inFlight.handle((ignored, error) -> null).thenCompose(ignored -> delete.get());
    }
}
