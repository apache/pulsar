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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;

/**
 * Paces one round of leader load data writes. The manager uses this monitor for aggregation and removal
 * too, so a removal can either drop a queued key or order its deletion after an already submitted write.
 */
final class LoadDataWriter {
    private final LoadData data;
    private final LoadBalanceResources resources;
    private final ScheduledExecutorService scheduler;
    private final int batchSize;
    private final long delayMillis;
    private final LinkedHashSet<String> bundles = new LinkedHashSet<>();
    private final LinkedHashSet<String> brokers = new LinkedHashSet<>();
    private final Map<String, CompletableFuture<Void>> bundleWrites = new HashMap<>();
    private final Map<String, CompletableFuture<Void>> brokerWrites = new HashMap<>();
    private CompletableFuture<Void> current = CompletableFuture.completedFuture(null);
    private boolean stopped;

    LoadDataWriter(LoadData data, LoadBalanceResources resources, ScheduledExecutorService scheduler,
                   ServiceConfiguration conf) {
        this.data = data;
        this.resources = resources;
        this.scheduler = scheduler;
        int size = conf.getLoadBalancerLoadDataWriteBatchSize();
        batchSize = size > 0 ? size : Integer.MAX_VALUE;
        delayMillis = Math.max(0, conf.getLoadBalancerLoadDataWriteBatchDelayMillis());
    }

    synchronized CompletableFuture<Void> write(BooleanSupplier isLeader, Supplier<List<String>> selectBundles) {
        if (stopped || !current.isDone()) {
            return current.copy();
        }
        current = new CompletableFuture<>();
        try {
            if (!isLeader.getAsBoolean()) {
                current.complete(null);
            } else {
                bundles.clear();
                brokers.clear();
                List<String> selected = selectBundles.get();
                // Aggregation may have waited on the metadata store since the initial leader check.
                if (isLeader.getAsBoolean()) {
                    bundles.addAll(selected);
                    brokers.addAll(data.getBrokerData().keySet());
                }
                writeBatch(isLeader, null);
            }
        } catch (Throwable error) {
            current.completeExceptionally(error);
        }
        return current.copy();
    }

    private synchronized void writeBatch(BooleanSupplier isLeader, Throwable firstFailure) {
        if (stopped) {
            return;
        }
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

        boolean lastBatch = bundles.isEmpty() && brokers.isEmpty();
        CompletableFuture<Void> round = current;
        FutureUtil.waitForAll(writes).whenComplete((ignored, error) -> {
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
                scheduler.schedule(() -> {
                    try {
                        writeBatch(isLeader, failure);
                    } catch (Throwable t) {
                        round.completeExceptionally(t);
                    }
                }, delayMillis, TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                round.completeExceptionally(e);
            }
        });
    }

    void stop() {
        CompletableFuture<Void> round;
        synchronized (this) {
            stopped = true;
            round = current;
        }
        round.complete(null);
    }

    synchronized CompletableFuture<Void> deleteBundle(String bundle) {
        bundles.remove(bundle);
        return deleteAfter(bundleWrites.get(bundle), () -> resources.getBundleDataResources().deleteBundleData(bundle));
    }

    synchronized CompletableFuture<Void> deleteBroker(String broker) {
        brokers.remove(broker);
        return deleteAfter(brokerWrites.get(broker),
                () -> resources.getBrokerTimeAverageDataResources().deleteTimeAverageBrokerData(broker));
    }

    private static CompletableFuture<Void> deleteAfter(CompletableFuture<Void> write,
                                                       Supplier<CompletableFuture<Void>> delete) {
        if (write == null || write.isDone()) {
            return FutureUtil.supplySafely(delete);
        }
        return write.handle((ignored, error) -> null).thenCompose(ignored -> delete.get());
    }
}
