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
package org.apache.pulsar.broker.loadbalance;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.common.naming.ServiceUnitId;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;

/**
 * New proposal for a load manager interface which attempts to use more intuitive method names and provide a starting
 * place for new load manager proposals.
 */
public interface ModularLoadManager {

    /**
     * As any broker, disable the broker this manager is running on.
     *
     * @throws PulsarServerException
     *             If ZooKeeper failed to disable the broker.
     */
    void disableBroker() throws PulsarServerException;

    /**
     * As the leader broker, select bundles for the namespace service to unload so that they may be reassigned to new
     * brokers.
     */
    void doLoadShedding();

    /**
     * As the leader broker, attempt to automatically detect and split hot namespace bundles.
     */
    void checkNamespaceBundleSplit();

    /**
     * Initialize this load manager using the given pulsar service.
     */
    void initialize(PulsarService pulsar);

    /**
     * As the leader broker, find a suitable broker for the assignment of the given bundle.
     *
     * @param serviceUnit
     *            ServiceUnitId for the bundle.
     * @return The name of the selected broker, as it appears on ZooKeeper.
     */
    Optional<String> selectBrokerForAssignment(ServiceUnitId serviceUnit);

    /**
     * Asynchronous version of {@link #selectBrokerForAssignment(ServiceUnitId)}.
     * The default implementation calls the synchronous method on the caller's thread. Implementations should override
     * this method to avoid blocking the caller on metadata reads.
     */
    default CompletableFuture<Optional<String>> selectBrokerForAssignmentAsync(ServiceUnitId serviceUnit) {
        try {
            return CompletableFuture.completedFuture(selectBrokerForAssignment(serviceUnit));
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * As any broker, start the load manager.
     *
     * @throws PulsarServerException
     *             If an unexpected error prevented the load manager from being started.
     */
    void start() throws PulsarServerException;

    /**
     * As any broker, stop the load manager.
     *
     * @throws PulsarServerException
     *             If an unexpected error occurred when attempting to stop the load manager.
     */
    void stop() throws PulsarServerException;

    /**
     * As any broker, retrieve the namespace bundle stats and system resource usage to update data local to this broker.
     */
    LocalBrokerData updateLocalBrokerData();

    /**
     * As any broker, write the local broker data to ZooKeeper.
     */
    void writeBrokerDataOnZooKeeper();

    /**
     * As any broker, write the local broker data to ZooKeeper, forced or not.
     */
    default void writeBrokerDataOnZooKeeper(boolean force) {
        writeBrokerDataOnZooKeeper();
    }

    /**
     * As the leader broker, write bundle data aggregated from all brokers to ZooKeeper.
     * This can wait for an active round and all inter-batch delays. Use {@link #writeBundleDataOnZooKeeperAsync()}
     * from the load manager worker and do not block that worker waiting for the result.
     */
    void writeBundleDataOnZooKeeper();

    /**
     * Periodic version of {@link #writeBundleDataOnZooKeeper()}. The default preserves synchronous implementations.
     */
    default CompletableFuture<Void> writeBundleDataOnZooKeeperAsync() {
        try {
            writeBundleDataOnZooKeeper();
            return CompletableFuture.completedFuture(null);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Get available broker list in cluster.
     *
     * @return
     */
    Set<String> getAvailableBrokers();

    /**
     * Get available broker list in cluster by async invoke.
     */
    CompletableFuture<Set<String>> getAvailableBrokersAsync();

    /**
     * Fetch local-broker data from load-manager broker cache.
     *
     * @param broker load-balancer path
     * @return
     */
    LocalBrokerData getBrokerLocalData(String broker);

    /**
     * Fetch load balancing metrics.
     *
     * @return List of LoadBalancing Metrics
     */
    List<Metrics> getLoadBalancingMetrics();

    /**
     * Fetch bundle's load report data.
     *
     * @param bundle
     * @return bundle data
     * @deprecated use {@link #getBundleDataOrDefaultAsync(String)} instead; this method blocks on
     *     metadata-store reads and must not be called from async or event-loop threads.
     */
    @Deprecated
    BundleData getBundleDataOrDefault(String bundle);

    /**
     * Asynchronously fetch bundle's load report data.
     *
     * @param bundle
     * @return future of the bundle data
     */
    @SuppressWarnings("deprecation")
    default CompletableFuture<BundleData> getBundleDataOrDefaultAsync(String bundle) {
        return CompletableFuture.completedFuture(getBundleDataOrDefault(bundle));
    }

    String setNamespaceBundleAffinity(String bundle, String broker);
}
