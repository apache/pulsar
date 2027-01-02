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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Assigning;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Deleted;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Free;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Init;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Owned;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Releasing;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Splitting;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.isActiveState;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.isInFlightState;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Closed;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Constructed;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Disabled;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.LeaderElectionServiceStarted;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.ChannelState.Started;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Assign;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Split;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.EventType.Unload;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Jittery;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Stable;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateChannelImpl.MetadataState.Unstable;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateData.state;
import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import static org.apache.pulsar.metadata.api.extended.SessionEvent.SessionLost;
import static org.apache.pulsar.metadata.api.extended.SessionEvent.SessionReestablished;
import com.google.common.annotations.VisibleForTesting;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import lombok.AllArgsConstructor;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.PulsarClusterMetadataSetup;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LeaderBroker;
import org.apache.pulsar.broker.loadbalance.LeaderElectionService;
import org.apache.pulsar.broker.loadbalance.extensions.BrokerRegistry;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerWrapper;
import org.apache.pulsar.broker.loadbalance.extensions.LoadManagerContext;
import org.apache.pulsar.broker.loadbalance.extensions.manager.StateChangeListener;
import org.apache.pulsar.broker.loadbalance.extensions.models.Split;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.loadbalance.impl.LoadManagerShared;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

@CustomLog
public class ServiceUnitStateChannelImpl implements ServiceUnitStateChannel {

    private static final int OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS = 5000;
    private static final int OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS = 100;
    public static final long VERSION_ID_INIT = 1; // initial versionId
    public static final long MAX_CLEAN_UP_DELAY_TIME_IN_SECS = 3 * 60; // 3 mins
    private static final long MIN_CLEAN_UP_DELAY_TIME_IN_SECS = 0; // 0 secs to clean immediately
    private static final long MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS = 10;
    private static final long MAX_OWNED_BUNDLE_COUNT_DELAY_TIME_IN_MILLIS = 10 * 60 * 1000;
    private static final long MAX_BROKER_HEALTH_CHECK_RETRY = 3;
    private static final long MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS = 1000;

    private final PulsarService pulsar;
    private final PulsarClient client;
    private final ServiceConfiguration config;
    private final Schema<ServiceUnitStateData> schema;
    private final Map<String, CompletableFuture<String>> getOwnerRequests;
    private final String brokerId;
    private final Map<String, CompletableFuture<Void>> cleanupJobs;
    private final StateChangeListeners stateChangeListeners;

    private volatile BrokerRegistry brokerRegistry;
    private volatile LeaderElectionService leaderElectionService;

    private volatile ServiceUnitStateTableView tableview;
    private ScheduledFuture<?> monitorTask;
    private volatile SessionEvent lastMetadataSessionEvent = SessionReestablished;
    private volatile long lastMetadataSessionEventTimestamp = 0;
    private long inFlightStateWaitingTimeInMillis;

    private long ownershipMonitorDelayTimeInSecs;
    private long stateTombstoneDelayTimeInMillis;
    private long maxCleanupDelayTimeInSecs;
    private long minCleanupDelayTimeInSecs;
    // cleanup metrics
    private long totalInactiveBrokerCleanupCnt = 0;
    private long totalServiceUnitTombstoneCleanupCnt = 0;

    private long totalOrphanServiceUnitCleanupCnt = 0;
    private AtomicLong totalCleanupErrorCnt = new AtomicLong();
    private long totalInactiveBrokerCleanupScheduledCnt = 0;
    private long totalInactiveBrokerCleanupIgnoredCnt = 0;
    private long totalInactiveBrokerCleanupCancelledCnt = 0;
    private volatile ChannelState channelState;
    private final Set<CompletableFuture<Void>> pendingAssignPublishes = new HashSet<>();
    private volatile long lastOwnEventHandledAt = 0;
    private long lastOwnedServiceUnitCountAt = 0;
    private int totalOwnedServiceUnitCnt = 0;
    // Guarded by this
    private Runnable cancelSessionListener;

    public enum EventType {
        Assign,
        Split,
        Unload,
        Override
    }

    @Getter
    @AllArgsConstructor
    public static class Counters {
        private final AtomicLong total;
        private final AtomicLong failure;

        public Counters() {
            total = new AtomicLong();
            failure = new AtomicLong();
        }
    }

    // operation metrics
    final Map<ServiceUnitState, Counters> ownerLookUpCounters;
    final Map<EventType, Counters> eventCounters;
    final Map<ServiceUnitState, Counters> handlerCounters;

    enum ChannelState {
        Closed(0),
        Constructed(1),
        LeaderElectionServiceStarted(2),
        Started(3),
        Disabled(4);

        ChannelState(int id) {
            this.id = id;
        }

        int id;
    }

    enum MetadataState {
        Stable,
        Jittery,
        Unstable
    }

    @VisibleForTesting
    public ServiceUnitStateChannelImpl(PulsarService pulsar) {
        this(pulsar, null);
    }

    public ServiceUnitStateChannelImpl(PulsarService pulsar, PulsarClient client) {
        this.pulsar = pulsar;
        this.client = client;
        this.config = pulsar.getConfig();
        this.brokerId = pulsar.getBrokerId();
        this.schema = Schema.JSON(ServiceUnitStateData.class);
        this.getOwnerRequests = new ConcurrentHashMap<>();
        this.cleanupJobs = new ConcurrentHashMap<>();
        this.stateChangeListeners = new StateChangeListeners();
        this.stateTombstoneDelayTimeInMillis = config.getLoadBalancerServiceUnitStateTombstoneDelayTimeInSeconds()
                * 1000;
        this.inFlightStateWaitingTimeInMillis = config.getLoadBalancerInFlightServiceUnitStateWaitingTimeInMillis();
        this.ownershipMonitorDelayTimeInSecs = config.getLoadBalancerServiceUnitStateMonitorIntervalInSeconds();
        if (stateTombstoneDelayTimeInMillis < inFlightStateWaitingTimeInMillis) {
            throw new IllegalArgumentException(
                    "Invalid Config: loadBalancerServiceUnitStateTombstoneDelayTimeInSeconds"
                            + stateTombstoneDelayTimeInMillis / 1000 + " secs"
                            + "< loadBalancerInFlightServiceUnitStateWaitingTimeInMillis"
                            + inFlightStateWaitingTimeInMillis + " millis");
        }
        this.maxCleanupDelayTimeInSecs = MAX_CLEAN_UP_DELAY_TIME_IN_SECS;
        this.minCleanupDelayTimeInSecs = MIN_CLEAN_UP_DELAY_TIME_IN_SECS;

        Map<ServiceUnitState, Counters> tmpOwnerLookUpCounters = new HashMap<>();
        Map<ServiceUnitState, Counters> tmpHandlerCounters = new HashMap<>();
        Map<EventType, Counters> tmpEventCounters = new HashMap<>();
        for (var state : ServiceUnitState.values()) {
            tmpOwnerLookUpCounters.put(state, new Counters());
            tmpHandlerCounters.put(state, new Counters());
        }
        for (var event : EventType.values()) {
            tmpEventCounters.put(event, new Counters());
        }
        ownerLookUpCounters = Map.copyOf(tmpOwnerLookUpCounters);
        handlerCounters = Map.copyOf(tmpHandlerCounters);
        eventCounters = Map.copyOf(tmpEventCounters);
        this.channelState = Constructed;
    }

    @VisibleForTesting
    Map<String, CompletableFuture<String>> getOwnerRequests() {
        return getOwnerRequests;
    }

    @VisibleForTesting
    Map<String, CompletableFuture<Void>> getCleanupJobs() {
        return cleanupJobs;
    }

    @VisibleForTesting
    ServiceUnitStateTableView getTableView() {
        return tableview;
    }

    @VisibleForTesting
    void setTableView(ServiceUnitStateTableView tableview) {
        this.tableview = tableview;
    }

    @Override
    public void scheduleOwnershipMonitor() {
        if (monitorTask == null) {
            this.monitorTask = this.pulsar.getLoadManagerExecutor()
                    .scheduleWithFixedDelay(() -> {
                                try {
                                    monitorOwnerships(brokerRegistry.getAvailableBrokersAsync()
                                            .get(inFlightStateWaitingTimeInMillis, MILLISECONDS));
                                } catch (Exception e) {
                                    log.info().exception(e).log("Failed to monitor the ownerships. will retry");
                                }
                            },
                            0, ownershipMonitorDelayTimeInSecs, SECONDS);
            log.info().attr("broker", brokerId).log("This leader broker: started the ownership monitor");
        }
    }

    @Override
    public void cancelOwnershipMonitor() {
        if (monitorTask != null) {
            monitorTask.cancel(false);
            monitorTask = null;
            log.info().attr("broker", brokerId).log("This previous leader broker: stopped the ownership monitor");
        }
    }

    @Override
    public void cleanOwnerships() {
        disable();
        List<CompletableFuture<Void>> pending;
        synchronized (pendingAssignPublishes) {
            pending = List.copyOf(pendingAssignPublishes);
        }
        try {
            // A lookup may have selected a broker before disable(). Finish accepted assignment writes
            // before scanning ownership, while rejecting any new assignments after disable().
            FutureUtil.waitForAll(pending).get(config.getMetadataStoreOperationTimeoutSeconds(), SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn().exception(e).log("Interrupted while waiting for in-flight assignment writes");
        } catch (ExecutionException | TimeoutException e) {
            log.warn().exception(e).log("Failed to finish in-flight assignment writes before ownership cleanup");
        }
        doCleanup(brokerId, true);
    }

    @Override
    public synchronized boolean started() {
        return validateChannelState(Started, true);
    }

    @VisibleForTesting
    ServiceUnitStateTableView createServiceUnitStateTableView() {
        ServiceConfiguration conf = pulsar.getConfiguration();
        try {
            ServiceUnitStateTableView tableview =
                    Reflections.createInstance(conf.getLoadManagerServiceUnitStateTableViewClassName(),
                            ServiceUnitStateTableView.class, Thread.currentThread().getContextClassLoader());
            log.info().attr("tableView", tableview.getClass().getCanonicalName())
                    .log("Created service unit state tableview");
            return tableview;
        } catch (Throwable e) {
            log.error().attr("tableView", conf.getLoadManagerServiceUnitStateTableViewClassName())
                    .exception(e)
                    .log("Error when trying to create service unit state tableview");
            throw e;
        }
    }

    @Override
    public synchronized void start() throws PulsarServerException {
        if (!validateChannelState(LeaderElectionServiceStarted, false)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }

        boolean debug = debug();
        try {
            this.brokerRegistry = getBrokerRegistry();
            this.brokerRegistry.addListener(this::handleBrokerRegistrationEvent);
            this.leaderElectionService = getLeaderElectionService();
            var leader = leaderElectionService.readCurrentLeader().get(
                    MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS, TimeUnit.SECONDS);
            if (leader.isPresent()) {
                log.info().attr("leader", leader.get()).log("Successfully found the channel leader");
            } else {
                log.warn("Failed to find the channel leader.");
            }
            this.channelState = LeaderElectionServiceStarted;

            PulsarClusterMetadataSetup.createTenantIfAbsent
                    (pulsar.getPulsarResources(), SYSTEM_NAMESPACE.getTenant(),
                            pulsar.getConfiguration().getClusterName());

            PulsarClusterMetadataSetup.createNamespaceIfAbsent
                    (pulsar.getPulsarResources(), SYSTEM_NAMESPACE, pulsar.getConfiguration().getClusterName(),
                            pulsar.getConfiguration().getDefaultNumberOfSystemNamespaceBundles());

            tableview = createServiceUnitStateTableView();
            tableview.start(pulsar, client, this::handleEvent, this::handleExisting, this::handleInvalidate);

            if (debug) {
                log.info("Successfully started the channel tableview.");
            }
            unregisterSessionListener();
            cancelSessionListener =
                    pulsar.getLocalMetadataStore().registerCancellableSessionListener(this::handleMetadataSessionEvent);
            if (debug) {
                log.info("Successfully registered the handleMetadataSessionEvent");
            }

            channelState = Started;
            log.info("Successfully started the channel.");
        } catch (Exception e) {
            String msg = "Failed to start the channel.";
            log.error().exception(e).log(msg);
            throw new PulsarServerException(msg, e);
        }
    }

    @VisibleForTesting
    protected BrokerRegistry getBrokerRegistry() {
        return ((ExtensibleLoadManagerWrapper) pulsar.getLoadManager().get())
                .get().getBrokerRegistry();
    }

    @VisibleForTesting
    protected LoadManagerContext getContext() {
        return ((ExtensibleLoadManagerWrapper) pulsar.getLoadManager().get())
                .get().getContext();
    }

    @VisibleForTesting
    protected ExtensibleLoadManagerImpl getLoadManager() {
        return ExtensibleLoadManagerImpl.get(pulsar.getLoadManager().get());
    }

    @VisibleForTesting
    protected LeaderElectionService getLeaderElectionService() {
        return ((ExtensibleLoadManagerWrapper) pulsar.getLoadManager().get())
                .get().getLeaderElectionService();
    }

    @VisibleForTesting
    protected PulsarAdmin getPulsarAdmin() throws PulsarServerException {
        return pulsar.getAdminClient();
    }

    private void unregisterSessionListener() {
        if (cancelSessionListener != null) {
            cancelSessionListener.run();
            cancelSessionListener = null;
        }
    }

    @Override
    public synchronized void close() throws PulsarServerException {
        channelState = Closed;
        try {
            leaderElectionService = null;
            unregisterSessionListener();

            var view = this.tableview;
            if (view != null) {
                view.close();
                this.tableview = null;
            }

            if (brokerRegistry != null) {
                brokerRegistry = null;
            }

            if (monitorTask != null) {
                monitorTask.cancel(true);
                monitorTask = null;
                log.info("Successfully cancelled the cleanup tasks");
            }

            if (stateChangeListeners != null) {
                stateChangeListeners.close();
            }

            log.info("Successfully closed the channel.");

        } catch (Exception e) {
            String msg = "Failed to close the channel.";
            log.error().exception(e).log(msg);
            throw new PulsarServerException(msg, e);
        }
    }

    private boolean validateChannelState(ChannelState targetState, boolean checkLowerIds) {
        int order = checkLowerIds ? -1 : 1;
        if (Integer.compare(channelState.id, targetState.id) * order > 0) {
            return false;
        }
        return true;
    }

    private boolean debug() {
        return ExtensibleLoadManagerImpl.debug(config, log);
    }

    private ServiceUnitStateTableView requireTableView() {
        var view = this.tableview;
        if (view == null) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        return view;
    }

    private BrokerRegistry requireBrokerRegistry() {
        var registry = this.brokerRegistry;
        if (registry == null) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        return registry;
    }

    @Override
    public CompletableFuture<Optional<String>> getChannelOwnerAsync() {
        if (!validateChannelState(LeaderElectionServiceStarted, true)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        var leaderElection = this.leaderElectionService;
        if (leaderElection == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }

        return leaderElection.readCurrentLeader()
                .thenApply(leader -> leader.map(LeaderBroker::getBrokerId));
    }

    @Override
    public CompletableFuture<Boolean> isChannelOwnerAsync() {
        return getChannelOwnerAsync().thenApply(owner -> {
            if (owner.isPresent()) {
                return isTargetBroker(owner.get());
            } else {
                throw new IllegalStateException("There is no channel owner now.");
            }
        });
    }
    @Override
    public boolean isChannelOwner() throws ExecutionException, InterruptedException, TimeoutException {
        return isChannelOwnerAsync().get(
                MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS, TimeUnit.SECONDS);
    }

    @Override
    public boolean isOwner(String serviceUnit, String targetBrokerId) {
        if (!validateChannelState(Started, true)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        var ownerFuture = getOwnerAsync(serviceUnit);
        if (!ownerFuture.isDone() || ownerFuture.isCompletedExceptionally() || ownerFuture.isCancelled()) {
            return false;
        }
        var owner = ownerFuture.join();
        if (owner.isPresent() && Objects.equals(targetBrokerId, owner.get())) {
            return true;
        }
        return false;
    }

    @Override
    public boolean isOwner(String serviceUnit) {
        return isOwner(serviceUnit, brokerId);
    }

    @Override
    public boolean isOwnedInLocalView(String serviceUnit) {
        // The state is volatile, and start() sets it to Started only after the view and the registry are set
        if (channelState != Started) {
            return false;
        }
        var view = this.tableview;
        var registry = this.brokerRegistry;
        if (view == null || registry == null || !registry.isRegistered()) {
            return false;
        }
        try {
            return isOwnedByThisBroker(view.get(serviceUnit));
        } catch (RuntimeException e) {
            if (channelState != Started) {
                // close() changes the state before it closes the view, and a view can fail while it is being closed
                return false;
            }
            throw e;
        }
    }

    private boolean isOwnedByThisBroker(ServiceUnitStateData data) {
        return state(data) == Owned && isTargetBroker(data.dstBroker());
    }

    @Override
    public CompletableFuture<Boolean> isOwnedInLatestStateAsync(String serviceUnit) {
        return FutureUtil.supplySafely(() -> {
            if (!isOwnedInLocalView(serviceUnit)) {
                return CompletableFuture.completedFuture(false);
            }
            var view = this.tableview;
            if (view == null) {
                return CompletableFuture.failedFuture(new IllegalStateException("The channel is closed"));
            }
            // Half of the read timeout of the broker's own admin client.
            var timeout = Duration.ofSeconds(pulsar.getConfiguration().getMetadataStoreOperationTimeoutSeconds())
                    .dividedBy(2);
            // The view can complete it on the thread that receives the channel's events, which must not wait for the
            // rest. The local view is checked again for the channel's state and the registration, which can change
            // meanwhile.
            return view.getLatestAsync(serviceUnit, timeout)
                    .thenApplyAsync(data -> isOwnedByThisBroker(data) && isOwnedInLocalView(serviceUnit),
                            pulsar.getExecutor())
                    // Also bounds the wait for the executor.
                    .orTimeout(timeout.toMillis(), MILLISECONDS);
        }).exceptionally(e -> {
            throw new CompletionException(new BrokerServiceException.ServiceUnitNotReadyException(
                    "Could not confirm that this broker owns " + serviceUnit, e));
        });
    }

    private CompletableFuture<Optional<String>> getActiveOwnerAsync(
            String serviceUnit,
            ServiceUnitState state,
            Optional<String> owner) {
        // When the channel is disabled/closed, do not perform liveness verification, return according to the status:
        if (channelState == Disabled || channelState == Closed) {
            switch (state) {
                // Owned/Splitting: Directly return owner (for isOwner judgment as true)
                case Owned:
                case Splitting:
                    return CompletableFuture.completedFuture(owner);
                case Assigning:
                case Releasing:
                    if (owner.isPresent()) {
                        if (isTargetBroker(owner.get())) {
                            // This machine is the target taker,
                            // return an unfinished future with "waiting for ownership"
                            try {
                                return dedupeGetOwnerRequest(serviceUnit).thenApply(Optional::ofNullable);
                            } catch (IllegalStateException e) {
                                ownerLookUpCounters.get(state).getFailure().incrementAndGet();
                                return CompletableFuture.failedFuture(e);
                            }
                        } else {
                            // The target is another broker, return directly so that the upper layer can redirect
                            return CompletableFuture.completedFuture(owner);
                        }
                    } else {
                        return CompletableFuture.completedFuture(Optional.empty());
                    }
                // Other status: return empty
                default:
                    return CompletableFuture.completedFuture(Optional.empty());
            }
        }
        var registry = this.brokerRegistry;
        var view = this.tableview;
        if (registry == null || view == null) {
            ownerLookUpCounters.get(state).getFailure().incrementAndGet();
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        // If this broker's registry does not exist(possibly suffering from connecting to the metadata store),
        // we return the owner without its activeness check.
        // This broker tries to serve lookups on a best efforts basis when metadata store connection is unstable.
        if (!registry.isRegistered()) {
            if (view.isMetadataStoreBased()) {
                return FutureUtil.failedFuture(new MetadataStoreException("broker is unavailable so far because it is"
                    + " in the state that tries to reconnect to the metadata store."));
            } else {
                return CompletableFuture.completedFuture(owner);
            }
        }

        CompletableFuture<String> ownerFuture;
        try {
            ownerFuture = dedupeGetOwnerRequest(serviceUnit);
        } catch (IllegalStateException e) {
            ownerLookUpCounters.get(state).getFailure().incrementAndGet();
            return CompletableFuture.failedFuture(e);
        }

        return ownerFuture
                .thenCompose(newOwner -> {
                    if (newOwner == null) {
                        return CompletableFuture.completedFuture(null);
                    }

                    var currentRegistry = this.brokerRegistry;
                    if (currentRegistry == null) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("Invalid channel state:" + channelState.name()));
                    }
                    return currentRegistry.lookupAsync(newOwner)
                            .thenApply(lookupData -> {
                                if (lookupData.isPresent()) {
                                    return newOwner;
                                } else {
                                    throw new IllegalStateException(
                                            "The new owner " + newOwner + " is inactive.");
                                }
                            });
                }).whenComplete((__, e) -> {
                    if (e != null) {
                        log.error().attr("broker", brokerId).attr("serviceUnit", serviceUnit)
                                .attr("state", state).attr("owner", owner).exception(e)
                                .log("failed to get active owner broker");
                        ownerLookUpCounters.get(state).getFailure().incrementAndGet();
                    }
                }).thenApply(Optional::ofNullable);
    }

    /**
     * Case 1: If the service unit is owned, it returns the completed future object with the current owner.
     * Case 2: If the service unit's assignment is ongoing, it returns the non-completed future object.
     *      Sub-case1: If the assigned broker is available and finally takes the ownership,
     *                 the future object will complete and return the owner broker.
     *      Sub-case2: If the assigned broker does not take the ownership in time,
     *                 the future object will time out.
     * Case 3: If none of them, it returns Optional.empty().
     */
    @Override
    public CompletableFuture<Optional<String>> getOwnerAsync(String serviceUnit) {
        if (!validateChannelState(Started, true)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        ServiceUnitStateData data;
        try {
            data = requireTableView().get(serviceUnit);
        } catch (IllegalStateException e) {
            return CompletableFuture.failedFuture(e);
        }
        ServiceUnitState state = state(data);
        ownerLookUpCounters.get(state).getTotal().incrementAndGet();
        switch (state) {
            case Owned -> {
                return getActiveOwnerAsync(serviceUnit, state, Optional.of(data.dstBroker()));
            }
            case Splitting -> {
                return getActiveOwnerAsync(serviceUnit, state, Optional.of(data.sourceBroker()));
            }
            case Assigning, Releasing -> {
                if (isTargetBroker(data.dstBroker())) {
                    return getActiveOwnerAsync(serviceUnit, state, Optional.of(data.dstBroker()));
                }
                // If this broker is not the dst broker, return the dst broker as the owner(or empty).
                // Clients need to connect(redirect) to the dst broker anyway
                // and wait for the dst broker to receive `Owned`.
                // This is also required to return getOwnerAsync on the src broker immediately during unloading.
                // Otherwise, topic creation(getOwnerAsync) could block unloading bundles,
                // if the topic creation(getOwnerAsync) happens during unloading on the src broker.
                return CompletableFuture.completedFuture(Optional.ofNullable(data.dstBroker()));
            }
            case Init, Free -> {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            case Deleted -> {
                ownerLookUpCounters.get(state).getFailure().incrementAndGet();
                return CompletableFuture.failedFuture(new IllegalArgumentException(serviceUnit + " is deleted."));
            }
            default -> {
                ownerLookUpCounters.get(state).getFailure().incrementAndGet();
                String errorMsg =
                        String.format("Failed to process service unit state data: %s when get owner.", data);
                log.error(errorMsg);
                return CompletableFuture.failedFuture(new IllegalStateException(errorMsg));
            }
        }
    }

    private Optional<String> getOwnerNow(String serviceUnit) {
        if (!validateChannelState(Started, true)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        var data = requireTableView().get(serviceUnit);
        ServiceUnitState state = state(data);
        switch (state) {
            case Owned -> {
                return Optional.of(data.dstBroker());
            }
            case Splitting -> {
                return Optional.of(data.sourceBroker());
            }
            case Init, Free -> {
                return Optional.empty();
            }
            default -> {
                return null;
            }
        }
    }


    @Override
    public Optional<String> getAssigned(String serviceUnit) {
        if (!validateChannelState(Started, true)) {
            return Optional.empty();
        }

        var view = this.tableview;
        if (view == null) {
            return Optional.empty();
        }
        ServiceUnitStateData data;
        try {
            data = view.get(serviceUnit);
        } catch (IllegalStateException e) {
            if (!validateChannelState(Started, true) || this.tableview != view) {
                return Optional.empty();
            }
            throw e;
        }
        if (data == null) {
            return Optional.empty();
        }
        ServiceUnitState state = state(data);
        switch (state) {
            case Owned, Assigning -> {
                return Optional.of(data.dstBroker());
            }
            case Releasing -> {
                return Optional.ofNullable(data.dstBroker());
            }
            case Splitting -> {
                return Optional.of(data.sourceBroker());
            }
            case Init, Free -> {
                return Optional.empty();
            }
            case Deleted -> {
                log.warn().attr("serviceUnit", serviceUnit)
                        .log("Trying to get the assigned broker from the deleted serviceUnit");
                return Optional.empty();
            }
            default -> {
                log.warn().attr("state", state).attr("serviceUnit", serviceUnit)
                        .log("Trying to get the assigned broker from unknown state: serviceUnit");
                return Optional.empty();
            }
        }
    }

    private Long getNextVersionId(String serviceUnit) {
        return getNextVersionId(requireTableView().get(serviceUnit));
    }

    private long getNextVersionId(ServiceUnitStateData data) {
        return data == null ? VERSION_ID_INIT : data.versionId() + 1;
    }

    @Override
    public CompletableFuture<String> publishAssignEventAsync(String serviceUnit, String brokerId) {
        CompletableFuture<Void> published = new CompletableFuture<>();
        synchronized (pendingAssignPublishes) {
            if (channelState != Started) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Invalid channel state:" + channelState.name()));
            }
            pendingAssignPublishes.add(published);
        }
        published.whenComplete((__, ex) -> {
            synchronized (pendingAssignPublishes) {
                pendingAssignPublishes.remove(published);
            }
        });
        EventType eventType = Assign;
        eventCounters.get(eventType).getTotal().incrementAndGet();
        CompletableFuture<String> getOwnerRequest;
        try {
            getOwnerRequest = dedupeGetOwnerRequest(serviceUnit);
        } catch (Throwable e) {
            published.complete(null);
            eventCounters.get(eventType).getFailure().incrementAndGet();
            return CompletableFuture.failedFuture(e);
        }

        CompletableFuture<Void> publishFuture;
        try {
            publishFuture = pubAsync(serviceUnit,
                    new ServiceUnitStateData(Assigning, brokerId, getNextVersionId(serviceUnit)));
        } catch (Throwable e) {
            publishFuture = CompletableFuture.failedFuture(e);
        }
        publishFuture.whenComplete((__, ex) -> {
            // Complete outside the lock: completion may run the waiting cleanup's callbacks.
            published.complete(null);
            if (ex != null) {
                getOwnerRequests.remove(serviceUnit, getOwnerRequest);
                if (!getOwnerRequest.isCompletedExceptionally()) {
                    getOwnerRequest.completeExceptionally(ex);
                }
                eventCounters.get(eventType).getFailure().incrementAndGet();
            }
        });

        return getOwnerRequest;
    }

    private CompletableFuture<Void> publishOverrideEventAsync(String serviceUnit,
                                                              ServiceUnitStateData override) {
        if (!validateChannelState(Started, true)) {
            return FutureUtil.failedFuture(new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        EventType eventType = EventType.Override;
        eventCounters.get(eventType).getTotal().incrementAndGet();
        return pubAsync(serviceUnit, override).thenApply(__ -> null);
    }

    public CompletableFuture<Void> publishUnloadEventAsync(Unload unload) {
        if (!validateChannelState(Started, true)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        EventType eventType = Unload;
        eventCounters.get(eventType).getTotal().incrementAndGet();
        String serviceUnit = unload.serviceUnit();
        long nextVersionId;
        try {
            nextVersionId = getNextVersionId(serviceUnit);
        } catch (IllegalStateException e) {
            eventCounters.get(eventType).getFailure().incrementAndGet();
            return CompletableFuture.failedFuture(e);
        }
        ServiceUnitStateData next;
        if (isTransferCommand(unload)) {
            next = new ServiceUnitStateData(
                    Releasing, unload.destBroker().get(), unload.sourceBroker(),
                    unload.force(), nextVersionId);
        } else {
            next = new ServiceUnitStateData(
                    Releasing, null, unload.sourceBroker(), unload.force(), nextVersionId);
        }
        return pubAsync(serviceUnit, next).whenComplete((__, ex) -> {
            if (ex != null) {
                eventCounters.get(eventType).getFailure().incrementAndGet();
            }
        }).thenApply(__ -> null);
    }

    public CompletableFuture<Void> publishSplitEventAsync(Split split) {
        if (!validateChannelState(Started, true)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        EventType eventType = Split;
        eventCounters.get(eventType).getTotal().incrementAndGet();
        String serviceUnit = split.serviceUnit();
        long nextVersionId;
        try {
            nextVersionId = getNextVersionId(serviceUnit);
        } catch (IllegalStateException e) {
            eventCounters.get(eventType).getFailure().incrementAndGet();
            return CompletableFuture.failedFuture(e);
        }
        ServiceUnitStateData next =
                new ServiceUnitStateData(Splitting, null, split.sourceBroker(),
                        split.splitServiceUnitToDestBroker(), nextVersionId);
        return pubAsync(serviceUnit, next).whenComplete((__, ex) -> {
            if (ex != null) {
                eventCounters.get(eventType).getFailure().incrementAndGet();
            }
        }).thenApply(__ -> null);
    }

    private void handleEvent(String serviceUnit, ServiceUnitStateData data) {

        long totalHandledRequests = getHandlerTotalCounter(data).incrementAndGet();
        if (debug()) {
            log.info().attr("broker", brokerId).attr("serviceUnit", serviceUnit).attr("data", data)
                    .attr("totalHandledRequests", totalHandledRequests)
                    .log("received a handle request");
        }

        ServiceUnitState state = state(data);
        if (channelState == Disabled && (data == null || !data.force())) {
            final var request = getOwnerRequests.remove(serviceUnit);
            if (request != null) {
                request.completeExceptionally(new BrokerServiceException.ServiceUnitNotReadyException(
                        "cancel the lookup request for " + serviceUnit + " when receiving " + state));
            }
            return;
        }
        try {
            switch (state) {
                case Owned -> handleOwnEvent(serviceUnit, data);
                case Assigning -> handleAssignEvent(serviceUnit, data);
                case Releasing -> handleReleaseEvent(serviceUnit, data);
                case Splitting -> handleSplitEvent(serviceUnit, data);
                case Deleted -> handleDeleteEvent(serviceUnit, data);
                case Free -> handleFreeEvent(serviceUnit, data);
                case Init -> handleInitEvent(serviceUnit);
                default -> throw new IllegalStateException("Failed to handle channel data:" + data);
            }
        } catch (Throwable e) {
            log.error().attr("serviceUnit", serviceUnit).attr("data", data)
                    .attr("handlerFailureCount", getHandlerFailureCounter(data).incrementAndGet())
                    .exception(e)
                    .log("Failed to handle the event");
            throw e;
        }
    }

    private void handleExisting(String serviceUnit, ServiceUnitStateData data) {
        if (debug()) {
            log.info().attr("serviceUnit", serviceUnit).attr("data", data)
                    .log("Loaded the service unit state data");
        }
        ServiceUnitState state = state(data);
        if (state.equals(Owned)) {
            // The table view is refilled with the existing items after the metadata store session is reestablished.
            // A lookup waiting for an owner misses the event that set it if it came while the session was lost:
            // answer the lookup now, instead of when it times out.
            var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
            if (getOwnerRequest != null) {
                getOwnerRequest.complete(data.dstBroker());
            }
        }
        if (state.equals(Owned) && isTargetBroker(data.dstBroker())) {
            pulsar.getNamespaceService()
                    .onNamespaceBundleOwned(LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit));
        } else if (state.equals(Assigning) && isTargetBroker(data.dstBroker())) {
            // If this broker is the assignment target and the Assigning event was published before this
            // broker's channel finished starting (e.g., after a restart), handle it now so ownership
            // is resolved immediately rather than waiting for the ownership monitor (up to 60s).
            handleAssignEvent(serviceUnit, data);
        }
    }

    /***
     * When the {@link #tableview} can not determine the ownership of the service-unit, this method will be called.
     * Often happens when the current broker can not connect to others.
     */
    private void handleInvalidate(String serviceUnit, ServiceUnitStateData data) {
        closeServiceUnit(serviceUnit, true).whenComplete((__, ex) -> {
            if (ex == null) {
                log.info().attr("serviceUnit", serviceUnit)
                        .log("Unloaded serviceUnit: because the ownership is invalidate");
                return;
            }
            log.error().attr("serviceUnit", serviceUnit).exception(ex)
                    .log("Failed to unload serviceUnit: after the ownership is invalidate");
        });
    }

    private static boolean isTransferCommand(ServiceUnitStateData data) {
        if (data == null) {
            return false;
        }
        return StringUtils.isNotEmpty(data.dstBroker())
                && StringUtils.isNotEmpty(data.sourceBroker());
    }

    private static boolean isTransferCommand(Unload data) {
        return data.destBroker().isPresent();
    }

    private static String getLogEventTag(ServiceUnitStateData data) {
        return data == null ? Init.toString() :
                isTransferCommand(data) ? "Transfer:" + data.state() : data.state().toString();
    }

    private AtomicLong getHandlerTotalCounter(ServiceUnitStateData data) {
        return getHandlerCounter(data, true);
    }

    private AtomicLong getHandlerFailureCounter(ServiceUnitStateData data) {
        return getHandlerCounter(data, false);
    }

    private AtomicLong getHandlerCounter(ServiceUnitStateData data, boolean total) {
        var state = state(data);
        var counter = total
                ? handlerCounters.get(state).getTotal() : handlerCounters.get(state).getFailure();
        if (counter == null) {
            throw new IllegalStateException("Unknown state:" + state);
        }
        return counter;
    }

    private void log(Throwable e, String serviceUnit, ServiceUnitStateData data, ServiceUnitStateData next) {
        if (e == null) {
            if (debug() || isTransferCommand(data)) {
                long handlerTotalCount = getHandlerTotalCounter(data).get();
                long handlerFailureCount = getHandlerFailureCounter(data).get();
                log.info()
                        .attr("broker", brokerId)
                        .attr("event", getLogEventTag(data))
                        .attr("serviceUnit", serviceUnit)
                        .attr("cur", data == null ? "" : data)
                        .attr("next", next == null ? "" : next)
                        .attr("handlerTotalCount", handlerTotalCount)
                        .attr("totalFailedRequests", handlerFailureCount)
                        .log("Handled event for serviceUnit");
            }
        } else {
            long handlerTotalCount = getHandlerTotalCounter(data).get();
            long handlerFailureCount = getHandlerFailureCounter(data).incrementAndGet();
            log.error().attr("broker", brokerId).attr("event", getLogEventTag(data))
                    .attr("serviceUnit", serviceUnit).attr("cur", data == null ? "" : data)
                    .attr("next", next == null ? "" : next).attr("handlerTotalCount", handlerTotalCount)
                    .attr("totalFailedRequests", handlerFailureCount).exception(e)
                    .log("Failed to handle event for serviceUnit");
        }
    }

    @VisibleForTesting
    void handleSkippedEvent(String serviceUnit) {
        var getOwnerRequest = getOwnerRequests.get(serviceUnit);
        if (getOwnerRequest != null) {
            var view = this.tableview;
            if (view == null) {
                return;
            }
            ServiceUnitStateData data;
            try {
                data = view.get(serviceUnit);
            } catch (IllegalStateException e) {
                if (!validateChannelState(Started, true) || this.tableview != view) {
                    return;
                }
                throw e;
            }
            if (data != null && data.state() == Owned) {
                getOwnerRequest.complete(data.dstBroker());
                // Completing the request can run callbacks that install a newer request for the same service unit.
                getOwnerRequests.remove(serviceUnit, getOwnerRequest);
                stateChangeListeners.notify(serviceUnit, data, null);
            }
        }
    }

    private void handleOwnEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            if (debug()) {
                log.info().attr("serviceUnit", serviceUnit).log("Returned owner request for serviceUnit");
            }
            getOwnerRequest.complete(data.dstBroker());
        }

        if (isTargetBroker(data.dstBroker())) {
            pulsar.getNamespaceService()
                    .onNamespaceBundleOwned(LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit));
            lastOwnEventHandledAt = System.currentTimeMillis();
            stateChangeListeners.notify(serviceUnit, data, null);
            // The leader leaves out the source broker when it gives the bundle of an unfinished transfer back to it.
            var isGivenBackToSource = data.force() && StringUtils.isBlank(data.sourceBroker());
            var future = isGivenBackToSource
                    ? closeHalfClosedTopics(serviceUnit) : CompletableFuture.completedFuture(null);
            future.whenComplete((__, e) -> log(e, serviceUnit, data, null));
        } else if (isTargetBroker(data.sourceBroker())) {
            var isOrphanCleanup = data.force();
            var isTransfer = isTransferCommand(data) && pulsar.getConfig().isLoadBalancerMultiPhaseBundleUnload();
            var future = isOrphanCleanup || isTransfer
                    ? closeServiceUnit(serviceUnit, true) : CompletableFuture.completedFuture(null);
            stateChangeListeners.notifyOnCompletion(future, serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, null));
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
        }
    }

    private void handleAssignEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.dstBroker())) {
            ServiceUnitStateData next = new ServiceUnitStateData(
                    Owned, data.dstBroker(), data.sourceBroker(), getNextVersionId(data));
            stateChangeListeners.notifyOnCompletion(pubAsync(serviceUnit, next), serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, next));
        }
    }

    private void handleReleaseEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.sourceBroker())) {
            ServiceUnitStateData next;
            CompletableFuture<Integer> unloadFuture;
            if (isTransferCommand(data)) {
                next = new ServiceUnitStateData(
                        Assigning, data.dstBroker(), data.sourceBroker(), getNextVersionId(data));
                // If the optimized bundle unload is disabled, disconnect the clients at time of RELEASE.
                var disconnectClients = !pulsar.getConfig().isLoadBalancerMultiPhaseBundleUnload();
                unloadFuture = closeServiceUnit(serviceUnit, disconnectClients);
            } else {
                next = new ServiceUnitStateData(
                        Free, null, data.sourceBroker(), getNextVersionId(data));
                unloadFuture = closeServiceUnit(serviceUnit, true);
            }
            // If the optimized bundle unload is disabled, disconnect the clients at time of RELEASE.
            stateChangeListeners.notifyOnCompletion(unloadFuture
                            .thenCompose(__ -> pubAsync(serviceUnit, next)), serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, next));
        }
    }

    private void handleSplitEvent(String serviceUnit, ServiceUnitStateData data) {
        if (isTargetBroker(data.sourceBroker())) {
            stateChangeListeners.notifyOnCompletion(splitServiceUnit(serviceUnit, data), serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, null));
        }
    }

    private CompletableFuture<Void> handleFreeEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.complete(null);
        }

        if (isTargetBroker(data.sourceBroker())) {
            // If data.force(), try closeServiceUnit and tombstone the bundle.
            CompletableFuture<Void> future =
                    (data.force() ? closeServiceUnit(serviceUnit, true)
                            .thenCompose(__ -> tombstoneAsync(serviceUnit))
                            : CompletableFuture.completedFuture(0)).thenApply(__ -> null);
            stateChangeListeners.notifyOnCompletion(future, serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, null));
            return future;
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
            return CompletableFuture.completedFuture(null);
        }
    }

    private void handleDeleteEvent(String serviceUnit, ServiceUnitStateData data) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.completeExceptionally(new IllegalStateException(serviceUnit + "has been deleted."));
        }

        if (isTargetBroker(data.sourceBroker())) {
            stateChangeListeners.notifyOnCompletion(
                            tombstoneAsync(serviceUnit), serviceUnit, data)
                    .whenComplete((__, e) -> log(e, serviceUnit, data, null));
        } else {
            stateChangeListeners.notify(serviceUnit, data, null);
        }
    }

    private void handleInitEvent(String serviceUnit) {
        var getOwnerRequest = getOwnerRequests.remove(serviceUnit);
        if (getOwnerRequest != null) {
            getOwnerRequest.complete(null);
        }
        stateChangeListeners.notify(serviceUnit, null, null);
        log(null, serviceUnit, null, null);
    }

    private CompletableFuture<Void> pubAsync(String serviceUnit, ServiceUnitStateData data) {
        var view = this.tableview;
        if (view == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        return view.put(serviceUnit, data)
                .whenComplete((__, e) -> {
                    if (e != null) {
                        log.error().attr("serviceUnit", serviceUnit).attr("data", data).exception(e)
                                .log("Failed to publish the message: serviceUnit: , data");
                    }
                });
    }

    private CompletableFuture<Void> tombstoneAsync(String serviceUnit) {
        var view = this.tableview;
        if (view == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        return view.delete(serviceUnit)
                .whenComplete((__, e) -> {
                    if (e != null) {
                        log.error().attr("serviceUnit", serviceUnit).exception(e)
                                .log("Failed to tombstone the serviceUnit: }");
                    }
                });
    }

    private boolean isTargetBroker(String broker) {
        if (broker == null) {
            return false;
        }
        return broker.equals(brokerId);
    }


    private CompletableFuture<String> deferGetOwner(String serviceUnit) {
        var future = new CompletableFuture<String>().orTimeout(inFlightStateWaitingTimeInMillis,
                        TimeUnit.MILLISECONDS)
                .exceptionally(e -> {
                    var ownerAfter = getOwnerNow(serviceUnit);
                    log.warn().attr("broker", brokerId).attr("serviceUnit", serviceUnit)
                            .attr("owner", ownerAfter).exception(e)
                            .log("failed to wait for owner for serviceUnit: ; Trying to " + "return the current owner");
                    if (ownerAfter == null) {
                        throw new IllegalStateException(e);
                    }
                    return ownerAfter.orElse(null);
                });
        if (debug()) {
            log.info().attr("broker", brokerId).attr("serviceUnit", serviceUnit)
                    .log("is waiting for owner for serviceUnit");
        }
        return future;
    }

    @VisibleForTesting
    CompletableFuture<String> dedupeGetOwnerRequest(String serviceUnit) {

        var requested = new MutableObject<CompletableFuture<String>>();
        try {
            return getOwnerRequests.computeIfAbsent(serviceUnit, k -> {
                var ownerBefore = getOwnerNow(serviceUnit);
                if (ownerBefore != null && ownerBefore.isPresent()) {
                    // Here, we do the broker active check first with the computeIfAbsent lock
                    requested.setValue(requireBrokerRegistry().lookupAsync(ownerBefore.get())
                            .thenCompose(brokerLookupData -> {
                                if (brokerLookupData.isPresent()) {
                                    // The owner broker is active.
                                    // Immediately return the request.
                                    return CompletableFuture.completedFuture(ownerBefore.get());
                                } else {
                                    // The owner broker is inactive.
                                    // The leader broker should be cleaning up the orphan service units.
                                    // Defer this request til the leader notifies the new ownerships.
                                    return deferGetOwner(serviceUnit);
                                }
                            }));
                } else {
                    // The owner broker has not been declared yet.
                    // The ownership should be in the middle of transferring or assigning.
                    // Defer this request til the inflight ownership change is complete.
                    requested.setValue(deferGetOwner(serviceUnit));
                }
                return requested.get();
            });
        } finally {
            var future = requested.get();
            if (future != null) {
                future.whenComplete((__, e) -> {
                    // The request may have been replaced by a later lookup before this callback runs.
                    getOwnerRequests.remove(serviceUnit, future);
                    if (e != null) {
                        log.warn().attr("broker", brokerId).attr("serviceUnit", serviceUnit).exception(e)
                                .log("failed to getOwner for serviceUnit");
                    }
                });
            }
        }
    }

    private CompletableFuture<Integer> closeServiceUnit(String serviceUnit, boolean disconnectClients) {
        long startTime = System.nanoTime();
        MutableInt unloadedTopics = new MutableInt();
        NamespaceBundle bundle = LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit);
        // Capture the topic futures for this bundle once, before unloading starts, and reuse the same snapshot
        // both to close the topics below and to clean up afterward, so the cleanup is identity-safe: a stale
        // cleanup call must only remove what this snapshot observed, never a newer ownership generation's topic
        // installed for the same bundle in the meantime.
        //
        // A straggler topic loaded into BrokerService's topic cache for this bundle *after* the snapshot is
        // taken is deliberately left alone: neither closed below nor evicted by the cleanup. The alternative —
        // force-evicting whatever is in the cache at cleanup time regardless of identity — could yank a topic
        // that was never closed, letting a second, independent instance for the same name be created on the
        // next load. A straggler surviving the unload does not need this unload to fix it: new connections
        // converge through the normal lookup path once ownership has actually moved, and BookKeeper's ledger
        // fencing (see ManagedLedgerImpl#addEntryFailedDueToConcurrentlyModified) is what prevents it from
        // silently double-writing if a new owner's ManagedLedger instance does start writing the same topic.
        Map<String, CompletableFuture<Optional<Topic>>> topicFutures =
                pulsar.getBrokerService().getTopicFuturesInBundle(bundle);
        return pulsar.getBrokerService().unloadServiceUnit(
                        bundle,
                        disconnectClients,
                        true,
                        pulsar.getConfig().getNamespaceBundleUnloadingTimeoutMs(),
                        TimeUnit.MILLISECONDS,
                        topicFutures)
                .thenApply(numUnloadedTopics -> {
                    unloadedTopics.setValue(numUnloadedTopics);
                    return numUnloadedTopics;
                })
                .whenComplete((__, ex) -> {
                    if (disconnectClients) {
                        // clean up topics that failed to unload from the broker ownership cache
                        pulsar.getBrokerService().cleanUnloadedTopicFromCache(bundle, topicFutures);
                    }
                    pulsar.getNamespaceService().onNamespaceBundleUnload(bundle);
                    double unloadBundleTime = TimeUnit.NANOSECONDS
                            .toMillis((System.nanoTime() - startTime));
                    if (ex != null) {
                        log.error().attr("bundle", bundle.toString()).attr("unloadTimeMs", unloadBundleTime)
                                .exception(ex)
                                .log("Failed to close topics under bundle");
                        if (!disconnectClients) {
                            // The source may regain ownership without another close of the bundle.
                            pulsar.getBrokerService().cleanFencedTopicsFromCache(bundle, topicFutures);
                        }
                    } else {
                        log.info().attr("bundle", bundle).attr("topicCount", unloadedTopics)
                                .attr("unloadTimeMs", unloadBundleTime)
                                .log("Unloaded bundle topics");
                    }
                });
    }

    /**
     * Finishes closing the topics of a bundle that this broker started to transfer and then got back. The first phase
     * of the transfer left them fenced and their clients connected, so they are unusable until they are closed and
     * loaded again. That phase has already reported the bundle as unloaded, so this doesn't report it again.
     */
    private CompletableFuture<Integer> closeHalfClosedTopics(String serviceUnit) {
        NamespaceBundle bundle = LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit);
        // See closeServiceUnit for why the close and the cleanup share one snapshot.
        Map<String, CompletableFuture<Optional<Topic>>> topicFutures =
                pulsar.getBrokerService().getTopicFuturesInBundle(bundle);
        // Leave the loaded topics that are not half-closed alone: the event can also come without a transfer, e.g. when
        // the table view syncer writes the existing entries again. A topic that is still loading has to be closed,
        // because the first phase may be waiting to half-close it.
        topicFutures.values().removeIf(topicFuture ->
                BrokerService.extractTopic(topicFuture).filter(topic -> !topic.isTransferring()).isPresent());
        if (topicFutures.isEmpty()) {
            return CompletableFuture.completedFuture(0);
        }
        return pulsar.getBrokerService().unloadServiceUnit(
                        bundle,
                        true,
                        true,
                        pulsar.getConfig().getNamespaceBundleUnloadingTimeoutMs(),
                        TimeUnit.MILLISECONDS,
                        topicFutures)
                .whenComplete((numClosedTopics, ex) -> {
                    pulsar.getBrokerService().cleanUnloadedTopicFromCache(bundle, topicFutures);
                    if (ex == null) {
                        log.info().attr("bundle", bundle).attr("topicCount", numClosedTopics)
                                .log("Closed the half-closed topics of a bundle that was given back to this broker");
                    }
                });
    }

    private CompletableFuture<Void> splitServiceUnit(String serviceUnit, ServiceUnitStateData data) {
        // Write the child ownerships to channel.
        long startTime = System.nanoTime();
        NamespaceService namespaceService = pulsar.getNamespaceService();
        NamespaceBundleFactory bundleFactory = namespaceService.getNamespaceBundleFactory();
        NamespaceBundle bundle = LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit);
        CompletableFuture<Void> completionFuture = new CompletableFuture<>();
        Map<String, Optional<String>> bundleToDestBroker = data.splitServiceUnitToDestBroker();
        List<Long> boundaries = null;
        NamespaceBundleSplitAlgorithm nsBundleSplitAlgorithm =
                namespaceService.getNamespaceBundleSplitAlgorithmByName(
                        config.getDefaultNamespaceBundleSplitAlgorithm());
        if (bundleToDestBroker != null && bundleToDestBroker.size() == 2) {
            Set<Long> boundariesSet = new HashSet<>();
            String namespace = bundle.getNamespaceObject().toString();
            bundleToDestBroker.forEach((bundleRange, destBroker) -> {
                NamespaceBundle subBundle = bundleFactory.getBundle(namespace, bundleRange);
                boundariesSet.add(subBundle.getKeyRange().lowerEndpoint());
                boundariesSet.add(subBundle.getKeyRange().upperEndpoint());
            });
            boundaries = new ArrayList<>(boundariesSet);
            nsBundleSplitAlgorithm = NamespaceBundleSplitAlgorithm.SPECIFIED_POSITIONS_DIVIDE_FORCE_ALGO;
        }
        final AtomicInteger counter = new AtomicInteger(0);
        var childBundles = data.splitServiceUnitToDestBroker().keySet().stream()
                .map(child -> bundleFactory.getBundle(
                        bundle.getNamespaceObject().toString(), child))
                .collect(Collectors.toList());
        this.splitServiceUnitOnceAndRetry(namespaceService, bundleFactory, nsBundleSplitAlgorithm,
                bundle, childBundles, boundaries, data, counter, startTime, completionFuture);
        return completionFuture;
    }


    @VisibleForTesting
    protected void splitServiceUnitOnceAndRetry(NamespaceService namespaceService,
                                                NamespaceBundleFactory bundleFactory,
                                                NamespaceBundleSplitAlgorithm algorithm,
                                                NamespaceBundle parentBundle,
                                                List<NamespaceBundle> childBundles,
                                                List<Long> boundaries,
                                                ServiceUnitStateData parentData,
                                                AtomicInteger counter,
                                                long startTime,
                                                CompletableFuture<Void> completionFuture) {
        ownChildBundles(childBundles, parentData)
                .thenCompose(__ -> getSplitNamespaceBundles(
                        namespaceService, bundleFactory, algorithm, parentBundle, childBundles, boundaries))
                .thenCompose(namespaceBundles -> updateSplitNamespaceBundlesAsync(
                        namespaceService, bundleFactory, parentBundle, namespaceBundles))
                .thenAccept(__ -> // Update bundled_topic cache for load-report-generation
                        pulsar.getBrokerService().refreshTopicToStatsMaps(parentBundle))
                .thenCompose(__ -> pubAsync(parentBundle.toString(), new ServiceUnitStateData(
                        Deleted, null, parentData.sourceBroker(), getNextVersionId(parentData))))
                .thenAccept(__ -> {
                    double splitBundleTime = TimeUnit.NANOSECONDS.toMillis((System.nanoTime() - startTime));
                    log.info().attr("parentBundle", parentBundle).attr("childBundles", childBundles)
                            .attr("splitTimeMs", splitBundleTime)
                            .log("Successfully split parent namespace-bundle");
                    namespaceService.onNamespaceBundleSplit(parentBundle);
                    completionFuture.complete(null);
                })
                .exceptionally(ex -> {
                    // The cached bundle ranges can be outdated, if this broker missed a metadata notification. Every
                    // further attempt would fail with BadVersion, and no other broker takes over the split while this
                    // broker is active. Drop them, so that the next attempt reads them again.
                    bundleFactory.invalidateBundleCache(parentBundle.getNamespaceObject());
                    // Retry several times on BadVersion
                    Throwable throwable = FutureUtil.unwrapCompletionException(ex);
                    if ((throwable instanceof MetadataStoreException.BadVersionException)
                            && (counter.incrementAndGet() < NamespaceService.BUNDLE_SPLIT_RETRY_LIMIT)) {
                        log.warn().attr("retry", counter.get())
                                .attr("retryLimit", NamespaceService.BUNDLE_SPLIT_RETRY_LIMIT).exception(ex)
                                .log("Failed to update bundle range in metadata store. Retrying");
                        try {
                            pulsar.getExecutor().schedule(() -> splitServiceUnitOnceAndRetry(
                                            namespaceService, bundleFactory, algorithm, parentBundle, childBundles,
                                            boundaries, parentData, counter, startTime, completionFuture),
                                    100, MILLISECONDS);
                        } catch (RejectedExecutionException e) {
                            // The executor is shut down (the broker is closing), so the retry can't run.
                            // Nothing observes this stage, so fail the split here instead of leaving it pending.
                            log.warn().attr("parentBundle", parentBundle).exception(e)
                                    .log("Failed to schedule the retry of the bundle split");
                            completionFuture.completeExceptionally(e);
                        }
                    } else {
                        // Retry enough, or meet other exception
                        String msg = format("Failed to split bundle %s, Retried %d th / %d limit, reason %s",
                                parentBundle.toString(), counter.get(),
                                NamespaceService.BUNDLE_SPLIT_RETRY_LIMIT, throwable.getMessage());
                        log.warn().exception(throwable).log(msg);
                        completionFuture.completeExceptionally(
                                new BrokerServiceException.ServiceUnitNotReadyException(msg));
                    }
                    return null;
                });
    }

    private CompletableFuture<Void> ownChildBundles(List<NamespaceBundle> childBundles,
                                                    ServiceUnitStateData parentData) {
        var view = this.tableview;
        if (view == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Invalid channel state:" + channelState.name()));
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(childBundles.size());
        var debug = debug();
        for (var childBundle : childBundles) {
            var childBundleStr = childBundle.toString();
            ServiceUnitStateData childData;
            try {
                childData = view.get(childBundleStr);
            } catch (IllegalStateException e) {
                return CompletableFuture.failedFuture(e);
            }
            if (childData != null) {
                if (debug) {
                    log.info().attr("bundle", childBundleStr).log("Already owned child bundle");
                }
            } else {
                childData = new ServiceUnitStateData(Owned, parentData.sourceBroker(),
                        VERSION_ID_INIT);
                futures.add(pubAsync(childBundleStr, childData).thenApply(__ -> null));
            }
        }

        if (!futures.isEmpty()) {
            return FutureUtil.waitForAll(futures);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    private CompletableFuture<NamespaceBundles> getSplitNamespaceBundles(NamespaceService namespaceService,
                                                                         NamespaceBundleFactory bundleFactory,
                                                                         NamespaceBundleSplitAlgorithm algorithm,
                                                                         NamespaceBundle parentBundle,
                                                                         List<NamespaceBundle> childBundles,
                                                                         List<Long> boundaries) {
        final var debug = debug();
        return bundleFactory.getBundlesAsync(parentBundle.getNamespaceObject())
                .thenCompose(targetNsBundle -> {
                    boolean found = false;
                    try {
                        targetNsBundle.validateBundle(parentBundle);
                    } catch (IllegalArgumentException e) {
                        if (debug) {
                            log.info().attr("bundle", parentBundle)
                                    .log("Namespace bundles do not contain the parent bundle");
                        }
                        for (var childBundle : childBundles) {
                            try {
                                targetNsBundle.validateBundle(childBundle);
                                if (debug) {
                                    log.info().attr("bundle", childBundle)
                                            .log("Namespace bundles contain the child bundle");
                                }
                            } catch (Exception ex) {
                                throw FutureUtil.wrapToCompletionException(
                                        new BrokerServiceException.ServiceUnitNotReadyException(
                                                "Namespace bundles do not contain the child bundle:" + childBundle, e));
                            }
                        }
                        found = true;
                    } catch (Exception e) {
                        throw FutureUtil.wrapToCompletionException(
                                new BrokerServiceException.ServiceUnitNotReadyException(
                                        "Failed to validate the parent bundle in the namespace bundles.", e));
                    }
                    if (found) {
                        return CompletableFuture.completedFuture(targetNsBundle);
                    } else {
                        return namespaceService.getSplitBoundary(parentBundle, algorithm, boundaries)
                                .thenApply(splitBundlesPair -> splitBundlesPair.getLeft());
                    }
                });
    }

    private CompletableFuture<Void> updateSplitNamespaceBundlesAsync(
            NamespaceService namespaceService,
            NamespaceBundleFactory bundleFactory,
            NamespaceBundle parentBundle,
            NamespaceBundles splitNamespaceBundles) {
        var namespaceName = parentBundle.getNamespaceObject();
        return namespaceService.updateNamespaceBundles(
                        namespaceName, splitNamespaceBundles)
                .thenCompose(__ -> namespaceService.updateNamespaceBundlesForPolicies(
                        namespaceName, splitNamespaceBundles))
                .thenAccept(__ -> {
                    bundleFactory.invalidateBundleCache(parentBundle.getNamespaceObject());
                    if (debug()) {
                        log.info("Successfully updated split namespace bundles and namespace bundle cache.");
                    }
                });
    }

    /**
     * The stability of the metadata connection is important
     * to determine how to handle the broker deletion(unavailable) event notified from the metadata store.
     */
    @VisibleForTesting
    protected void handleMetadataSessionEvent(SessionEvent e) {
        if (e == SessionReestablished || e == SessionLost) {
            lastMetadataSessionEvent = e;
            lastMetadataSessionEventTimestamp = System.currentTimeMillis();
            log.info().attr("event", lastMetadataSessionEvent)
                    .attr("timestamp", lastMetadataSessionEventTimestamp)
                    .log("Received metadata session event: at timestamp");
        }
    }

    /**
     * Case 1: If NotificationType is Deleted,
     *         it will schedule a clean-up operation to release the ownerships of the deleted broker.
     *
     *      Sub-case1: If the metadata connection has been stable for long time,
     *                 it will immediately execute the cleanup operation to guarantee high-availability.
     *
     *      Sub-case2: If the metadata connection has been stable only for short time,
     *                 it will defer the clean-up operation for some time and execute it.
     *                 This is to gracefully handle the case when metadata connection is flaky --
     *                 If the deleted broker comes back very soon,
     *                 we better cancel the clean-up operation for high-availability.
     *
     *      Sub-case3: If the metadata connection is unstable,
     *                 it will not schedule the clean-up operation, as the broker-metadata connection is lost.
     *                 The brokers will continue to serve existing topics connections,
     *                 and we better not to interrupt the existing topic connections for high-availability.
     *
     *
     * Case 2: If NotificationType is Created,
     *         it will cancel any scheduled clean-up operation if still not executed.
     */
    @VisibleForTesting
    protected void handleBrokerRegistrationEvent(String broker, NotificationType type) {
        if (type == NotificationType.Created) {
            log.info().attr("broker", broker).log("BrokerRegistry detected the broker: registry has been created");
            handleBrokerCreationEvent(broker);
        } else if (type == NotificationType.Deleted) {
            log.info().attr("broker", broker).log("BrokerRegistry detected the broker: registry has been deleted");
            handleBrokerDeletionEvent(broker);
        }
    }

    private MetadataState getMetadataState() {
        long now = System.currentTimeMillis();
        if (lastMetadataSessionEvent == SessionReestablished) {
            if (now - lastMetadataSessionEventTimestamp > 1000 * maxCleanupDelayTimeInSecs) {
                return Stable;
            }
            return Jittery;
        }
        return Unstable;
    }

    private void handleBrokerCreationEvent(String broker) {

        CompletableFuture<Void> cleanupJob = cleanupJobs.get(broker);
        if (cleanupJob != null) {
            healthCheckBrokerAsync(broker)
                    .orTimeout(MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS * (MAX_BROKER_HEALTH_CHECK_RETRY + 1)
                            , MILLISECONDS)
                    .thenAccept(__ -> {
                        // The health check is async; only cancel the cleanup job observed before the check.
                        if (cleanupJobs.remove(broker, cleanupJob)) {
                            cleanupJob.cancel(false);
                            totalInactiveBrokerCleanupCancelledCnt++;
                            log.info().attr("broker", broker).attr("count", cleanupJobs.size())
                                    .log("Successfully cancelled the ownership cleanup for broker: ."
                                            + " Active cleanup job count");
                        } else {
                            if (debug()) {
                                log.info().attr("broker", broker).attr("count", cleanupJobs.size())
                                        .log("No needs to cancel the ownership cleanup for broker: ."
                                                + " There was no scheduled cleanup job. Active cleanup job count");
                            }
                        }
                    })
                    .exceptionally(e -> {
                        if (FutureUtil.unwrapCompletionException(e) instanceof PulsarAdminException.NotFoundException) {
                            log.warn().attr("broker", broker).exceptionMessage(e)
                                    .log("Failed to run health check");
                        } else {
                            log.error().attr("broker", broker).exception(e).log("Failed to run health check");
                        }
                        return null;
                    });
        }
    }

    private void handleBrokerDeletionEvent(String broker) {
        try {
            if (!isChannelOwner()) {
                log.warn().attr("broker", broker)
                        .log("This broker is not the leader now. Ignoring BrokerDeletionEvent for broker");
                return;
            }
        } catch (Exception e) {
            if (e instanceof ExecutionException && e.getCause() instanceof IllegalStateException) {
                log.warn().exceptionMessage(e).log("Failed to handle broker deletion event");
            } else {
                log.error().exception(e).log("Failed to handle broker deletion event");
            }
            return;
        }
        MetadataState state = getMetadataState();
        log.info().attr("broker", broker).attr("state", state).attr("event", lastMetadataSessionEvent)
                .attr("eventTs", lastMetadataSessionEventTimestamp)
                .log("Handling broker ownership cleanup based on metadata connection state");
        switch (state) {
            case Stable -> scheduleCleanup(broker, minCleanupDelayTimeInSecs);
            case Jittery -> scheduleCleanup(broker, maxCleanupDelayTimeInSecs);
            case Unstable -> {
                totalInactiveBrokerCleanupIgnoredCnt++;
                log.errorf("MetadataState state is unstable. "
                        + "Ignoring the ownership cleanup request for the reported broker :%s",
                        broker);
            }
        }
    }

    private boolean channelDisabled() {
        final var channelState = this.channelState;
        if (channelState == Disabled || channelState == Closed) {
            log.warn().attr("broker", brokerId).attr("channelState", channelState)
                    .log("Skip scheduleCleanup because the state is disabled");
            return true;
        }
        return false;
    }

    @VisibleForTesting
    void scheduleCleanup(String broker, long delayInSecs) {
        var scheduled = new MutableObject<CompletableFuture<Void>>();
        try {
            if (channelDisabled()) {
                return;
            }
            cleanupJobs.computeIfAbsent(broker, k -> {
                Executor delayed = CompletableFuture
                        .delayedExecutor(delayInSecs, TimeUnit.SECONDS, pulsar.getLoadManagerExecutor());
                totalInactiveBrokerCleanupScheduledCnt++;
                var future = CompletableFuture
                        .runAsync(() -> {
                                    try {
                                        doCleanup(broker, false);
                                    } catch (Throwable e) {
                                        log.error().attr("broker", broker)
                                                .attr("value", totalCleanupErrorCnt.incrementAndGet())
                                                .exception(e)
                                                .log("Failed to run the cleanup job for the broker , "
                                                        + "totalCleanupErrorCnt");
                                    }
                                }
                                , delayed);
                scheduled.setValue(future);
                return future;
            });
        } finally {
            var future = scheduled.get();
            if (future != null) {
                future.whenComplete((v, ex) -> {
                    // The job may have been replaced by a later cleanup schedule before this callback runs.
                    cleanupJobs.remove(broker, future);
                });
            }
        }

        log.info().attr("broker", broker).attr("delay", delayInSecs).attr("jobs", cleanupJobs.size())
                .log("Scheduled ownership cleanup for broker: with delay: secs. Pending clean jobs");
    }


    private CompletableFuture<Void> overrideOwnership(String serviceUnit,
                                                      ServiceUnitStateData orphanData,
                                                      String inactiveBroker,
                                                      boolean gracefully) {

        final var version = getNextVersionId(orphanData);
        // A timed-out split stays on its source broker while that broker is active. The source broker has the topics
        // of the bundle loaded and can already own the child bundles. Another broker would load the topics too, and
        // keep them after the split.
        final var selectFuture = orphanData.state() == Splitting && inactiveBroker == null
                ? CompletableFuture.completedFuture(Optional.of(orphanData.sourceBroker()))
                : selectBroker(serviceUnit, inactiveBroker);
        return selectFuture
                .thenApply(selectedOpt ->
                        selectedOpt.map(selectedBroker -> {
                            if (orphanData.state() == Splitting) {
                                // if Splitting, set orphan.dstBroker() as dst to indicate where it was from.
                                // (The src broker runs handleSplitEvent.)
                                return new ServiceUnitStateData(Splitting, orphanData.dstBroker(), selectedBroker,
                                        Map.copyOf(orphanData.splitServiceUnitToDestBroker()), true, version);
                            } else if (orphanData.state() == Owned) {
                                // if Owned, set orphan.dstBroker() as source to clean it up in case it is still
                                // alive.
                                var sourceBroker = selectedBroker.equals(orphanData.dstBroker()) ? null :
                                        orphanData.dstBroker();
                                // if gracefully, try to release ownership first
                                var overrideState = gracefully && sourceBroker != null ? Releasing : Owned;
                                return new ServiceUnitStateData(
                                        overrideState,
                                        selectedBroker,
                                        sourceBroker,
                                        true, version);
                            } else {
                                // if Assigning or Releasing, set orphan.sourceBroker() as source
                                // to clean it up in case it is still alive.
                                return new ServiceUnitStateData(Owned, selectedBroker,
                                        selectedBroker.equals(orphanData.sourceBroker()) ? null :
                                                orphanData.sourceBroker(),
                                        true, version);
                            }
                            // If no broker is selected(available), free the ownership.
                            // If the previous owner is still active, it will close the bundle(topic) ownership.
                        }).orElseGet(() -> new ServiceUnitStateData(Free, null,
                                orphanData.state() == Owned ? orphanData.dstBroker() : orphanData.sourceBroker(),
                                true,
                                version)))
                .thenCompose(override -> {
                    log.infof(
                            "Overriding inactiveBroker:%s, ownership serviceUnit:%s from orphanData:%s to "
                                    + "overrideData:%s",
                            inactiveBroker, serviceUnit, orphanData, override);
                    return publishOverrideEventAsync(serviceUnit, override);
                });
    }

    private void waitForCleanups(String broker, boolean gracefully, Iterable<String> serviceUnits) {
        long started = System.currentTimeMillis();
        while (System.currentTimeMillis() - started < OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS) {
            boolean cleaned = true;
            List<CompletableFuture<Void>> overrideFutures = new ArrayList<>();
            for (var serviceUnit : serviceUnits) {
                var data = tableview.get(serviceUnit);
                if (data != null && broker.equals(data.dstBroker())
                        && (data.state() == Assigning || data.state() == Owned || data.state() == Releasing)) {
                    cleaned = false;
                    // An in-flight assignment can win against the initial cleanup override at the same
                    // version. The metadata-store view can still show Assigning until the notification arrives.
                    // Leave a graceful Releasing transfer to its new destination alone.
                    overrideFutures.add(overrideOwnership(serviceUnit, data, broker, gracefully));
                    tryWaitForOverrides(overrideFutures, false);
                }
            }
            if (cleaned) {
                break;
            } else {
                tryWaitForOverrides(overrideFutures, true);
                try {
                    tableview.flush(OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS / 2);
                    Thread.sleep(OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS / 2);
                } catch (InterruptedException e) {
                    log.warn().attr("broker", brokerId)
                            .log("Interrupted while delaying the next service unit clean-up. Cleaning broker");
                } catch (ExecutionException e) {
                    log.error().exception(e.getCause()).log("Failed to flush table view");
                } catch (TimeoutException e) {
                    log.warn().attr("timeoutMs", OWNERSHIP_CLEAN_UP_WAIT_RETRY_DELAY_IN_MILLIS)
                            .log("Failed to flush the table view");
                }
            }
        }
        log.info().attr("broker", brokerId).attr("elapsed", System.currentTimeMillis() - started)
                .log("Finished cleanup waiting for orphan broker: . Elapsed ms");
    }

    @VisibleForTesting
    CompletableFuture<Void> healthCheckBrokerAsync(String brokerId) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        doHealthCheckBrokerAsyncWithRetries(brokerId, 0, future);
        return future;
    }

    private void doHealthCheckBrokerAsyncWithRetries(String brokerId, int retry, CompletableFuture<Void> future) {
        if (channelDisabled()) {
            future.complete(null);
            return;
        }
        try {
            var admin = getPulsarAdmin();
            admin.brokers().healthcheckAsync(Optional.of(brokerId))
                    .whenComplete((__, e) -> {
                        if (e == null) {
                            log.info().attr("broker", brokerId).exception(e).log("Completed health-check broker");
                            future.complete(null);
                            return;
                        }
                        if (retry == MAX_BROKER_HEALTH_CHECK_RETRY) {
                            future.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                        } else {
                            try {
                                pulsar.getExecutor()
                                        .schedule(() -> doHealthCheckBrokerAsyncWithRetries(brokerId, retry + 1,
                                                        future),
                                                Math.min(MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS, retry * retry * 50),
                                                MILLISECONDS);
                            } catch (RejectedExecutionException re) {
                                // The executor is shut down (the broker is closing), so the retry can no longer be
                                // scheduled. Nothing observes this callback, so fail the future here.
                                future.completeExceptionally(re);
                            }
                        }
                    });
        } catch (PulsarServerException e) {
            future.completeExceptionally(e);
        }
    }

    private void tryWaitForOverrides(List<CompletableFuture<Void>> overrideFutures, boolean force) {
        if (overrideFutures.size() >= config.getLoadBalancerServiceUnitStateMaxConcurrentOverrides() || force) {
            try {
                FutureUtil.waitForAll(overrideFutures)
                        .get(config.getMetadataStoreOperationTimeoutSeconds(), SECONDS);
            } catch (Throwable e) {
                log.error().attr("totalCleanupErrorCnt", totalCleanupErrorCnt.incrementAndGet()).exception(e)
                        .log("Failed to override ownership: totalCleanupErrorCnt");
            } finally {
                overrideFutures.clear();
            }
        }
    }

    private static boolean isOrphanForBroker(ServiceUnitStateData data, String broker) {
        return data != null && (broker.equals(data.dstBroker()) && isActiveState(data.state())
                || broker.equals(data.sourceBroker()) && isInFlightState(data.state()));
    }

    private void doCleanup(String broker, boolean gracefully) {
        try {
            if (getChannelOwnerAsync().get(MAX_CHANNEL_OWNER_ELECTION_WAITING_TIME_IN_SECS, TimeUnit.SECONDS)
                    .isEmpty()) {
                log.error().attr("broker", broker)
                        .log("Found the channel owner is empty. Skip the inactive broker: 's orphan bundle cleanup");
                return;
            }
        } catch (Exception e) {
            log.error().attr("broker", broker)
                    .log("Failed to find the channel owner. Skip the inactive broker: 's orphan bundle cleanup");
            return;
        }


        // if not gracefully, verify the broker is inactive by health-check.
        if (!gracefully) {
            try {
                healthCheckBrokerAsync(broker).get(
                        MAX_BROKER_HEALTH_CHECK_DELAY_IN_MILLIS * (MAX_BROKER_HEALTH_CHECK_RETRY + 1)
                        , MILLISECONDS);
                log.warn().attr("broker", broker)
                        .log("Found that the broker to clean is healthy. Skip the broker: 's orphan bundle cleanup");
                return;
            } catch (Exception e) {
                if (debug()) {
                    if (e instanceof ExecutionException
                            && e.getCause() instanceof PulsarAdminException.NotFoundException) {
                        log.info().attr("broker", broker).log("The broker is not healthy because it's not found");
                    } else {
                        log.info().attr("broker", broker).exception(e).log("Failed to check broker: health");
                    }
                }
                log.info().attr("broker", broker).log("Checked the broker: health. Continue the orphan bundle cleanup");
            }
        }


        long startTime = System.nanoTime();
        log.info().attr("broker", broker).log("Started ownership cleanup for the inactive broker");
        int orphanServiceUnitCleanupCnt = 0;
        long totalCleanupErrorCntStart = totalCleanupErrorCnt.get();
        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error().exception(e).log("Failed to flush");
        }
        List<CompletableFuture<Void>> overrideFutures = new ArrayList<>();
        Set<String> orphanSystemServiceUnits = new HashSet<>();
        String systemBundlePrefix = SYSTEM_NAMESPACE + "/";
        for (var etr : tableview.entrySet()) {
            var stateData = etr.getValue();
            var serviceUnit = etr.getKey();
            if (isOrphanForBroker(stateData, broker)) {
                if (serviceUnit.startsWith(systemBundlePrefix)) {
                    orphanSystemServiceUnits.add(serviceUnit);
                } else {
                    overrideFutures.add(overrideOwnership(serviceUnit, stateData, broker, gracefully));
                    tryWaitForOverrides(overrideFutures, false);
                }
                orphanServiceUnitCleanupCnt++;
            }
        }
        tryWaitForOverrides(overrideFutures, true);

        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error().exception(e).log("Failed to flush the in-flight non-system bundle override messages");
        }


        if (orphanServiceUnitCleanupCnt > 0) {
            // System bundles can contain this channel's system topic and other important system topics.
            // Cleaning such system bundles(closing the system topics) together with the non-system bundles
            // can cause the cluster to be temporarily unstable.
            // Hence, we clean the non-system bundles first and gracefully wait for them.
            // After that, we clean the system bundles, if any.
            waitForCleanups(broker, gracefully, () -> tableview.entrySet().stream().map(Map.Entry::getKey)
                    .filter(key -> !key.startsWith(systemBundlePrefix)).iterator());
            this.totalOrphanServiceUnitCleanupCnt += orphanServiceUnitCleanupCnt;
            this.totalInactiveBrokerCleanupCnt++;
        }

        // clean system bundles in the end
        for (var serviceUnit : orphanSystemServiceUnits) {
            var current = tableview.get(serviceUnit);
            // Ordinary-bundle cleanup may have taken long enough for this system bundle to change owners.
            if (!isOrphanForBroker(current, broker)) {
                continue;
            }
            log.info().attr("unit", serviceUnit).log("Overriding orphan system service unit");
            overrideFutures.add(overrideOwnership(serviceUnit, current, broker, gracefully));
            tryWaitForOverrides(overrideFutures, false);
        }
        tryWaitForOverrides(overrideFutures, true);

        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error().exception(e).log("Failed to flush the in-flight system bundle override messages");
        }

        // System bundles must stay last, but their overrides can lose a version conflict just like ordinary
        // bundles. Re-read ownership and retry only bundles still owned by the broker being cleaned up.
        if (!orphanSystemServiceUnits.isEmpty()) {
            waitForCleanups(broker, gracefully, orphanSystemServiceUnits);
        }

        double cleanupTime = TimeUnit.NANOSECONDS
                .toMillis((System.nanoTime() - startTime));

        // clean load data stores
        getContext().topBundleLoadDataStore().removeAsync(broker);
        getContext().brokerLoadDataStore().removeAsync(broker);

        log.info().attr("broker", broker).attr("cleanupTimeMs", cleanupTime)
                .attr("orphanServiceUnitCleanupCnt", orphanServiceUnitCleanupCnt)
                .attr("cleanupErrorCnt", totalCleanupErrorCnt.get() - totalCleanupErrorCntStart)
                .attr("metrics", printCleanupMetrics())
                .log("Completed a cleanup for the inactive broker");

    }

    private CompletableFuture<Optional<String>> selectBroker(String serviceUnit, String inactiveBroker) {
        return getLoadManager().selectAsync(
                LoadManagerShared.getNamespaceBundle(pulsar, serviceUnit),
                inactiveBroker == null ? Set.of() : Set.of(inactiveBroker),
                LookupOptions.builder().build());
    }


    @VisibleForTesting
    protected void monitorOwnerships(List<String> brokers) {
        try {
            if (!isChannelOwner()) {
                log.warn("This broker is not the leader now. Skipping ownership monitor.");
                return;
            }
        } catch (Exception e) {
            log.error().exception(e).log("Failed to monitor ownerships");
            return;
        }

        if (brokers == null || brokers.size() == 0) {
            log.error("no active brokers found. Skipping ownership monitor.");
            return;
        }

        var metadataState = getMetadataState();
        if (metadataState != Stable) {
            log.warn().attr("state", metadataState).attr("lastMetadataSessionEvent", lastMetadataSessionEvent)
                    .attr("lastMetadataSessionEventTimestamp", lastMetadataSessionEventTimestamp)
                    .log("metadata state is not Stable. Skipping ownership monitor");
            return;
        }

        var debug = debug();
        if (debug) {
            log.info().attr("broker", brokers.size()).log("Started the ownership monitor run for activeBrokerCount");
        }

        long startTime = System.nanoTime();
        Set<String> inactiveBrokers = new HashSet<>();
        Set<String> activeBrokers = new HashSet<>(brokers);
        Map<String, ServiceUnitStateData> timedOutInFlightStateServiceUnits = new HashMap<>();
        int serviceUnitTombstoneCleanupCnt = 0;
        int orphanServiceUnitCleanupCnt = 0;
        long totalCleanupErrorCntStart = totalCleanupErrorCnt.get();
        long now = System.currentTimeMillis();
        for (var etr : tableview.entrySet()) {
            String serviceUnit = etr.getKey();
            ServiceUnitStateData stateData = etr.getValue();
            String dstBroker = stateData.dstBroker();
            String srcBroker = stateData.sourceBroker();
            var state = stateData.state();

            if (state == Owned && (StringUtils.isBlank(dstBroker) || !activeBrokers.contains(dstBroker))) {
                inactiveBrokers.add(dstBroker);
                continue;
            }

            if (isInFlightState(state) && StringUtils.isNotBlank(srcBroker) && !activeBrokers.contains(srcBroker)) {
                inactiveBrokers.add(srcBroker);
                continue;
            }
            if (isInFlightState(state) && StringUtils.isNotBlank(dstBroker) && !activeBrokers.contains(dstBroker)) {
                inactiveBrokers.add(dstBroker);
                continue;
            }

            if (isInFlightState(state)
                    && now - stateData.timestamp() > inFlightStateWaitingTimeInMillis) {
                timedOutInFlightStateServiceUnits.put(serviceUnit, stateData);
                continue;
            }


            if (!isActiveState(state) && now - stateData.timestamp() > stateTombstoneDelayTimeInMillis) {
                log.infof("Found semi-terminal states to tombstone"
                        + " serviceUnit:%s, stateData:%s",
                        serviceUnit, stateData);
                tombstoneAsync(serviceUnit).whenComplete((__, e) -> {
                    if (e != null) {
                        log.error().attr("serviceUnit", serviceUnit).attr("stateData", stateData)
                                .attr("cleanupErrorCnt",
                                        totalCleanupErrorCnt.incrementAndGet() - totalCleanupErrorCntStart)
                                .exception(e)
                                .log("Failed cleaning the ownership");
                    }
                });
                serviceUnitTombstoneCleanupCnt++;
            }
        }


        if (!inactiveBrokers.isEmpty()) {
            for (String inactiveBroker : inactiveBrokers) {
                handleBrokerDeletionEvent(inactiveBroker);
            }
        }

        // timedOutInFlightStateServiceUnits are the in-flight ones although their src and dst brokers are known to
        // be active.
        if (!timedOutInFlightStateServiceUnits.isEmpty()) {
            List<CompletableFuture<Void>> overrideFutures = new ArrayList<>();
            var iter = timedOutInFlightStateServiceUnits.entrySet().iterator();
            while (iter.hasNext()) {
                var etr = iter.next();
                var orphanServiceUnit = etr.getKey();
                var orphanData = etr.getValue();
                overrideFutures.add(overrideOwnership(orphanServiceUnit, orphanData, null, false));
                tryWaitForOverrides(overrideFutures, !iter.hasNext());
                orphanServiceUnitCleanupCnt++;
            }
        }

        try {
            tableview.flush(OWNERSHIP_CLEAN_UP_MAX_WAIT_TIME_IN_MILLIS);
        } catch (Exception e) {
            log.error().exception(e).log("Failed to flush the in-flight messages");
        }

        boolean cleaned = false;
        if (serviceUnitTombstoneCleanupCnt > 0) {
            this.totalServiceUnitTombstoneCleanupCnt += serviceUnitTombstoneCleanupCnt;
            cleaned = true;
        }

        if (orphanServiceUnitCleanupCnt > 0) {
            this.totalOrphanServiceUnitCleanupCnt += orphanServiceUnitCleanupCnt;
            cleaned = true;
        }

        if (debug || cleaned) {
            double monitorTime = TimeUnit.NANOSECONDS
                    .toMillis((System.nanoTime() - startTime));
            log.info().attr("monitorTimeMs", monitorTime).attr("inactiveBrokers", inactiveBrokers)
                    .attr("inactiveBrokerCount", inactiveBrokers.size())
                    .attr("orphanServiceUnitCleanupCnt", orphanServiceUnitCleanupCnt)
                    .attr("serviceUnitTombstoneCleanupCnt", serviceUnitTombstoneCleanupCnt)
                    .attr("cleanupErrorCnt", totalCleanupErrorCnt.get() - totalCleanupErrorCntStart)
                    .attr("metrics", printCleanupMetrics())
                    .log("Completed the ownership monitor run. "
                            + "Scheduled cleanups for inactive brokers. "
                            + "Published cleanups for orphan service units, orphanServiceUnitCleanupCnt: . "
                                    + "Tombstoned semi-terminal state service units, serviceUnitTombstoneCleanupCnt: . "
                                            + "Approximate cleanupErrorCnt: , metrics: .");
        }

    }

    private String printCleanupMetrics() {
        return String.format(
                "{totalInactiveBrokerCleanupCnt:%d, "
                        + "totalServiceUnitTombstoneCleanupCnt:%d, totalOrphanServiceUnitCleanupCnt:%d, "
                        + "totalCleanupErrorCnt:%d, "
                        + "totalInactiveBrokerCleanupScheduledCnt%d, totalInactiveBrokerCleanupIgnoredCnt:%d, "
                        + "totalInactiveBrokerCleanupCancelledCnt:%d, "
                        + "  activeCleanupJobs:%d}",
                totalInactiveBrokerCleanupCnt,
                totalServiceUnitTombstoneCleanupCnt,
                totalOrphanServiceUnitCleanupCnt,
                totalCleanupErrorCnt.get(),
                totalInactiveBrokerCleanupScheduledCnt,
                totalInactiveBrokerCleanupIgnoredCnt,
                totalInactiveBrokerCleanupCancelledCnt,
                cleanupJobs.size()
        );
    }

    private int getTotalOwnedServiceUnitCnt() {
        var view = this.tableview;
        if (view == null) {
            return 0;
        }
        long now = System.currentTimeMillis();
        if (lastOwnEventHandledAt > lastOwnedServiceUnitCountAt
                || now - lastOwnedServiceUnitCountAt > MAX_OWNED_BUNDLE_COUNT_DELAY_TIME_IN_MILLIS) {
            int cnt = 0;
            for (var e : view.ownedServiceUnits()) {
                cnt++;
            }
            lastOwnedServiceUnitCountAt = now;
            totalOwnedServiceUnitCnt = cnt;
        }
        return totalOwnedServiceUnitCnt;
    }


    @Override
    public List<Metrics> getMetrics() {
        var metrics = new ArrayList<Metrics>();
        var dimensions = new HashMap<String, String>();
        dimensions.put("metric", "sunitStateChn");
        dimensions.put("broker", pulsar.getAdvertisedAddress());

        for (var etr : ownerLookUpCounters.entrySet()) {
            {
                var dim = new HashMap<>(dimensions);
                dim.put("state", etr.getKey().toString());
                dim.put("result", "Total");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_owner_lookup_total",
                        etr.getValue().getTotal().get());
                metrics.add(metric);
            }

            {
                var dim = new HashMap<>(dimensions);
                dim.put("state", etr.getKey().toString());
                dim.put("result", "Failure");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_owner_lookup_total",
                        etr.getValue().getFailure().get());
                metrics.add(metric);
            }
        }

        for (var etr : eventCounters.entrySet()) {
            {
                var dim = new HashMap<>(dimensions);
                dim.put("event", etr.getKey().toString());
                dim.put("result", "Total");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_event_publish_ops_total",
                        etr.getValue().getTotal().get());
                metrics.add(metric);
            }

            {
                var dim = new HashMap<>(dimensions);
                dim.put("event", etr.getKey().toString());
                dim.put("result", "Failure");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_event_publish_ops_total",
                        etr.getValue().getFailure().get());
                metrics.add(metric);
            }
        }

        for (var etr : handlerCounters.entrySet()) {
            {
                var dim = new HashMap<>(dimensions);
                dim.put("event", etr.getKey().toString());
                dim.put("result", "Total");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_subscribe_ops_total",
                        etr.getValue().getTotal().get());
                metrics.add(metric);
            }

            {
                var dim = new HashMap<>(dimensions);
                dim.put("event", etr.getKey().toString());
                dim.put("result", "Failure");
                var metric = Metrics.create(dim);
                metric.put("brk_sunit_state_chn_subscribe_ops_total",
                        etr.getValue().getFailure().get());
                metrics.add(metric);
            }
        }

        {
            var dim = new HashMap<>(dimensions);
            dim.put("result", "Failure");
            var metric = Metrics.create(dim);
            metric.put("brk_sunit_state_chn_cleanup_ops_total", totalCleanupErrorCnt.get());
            metrics.add(metric);
        }

        {
            var dim = new HashMap<>(dimensions);
            dim.put("result", "Skip");
            var metric = Metrics.create(dim);
            metric.put("brk_sunit_state_chn_inactive_broker_cleanup_ops_total", totalInactiveBrokerCleanupIgnoredCnt);
            metrics.add(metric);
        }

        {
            var dim = new HashMap<>(dimensions);
            dim.put("result", "Cancel");
            var metric = Metrics.create(dim);
            metric.put("brk_sunit_state_chn_inactive_broker_cleanup_ops_total", totalInactiveBrokerCleanupCancelledCnt);
            metrics.add(metric);
        }

        {
            var dim = new HashMap<>(dimensions);
            dim.put("result", "Schedule");
            var metric = Metrics.create(dim);
            metric.put("brk_sunit_state_chn_inactive_broker_cleanup_ops_total", totalInactiveBrokerCleanupScheduledCnt);
            metrics.add(metric);
        }

        {
            var dim = new HashMap<>(dimensions);
            dim.put("result", "Success");
            var metric = Metrics.create(dim);
            metric.put("brk_sunit_state_chn_inactive_broker_cleanup_ops_total", totalInactiveBrokerCleanupCnt);
            metrics.add(metric);
        }

        var metric = Metrics.create(dimensions);

        var metadataState = getMetadataState();
        long now = System.currentTimeMillis();
        long lastSessionEventAgeSeconds =
                lastMetadataSessionEventTimestamp > 0
                        ? MILLISECONDS.toSeconds(now - lastMetadataSessionEventTimestamp)
                        : -1;

        metric.put("brk_sunit_state_chn_orphan_su_cleanup_ops_total", totalOrphanServiceUnitCleanupCnt);
        metric.put("brk_sunit_state_chn_su_tombstone_cleanup_ops_total", totalServiceUnitTombstoneCleanupCnt);
        metric.put("brk_sunit_state_chn_owned_su_total", getTotalOwnedServiceUnitCnt());
        metric.put("brk_sunit_state_chn_metadata_state", metadataState.ordinal());
        metric.put("brk_sunit_state_chn_last_metadata_session_event_is_reestablished",
                lastMetadataSessionEvent == SessionReestablished ? 1 : 0);
        metric.put("brk_sunit_state_chn_last_metadata_session_event_timestamp_ms", lastMetadataSessionEventTimestamp);
        metric.put("brk_sunit_state_chn_last_metadata_session_event_age_seconds", lastSessionEventAgeSeconds);
        metrics.add(metric);

        return metrics;
    }

    @Override
    public void listen(StateChangeListener listener) {
        this.stateChangeListeners.addListener(listener);

    }

    @Override
    public Set<Map.Entry<String, ServiceUnitStateData>> getOwnershipEntrySet() {
        if (!validateChannelState(Started, true)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        return requireTableView().entrySet();
    }

    @Override
    public Set<NamespaceBundle> getOwnedServiceUnits() {
        if (!validateChannelState(Started, true)) {
            throw new IllegalStateException("Invalid channel state:" + channelState.name());
        }
        return requireTableView().ownedServiceUnits();
    }

    public static ServiceUnitStateChannel get(PulsarService pulsar) {
        return ExtensibleLoadManagerImpl.get(pulsar.getLoadManager().get()).getServiceUnitStateChannel();
    }

    @VisibleForTesting
    protected void disable() {
        synchronized (pendingAssignPublishes) {
            channelState = Disabled;
        }
    }

    @VisibleForTesting
    protected void enable() {
        channelState = Started;
    }
}
