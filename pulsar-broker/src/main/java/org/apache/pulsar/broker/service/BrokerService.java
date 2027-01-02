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

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import static org.apache.commons.collections4.CollectionUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.client.util.RetryMessageUtil.DLQ_GROUP_TOPIC_SUFFIX;
import static org.apache.pulsar.client.util.RetryMessageUtil.RETRY_GROUP_TOPIC_SUFFIX;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionInternalName;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Queues;
import com.google.common.util.concurrent.RateLimiter;
import io.github.merlimat.slog.LoggerBuilder;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.ChannelGroupFuture;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.ObservableLongUpDownCounter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.core.metrics.Histogram;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.AccessLevel;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.bookkeeper.mledger.impl.NonAppendableLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.mledger.util.Errors;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.ImmutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.bookie.rackawareness.IsolatedBookieEnsemblePlacementPolicy;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.broker.ServiceConfigurationUtils;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.cache.BundlesQuotas;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerLoader;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.ManagedLedgerInterceptorImpl;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.DynamicConfigurationResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.TopicEventsListener.EventStage;
import org.apache.pulsar.broker.service.TopicEventsListener.TopicEvent;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentSystemTopic;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactory;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiterFactoryClassic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.SystemTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.plugin.InvalidEntryFilterException;
import org.apache.pulsar.broker.service.scalable.ScalableTopicMetrics;
import org.apache.pulsar.broker.service.scalable.SegmentLoadReporter;
import org.apache.pulsar.broker.service.scalable.SegmentOwnerMetrics;
import org.apache.pulsar.broker.service.scalable.SegmentOwnerMetrics.LoadReportResult;
import org.apache.pulsar.broker.service.scalable.SegmentOwnerState;
import org.apache.pulsar.broker.service.scalable.SegmentTopicPolicies;
import org.apache.pulsar.broker.stats.BrokerOperabilityMetrics.TopicLoadFailureReason;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.validator.BindAddressValidator;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.PulsarAdminBuilderImpl;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.internal.PropertiesUtils;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.configuration.BindAddress;
import org.apache.pulsar.common.configuration.FieldContext;
import org.apache.pulsar.common.configuration.FieldContextValidator;
import org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataInterceptor;
import org.apache.pulsar.common.intercept.BrokerEntryMetadataUtils;
import org.apache.pulsar.common.intercept.ManagedLedgerPayloadProcessor;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PersistentOfflineTopicStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.semaphore.AsyncSemaphore;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.util.FieldParser;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.GracefulExecutorServicesShutdown;
import org.apache.pulsar.common.util.LatencyTracer;
import org.apache.pulsar.common.util.SingleThreadNonConcurrentFixedRateScheduler;
import org.apache.pulsar.common.util.netty.ChannelFutures;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.common.util.netty.NettyFutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionRateLimitOperationName;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

@Getter(AccessLevel.PUBLIC)
@Setter(AccessLevel.PROTECTED)
@CustomLog
public class BrokerService implements Closeable {
    private static final TimeoutException FAILED_TO_LOAD_TOPIC_TIMEOUT_EXCEPTION =
            FutureUtil.createTimeoutException("Failed to load topic within timeout", BrokerService.class,
                    "futureWithDeadline(...)");
    /**
     * Stats options for periodic internal callers that only read scalar counters and rates of a topic: they skip
     * the publisher and consumer details, including the Key_Shared key hash ranges and draining hash snapshots.
     */
    public static final GetStatsOptions SCALAR_STATS_OPTIONS = GetStatsOptions.builder()
            .excludePublishers(true)
            .excludeConsumers(true)
            .skipKeySharedConsumerDetails(true)
            .build();
    private static final double GRACEFUL_SHUTDOWN_QUIET_PERIOD_RATIO_OF_TOTAL_TIMEOUT = 0.25d;
    private static final double GRACEFUL_SHUTDOWN_TIMEOUT_RATIO_OF_TOTAL_TIMEOUT = 0.5d;
    private static final Supplier<CompletableFuture<Boolean>> ALLOW_NEW_TOPIC =
            () -> CompletableFuture.completedFuture(true);

    // Nothing exports exemplars, so the histogram skips the sampling that 1.x histograms do by default.
    private static final Histogram backlogQuotaCheckDuration = Histogram.builder()
            .name("pulsar_storage_backlog_quota_check_duration_seconds")
            .help("The duration of the backlog quota check process.")
            .classicOnly()
            .classicUpperBounds(5, 10, 30, 60, 300)
            .withoutExemplars()
            .register();

    private final PulsarService pulsar;
    private final ManagedLedgerStorage managedLedgerStorage;

    private final Map<String, CompletableFuture<Optional<Topic>>> topics = new ConcurrentHashMap<>();

    // A topic can reach the cache-cleanup path through both its close callback and bundle cleanup.
    // Keep only one cleanup active for a topic future so re-entrant unload listeners cannot duplicate side effects,
    // while non-reentrant callers asynchronously join the in-progress removal completion future.
    private final ConcurrentHashMap<CompletableFuture<Optional<Topic>>, InProgressTopicCacheRemoval>
            topicCacheRemovalsInProgress = new ConcurrentHashMap<>();

    private static final class InProgressTopicCacheRemoval {
        private final CompletableFuture<Void> completionFuture = new CompletableFuture<>();
        private final Thread ownerThread;
        private boolean notifyingUnloadListeners;

        private InProgressTopicCacheRemoval(Thread ownerThread) {
            this.ownerThread = ownerThread;
        }

        private boolean isReentrantListenerCall() {
            return Thread.currentThread() == ownerThread && notifyingUnloadListeners;
        }
    }

    private final Map<String, PulsarClient> replicationClients = new ConcurrentHashMap<>();
    // PIP-478: clusters already warned about a stale PIP-337 factory selection, so the WARN fires once.
    private final Set<String> stalePip337ClusterFactoryWarned = ConcurrentHashMap.newKeySet();
    // Clusters already warned about factory config that names no factory; the WARN fires once.
    private final Set<String> staleClusterFactoryConfigWarned = ConcurrentHashMap.newKeySet();
    private final Map<String, PulsarAdmin> clusterAdmins = new ConcurrentHashMap<>();

    // Multi-layer topics map:
    // Namespace --> Bundle --> topicName --> topic
    private final Map<String, Map<String, Map<String, Topic>>> multiLayerTopicsMap = new ConcurrentHashMap<>();
    // Incremented whenever a bundle split/transfer refreshes the index so in-flight insertions retry.
    private final AtomicLong topicStatsMapsRefreshVersion = new AtomicLong();
    private final Runnable cancelLocalMetadataStoreListener;
    private final Runnable cancelConfigurationMetadataStoreListener;
    private long numberOfNamespaceBundles = 0;

    private final EventLoopGroup acceptorGroup;
    private final EventLoopGroup workerGroup;
    private final OrderedExecutor topicOrderedExecutor;
    // offline topic backlog cache
    private final Map<TopicName, PersistentOfflineTopicStats> offlineTopicStatCache = new ConcurrentHashMap<>();
    private final Map<String, ConfigField> dynamicConfigurationMap;
    private final Map<String, Consumer<?>> configRegisteredListeners = new ConcurrentHashMap<>();
    // Replaces the load manager on each loadManagerClassName change, one change after the other
    private final FutureUtil.Sequencer<Void> loadManagerReplacements = FutureUtil.Sequencer.create();

    private final ConcurrentLinkedQueue<Pair<TopicLoadingContext, LatencyTracer.TracePoint>> pendingTopicLoadingQueue;

    private AuthorizationService authorizationService;
    private final SingleThreadNonConcurrentFixedRateScheduler statsUpdater;

    @Getter
    private final SingleThreadNonConcurrentFixedRateScheduler backlogQuotaChecker;
    private final SingleThreadNonConcurrentFixedRateScheduler subscriptionBacklogAgeChecker;

    protected final AtomicReference<Semaphore> lookupRequestSemaphore;
    @Getter
    private final AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;
    @Getter
    private final TopicListSizeResultCache topicListSizeResultCache;
    @Getter
    private final TopicsPatternCache topicsPatternCache = new TopicsPatternCache();
    protected final AtomicReference<Semaphore> topicLoadRequestSemaphore;

    public static final String TOPIC_LOOKUP_USAGE_METRIC_NAME = "pulsar.broker.request.topic.lookup.concurrent.usage";
    public static final String TOPIC_LOOKUP_LIMIT_METRIC_NAME = "pulsar.broker.request.topic.lookup.concurrent.limit";
    @PulsarDeprecatedMetric(newMetricName = TOPIC_LOOKUP_USAGE_METRIC_NAME)
    private final GaugeWithCallback pendingLookupRequests;
    private final ObservableLongUpDownCounter pendingLookupOperationsCounter;
    private final ObservableLongUpDownCounter pendingLookupOperationsLimitCounter;

    public static final String TOPIC_LOAD_USAGE_METRIC_NAME = "pulsar.broker.topic.load.concurrent.usage";
    public static final String TOPIC_LOAD_LIMIT_METRIC_NAME = "pulsar.broker.topic.load.concurrent.limit";
    @PulsarDeprecatedMetric(newMetricName = TOPIC_LOAD_USAGE_METRIC_NAME)
    private final GaugeWithCallback pendingTopicLoadRequests;
    private final ObservableLongUpDownCounter pendingTopicLoadOperationsCounter;
    private final ObservableLongUpDownCounter pendingTopicLoadOperationsLimitCounter;

    // The pending request gauges are per broker, but PrometheusRegistry.defaultRegistry is per JVM, so only one
    // broker of a JVM can have them registered. This has the gauges that the brokers have registered, by name. A
    // broker looks its names up here instead of letting the registry reject them: register() adds a collector before
    // it checks the name, so a scrape that runs meanwhile gets two gauges of the same name and fails.
    private static final Map<String, GaugeWithCallback> REGISTERED_PENDING_REQUEST_GAUGES = new HashMap<>();

    public static final String CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME = "pulsar.broker.connection.rate_limit.count";
    private final LongCounter rateLimitedConnectionsCounter;
    // Nothing exports exemplars, so the gauge skips the sampling that 1.x gauges do by default.
    @PulsarDeprecatedMetric(newMetricName = CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME)
    @Deprecated
    private static final Gauge throttledConnectionsGauge = Gauge.builder()
            .name("pulsar_broker_throttled_connections")
            .help("Counter of connections throttled because of per-connection limit")
            .withoutExemplars()
            .register();

    private final SingleThreadNonConcurrentFixedRateScheduler inactivityMonitor;
    @Getter
    private final SingleThreadNonConcurrentFixedRateScheduler messageExpiryMonitor;
    private final SingleThreadNonConcurrentFixedRateScheduler compactionMonitor;
    private final SingleThreadNonConcurrentFixedRateScheduler consumedLedgersMonitor;
    @Getter(AccessLevel.NONE)
    private final ConsumedLedgersCheckScheduler consumedLedgersCheckScheduler;
    private SingleThreadNonConcurrentFixedRateScheduler deduplicationSnapshotMonitor;
    /** PIP-483: periodic sweep that writes per-segment load records for auto split/merge. */
    private SingleThreadNonConcurrentFixedRateScheduler segmentLoadReporterMonitor;
    private SegmentLoadReporter segmentLoadReporter;
    @Getter
    private volatile SegmentOwnerMetrics segmentOwnerMetrics;
    private volatile SegmentOwnerState segmentOwnerState;
    protected final PublishRateLimiter brokerPublishRateLimiter;
    private final DispatchRateLimiterFactory dispatchRateLimiterFactory;
    protected volatile DispatchRateLimiter brokerDispatchRateLimiter = null;

    private DistributedIdGenerator producerNameGenerator;

    public static final String PRODUCER_NAME_GENERATOR_PATH = "/counters/producer-name";

    private final BacklogQuotaManager backlogQuotaManager;

    private final int keepAliveIntervalSeconds;
    private final PulsarStats pulsarStats;
    private final AuthenticationService authenticationService;
    private final Clock clock;

    public static final String MANAGED_LEDGER_PATH_ZNODE = "/managed-ledgers";

    private final LongAdder totalUnackedMessages = new LongAdder();
    private final int maxUnackedMessages;
    public final int maxUnackedMsgsPerDispatcher;
    private final AtomicBoolean blockedDispatcherOnHighUnackedMsgs = new AtomicBoolean(false);
    private final Set<AbstractPersistentDispatcherMultipleConsumers> blockedDispatchers = ConcurrentHashMap.newKeySet();
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    @VisibleForTesting
    private final DelayedDeliveryTrackerFactory delayedDeliveryTrackerFactory;
    // InMemoryDelayedDeliveryTrackerFactory is for the purpose of
    // fallback if recover BucketDelayedDeliveryTracker failed.
    private volatile DelayedDeliveryTrackerFactory fallbackDelayedDeliveryTrackerFactory;
    private final ServerBootstrap defaultServerBootstrap;
    private final List<Pair<String, EventLoopGroup>> protocolHandlersWorkerGroups = new ArrayList<>();

    @Getter
    private final BundlesQuotas bundlesQuotas;

    @Getter
    private volatile org.apache.pulsar.broker.service.scalable.ScalableTopicService scalableTopicService;

    @Getter
    private final ScalableTopicMetrics scalableTopicMetrics;

    private PulsarChannelInitializer.Factory pulsarChannelInitFactory = PulsarChannelInitializer.DEFAULT_FACTORY;

    private final List<Channel> listenChannels = new ArrayList<>(2);
    private final ChannelGroup acceptedConnections =
            new DefaultChannelGroup("broker-connections", GlobalEventExecutor.INSTANCE, true);
    // PIP-478: the channel initializers that own a PulsarTlsFactory (new-SPI TLS path); closed on shutdown.
    private final List<PulsarChannelInitializer> pulsarChannelInitializers = new ArrayList<>(2);
    private Channel listenChannel;
    private Channel listenChannelTls;

    @Getter(AccessLevel.PACKAGE)
    private volatile RequestFrameMemoryController requestFrameMemoryController;

    private BrokerInterceptor interceptor;
    private final EntryFilterProvider entryFilterProvider;
    private static final long REPLACED_ENTRY_FILTERS_CLOSE_DELAY_SECONDS = 60;
    private final Object entryFilterUpdateLock = new Object();
    private TopicFactory topicFactory;

    private Set<BrokerEntryMetadataInterceptor> brokerEntryMetadataInterceptors;
    private Set<ManagedLedgerPayloadProcessor> brokerEntryPayloadProcessors;

    private final TopicEventsDispatcher topicEventsDispatcher = new TopicEventsDispatcher();
    private volatile boolean unloaded = false;
    // set when the broker starts shutting down, so that topic loads waiting for a permit are failed
    private volatile boolean pendingTopicLoadsRejected = false;

    // semaphore for limiting the concurrency of ledger deletion at broker level,
    // thus all managed ledgers sharing the same semaphore
    private final Semaphore ledgerDeletionSemaphore;

    private final ExecutorProvider ledgerDeletionExecutorProvider;

    public BrokerService(PulsarService pulsar, EventLoopGroup eventLoopGroup) throws Exception {
        this.pulsar = pulsar;
        this.clock = pulsar.getClock();
        this.dynamicConfigurationMap = prepareDynamicConfigurationMap();
        this.brokerPublishRateLimiter = new PublishRateLimiterImpl(pulsar.getMonotonicClock(), producer -> {
            producer.getCnx().getThrottleTracker().markThrottled(
                    ServerCnxThrottleTracker.ThrottleType.BrokerPublishRate);
        }, producer -> {
            producer.getCnx().getThrottleTracker().unmarkThrottled(
                    ServerCnxThrottleTracker.ThrottleType.BrokerPublishRate);
        });
        this.dispatchRateLimiterFactory = createDispatchRateLimiterFactory(pulsar.getConfig());
        this.managedLedgerStorage = pulsar.getManagedLedgerStorage();
        this.keepAliveIntervalSeconds = pulsar.getConfiguration().getKeepAliveIntervalSeconds();
        this.pendingTopicLoadingQueue = Queues.newConcurrentLinkedQueue();
        this.pulsarStats = new PulsarStats(pulsar);
        this.scalableTopicMetrics = new ScalableTopicMetrics(pulsar.getOpenTelemetry().getMeter(),
                pulsar.getConfiguration().getClusterName());

        this.topicOrderedExecutor = OrderedExecutor.newBuilder()
                .numThreads(pulsar.getConfiguration().getTopicOrderedExecutorThreadNum())
                .name("broker-topic-workers").build();
        final DefaultThreadFactory acceptorThreadFactory =
                new ExecutorProvider.ExtendedThreadFactory("pulsar-acceptor");

        this.acceptorGroup = EventLoopUtil.newEventLoopGroup(
                pulsar.getConfiguration().getNumAcceptorThreads(), false, acceptorThreadFactory);
        this.workerGroup = eventLoopGroup;

        this.statsUpdater = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-stats-updater");
        this.authenticationService = new AuthenticationService(pulsar.getConfiguration(),
                pulsar.getOpenTelemetry().getOpenTelemetry());
        this.authorizationService = new AuthorizationService(
                pulsar.getConfiguration(), pulsar().getPulsarResources(),
                authenticationService);
        this.entryFilterProvider = new EntryFilterProvider(pulsar.getConfiguration());

        cancelLocalMetadataStoreListener =
                pulsar.getLocalMetadataStore().registerCancellableListener(this::handleMetadataChanges);
        if (pulsar.getConfigurationMetadataStore() != pulsar.getLocalMetadataStore()) {
            cancelConfigurationMetadataStoreListener =
                    pulsar.getConfigurationMetadataStore().registerCancellableListener(this::handleMetadataChanges);
        } else {
            cancelConfigurationMetadataStoreListener = () -> { };
        }

        this.inactivityMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-inactivity-monitor");
        this.messageExpiryMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-msg-expiry-monitor");
        this.compactionMonitor = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-compaction-monitor");
        this.consumedLedgersMonitor =
                new SingleThreadNonConcurrentFixedRateScheduler("pulsar-consumed-ledgers-monitor");
        this.consumedLedgersCheckScheduler = new ConsumedLedgersCheckScheduler(topics);
        this.backlogQuotaManager = new BacklogQuotaManager(pulsar);
        this.backlogQuotaChecker = new SingleThreadNonConcurrentFixedRateScheduler("pulsar-backlog-quota-checker");
        this.subscriptionBacklogAgeChecker =
                new SingleThreadNonConcurrentFixedRateScheduler("pulsar-subscription-backlog-age-checker");
        this.topicFactory = createPersistentTopicFactory();
        // update dynamic configuration and register-listener
        updateConfigurationAndRegisterListeners();
        this.lookupRequestSemaphore = new AtomicReference<>(
                new Semaphore(pulsar.getConfiguration().getMaxConcurrentLookupRequest(), false));
        // Initialize topic list memory limiter
        this.maxTopicListInFlightLimiter = new TopicListMemoryLimiter(
                PrometheusRegistry.defaultRegistry, "pulsar_broker_", pulsar.getOpenTelemetry().getMeter(),
                pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L,
                pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizePermitsAcquireQueueSize(),
                pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizePermitsAcquireTimeoutMillis(),
                pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizeMB() * 1024L * 1024L,
                pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizePermitsAcquireQueueSize(),
                pulsar.getConfiguration().getMaxTopicListInFlightDirectMemSizePermitsAcquireTimeoutMillis());
        AsyncSemaphore topicListHeapLimiter =
                maxTopicListInFlightLimiter.getLimiter(AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY);
        this.topicListSizeResultCache = new TopicListSizeResultCache(
                pulsar.getConfiguration().getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L,
                () -> topicListHeapLimiter.getQueueSize() == 0 && topicListHeapLimiter.getAcquiredPermits() == 0);
        this.topicLoadRequestSemaphore = new AtomicReference<>(
                new Semaphore(pulsar.getConfiguration().getMaxConcurrentTopicLoadRequest(), false));
        if (pulsar.getConfiguration().getMaxUnackedMessagesPerBroker() > 0
                && pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked() > 0.0) {
            this.maxUnackedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerBroker();
            this.maxUnackedMsgsPerDispatcher = (int) (maxUnackedMessages
                    * pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked());
            log.info()
                    .attr("maxUnackedMessages", maxUnackedMessages)
                    .attr("maxUnackedMsgsPerDispatcher", maxUnackedMsgsPerDispatcher)
                    .log("Enabling per-broker unack-message limit and dispatcher-limit on blocked-broker");
            // block misbehaving dispatcher by checking periodically
            pulsar.getExecutor().scheduleAtFixedRate(this::checkUnAckMessageDispatching,
                    600, 30, TimeUnit.SECONDS);
        } else {
            this.maxUnackedMessages = 0;
            this.maxUnackedMsgsPerDispatcher = 0;
            log.info()
                    .attr("maxUnackedMessagesPerSubscriptionOnBrokerBlocked",
                            pulsar.getConfiguration().getMaxUnackedMessagesPerSubscriptionOnBrokerBlocked())
                    .log("Disabling per broker unack-msg blocking due invalid"
                            + "unAckMsgSubscriptionPercentageLimitOnBrokerBlocked");
        }

        this.delayedDeliveryTrackerFactory = DelayedDeliveryTrackerLoader
                .loadDelayedDeliveryTrackerFactory(pulsar);

        this.defaultServerBootstrap = defaultServerBootstrap();

        this.pendingLookupRequests = registerGaugeUnlessNameIsTaken(
                "pulsar_broker_lookup_pending_requests", this::getPendingLookupRequest);
        this.pendingLookupOperationsCounter = pulsar.getOpenTelemetry().getMeter()
                .upDownCounterBuilder(TOPIC_LOOKUP_USAGE_METRIC_NAME)
                .setDescription("The number of pending lookup operations in the broker. "
                        + "When it reaches threshold \"maxConcurrentLookupRequest\" defined in broker.conf, "
                        + "new requests are rejected.")
                .setUnit("{operation}")
                .buildWithCallback(measurement -> measurement.record(getPendingLookupRequest()));
        this.pendingLookupOperationsLimitCounter = pulsar.getOpenTelemetry().getMeter()
                .upDownCounterBuilder(TOPIC_LOOKUP_LIMIT_METRIC_NAME)
                .setDescription("The maximum number of pending lookup operations in the broker. "
                        + "Equal to \"maxConcurrentLookupRequest\" defined in broker.conf.")
                .setUnit("{operation}")
                .buildWithCallback(
                        measurement -> measurement.record(pulsar.getConfig().getMaxConcurrentLookupRequest()));

        this.pendingTopicLoadRequests = registerGaugeUnlessNameIsTaken(
                "pulsar_broker_topic_load_pending_requests", this::getPendingTopicLoadRequests);
        this.pendingTopicLoadOperationsCounter = pulsar.getOpenTelemetry().getMeter()
                .upDownCounterBuilder(TOPIC_LOAD_USAGE_METRIC_NAME)
                .setDescription("The number of pending topic load operations in the broker. "
                        + "When it reaches threshold \"maxConcurrentTopicLoadRequest\" defined in broker.conf, "
                        + "new requests are rejected.")
                .setUnit("{operation}")
                .buildWithCallback(measurement -> measurement.record(getPendingTopicLoadRequests()));
        this.pendingTopicLoadOperationsLimitCounter = pulsar.getOpenTelemetry().getMeter()
                .upDownCounterBuilder(TOPIC_LOAD_LIMIT_METRIC_NAME)
                .setDescription("The maximum number of pending topic load operations in the broker. "
                        + "Equal to \"maxConcurrentTopicLoadRequest\" defined in broker.conf.")
                .setUnit("{operation}")
                .buildWithCallback(
                        measurement -> measurement.record(pulsar.getConfig().getMaxConcurrentTopicLoadRequest()));

        this.rateLimitedConnectionsCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(BrokerService.CONNECTION_RATE_LIMIT_COUNT_METRIC_NAME)
                .setDescription("The number of times a connection has been rate limited.")
                .setUnit("{operation}")
                .build();

        this.brokerEntryMetadataInterceptors = BrokerEntryMetadataUtils
                .loadBrokerEntryMetadataInterceptors(pulsar.getConfiguration().getBrokerEntryMetadataInterceptors(),
                        BrokerService.class.getClassLoader());

        this.brokerEntryPayloadProcessors = BrokerEntryMetadataUtils.loadInterceptors(pulsar.getConfiguration()
                        .getBrokerEntryPayloadProcessors(), BrokerService.class.getClassLoader());

        this.bundlesQuotas = new BundlesQuotas(pulsar);
        if (pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests() > 0) {
            log.info()
                    .attr("managedLedgerDeleteMaxConcurrentRequests",
                            pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests())
                    .log("Setting managed ledger deletion max concurrent requests to");
            this.ledgerDeletionSemaphore = new Semaphore(
                    pulsar.getConfiguration().getManagedLedgerDeleteMaxConcurrentRequests());
            this.ledgerDeletionExecutorProvider = new ExecutorProvider(1, "pulsar-ledger-deletion");
        } else {
            this.ledgerDeletionSemaphore = null;
            this.ledgerDeletionExecutorProvider = null;
        }
    }

    protected DispatchRateLimiterFactory createDispatchRateLimiterFactory(ServiceConfiguration config)
            throws Exception {
        String dispatchRateLimiterFactoryClassName = config.getDispatchRateLimiterFactoryClassName();
        if (isNotBlank(dispatchRateLimiterFactoryClassName)) {
            try {
                return (DispatchRateLimiterFactory) Class.forName(dispatchRateLimiterFactoryClassName)
                        .getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                log.warn()
                        .attr("dispatchRateLimiterFactoryClassName", dispatchRateLimiterFactoryClassName)
                        .exception(e)
                        .log("Failed to initialize dispatch rate limiter factory class");
                throw e;
            }
        } else {
            return new DispatchRateLimiterFactoryClassic();
        }
    }

    private int getPendingLookupRequest() {
        return pulsar.getConfig().getMaxConcurrentLookupRequest() - lookupRequestSemaphore.get().availablePermits();
    }

    private int getPendingTopicLoadRequests() {
        return pulsar.getConfig().getMaxConcurrentTopicLoadRequest()
                - topicLoadRequestSemaphore.get().availablePermits();
    }

    private static GaugeWithCallback registerGaugeUnlessNameIsTaken(String name, IntSupplier currentValue) {
        GaugeWithCallback gauge = GaugeWithCallback.builder()
                .name(name)
                .help("-")
                .callback(callback -> callback.call(currentValue.getAsInt()))
                .build();
        synchronized (REGISTERED_PENDING_REQUEST_GAUGES) {
            if (REGISTERED_PENDING_REQUEST_GAUGES.containsKey(name)) {
                log.debug().attr("gauge", name).log("Prometheus gauge is already registered by another broker");
                return gauge;
            }
            try {
                PrometheusRegistry.defaultRegistry.register(gauge);
                REGISTERED_PENDING_REQUEST_GAUGES.put(name, gauge);
            } catch (IllegalArgumentException nameIsTaken) {
                log.debug().attr("gauge", name).exceptionMessage(nameIsTaken)
                        .log("Prometheus gauge is already registered");
            }
        }
        return gauge;
    }

    private static void unregisterGaugeIfRegistered(GaugeWithCallback gauge) {
        synchronized (REGISTERED_PENDING_REQUEST_GAUGES) {
            if (REGISTERED_PENDING_REQUEST_GAUGES.values().remove(gauge)) {
                PrometheusRegistry.defaultRegistry.unregister(gauge);
            }
        }
    }

    public void addTopicEventListener(TopicEventsListener... listeners) {
        topicEventsDispatcher.addTopicEventListener(listeners);
        topics.keySet().forEach(topic ->
                TopicEventsDispatcher.notify(listeners, topic, TopicEvent.LOAD, EventStage.SUCCESS, null));
    }

    public void removeTopicEventListener(TopicEventsListener... listeners) {
        topicEventsDispatcher.removeTopicEventListener(listeners);
    }

    // This call is used for starting additional protocol handlers
    public void startProtocolHandlers(
        Map<String, Map<InetSocketAddress, ChannelInitializer<SocketChannel>>> protocolHandlers) {

        protocolHandlers.forEach((protocol, initializers) -> {
            initializers.forEach((address, initializer) -> {
                try {
                    startProtocolHandler(protocol, address, initializer);
                } catch (IOException e) {
                    log.error().exceptionMessage(e).log("");
                    throw new RuntimeException(e.getMessage(), e.getCause());
                }
            });
        });
    }

    private void startProtocolHandler(String protocol,
                                      SocketAddress address,
                                      ChannelInitializer<SocketChannel> initializer) throws IOException {

        ServiceConfiguration configuration = pulsar.getConfiguration();
        boolean useSeparateThreadPool = configuration.isUseSeparateThreadPoolForProtocolHandlers();
        ServerBootstrap bootstrap;
        if (useSeparateThreadPool) {
            bootstrap = new ServerBootstrap();
            bootstrap.option(ChannelOption.SO_REUSEADDR, true);
            bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
            bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
            bootstrap.childOption(ChannelOption.RECVBUF_ALLOCATOR,
                    new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));
            EventLoopUtil.enableTriggeredMode(bootstrap);
            DefaultThreadFactory defaultThreadFactory =
                    new ExecutorProvider.ExtendedThreadFactory("pulsar-ph-" + protocol);
            EventLoopGroup dedicatedWorkerGroup =
                    EventLoopUtil.newEventLoopGroup(configuration.getNumIOThreads(), false, defaultThreadFactory);
            bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(dedicatedWorkerGroup));
            protocolHandlersWorkerGroups.add(Pair.of(protocol, dedicatedWorkerGroup));
            bootstrap.group(this.acceptorGroup, dedicatedWorkerGroup);
        } else {
            bootstrap = defaultServerBootstrap.clone();
        }
        bootstrap.childHandler(trackAcceptedConnections(initializer));
        try {
            listenChannels.add(bootstrap.bind(address).sync().channel());
        } catch (Exception e) {
            throw new IOException("Failed to bind protocol `" + protocol + "` on " + address, e);
        }
        log.info().attr("protocol", protocol).attr("address", address).log("Successfully bind protocol `` on");
    }

    private ServerBootstrap defaultServerBootstrap() {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.option(ChannelOption.SO_REUSEADDR, true);
        bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
        bootstrap.group(acceptorGroup, workerGroup);
        bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
        bootstrap.childOption(ChannelOption.RECVBUF_ALLOCATOR,
            new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));
        bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(workerGroup));
        EventLoopUtil.enableTriggeredMode(bootstrap);
        return bootstrap;
    }

    public Map<String, TopicStatsImpl> getTopicStats(NamespaceBundle bundle) {
        final var topicMap = multiLayerTopicsMap.computeIfAbsent(bundle.getNamespaceObject().toString(),
                __ -> new ConcurrentHashMap<>()).computeIfAbsent(bundle.toString(), __ -> new ConcurrentHashMap<>());

        Map<String, TopicStatsImpl> topicStatsMap = new HashMap<>();
        topicMap.forEach((name, topic) -> {
            topicStatsMap.put(name,
                    topic.getStats(false, false, false));
        });
        return topicStatsMap;
    }

    @SuppressWarnings("deprecation")
    public void start() throws Exception {
        this.producerNameGenerator = new DistributedIdGenerator(pulsar.getCoordinationService(),
                PRODUCER_NAME_GENERATOR_PATH, pulsar.getConfiguration().getClusterName());

        // Initialize scalable topic service
        var scalableTopicResources = pulsar.getPulsarResources().getScalableTopicResources();
        if (pulsar.getConfiguration().isScalableTopicsEnabled() && scalableTopicResources != null) {
            this.scalableTopicService = new org.apache.pulsar.broker.service.scalable.ScalableTopicService(
                    this, scalableTopicResources, pulsar.getCoordinationService());
            this.scalableTopicService.start();
            this.segmentOwnerState = new SegmentOwnerState(this, scalableTopicResources);
            this.segmentOwnerMetrics = new SegmentOwnerMetrics(pulsar.getOpenTelemetry().getMeter(),
                    pulsar.getConfiguration().getClusterName(), segmentOwnerState);
            this.segmentOwnerState.start();
        }

        ServiceConfiguration serviceConfig = pulsar.getConfiguration();
        List<BindAddress> bindAddresses = BindAddressValidator.validateBindAddresses(serviceConfig,
                Arrays.asList("pulsar", "pulsar+ssl"));
        String internalListenerName = serviceConfig.getInternalListenerName();

        // create a channel for each bind address
        if (bindAddresses.size() == 0) {
            throw new IllegalArgumentException("At least one broker bind address must be configured");
        }
        if (serviceConfig.getInProgressRequestFrameMemoryLimitEnabled() != RequestFrameMemoryMode.DISABLED) {
            var managers = managedLedgerStorage.getStorageClasses().stream()
                    .map(storage -> storage.getManagedLedgerFactory().getEntryCacheManager())
                    .filter(RangeEntryCacheManagerImpl.class::isInstance)
                    .map(RangeEntryCacheManagerImpl.class::cast).distinct().toList();
            var telemetry = pulsar.getOpenTelemetry();
            requestFrameMemoryController = RequestFrameMemoryController.create(
                    serviceConfig.getInProgressRequestFrameMemoryLimitEnabled(),
                    serviceConfig::getMaxMessagePublishBufferSizeInMB, telemetry.getMeter(),
                    this::notifyRequestMemoryChanged,
                    () -> managers.forEach(RangeEntryCacheManagerImpl::clearSharedPublishEntries));
            managers.forEach(manager -> manager.setMarkSharedPublishEntries(true));
            requestFrameMemoryController.start(telemetry.getPrometheusMetrics());
        }
        for (BindAddress a : bindAddresses) {
            InetSocketAddress addr = new InetSocketAddress(a.getAddress().getHost(), a.getAddress().getPort());
            boolean isTls = "pulsar+ssl".equals(a.getAddress().getScheme());
            PulsarChannelInitializer.PulsarChannelOptions opts = PulsarChannelInitializer.PulsarChannelOptions.builder()
                            .enableTLS(isTls)
                            .listenerName(a.getListenerName())
                            .defaultBinding(isLegacyPortBinding(serviceConfig, a)).build();

            ServerBootstrap b = defaultServerBootstrap.clone();
            PulsarChannelInitializer channelInitializer =
                    pulsarChannelInitFactory.newPulsarChannelInitializer(pulsar, opts);
            pulsarChannelInitializers.add(channelInitializer);
            b.childHandler(trackAcceptedConnections(channelInitializer));
            try {
                Channel ch = b.bind(addr).sync().channel();
                listenChannels.add(ch);

                // identify the primary channel. Note that the legacy bindings appear first and have no listener.
                if (StringUtils.isBlank(a.getListenerName())
                        || StringUtils.equalsIgnoreCase(a.getListenerName(), internalListenerName)) {
                    if (this.listenChannel == null && !isTls) {
                        this.listenChannel = ch;
                    }
                    if (this.listenChannelTls == null && isTls) {
                        this.listenChannelTls = ch;
                    }
                }

                log.info()
                        .attr("localAddress", ch.localAddress())
                        .attr("tls", isTls ? SslContext.defaultServerProvider().toString() : "(none)")
                        .attr("listener", StringUtils.defaultString(a.getListenerName(), "(none)"))
                        .log("Started Pulsar Broker service");
            } catch (Exception e) {
                throw new IOException("Failed to bind Pulsar broker on " + addr, e);
            }
        }

        // start other housekeeping functions
        this.startStatsUpdater(
                serviceConfig.getStatsUpdateInitialDelayInSecs(),
                serviceConfig.getStatsUpdateFrequencyInSecs());
        this.initializeHealthChecker();
        this.startInactivityMonitor();
        this.startMessageExpiryMonitor();
        this.startCompactionMonitor();
        this.startConsumedLedgersMonitor();
        this.startBacklogQuotaChecker();
        this.startSubscriptionBacklogAgeChecker();
        this.updateBrokerPublisherThrottlingMaxRate();
        this.updateBrokerDispatchThrottlingMaxRate();
        this.startCheckReplicationPolicies();
        this.startDeduplicationSnapshotMonitor();
        this.startSegmentLoadReporter();
        this.startClearInvalidateTopicNameCacheTask();
    }

    private static boolean isLegacyPortBinding(ServiceConfiguration config, BindAddress bindAddress) {
        String internalListenerName = StringUtils.defaultIfBlank(config.getInternalListenerName(),
                ServiceConfiguration.DEFAULT_INTERNAL_LISTENER_NAME);
        if (!StringUtils.equals(bindAddress.getListenerName(), internalListenerName)) {
            return false;
        }
        URI address = bindAddress.getAddress();
        if (config.getBrokerServicePort().isPresent()) {
            URI legacy = URI.create(ServiceConfigurationUtils.brokerUrl(config.getBindAddress(),
                    config.getBrokerServicePort().get()));
            if (legacy.equals(address)) {
                return true;
            }
        }
        if (config.getBrokerServicePortTls().isPresent()) {
            URI legacy = URI.create(ServiceConfigurationUtils.brokerUrlTls(config.getBindAddress(),
                    config.getBrokerServicePortTls().get()));
            return legacy.equals(address);
        }
        return false;
    }


    /**
     * Start the periodic per-segment load reporter (PIP-483). On each tick this broker sweeps
     * the {@code segment://} topics it currently hosts, computes their ingest/dispatch rates,
     * and writes a {@link SegmentLoadStats} record to the metadata store — but only when a rate
     * changed materially since the last write (see {@link SegmentLoadReporter}). The controller
     * leader reads these records to drive auto split/merge.
     */
    protected void startSegmentLoadReporter() {
        ServiceConfiguration conf = pulsar().getConfiguration();
        if (!conf.isScalableTopicsEnabled()) {
            return;
        }
        var resources = pulsar().getPulsarResources().getScalableTopicResources();
        if (resources == null) {
            return;
        }
        int interval = conf.getScalableTopicLoadReportIntervalSeconds();
        if (interval <= 0) {
            return;
        }
        this.segmentLoadReporter = new SegmentLoadReporter(resources,
                () -> pulsar().getConfiguration().getScalableTopicLoadReportRateChangeThreshold(), segmentOwnerMetrics);
        this.segmentLoadReporterMonitor =
                new SingleThreadNonConcurrentFixedRateScheduler("scalable-segment-load-reporter");
        segmentLoadReporterMonitor.scheduleAtFixedRateNonConcurrently(
                () -> forEachTopic(this::reportSegmentLoad), interval, interval, TimeUnit.SECONDS);
    }

    @VisibleForTesting
    public void runSegmentLoadReportOnceForTest() {
        forEachTopic(this::reportSegmentLoad);
    }

    private void reportSegmentLoad(Topic topic) {
        SegmentLoadReporter reporter = this.segmentLoadReporter;
        if (reporter == null) {
            return;
        }
        TopicName topicName = TopicName.get(topic.getName());
        if (topicName.getDomain() != TopicDomain.segment) {
            return;
        }
        try {
            TopicName parent = SegmentTopicName.getParentTopicName(topicName);
            long segmentId = SegmentTopicName.getSegmentId(topicName);
            var stats = topic.getStats(SCALAR_STATS_OPTIONS);
            SegmentLoadStats load = new SegmentLoadStats(
                    stats.msgRateIn, stats.msgThroughputIn, stats.msgRateOut, stats.msgThroughputOut);
            reporter.reportIfChanged(parent, segmentId, load).exceptionally(ex -> {
                log.debug().attr("segment", topicName).exceptionMessage(ex)
                        .log("Failed to report segment load");
                return null;
            });
        } catch (Exception e) {
            recordSegmentLoadReport(LoadReportResult.FAILED);
            log.debug().attr("segment", topicName).exceptionMessage(e)
                    .log("Failed to sample segment load");
        }
    }

    private void recordSegmentLoadReport(LoadReportResult result) {
        SegmentOwnerMetrics metrics = segmentOwnerMetrics;
        if (metrics != null) {
            metrics.recordLoadReport(result);
        }
    }

    protected void startClearInvalidateTopicNameCacheTask() {
        final int maxSecondsToClearTopicNameCache = pulsar.getConfiguration().getMaxSecondsToClearTopicNameCache();
        inactivityMonitor.scheduleAtFixedRateNonConcurrently(
            () -> TopicName.clearIfReachedMaxCapacity(pulsar.getConfiguration().getTopicNameCacheMaxCapacity()),
            maxSecondsToClearTopicNameCache,
            maxSecondsToClearTopicNameCache,
            TimeUnit.SECONDS);
    }

    protected void startStatsUpdater(int statsUpdateInitialDelayInSecs, int statsUpdateFrequencyInSecs) {
        statsUpdater.scheduleAtFixedRateNonConcurrently(this::updateRates,
            statsUpdateInitialDelayInSecs, statsUpdateFrequencyInSecs, TimeUnit.SECONDS);

        // Ensure the broker starts up with initial stats
        updateRates();
    }

    protected void initializeHealthChecker() {
        ServiceConfiguration config = pulsar().getConfiguration();
        if (config.getHealthCheckMetricsUpdateTimeInSeconds() > 0) {
            int interval = config.getHealthCheckMetricsUpdateTimeInSeconds();
            statsUpdater.scheduleAtFixedRateNonConcurrently(this::checkHealth,
                    interval, interval, TimeUnit.SECONDS);
        }
    }

    public CompletableFuture<Void> checkHealth() {
        if (!pulsar().isRunning()) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().runHealthCheck(null).thenAccept(__ -> {
            this.pulsarStats.getBrokerOperabilityMetrics().recordHealthCheckStatusSuccess();
        }).exceptionally(ex -> {
            this.pulsarStats.getBrokerOperabilityMetrics().recordHealthCheckStatusFail();
            return null;
        });
    }

    protected void startDeduplicationSnapshotMonitor() {
        // We do not know whether users will enable deduplication on namespace level/topic level or not, so keep this
        // scheduled task runs.
        int interval = pulsar().getConfiguration().getBrokerDeduplicationSnapshotFrequencyInSeconds();
        if (interval > 0) {
            this.deduplicationSnapshotMonitor =
                    new SingleThreadNonConcurrentFixedRateScheduler("deduplication-snapshot-monitor");
            deduplicationSnapshotMonitor.scheduleAtFixedRateNonConcurrently(() -> forEachTopic(
                    Topic::checkDeduplicationSnapshot)
                    , interval, interval, TimeUnit.SECONDS);
        }
    }

    protected void startInactivityMonitor() {
        ServiceConfiguration config = pulsar().getConfiguration();
        // Scheduled even when both are disabled: brokerDeleteInactiveTopicsEnabled and
        // brokerCloseInactiveTopicsEnabled are dynamic, so they are checked on every run.
        int gcInterval = config.getBrokerDeleteInactiveTopicsFrequencySeconds();
        inactivityMonitor.scheduleAtFixedRateNonConcurrently(() -> {
            if (isInactiveTopicGCEnabled()) {
                checkGC();
            }
        }, gcInterval, gcInterval, TimeUnit.SECONDS);
        if (pulsar().getConfig().getBrokerReplicationInactiveThresholdSeconds() > 0) {
            inactivityMonitor.scheduleAtFixedRateNonConcurrently(() -> {
                if (isInactiveTopicGCEnabled()) {
                    checkInactiveReplication();
                }
            }, gcInterval, gcInterval, TimeUnit.SECONDS);
        }

        // Deduplication info checker
        long duplicationCheckerIntervalInSeconds = TimeUnit.MINUTES
                .toSeconds(pulsar().getConfiguration().getBrokerDeduplicationProducerInactivityTimeoutMinutes()) / 3;
        inactivityMonitor.scheduleAtFixedRateNonConcurrently(this::checkMessageDeduplicationInfo,
                duplicationCheckerIntervalInSeconds,
                duplicationCheckerIntervalInSeconds, TimeUnit.SECONDS);

        // Inactive subscriber checker
        if (pulsar().getConfiguration().getSubscriptionExpiryCheckIntervalInMinutes() > 0) {
            long subscriptionExpiryCheckIntervalInSeconds =
                    TimeUnit.MINUTES.toSeconds(pulsar().getConfiguration()
                            .getSubscriptionExpiryCheckIntervalInMinutes());
            inactivityMonitor.scheduleAtFixedRateNonConcurrently(this::checkInactiveSubscriptions,
                    subscriptionExpiryCheckIntervalInSeconds,
                    subscriptionExpiryCheckIntervalInSeconds, TimeUnit.SECONDS);
        }

        // check cluster migration
        int interval = pulsar().getConfiguration().getClusterMigrationCheckDurationSeconds();
        if (interval > 0) {
            inactivityMonitor.scheduleAtFixedRateNonConcurrently(() -> checkClusterMigration(), interval, interval,
                    TimeUnit.SECONDS);
        }
    }

    private boolean isInactiveTopicGCEnabled() {
        ServiceConfiguration config = pulsar().getConfiguration();
        return config.isBrokerDeleteInactiveTopicsEnabled() || config.isBrokerCloseInactiveTopicsEnabled();
    }

    protected void startMessageExpiryMonitor() {
        int interval = pulsar().getConfiguration().getMessageExpiryCheckIntervalInMinutes();
        messageExpiryMonitor.scheduleAtFixedRateNonConcurrently(this::checkMessageExpiry, interval, interval,
                TimeUnit.MINUTES);
    }

    protected void startCheckReplicationPolicies() {
        int interval = pulsar.getConfig().getReplicationPolicyCheckDurationSeconds();
        if (interval > 0) {
            messageExpiryMonitor.scheduleAtFixedRateNonConcurrently(this::checkReplicationPolicies, interval,
                    interval, TimeUnit.SECONDS);
        }
    }

    protected void startCompactionMonitor() {
        int interval = pulsar().getConfiguration().getBrokerServiceCompactionMonitorIntervalInSeconds();
        if (interval > 0) {
            compactionMonitor.scheduleAtFixedRateNonConcurrently(this::checkCompaction,
                    interval, interval, TimeUnit.SECONDS);
        }
    }

    protected void startConsumedLedgersMonitor() {
        int interval = pulsar().getConfiguration().getRetentionCheckIntervalInSeconds();
        if (interval > 0) {
            consumedLedgersCheckScheduler.start(getConsumedLedgersMonitor(), Duration.ofSeconds(interval));
        }
    }

    protected void startBacklogQuotaChecker() {
        if (pulsar().getConfiguration().isBacklogQuotaCheckEnabled()) {
            final int interval = pulsar().getConfiguration().getBacklogQuotaCheckIntervalInSeconds();
            log.info()
                    .attr("intervalSeconds", interval)
                    .log("Scheduling a thread to check backlog quota in background");
            backlogQuotaChecker.scheduleAtFixedRateNonConcurrently(this::monitorBacklogQuota, interval, interval,
                    TimeUnit.SECONDS);
        } else {
            log.info("Backlog quota check monitoring is disabled");
        }

    }

    protected void startSubscriptionBacklogAgeChecker() {
        if (pulsar().getConfiguration().isExposeSubscriptionBacklogAgeInPrometheus()) {
            final int interval = pulsar().getConfiguration().getBacklogQuotaCheckIntervalInSeconds();
            log.info()
                    .attr("intervalSeconds", interval)
                    .log("Scheduling a thread to refresh subscription backlog age in background");
            subscriptionBacklogAgeChecker.scheduleAtFixedRateNonConcurrently(
                    catchingAndLoggingThrowables(() -> refreshSubscriptionBacklogAge().join()), interval, interval,
                    TimeUnit.SECONDS);
        } else {
            log.info("Subscription backlog age monitoring is disabled");
        }
    }

    public void close() throws IOException {
        try {
            closeAsync().get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException) {
                throw (IOException) e.getCause();
            } else {
                throw new PulsarServerException(e.getCause());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public CompletableFuture<Void> closeAndRemoveReplicationClient(String clusterName) {
        List<CompletableFuture<Void>> futures = new ArrayList<>((int) topics.size());
        topics.forEach((__, future) -> {
            CompletableFuture<Void> f = new CompletableFuture<>();
            futures.add(f);
            future.whenComplete((ot, ex) -> {
                if (ex == null && ot != null && ot.isPresent()) {
                    Replicator r = ot.get().getReplicators().get(clusterName);
                    if (r != null && r.isConnected()) {
                        r.terminate().whenComplete((v, e) -> f.complete(null));
                        return;
                    }
                }
                f.complete(null);
            });
        });

        return FutureUtil.waitForAll(futures).thenCompose(__ -> {
            PulsarClient client = replicationClients.remove(clusterName);
            if (client == null) {
                return CompletableFuture.completedFuture(null);
            }
            return client.closeAsync();
        }).thenCompose(__ -> {
            PulsarAdmin pulsarAdmin = clusterAdmins.remove(clusterName);
            if (pulsarAdmin != null) {
                pulsarAdmin.close();
            }
            return CompletableFuture.completedFuture(null);
        });
    }

    public CompletableFuture<Void> closeAsync() {
        try {
            log.info("Shutting down Pulsar Broker service");
            if (scalableTopicService != null) {
                scalableTopicService.stopControllerOwnerChecks();
            }
            var requestMemoryStopped = requestFrameMemoryController == null
                    ? CompletableFuture.<Void>completedFuture(null)
                    : requestFrameMemoryController.closeAsync();
            consumedLedgersCheckScheduler.close();

            // shutdown executor for ledger deletion
            if (ledgerDeletionExecutorProvider != null) {
                log.info("Shutting down executor for ledger deletion...");
                ledgerDeletionExecutorProvider.shutdownNow();
            }

            // unregister non-static metrics collectors
            unregisterGaugeIfRegistered(pendingTopicLoadRequests);
            unregisterGaugeIfRegistered(pendingLookupRequests);
            if (segmentOwnerMetrics != null) {
                segmentOwnerMetrics.close();
            }
            if (segmentOwnerState != null) {
                segmentOwnerState.close();
            }

            // unloads all namespaces gracefully without disrupting mutually
            unloadNamespaceBundlesGracefully();

            // close replication clients
            replicationClients.forEach((cluster, client) -> {
                try {
                    client.shutdown();
                } catch (Exception e) {
                    log.warn().attr("cluster", cluster).exception(e).log("Error shutting down repl client for cluster");
                }
            });

            // close replication admins
            clusterAdmins.forEach((cluster, admin) -> {
                try {
                    admin.close();
                } catch (Exception e) {
                    log.warn().attr("cluster", cluster).exception(e).log("Error shutting down repl admin for cluster");
                }
            });

            //close entry filters
            if (entryFilterProvider != null) {
                entryFilterProvider.close();
            }

            cancelLocalMetadataStoreListener.run();
            cancelConfigurationMetadataStoreListener.run();

            CompletableFuture<CompletableFuture<Void>> cancellableDownstreamFutureReference = new CompletableFuture<>();
            CompletableFuture<Void> shutdownFuture =
                    requestMemoryStopped.thenCompose(__ -> closeListenersAndConnections())
                            .thenCompose(__ -> {
                                // The worker event loops belong to PulsarService, which shuts them down once all the
                                // components using them have closed their channels
                                log.info("Event loops shutting down gracefully...");
                                List<CompletableFuture<?>> shutdownEventLoops = new ArrayList<>();
                                shutdownEventLoops.add(shutdownEventLoopGracefully("acceptor", acceptorGroup));
                                for (final var pair : protocolHandlersWorkerGroups) {
                                    shutdownEventLoops.add(shutdownEventLoopGracefully(pair.getLeft(),
                                            pair.getRight()));
                                }
                                return CompletableFuture.allOf(shutdownEventLoops.toArray(new CompletableFuture[0]));
                            })
                            .handle((v, t) -> {
                                if (t != null) {
                                    log.warn().exception(t).log("Error shutting down event loops gracefully");
                                } else {
                                    log.info("Event loops shutdown completed.");
                                }
                                return null;
                            })
                            .thenComposeAsync(__ -> {
                                log.info("Continuing to second phase in shutdown.");

                                List<CompletableFuture<Void>> asyncCloseFutures = new ArrayList<>();
                                if (scalableTopicService != null) {
                                    scalableTopicService.closeMetrics();
                                }

                                // PIP-478: dispose any PulsarTlsFactory subscriptions held by the listeners.
                                pulsarChannelInitializers.forEach(PulsarChannelInitializer::close);

                                maxTopicListInFlightLimiter.close();

                                if (interceptor != null) {
                                    interceptor.close();
                                    interceptor = null;
                                }

                                try {
                                    authenticationService.close();
                                } catch (IOException e) {
                                    log.warn().exception(e).log("Error in closing authenticationService");
                                }
                                pulsarStats.close();
                                scalableTopicMetrics.close();
                                pendingTopicLoadOperationsCounter.close();
                                pendingLookupOperationsCounter.close();
                                pendingTopicLoadOperationsLimitCounter.close();
                                pendingLookupOperationsLimitCounter.close();
                                try {
                                    delayedDeliveryTrackerFactory.close();
                                    if (fallbackDelayedDeliveryTrackerFactory != null) {
                                        fallbackDelayedDeliveryTrackerFactory.close();
                                    }
                                } catch (Exception e) {
                                    log.warn().exception(e).log("Error in closing delayedDeliveryTrackerFactory");
                                }

                                asyncCloseFutures.add(GracefulExecutorServicesShutdown
                                        .initiate()
                                        .timeout(
                                                Duration.ofMillis(
                                                        (long) (GRACEFUL_SHUTDOWN_TIMEOUT_RATIO_OF_TOTAL_TIMEOUT
                                                                * pulsar.getConfiguration()
                                                                .getBrokerShutdownTimeoutMs())))
                                        .shutdown(
                                                statsUpdater,
                                                inactivityMonitor,
                                                messageExpiryMonitor,
                                                compactionMonitor,
                                                consumedLedgersMonitor,
                                                backlogQuotaChecker,
                                                subscriptionBacklogAgeChecker,
                                                topicOrderedExecutor,
                                                deduplicationSnapshotMonitor,
                                                segmentLoadReporterMonitor)
                                        .handle());

                                CompletableFuture<Void> combined =
                                        FutureUtil.waitForAllAndSupportCancel(asyncCloseFutures);
                                cancellableDownstreamFutureReference.complete(combined);
                                combined.handle((v, t) -> {
                                    if (t == null) {
                                        log.info("Broker service completely shut down");
                                    } else {
                                        if (t instanceof CancellationException) {
                                            log.warn("Broker service didn't complete gracefully. "
                                                    + "Terminating Broker service.");
                                        } else {
                                            log.warn()
                                                    .exception(t)
                                                    .log("Broker service shut down completed with exception");
                                        }
                                    }
                                    return null;
                                });
                                return combined;
                            }, runnable -> {
                                // run the 2nd phase of the shutdown in a separate thread
                                Thread thread = new Thread(runnable);
                                thread.setName("BrokerService-shutdown-phase2");
                                thread.setDaemon(false);
                                thread.start();
                            });
            FutureUtil.whenCancelledOrTimedOut(shutdownFuture, () -> cancellableDownstreamFutureReference
                    .thenAccept(future -> future.cancel(false)));
            return shutdownFuture;
        } catch (Exception e) {
            // A failed shutdown step must not leave this service registered with the metadata stores
            cancelLocalMetadataStoreListener.run();
            cancelConfigurationMetadataStoreListener.run();
            return FutureUtil.failedFuture(e);
        }
    }

    CompletableFuture<Void> shutdownEventLoopGracefully(String name, EventLoopGroup eventLoopGroup) {
        long brokerShutdownTimeoutMs = pulsar.getConfiguration().getBrokerShutdownTimeoutMs();
        long timeout = (long) (GRACEFUL_SHUTDOWN_TIMEOUT_RATIO_OF_TOTAL_TIMEOUT * brokerShutdownTimeoutMs);
        long startNs = System.nanoTime();
        // No quiet period: the channels of these event loops are closed already, and Netty would wait for a quiet
        // period in 100 ms steps
        return NettyFutureUtil.toCompletableFutureVoid(eventLoopGroup.shutdownGracefully(
                0, timeout, MILLISECONDS)
        ).whenComplete((__, e) -> {
            final var elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            if (e == null) {
                log.info().attr("name", name).attr("elapsedMs", elapsedMs).log("Event loop shut down");
            } else {
                log.warn()
                        .attr("name", name)
                        .attr("elapsedMs", elapsedMs)
                        .exceptionMessage(e)
                        .log("Failed to shut down event loop");
            }
        });
    }

    /**
     * Closes the listen channels, so that no more connections are accepted, then the accepted connections, and waits
     * until their pipelines have handled the close.
     */
    private CompletableFuture<Void> closeListenersAndConnections() {
        log.info("Closing listeners and connections...");
        List<CompletableFuture<Void>> listenersClosed = new ArrayList<>(listenChannels.size());
        listenChannels.forEach(ch -> listenersClosed.add(closeChannel(ch)));
        return FutureUtil.waitForAll(listenersClosed).thenCompose(__ -> {
            ChannelGroupFuture connectionsClosed = acceptedConnections.close();
            return NettyFutureUtil.toCompletableFutureVoid(connectionsClosed)
                    .exceptionally(e -> {
                        log.warn().exceptionMessage(e).log("Failed to close some connections");
                        return null;
                    })
                    .thenCompose(___ -> {
                        List<CompletableFuture<Void>> deregistered = new ArrayList<>();
                        connectionsClosed.forEach(future -> deregistered.add(whenDeregistered(future.channel())));
                        return FutureUtil.waitForAll(deregistered);
                    });
        });
    }

    /**
     * Completes once a closed channel is deregistered from its event loop. Netty completes the close future first and
     * then fires channelInactive and deregisters the channel in tasks it queues on the event loop, so this checks
     * again behind them.
     */
    private static CompletableFuture<Void> whenDeregistered(Channel channel) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        Runnable check = new Runnable() {
            @Override
            public void run() {
                if (!channel.isRegistered()) {
                    future.complete(null);
                    return;
                }
                try {
                    channel.eventLoop().execute(this);
                } catch (RejectedExecutionException e) {
                    future.complete(null);
                }
            }
        };
        check.run();
        return future;
    }

    /**
     * Tracks the connections a listener accepts, so that {@link #closeAsync()} closes them before it shuts down the
     * event loops.
     */
    private ChannelInitializer<SocketChannel> trackAcceptedConnections(ChannelHandler childHandler) {
        return new ChannelInitializer<>() {
            @Override
            protected void initChannel(SocketChannel ch) {
                acceptedConnections.add(ch);
                // the group closes the connections it gets after its close: don't start serving them
                if (ch.isOpen()) {
                    ch.pipeline().addLast(childHandler);
                }
            }
        };
    }

    private void notifyRequestMemoryChanged() {
        for (var loop : workerGroup) {
            try {
                loop.execute(() -> ServerCnx.requestMemoryChanged(requestFrameMemoryController));
            } catch (RejectedExecutionException e) {
                if (!loop.isShuttingDown()) {
                    log.warn().exception(e).log("Failed to notify connections of request memory pressure");
                }
            }
        }
    }

    private CompletableFuture<Void> closeChannel(Channel channel) {
        return ChannelFutures.toCompletableFuture(channel.close())
                .handle((c, t) -> {
                    // log problem if closing of channel fails
                    // ignore RejectedExecutionException
                    if (t != null && !(t instanceof RejectedExecutionException)) {
                        log.warn().attr("channel", channel).exception(t).log("Cannot close channel");
                    }
                    return null;
                });
    }

    /**
     * It unloads all owned namespacebundles gracefully.
     * <ul>
     * <li>First it makes current broker unavailable and isolates from the clusters so, it will not serve any new
     * requests.</li>
     * <li>Second it starts unloading namespace bundle one by one without closing the connection in order to avoid
     * disruption for other namespacebundles which are sharing the same connection from the same client.</li>
     * </ul>
     */
    public void unloadNamespaceBundlesGracefully() {
        unloadNamespaceBundlesGracefully(0, true);
    }

    public void unloadNamespaceBundlesGracefully(int maxConcurrentUnload, boolean closeWithoutWaitingClientDisconnect) {
        if (unloaded) {
            return;
        }
        // unloading a bundle waits for the topic futures cached for it, including the ones of the topic loads that
        // wait for a permit, which could otherwise only complete when the topic load times out
        rejectPendingTopicLoads();
        try {
            log.info("Unloading namespace-bundles...");
            // make broker-node unavailable from the cluster
            long disableBrokerStartTime = System.nanoTime();
            if (pulsar.getLoadManager() != null && pulsar.getLoadManager().get() != null) {
                try {
                    pulsar.getLoadManager().get().disableBroker();
                } catch (PulsarServerException.NotFoundException ne) {
                    log.warn("Broker load-manager znode doesn't exist");
                    // still continue and release bundle ownership as broker's registration node doesn't exist.
                }
            }
            double disableBrokerTimeSeconds =
                    TimeUnit.NANOSECONDS.toMillis((System.nanoTime() - disableBrokerStartTime))
                            / 1000.0;
            log.info()
                    .attr("disableBrokerTimeSeconds", disableBrokerTimeSeconds)
                    .log("Disable broker in load manager completed in seconds");

            // unload all namespace-bundles gracefully
            long closeTopicsStartTime = System.nanoTime();
            Set<NamespaceBundle> serviceUnits =
                    pulsar.getNamespaceService() != null ? pulsar.getNamespaceService().getOwnedServiceUnits() : null;
            if (serviceUnits != null) {
                RateLimiter rateLimiter = maxConcurrentUnload > 0 ? RateLimiter.create(maxConcurrentUnload) : null;
                serviceUnits.forEach(su -> {
                    if (su != null) {
                        try {
                            if (rateLimiter != null) {
                                rateLimiter.acquire(1);
                            }
                            long timeout = pulsar.getConfiguration().getNamespaceBundleUnloadingTimeoutMs();
                            pulsar.getNamespaceService().unloadNamespaceBundle(su, timeout, MILLISECONDS,
                                    closeWithoutWaitingClientDisconnect).get(timeout, MILLISECONDS);
                        } catch (Exception e) {
                            if (e instanceof ExecutionException
                                    && e.getCause() instanceof ServiceUnitNotReadyException) {
                                log.warn()
                                        .attr("su", su)
                                        .exceptionMessage(e)
                                        .log("Failed to unload namespace bundle");
                            } else {
                                log.warn().attr("su", su).exception(e).log("Failed to unload namespace bundle");
                            }
                        }
                    }
                });
                double closeTopicsTimeSeconds =
                        TimeUnit.NANOSECONDS.toMillis((System.nanoTime() - closeTopicsStartTime))
                                / 1000.0;
                log.info()
                        .attr("size", serviceUnits.size())
                        .attr("closeTopicsTimeSeconds", closeTopicsTimeSeconds)
                        .log("Unloading namespace-bundles completed in seconds");
            }
        } catch (Exception e) {
            log.error()

                    .exception(e)
                    .log("Failed to disable broker from loadbalancer list");
        } finally {
            unloaded = true;
        }
    }

    public CompletableFuture<Optional<Topic>> getTopicIfExists(final String topic) {
        return getTopic(topic, false /* createIfMissing */);
    }

    public CompletableFuture<Topic> getOrCreateTopic(final String topic) {
        return isAllowAutoTopicCreationAsync(topic)
                .thenCompose(isAllowed -> getTopic(topic, isAllowed))
                .thenApply(Optional::get);
    }

    public CompletableFuture<Optional<Topic>> getTopic(final String topic, boolean createIfMissing) {
        return getTopic(topic, createIfMissing, null);
    }

    /**
     * Loads the topic and, when it does not exist, creates it if
     * {@link #isAllowAutoTopicCreationAsync(TopicName, Supplier)} allows it with {@code newTopicCheck}. The check is
     * only made for a topic that does not exist, so loading an existing topic does not depend on it.
     */
    public CompletableFuture<Optional<Topic>> getTopicCreatingIfAllowed(
            final TopicName topicName, final Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        CompletableFuture<Optional<Topic>> existingTopic = topicName.isPersistent()
                ? getTopic(topicName.toString(), false)
                // A non-persistent topic only exists while it is loaded; trying to load it would report a failure
                // to topic event listeners.
                : CompletableFuture.completedFuture(getTopicReference(topicName.toString()));
        return existingTopic.thenCompose(optTopic -> {
            if (optTopic.isPresent()) {
                return CompletableFuture.completedFuture(optTopic);
            }
            evictMissingTopicFuture(topicName.toString());
            return isAllowAutoTopicCreationAsync(topicName, newTopicCheck)
                    .thenCompose(isAllowed -> getTopic(topicName.toString(), isAllowed));
        });
    }

    /**
     * Removes the future cached for the topic when it is a completed load that found the topic missing. A load removes
     * that future from the cache asynchronously, so creating the topic right after could otherwise get it back. The
     * cached future may come from another load than the caller's, when two of them raced.
     */
    private void evictMissingTopicFuture(String topic) {
        CompletableFuture<Optional<Topic>> cached = topics.get(topic);
        if (cached != null && cached.isDone() && !cached.isCompletedExceptionally() && cached.join().isEmpty()) {
            topics.remove(topic, cached);
        }
    }

    public CompletableFuture<Optional<Topic>> getTopic(final String topic, boolean createIfMissing,
                                                       @Nullable Map<String, String> properties) {
        return getTopic(TopicName.get(topic), createIfMissing, properties);
    }

    /**
     * Validates that the topic is consistent with its partition metadata.
     *
     * This method ensures the topic (partitioned or non-partitioned) correctly
     * matches the actual partitions in the metadata. Inconsistencies typically
     * indicate configuration issues or metadata synchronization problems.
     *
     * This validation is particularly important in geo-replicated environments where
     * topic metadata may not be fully synchronized across all regions, potentially
     * leading to access errors if not properly handled.
     *
     * @param topicName The topic name to validate
     * @return CompletableFuture that completes normally if validation passes, or
     * completes exceptionally with NotAllowedException if validation fails or with
     * TopicNotFoundException when a non-persistent partition's parent is being deleted
     */
    private CompletableFuture<Void> validateTopicConsistency(TopicName topicName) {
        if (NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            // Skip validation for heartbeat namespace.
            return CompletableFuture.completedFuture(null);
        }
        TopicName baseTopicName =
                topicName.isPartitioned() ? TopicName.get(topicName.getPartitionedTopicName()) : topicName;
        // A cached partition count can still be valid after the parent was marked for deletion.
        boolean refresh = topicName.isPartitioned() && !topicName.isPersistent();
        return fetchPartitionedTopicMetadataAsync(baseTopicName, refresh)
                .thenCompose(metadata -> {
                    if (!refresh && topicName.isPartitioned() && topicName.getPartitionIndex() >= metadata.partitions) {
                        // Cached metadata may lag behind a new partition. Refresh once before rejecting it.
                        return fetchPartitionedTopicMetadataAsync(baseTopicName, true);
                    }
                    return CompletableFuture.completedFuture(metadata);
                })
                .thenCompose(metadata -> {
                    if (topicName.isPartitioned()) {
                        if (!topicName.isPersistent() && metadata.deleted) {
                            return FutureUtil.failedFuture(new BrokerServiceException.TopicNotFoundException(
                                    "Partitioned topic is being deleted: " + baseTopicName));
                        }
                        if (metadata.partitions == 0) {
                            // Edge case: When a complete partitioned topic name is provided but metadata shows 0
                            // partitions.
                            // This indicates that the partitioned topic metadata doesn't exist.
                            //
                            // Resolution options:
                            // 1. Creates the partitioned topic via admin API.
                            // 2. Uses the base topic name and then rely on auto-creation the partitioned topic if
                            // enabled.
                            return FutureUtil.failedFuture(
                                    new BrokerServiceException.NotAllowedException(
                                            "Partition metadata not found for the partitioned topic: " + topicName));
                        }
                        if (topicName.getPartitionIndex() >= metadata.partitions) {
                            final String errorMsg =
                                    String.format(
                                            "Illegal topic partition name %s with max allowed "
                                                    + "%d partitions", topicName,
                                            metadata.partitions);
                            log.warn(errorMsg);
                            return FutureUtil.failedFuture(
                                    new BrokerServiceException.NotAllowedException(errorMsg));
                        }
                    } else if (metadata.partitions > 0) {
                        // Edge case: Non-partitioned topic name was provided, but metadata indicates this is
                        // actually a partitioned
                        // topic (partitions > 0).
                        //
                        // Resolution: Must use the complete partitioned topic name('topic-name-partition-N').
                        //
                        // This ensures proper routing to the specific partition and prevents ambiguity in topic
                        // addressing.
                        return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException(
                                "Found partitioned metadata for non-partitioned topic: " + topicName));
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    /**
     * Retrieves or creates a topic based on the specified parameters.
     * 0. If disable PersistentTopics or NonPersistentTopics, it will return a failed future with NotAllowedException.
     * 1. If topic future exists in the cache returned directly regardless of whether it fails or timeout.
     * 2. If the topic metadata exists, the topic is created regardless of {@code createIfMissing}.
     * 3. If the topic metadata not exists, and {@code createIfMissing} is false,
     *    returns an empty Optional in a CompletableFuture. And this empty future not be added to the map.
     * 4. Otherwise, return the existing topic future or atomically install a new one before loading.
     *    Any exceptions will remove the topicFuture from the map.
     *
     * @param topicName The name of the topic, potentially including partition information.
     * @param createIfMissing If true, creates the topic if it does not exist.
     * @param properties Topic configuration properties used during creation.
     * @return CompletableFuture with an Optional of the topic if found or created, otherwise empty.
     */
    public CompletableFuture<Optional<Topic>> getTopic(final TopicName topicName, boolean createIfMissing,
                                                       @Nullable Map<String, String> properties) {
        if (!pulsar.getConfiguration().isScalableTopicsEnabled()
                && (topicName.isScalable() || topicName.isSegment())) {
            return FutureUtil.failedFuture(new NotAllowedException("Scalable topics are disabled on this broker"));
        }
        try {
            // If topic future exists in the cache returned directly regardless of whether it fails or timeout.
            CompletableFuture<Optional<Topic>> tp = topics.get(topicName.toString());
            if (tp != null) {
                return tp;
            }
            final boolean isPersistentTopic = topicName.isPersistent();
            if (isPersistentTopic) {
                if (!pulsar.getConfiguration().isEnablePersistentTopics()) {
                    log.debug().attr("topic", topicName).log("Broker is unable to load persistent topic");
                    return FutureUtil.failedFuture(new NotAllowedException(
                            "Broker is unable to load persistent topic"));
                }
                final var timeoutSeconds = pulsar.getConfiguration().getTopicLoadTimeoutSeconds();
                final CompletableFuture<Optional<Topic>> topicFuture = FutureUtil.createFutureWithTimeout(
                        Duration.ofSeconds(timeoutSeconds), executor(),
                        () -> FAILED_TO_LOAD_TOPIC_TIMEOUT_EXCEPTION);
                final var context = new TopicLoadingContext(topicName, createIfMissing, topicFuture, pulsarStats);
                if (properties != null) {
                    context.setProperties(properties);
                }
                topicFuture.whenComplete((optTopic, throwable) -> {
                    final Throwable unwrapped = FutureUtil.unwrapCompletionException(throwable);
                    final boolean timedOut = unwrapped instanceof TimeoutException;
                    try {
                        if (throwable == null) {
                            if (optTopic.isPresent()) {
                                final var latency = context.getSnapshot();
                                log.info()
                                        .attr("topic", topicName)
                                        .attr("dedupEnabled", optTopic.get().isDeduplicationEnabled())
                                        .attr("latency", latency.description())
                                        .log("Loaded topic");
                                pulsarStats.recordTopicLoadTimeValue(topicName.toString(), latency.elapsedInMillis());
                            } else {
                                log.info()
                                        .attr("topic", topicName)
                                        .attr("latency", context.getSnapshot().description())
                                        .log("Topic does not exist");
                            }
                            return;
                        }
                        context.close(timedOut);
                        final var latency = context.getSnapshot().description();
                        if (timedOut) {
                            log.warn()
                                    .attr("topic", topicName)
                                    .attr("latency", latency)
                                    .log("Failed to load topic within " + timeoutSeconds + " s");
                        } else {
                            log.warn()
                                    .attr("topic", topicName)
                                    .attr("latency", latency)
                                    .exception(throwable)
                                    .log("Failed to load topic");
                        }
                        context.recordTopicLoadFailureMetric(unwrapped);
                    } finally {
                        if (timedOut) {
                            context.runAfterPendingActionsComplete(() -> log.warn()
                                    .attr("topic", topicName)
                                    .attr("latency", context.getSnapshot().description())
                                    .log("Finished pending topic loading actions after timeout"));
                        }
                    }
                });
                context.trace(TopicLoadingTracePoints.TOPIC_EXISTS, checkNonPartitionedTopicExists(topicName))
                        .thenCompose(exists -> {
                            if (!exists && !createIfMissing) {
                                return CompletableFuture.completedFuture(false);
                            }
                            // On a non-owner, the topic policy wait would start the policy cache initialization of
                            // the namespace, which can take as long as topicPoliciesCacheInitTimeoutSeconds. The
                            // ownership checker of the load checks again, because the bundle can move during the wait.
                            return context.trace(TopicLoadingTracePoints.OWNERSHIP_BEFORE_TOPIC_POLICIES,
                                    checkTopicNsOwnership(topicName.toString())).thenApply(__ -> true);
                        })
                        .thenAccept(load -> {
                    if (!load) {
                        topicFuture.complete(Optional.empty());
                        return;
                    }
                    // The topic level policies are not needed now, but the meaning of calling
                    // "getTopicPoliciesBypassSystemTopic" will wait for system topic policies initialization.
                    final var systemTopicLoadFuture = context.trace(TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES,
                            getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.LOCAL_ONLY));
                    systemTopicLoadFuture.thenRun(() -> {
                        final var inserted = new MutableBoolean(false);
                        final var cachedFuture = topics.computeIfAbsent(topicName.toString(), ___ -> {
                            context.setOwnershipChecker(pulsar.getNamespaceService()
                                    .newTopicOwnershipChecker(topicName));
                            inserted.setTrue();
                            return topicFuture;
                        });
                        if (inserted.isFalse()) {
                            // This case should happen rarely when the same topic is loaded concurrently because we
                            // checked if the `topics` cache includes this topic before, so the latency is not the
                            // actual loading latency that should not be recorded in metrics.
                            log.info()
                                    .attr("topic", topicName)
                                    .attr("latency", context.getSnapshot().description())
                                    .log("Finished loading from other concurrent loading task");
                            cachedFuture.whenComplete((optTopic, e) -> {
                                if (e == null) {
                                    topicFuture.complete(optTopic);
                                } else {
                                    topicFuture.completeExceptionally(e);
                                }
                            });
                        } else {
                            onTopicCacheEntryAdded(topicName.toString(), cachedFuture);
                            // Validation can enter the namespace lock. Start it after releasing the topics map lock.
                            loadOrCreatePersistentTopic(context);
                        }
                    }).exceptionally(e -> {
                        log.warn().attr("topic", topicName).log("Topic creation encountered an exception"
                                + " by initialize topic policies service");
                        failTopicFuture(topicName.toString(), topicFuture, e);
                        return null;
                    });
                }).exceptionally(e -> {
                    failTopicFuture(topicName.toString(), topicFuture, e);
                    return null;
                });
                return topicFuture;
            } else {
                if (!pulsar.getConfiguration().isEnableNonPersistentTopics()) {
                    log.debug().attr("topic", topicName).log("Broker is unable to load non-persistent topic");
                    return FutureUtil.failedFuture(new NotAllowedException(
                            "Broker is unable to load persistent topic"));
                }
                if (!topics.containsKey(topicName.toString())) {
                    topicEventsDispatcher.notify(topicName.toString(), TopicEvent.LOAD, EventStage.BEFORE);
                }
                if (topicName.isPartitioned() || createIfMissing) {
                    return getOrCreateNonPersistentTopic(topicName.toString());
                }
                CompletableFuture<Optional<Topic>> topicFuture = topics.get(topicName.toString());
                if (topicFuture == null) {
                    topicEventsDispatcher.notify(topicName.toString(), TopicEvent.LOAD, EventStage.FAILURE);
                    topicFuture = CompletableFuture.completedFuture(Optional.empty());
                }
                return topicFuture;
            }
        } catch (IllegalArgumentException e) {
            log.warn().attr("topic", topicName).exception(e).log("Illegalargument exception when loading topic");
            return FutureUtil.failedFuture(e);
        } catch (RuntimeException e) {
            Throwable cause = e.getCause();
            if (cause instanceof ServiceUnitNotReadyException) {
                log.warn().attr("topic", topicName).log("Service unit is not ready when loading the topic");
            } else {
                log.warn()
                        .attr("topic", topicName)

                        .exception(e)
                        .log("Unexpected exception when loading topic");
            }

            return FutureUtil.failedFuture(cause);
        }
    }

    @VisibleForTesting
    void failTopicFuture(String topic, CompletableFuture<Optional<Topic>> topicFuture, Throwable throwable) {
        try {
            pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
        } catch (RejectedExecutionException e) {
            // The executor is shut down while the broker is closing. Remove the entry here and go on, otherwise
            // topicFuture is never completed and the callers waiting for the topic hang.
            topics.remove(topic, topicFuture);
        }
        final Throwable rc = FutureUtil.unwrapCompletionException(throwable);
        // It will trigger the logging for exception and traced latencies in topicFuture's exceptionally callback, so
        // we don't need to add an extra log before it.
        topicFuture.completeExceptionally(rc);
    }

    private CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesBypassSystemTopic(@NonNull TopicName topicName,
                                                                                 TopicPoliciesService.GetType type) {
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return pulsar.getTopicPoliciesService()
                .getTopicPoliciesAsync(SegmentTopicPolicies.topicPoliciesName(topicName), type);
    }

    public CompletableFuture<Void> deleteTopic(String topic, boolean forceDelete) {
        topicEventsDispatcher.notify(topic, TopicEvent.DELETE, EventStage.BEFORE);
        CompletableFuture<Void> result =  deleteTopicInternal(topic, forceDelete, null);
        topicEventsDispatcher.notifyOnCompletion(result, topic, TopicEvent.DELETE);
        return result;
    }

    private static final class TopicDeletionFuture extends CompletableFuture<Optional<Topic>> {
        private final CompletableFuture<Void> deletion = new CompletableFuture<>();
    }

    /**
     * @param errorUnlessOwner the error of a delete that retries after the topic's close, see
     *                         {@link #deleteAfterClose}, and null for any other delete. A delete of an unloaded
     *                         topic that {@link #deleteUnloadedTopicMetadataIfOwner} does not allow fails with this
     *                         error, or with a {@link ServiceUnitNotReadyException} if it is null. Any other failure
     *                         of that method fails the delete with its own error.
     */
    private CompletableFuture<Void> deleteTopicInternal(String topic, boolean forceDelete,
                                                        Throwable errorUnlessOwner) {
        CompletableFuture<Optional<Topic>> cachedFuture = topics.get(topic);
        if (cachedFuture instanceof TopicDeletionFuture deletionFuture) {
            return deletionFuture.deletion;
        }
        if (cachedFuture != null && !cachedFuture.isDone()) {
            // The managed ledger can be initialized before its broker Topic. Deleting metadata in that gap
            // would fence the ledger while initialization can still publish the deleted Topic into the cache.
            return cachedFuture.handle((ignored, error) -> null)
                    .thenCompose(ignored -> deleteTopicInternal(topic, forceDelete, errorUnlessOwner));
        }
        if (cachedFuture != null && cachedFuture.isCompletedExceptionally()) {
            if (topics.get(topic) != cachedFuture) {
                return deleteTopicInternal(topic, forceDelete, errorUnlessOwner);
            }
            // A timeout completes the public future before initialization and its managed-ledger cleanup finish.
            // Only the loader may remove this entry, otherwise a replacement can reuse the ledger it will close.
            return FutureUtil.failedFuture(new ServiceUnitNotReadyException(
                    "Topic loading cleanup is still pending for " + topic + ". Please redo the lookup."));
        }
        Optional<Topic> optTopic = cachedFuture == null ? Optional.empty() : extractTopic(cachedFuture);
        if (cachedFuture != null && optTopic.isEmpty()) {
            topics.remove(topic, cachedFuture);
            return deleteTopicInternal(topic, forceDelete, errorUnlessOwner);
        }
        if (topics.get(topic) != cachedFuture) {
            // Loading or ownership may have installed a newer generation while the previous future completed.
            return deleteTopicInternal(topic, forceDelete, errorUnlessOwner);
        }

        if (optTopic.isPresent()) {
            Topic t = optTopic.get();
            if (forceDelete) {
                return deleteAfterClose(topic, forceDelete, cachedFuture, t, t.deleteForcefully());
            }

            // v2 topics have a global name so check if the topic is replicated.
            if (t.isReplicated()) {
                // Delete is disallowed on global topic
                final var clusters = t.getReplicators().keySet();
                log.error()
                        .attr("topic", topic)
                        .attr("clusters", clusters)
                        .log("Delete forbidden, topic is replicated on clusters");
                return FutureUtil.failedFuture(
                        new IllegalStateException("Delete forbidden topic is replicated on clusters " + clusters));
            }

            // shadow topic should be deleted first.
            if (t.isShadowReplicated()) {
                final var shadowTopics = t.getShadowReplicators().keySet();
                log.error()
                        .attr("topic", topic)
                        .attr("shadowTopics", shadowTopics)
                        .log("Delete forbidden. Topic is replicated to shadow topics");
                return FutureUtil.failedFuture(new IllegalStateException(
                        "Delete forbidden. Topic " + topic + " is replicated to shadow topics."));
            }

            return deleteAfterClose(topic, forceDelete, cachedFuture, t, t.delete());
        }

        // Reserve the cache key used by getTopic so a load cannot enter between the unloaded-topic check and
        // metadata deletion. Keep it pending so bundle unload also waits for deletion to finish. This barrier
        // never publishes a Topic; the existing load and delete events continue to drive segment-owner observers.
        TopicDeletionFuture deletionFuture = new TopicDeletionFuture();
        if (topics.putIfAbsent(topic, deletionFuture) != null) {
            return deleteTopicInternal(topic, forceDelete, errorUnlessOwner);
        }
        FutureUtil.supplySafely(() -> deleteUnloadedTopicMetadataIfOwner(topic, errorUnlessOwner))
                .whenComplete((ignored, error) -> {
            topics.remove(topic, deletionFuture);
            // A concurrent create must retry rather than treat an empty Optional as successful creation.
            deletionFuture.completeExceptionally(new ServiceUnitNotReadyException(
                    "Topic deletion finished for " + topic + ". Please redo the lookup."));
            if (error == null) {
                deletionFuture.deletion.complete(null);
            } else {
                deletionFuture.deletion.completeExceptionally(error);
            }
        });
        return deletionFuture.deletion;
    }

    /**
     * A topic stays fenced in the cache while it is being closed (by an unload, say) or deleted, and fails a deletion
     * meanwhile. Wait for that close or deletion then, and delete whatever it left, as if this deletion came after it.
     * A close that gave up the topic's bundle fails the deletion instead, as the fenced topic did.
     */
    private CompletableFuture<Void> deleteAfterClose(String topic, boolean forceDelete,
                                                     CompletableFuture<Optional<Topic>> cachedFuture, Topic loaded,
                                                     CompletableFuture<Void> deletion) {
        // The topic refuses a deletion right away while it is fenced. Return any other deletion as it is, so that
        // retries of a deletion in progress still share its future.
        if (!(loaded instanceof PersistentTopic persistentTopic) || !deletion.isCompletedExceptionally()) {
            return deletion;
        }
        return deletion.exceptionallyCompose(error -> {
            if (!(FutureUtil.unwrapCompletionException(error) instanceof TopicFencedException)) {
                return CompletableFuture.failedFuture(error);
            }
            return persistentTopic.getCloseFuture().handle((ignored, closeError) -> null)
                    .thenCompose(ignored -> topics.get(topic) != cachedFuture
                            ? deleteTopicInternal(topic, forceDelete, error)
                            // A failed close, or one handing the topic over to another broker, keeps it cached.
                            : CompletableFuture.failedFuture(error));
        });
    }

    /**
     * Deletes an unloaded topic's metadata if this broker owns the topic's bundle. The broker may have given the
     * bundle up since the delete was accepted, and another broker may serve the topic by then. The caller holds the
     * topic's reservation in the cache, which a bundle unload that starts from now on waits for, up to
     * {@code namespaceBundleUnloadingTimeoutMs}. A bundle unload that started earlier made the ownership check fail
     * before it looked at the cache.
     *
     * <p>The broker's own heartbeat namespace counts as owned. Lookups assign a heartbeat namespace to the broker that
     * it is named after, so no other broker serves it, and the broker deletes its heartbeat topic at shutdown, after
     * it released its bundles.
     *
     * @param errorUnlessOwner the error of a delete that retries after the topic's close, see
     *                         {@link #deleteAfterClose}, and null for any other delete
     */
    private CompletableFuture<Void> deleteUnloadedTopicMetadataIfOwner(String topic, Throwable errorUnlessOwner) {
        TopicName topicName = TopicName.get(topic);
        // The same test as the lookups use, not the namespace's name: only a namespace that they assign to this
        // broker alone is safe to delete from without owning the bundle.
        String heartbeatBroker = NamespaceService.checkHeartbeatNamespace(topicName);
        NamespaceService namespaceService = pulsar.getNamespaceService();
        CompletableFuture<Boolean> ownsBundle;
        if (heartbeatBroker != null && heartbeatBroker.equals(pulsar.getBrokerId())) {
            ownsBundle = CompletableFuture.completedFuture(true);
        } else if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)) {
            // For an ordinary bundle, the owner lookup that checkTopicOwnership does on the extensible load manager
            // shares a lookup that is in flight and waits for an ownership change in progress, so it can answer with
            // the owner from before a transfer. Read the bundle's latest state instead.
            ownsBundle = namespaceService.getBundleAsync(topicName).thenCompose(bundle ->
                    ExtensibleLoadManagerImpl.get(pulsar).checkOwnershipForDeletionAsync(topicName, bundle)
                            .exceptionally(error -> {
                                if (!(FutureUtil.unwrapCompletionException(error)
                                        instanceof ServiceUnitNotReadyException)) {
                                    throw FutureUtil.wrapToCompletionException(error);
                                }
                                log.warn().attr("topic", topic).exception(error)
                                        .log("Could not confirm the ownership of the topic, so it is not deleted");
                                throw new CompletionException(errorUnlessOwner != null ? errorUnlessOwner
                                        : new ServiceUnitNotReadyException("Could not confirm that this broker owns"
                                                + " the topic " + topic + ". The topic was not deleted. Please repeat"
                                                + " the delete.", error));
                            }));
        } else {
            // On the modular load manager, the first check of a topic whose managed ledger was fenced validates the
            // bundle's lock, drops the topic's readmission marker and answers false, so that a pending load starts
            // over. Checking once more is then the plain bundle check. The reservation keeps the topic from being
            // loaded, and so from being fenced again, in between.
            ownsBundle = namespaceService.checkTopicOwnership(topicName)
                    .thenCompose(owned -> owned ? CompletableFuture.completedFuture(true)
                            : namespaceService.checkTopicOwnership(topicName));
        }
        return ownsBundle.thenCompose(owned -> {
            if (owned) {
                return deleteUnloadedTopicMetadata(topic);
            }
            return CompletableFuture.failedFuture(errorUnlessOwner != null ? errorUnlessOwner
                    : new ServiceUnitNotReadyException(
                            "This broker does not own the topic " + topic + ". Please redo the lookup."));
        });
    }

    private CompletableFuture<Void> deleteUnloadedTopicMetadata(String topic) {
        log.info().attr("topic", topic).log("Topic is not loaded, try to delete from metadata");

        // Topic is not loaded, though we still might be able to delete from metadata
        TopicName tn = TopicName.get(topic);
        if (!tn.isPersistent()) {
            // Nothing to do if it's not persistent
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Void> future = new CompletableFuture<>();
        CompletableFuture<Void> deleteTopicAuthenticationFuture = new CompletableFuture<>();
        deleteTopicAuthenticationWithRetry(topic, deleteTopicAuthenticationFuture, 5);
        deleteTopicAuthenticationFuture
        .thenCompose(__ -> deleteSchema(tn))
        .thenCompose(__ -> {
            if (tn.isPartitioned() || tn.isSegment()) {
                return CompletableFuture.completedFuture(null);
            }
            return pulsar.getTopicPoliciesService().deleteTopicPoliciesAsync(tn);
        })
        .whenComplete((v, ex) -> {
            if (ex != null) {
                future.completeExceptionally(ex);
                return;
            }
            CompletableFuture<ManagedLedgerConfig> mlConfigFuture = getManagedLedgerConfig(tn)
                    .thenCombine(fetchPartitionShadowSourceAsync(tn), (config, shadowSource) -> {
                        shadowSource.ifPresent(source -> {
                            Map<String, String> properties = new HashMap<>();
                            if (config.getProperties() != null) {
                                properties.putAll(config.getProperties());
                            }
                            properties.put(PROPERTY_SOURCE_TOPIC_KEY, source);
                            config.setProperties(properties);
                        });
                        return config;
                    });
            mlConfigFuture.thenCompose(config ->
                    // The deletion of the managed ledger removes the cursors, and with them the IDs of these ledgers.
                    deleteLedgersReferencedByCursors(tn, config).thenApply(__ -> config)
            ).thenAccept(config -> {
                getManagedLedgerFactoryForTopic(tn, config.getStorageClassName())
                        .asyncDelete(tn.getPersistenceNamingEncoding(),
                                mlConfigFuture, new DeleteLedgerCallback() {
                                    @Override
                                    public void deleteLedgerComplete(Object ctx) {
                                        future.complete(null);
                                    }

                                    @Override
                                    public void deleteLedgerFailed(ManagedLedgerException exception,
                                                                   Object ctx) {
                                        future.completeExceptionally(exception);
                                    }
                                }, null);
            }).exceptionally(ex1 -> {
                log.error().attr("topic", topic).exception(ex1)
                        .log("Failed to delete the managed ledger of an unloaded topic");
                future.completeExceptionally(ex1);
                return null;
            });
         });

        return future;
    }

    /**
     * Deletes the ledgers of an unloaded topic that only its cursors reference: the compacted ledger and the
     * snapshots of the delayed messages. A cursor ledger or a property that can't be read doesn't fail the deletion,
     * because a topic that can't be loaded must still be deletable.
     */
    private CompletableFuture<Void> deleteLedgersReferencedByCursors(TopicName topicName, ManagedLedgerConfig config) {
        ManagedLedgerFactory factory = getManagedLedgerFactoryForTopic(topicName, config.getStorageClassName());
        String managedLedgerName = topicName.getPersistenceNamingEncoding();
        return pulsar.getPulsarResources().getTopicResources().getManagedLedgerCursorsFromStoreAsync(topicName)
                .thenCompose(cursors -> {
                    List<CompletableFuture<Void>> deletions = new ArrayList<>();
                    for (String cursor : cursors.orElse(List.of())) {
                        deletions.add(factory.getCursorPropertiesAsync(managedLedgerName, cursor)
                                .thenCompose(properties -> deleteDelayedMessageSnapshots(topicName, properties)));
                        if (PersistentTopic.isCompactionSubscription(cursor)) {
                            deletions.add(factory.recoverMarkDeletePropertiesAsync(managedLedgerName, cursor, config)
                                    .thenCompose(properties -> {
                                        Long ledgerId = properties.get(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY);
                                        return ledgerId == null ? CompletableFuture.completedFuture(null)
                                                : deleteLedgerCreatedForTopic(topicName, ledgerId,
                                                        LedgerMetadataUtils.METADATA_PROPERTY_COMPACTEDTOPIC);
                                    }));
                        }
                    }
                    return FutureUtil.waitForAll(deletions);
                });
    }

    private CompletableFuture<Void> deleteDelayedMessageSnapshots(TopicName topicName,
                                                                  Map<String, String> cursorProperties) {
        List<CompletableFuture<Void>> deletions = new ArrayList<>();
        cursorProperties.forEach((key, value) -> {
            if (!key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)) {
                return;
            }
            long ledgerId;
            try {
                ledgerId = Long.parseLong(value);
            } catch (NumberFormatException e) {
                log.warn().attr("topic", topicName).attr("bucketKey", key).attr("bucketId", value)
                        .log("Skipping the delayed message snapshot of a deleted topic, its ledger ID is malformed");
                return;
            }
            deletions.add(deleteLedgerCreatedForTopic(topicName, ledgerId,
                    LedgerMetadataUtils.METADATA_PROPERTY_DELAYED_INDEX_TOPIC));
        });
        return FutureUtil.waitForAll(deletions);
    }

    /**
     * Deletes a ledger whose ID was read from a cursor. The deletion can't be undone, so the ledger is kept unless its
     * own metadata says that it was created for this topic.
     *
     * @param topicMetadataKey the key of the topic name in the custom metadata of the ledger
     */
    private CompletableFuture<Void> deleteLedgerCreatedForTopic(TopicName topicName, long ledgerId,
                                                                String topicMetadataKey) {
        BookKeeper bookKeeper = pulsar.getBookKeeperClient();
        return bookKeeper.getLedgerMetadata(ledgerId).thenCompose(metadata -> {
            if (!isNameOfTopic(metadata.getCustomMetadata().get(topicMetadataKey), topicName)) {
                log.warn().attr("topic", topicName).attr("ledgerId", ledgerId)
                        .log("Not deleting a ledger referenced by a deleted topic, it was not created for the topic");
                return CompletableFuture.<Void>completedFuture(null);
            }
            return bookKeeper.newDeleteLedgerOp().withLedgerId(ledgerId).execute();
        }).exceptionally(error -> {
            if (Errors.isNoSuchLedgerExistsException(
                    BKException.getExceptionCode(FutureUtil.unwrapCompletionException(error)))) {
                return null;
            }
            throw FutureUtil.wrapToCompletionException(error);
        });
    }

    /**
     * Checks whether a topic name in the custom metadata of a ledger is the name of the given topic. It can be a short
     * name, because the compact-topic command stores the name that it was called with.
     */
    private static boolean isNameOfTopic(byte[] storedName, TopicName topicName) {
        if (storedName == null) {
            return false;
        }
        String name = new String(storedName, StandardCharsets.UTF_8);
        return TopicName.isValid(name) && topicName.equals(TopicName.get(name));
    }

    public CompletableFuture<ManagedLedgerFactory> getManagedLedgerFactoryForTopic(TopicName topicName) {
        return getManagedLedgerConfig(topicName)
                .thenApply(config -> {
                    String storageClassName = config.getStorageClassName();
                    return getManagedLedgerFactoryForTopic(topicName, storageClassName);
                });
    }

    public ManagedLedgerFactory getManagedLedgerFactoryForTopic(TopicName topicName, String storageClassName) {
        Optional<ManagedLedgerStorageClass> managedLedgerStorageClass =
                managedLedgerStorage.getManagedLedgerStorageClass(storageClassName);
        if (!managedLedgerStorageClass.isPresent()) {
            throw new CompletionException(new ManagedLedgerException(
                    "ManagedLedgerStorageClass " + storageClassName + " not found for topic " + topicName));
        }
        return managedLedgerStorageClass
                .get()
                .getManagedLedgerFactory();
    }

    public void deleteTopicAuthenticationWithRetry(String topic, CompletableFuture<Void> future, int count) {
        if (count == 0) {
            log.error().attr("topic", topic).log("The number of retries has exhausted for topic");
            future.completeExceptionally(new MetadataStoreException("The number of retries has exhausted"));
            return;
        }
        // Check whether there are auth policies for the topic
        authorizationService.removePermissionsAsync(TopicName.get(topic))
                    .thenAccept(v -> {
                        log.info().attr("topic", topic).log("Successfully delete authentication policies for topic");
                        future.complete(null);
                    }).exceptionally(ex1 -> {
                        if (ex1.getCause() instanceof MetadataStoreException.BadVersionException) {
                            log.warn()
                                    .attr("topic", topic)
                                    .log("Failed to delete authentication policies because of bad version. "
                                            + "Retry to delete authentication policies for topic");
                            deleteTopicAuthenticationWithRetry(topic, future, count - 1);
                        } else {
                            log.error().attr("topic", topic).log("Failed to delete authentication policies for topic");
                            future.completeExceptionally(ex1);
                        }
                        return null;
                    });
    }

    private CompletableFuture<Optional<Topic>> getOrCreateNonPersistentTopic(String topic) {
        // Publish the future before starting the load. Even an inline stats update must see its own cache entry.
        CompletableFuture<Optional<Topic>> topicFuture = new CompletableFuture<>();
        var existing = topics.putIfAbsent(topic, topicFuture);
        if (existing != null) {
            return existing;
        }
        topicEventsDispatcher.notify(topic, TopicEvent.CREATE, EventStage.BEFORE);
        topicFuture.exceptionally(t -> {
            pulsarStats.recordTopicLoadFailed(TopicLoadFailureReason.OTHERS);
            pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
            return null;
        });
        CompletableFuture<Optional<Topic>> eventFuture = topicFuture.thenApply(optTopic -> {
            if (optTopic.isEmpty()) {
                throw new CompletionException(new BrokerServiceException.TopicNotFoundException(
                        "Non-persistent topic does not exist: " + topic));
            }
            return optTopic;
        });
        eventFuture = topicEventsDispatcher.notifyOnCompletion(eventFuture, topic, TopicEvent.CREATE);
        topicEventsDispatcher.notifyOnCompletion(eventFuture, topic, TopicEvent.LOAD);

        final long topicCreateTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
        NonPersistentTopic nonPersistentTopic;
        try {
            if (isSystemTopic(topic)) {
                nonPersistentTopic = new NonPersistentSystemTopic(topic, this);
            } else {
                nonPersistentTopic = newTopic(topic, null, this, NonPersistentTopic.class);
            }
            nonPersistentTopic.setCreateFuture(topicFuture);
        } catch (Throwable e) {
            log.warn().attr("topic", topic).exception(e).log("Failed to create topic");
            topicFuture.completeExceptionally(e);
            return topicFuture;
        }
        FutureUtil.supplySafely(() -> checkTopicNsOwnership(topic))
                .thenCompose((__) -> validateTopicConsistency(TopicName.get(topic)))
                .thenRun(() -> {
            nonPersistentTopic.initialize()
                    .thenCompose(__ -> nonPersistentTopic.checkReplication())
                    .thenRun(() -> {
                        log.info().attr("nonPersistentTopic", nonPersistentTopic).log("Created topic");
                        long topicLoadLatencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime()) - topicCreateTimeMs;
                        pulsarStats.recordTopicLoadTimeValue(topic, topicLoadLatencyMs);
                        addTopicToStatsMaps(TopicName.get(topic), nonPersistentTopic);
                        topicFuture.complete(Optional.of(nonPersistentTopic));
                    }).exceptionally(ex -> {
                log.warn()
                        .attr("topic", topic)
                        .exceptionMessage(ex.getCause())
                        .log("Non-persistent topic initialization failed. Closing topic");
                // A retry uses the same remote producer names. Wait before close evicts the failed load.
                nonPersistentTopic.stopReplProducers().exceptionally(stopException -> {
                    log.warn().attr("topic", topic).exception(stopException)
                            .log("Failed to stop replicators for partially initialized non-persistent topic");
                    return null;
                }).thenCompose(__ -> nonPersistentTopic.close(true, true)).whenComplete((v, closeException) -> {
                    if (closeException != null) {
                        log.warn().attr("topic", topic).exception(closeException)
                                .log("Failed to close partially initialized non-persistent topic");
                    }
                    topicFuture.completeExceptionally(ex);
                });
                return null;
            });
        }).exceptionally(e -> {
            Throwable cause = FutureUtil.unwrapCompletionException(e);
            if (cause instanceof BrokerServiceException.TopicNotFoundException) {
                // A concurrent delete waiting for this load must see an absent topic, not a failed load.
                topicFuture.complete(Optional.empty());
                pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
            } else {
                topicFuture.completeExceptionally(cause);
            }
            return null;
        });

        return topicFuture;
    }

    public PulsarClient getReplicationClient(String cluster, Optional<ClusterData> clusterDataOp) {
        PulsarClient client = replicationClients.get(cluster);
        if (client != null) {
            return client;
        }

        return replicationClients.computeIfAbsent(cluster, key -> {
            try {
                ClusterData data = clusterDataOp
                        .orElseThrow(() -> new MetadataStoreException.NotFoundException(cluster));
                warnOnStalePip337ClusterFactory(cluster, data);
                // statsInterval(0) turns off the legacy stats recorder; there is no non-deprecated equivalent.
                @SuppressWarnings("deprecation")
                ClientBuilder clientBuilder = PulsarClient.builder()
                        .enableTcpNoDelay(false)
                        .connectionsPerBroker(pulsar.getConfiguration().getReplicationConnectionsPerBroker())
                        .statsInterval(0, TimeUnit.SECONDS);

                // Disable memory limit for replication client
                clientBuilder.memoryLimit(0, SizeUnit.BYTES);

                // Apply all arbitrary configuration. This must be called before setting any fields annotated as
                // @Secret on the ClientConfigurationData object because of the way they are serialized.
                // See https://github.com/apache/pulsar/issues/8509 for more information.
                clientBuilder.loadConf(PropertiesUtils.filterAndMapProperties(pulsar.getConfiguration().getProperties(),
                        "brokerClient_"));

                // Disabled auto release useless connection.
                clientBuilder.connectionMaxIdleSeconds(-1);

                if (data.getAuthenticationPlugin() != null && data.getAuthenticationParameters() != null) {
                    clientBuilder.authentication(data.getAuthenticationPlugin(), data.getAuthenticationParameters());
                } else if (pulsar.getConfiguration().isAuthenticationEnabled()) {
                    clientBuilder.authentication(pulsar.getConfiguration().getBrokerClientAuthenticationPlugin(),
                            pulsar.getConfiguration().getBrokerClientAuthenticationParameters());
                }
                String serviceUrlTls = isNotBlank(data.getBrokerServiceUrlTls()) ? data.getBrokerServiceUrlTls()
                        : data.getServiceUrlTls();
                if (data.isBrokerClientTlsEnabled()) {
                    configTlsSettings(clientBuilder, serviceUrlTls,
                            data.isBrokerClientTlsEnabledWithKeyStore(),
                            data.isTlsAllowInsecureConnection(),
                            data.getBrokerClientTlsTrustStoreType(),
                            data.getBrokerClientTlsTrustStore(),
                            data.getBrokerClientTlsTrustStorePassword(),
                            data.getBrokerClientTlsKeyStoreType(),
                            data.getBrokerClientTlsKeyStore(),
                            data.getBrokerClientTlsKeyStorePassword(),
                            data.getBrokerClientTrustCertsFilePath(),
                            data.getBrokerClientKeyFilePath(),
                            data.getBrokerClientCertificateFilePath(),
                            pulsar.getConfiguration().isTlsHostnameVerificationEnabled(),
                            resolveBrokerClientTlsFactory(data.getBrokerClientTlsFactoryClassName(),
                                    pulsar.getConfiguration().getBrokerClientTlsFactoryClassName()),
                            resolveBrokerClientTlsFactoryConfig(cluster,
                                    data.getBrokerClientTlsFactoryClassName(),
                                    data.getBrokerClientTlsFactoryConfig(),
                                    pulsar.getConfiguration().getBrokerClientTlsFactoryConfig())
                    );
                } else if (pulsar.getConfiguration().isBrokerClientTlsEnabled()) {
                    configTlsSettings(clientBuilder, serviceUrlTls,
                            pulsar.getConfiguration().isBrokerClientTlsEnabledWithKeyStore(),
                            pulsar.getConfiguration().isTlsAllowInsecureConnection(),
                            pulsar.getConfiguration().getBrokerClientTlsTrustStoreType(),
                            pulsar.getConfiguration().getBrokerClientTlsTrustStore(),
                            pulsar.getConfiguration().getBrokerClientTlsTrustStorePassword(),
                            pulsar.getConfiguration().getBrokerClientTlsKeyStoreType(),
                            pulsar.getConfiguration().getBrokerClientTlsKeyStore(),
                            pulsar.getConfiguration().getBrokerClientTlsKeyStorePassword(),
                            pulsar.getConfiguration().getBrokerClientTrustCertsFilePath(),
                            pulsar.getConfiguration().getBrokerClientKeyFilePath(),
                            pulsar.getConfiguration().getBrokerClientCertificateFilePath(),
                            pulsar.getConfiguration().isTlsHostnameVerificationEnabled(),
                            resolveBrokerClientTlsFactory(data.getBrokerClientTlsFactoryClassName(),
                                    pulsar.getConfiguration().getBrokerClientTlsFactoryClassName()),
                            resolveBrokerClientTlsFactoryConfig(cluster,
                                    data.getBrokerClientTlsFactoryClassName(),
                                    data.getBrokerClientTlsFactoryConfig(),
                                    pulsar.getConfiguration().getBrokerClientTlsFactoryConfig())
                    );
                } else {
                    clientBuilder.serviceUrl(
                            isNotBlank(data.getBrokerServiceUrl()) ? data.getBrokerServiceUrl() : data.getServiceUrl());
                }
                if (data.getProxyProtocol() != null && StringUtils.isNotBlank(data.getProxyServiceUrl())) {
                    clientBuilder.proxyServiceUrl(data.getProxyServiceUrl(), data.getProxyProtocol());
                    log.info()
                            .attr("proxyServiceUrl", data.getProxyServiceUrl())
                            .attr("proxyProtocol", data.getProxyProtocol())
                            .log("Configuring proxy-url with protocol");
                }
                if (StringUtils.isNotBlank(data.getListenerName())) {
                    clientBuilder.listenerName(data.getListenerName());
                    log.info().attr("listenerName", data.getListenerName()).log("Configuring listenerName");
                }
                // Share all the IO threads across broker and client connections
                ClientConfigurationData conf = ((ClientBuilderImpl) clientBuilder).getClientConfigurationData();
                return pulsar.createClientImpl(conf);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * Log the stale PIP-337 per-cluster factory selection, once per cluster (PIP-478). This is the single
     * removed PIP-337 key whose stale value cannot fail loud — rejecting it on a metadata read would make the
     * cluster unloadable — so a WARN naming the cluster is the whole remediation signal, and both
     * {@code ClusterData}'s deprecation javadoc and pip-478.md promise it.
     *
     * @param cluster the cluster name, for the operator to act on
     * @param data    the cluster metadata being consumed
     */
    @SuppressWarnings("deprecation")
    private void warnOnStalePip337ClusterFactory(String cluster, ClusterData data) {
        if (StringUtils.isBlank(data.getBrokerClientSslFactoryPlugin())
                && StringUtils.isBlank(data.getBrokerClientSslFactoryPluginParams())) {
            return;
        }
        if (!stalePip337ClusterFactoryWarned.add(cluster)) {
            return;
        }
        // The params value is deliberately NOT logged: PIP-337 defined it as an opaque string interpreted by
        // the custom plugin, so it routinely carries keystore passwords or KMS credentials. Report only
        // whether it was set — enough for the operator to find it, without copying a secret into the log.
        log.warn()
                .attr("cluster", cluster)
                .attr("brokerClientSslFactoryPlugin", data.getBrokerClientSslFactoryPlugin())
                .attr("hasBrokerClientSslFactoryPluginParams",
                        StringUtils.isNotBlank(data.getBrokerClientSslFactoryPluginParams()))
                .log("Ignoring the PIP-337 per-cluster SSL factory settings: it was removed in Pulsar 5.0 "
                        + "(PIP-478). Set ClusterData.brokerClientTlsFactoryClassName (per cluster) or the "
                        + "broker-level brokerClientTlsFactoryClassName instead");
    }

    /**
     * Resolve the {@code PulsarTlsFactory} class name for outbound connections to a remote cluster: the
     * cluster's own {@code brokerClientTlsFactoryClassName} when set, else the broker-level one (PIP-478).
     *
     * <p>Unlike the TLS <em>material</em> in a {@link ClusterData} entry — taken wholesale, so a cluster that
     * enables broker-client TLS supplies all of its own certificates — the factory falls back. The factory
     * selects the <em>mechanism</em> that loads material rather than the material itself, and a deployment
     * that configured a custom broker-client factory (an HSM-backed one, say) must not silently revert to the
     * default file-based factory because a cluster entry did not repeat the setting. That is the same
     * reasoning that keeps {@code brokerClientSslProvider} / {@code brokerClientJsseProvider} broker-level in
     * these helpers: a silent downgrade of the TLS mechanism is a security regression.
     *
     * @param clusterValue the cluster's value, possibly blank
     * @param brokerValue  the broker-level value
     * @return the cluster value when non-blank, else the broker-level value
     */
    private static String resolveBrokerClientTlsFactory(String clusterValue, String brokerValue) {
        return StringUtils.isNotBlank(clusterValue) ? clusterValue : brokerValue;
    }

    /**
     * The factory configuration that belongs with {@link #resolveBrokerClientTlsFactory}'s class name. The
     * pair resolves <em>atomically</em>: when the cluster names the factory, the cluster's config wins even
     * when blank. Resolving the two independently would hand factory A's init parameters to factory B — a
     * cluster that overrides only the class name would otherwise inherit the broker-level config.
     *
     * @param clusterClassName the cluster's factory class name, possibly blank
     * @param clusterConfig    the cluster's factory configuration, possibly blank
     * @param brokerConfig     the broker-level factory configuration
     * @return the configuration belonging to the selected factory
     */
    private String resolveBrokerClientTlsFactoryConfig(String cluster, String clusterClassName,
                                                       String clusterConfig, String brokerConfig) {
        if (StringUtils.isNotBlank(clusterClassName)) {
            return clusterConfig;
        }
        if (StringUtils.isNotBlank(clusterConfig) && staleClusterFactoryConfigWarned.add(cluster)) {
            // The cluster configured init params but named no factory, so the broker-level factory applies and
            // these params are not its. Dropping them silently is the same failure shape as a stale PIP-337
            // value, so say so rather than let the operator believe they took effect.
            log.warn()
                    .attr("cluster", cluster)
                    .log("Ignoring ClusterData.brokerClientTlsFactoryConfig: the cluster sets no "
                            + "brokerClientTlsFactoryClassName, so the broker-level factory and its own "
                            + "configuration apply. Set the class name on the cluster to use this "
                            + "configuration");
        }
        return brokerConfig;
    }

    private void configTlsSettings(ClientBuilder clientBuilder, String serviceUrl,
                                   boolean brokerClientTlsEnabledWithKeyStore, boolean isTlsAllowInsecureConnection,
                                   String brokerClientTlsTrustStoreType, String brokerClientTlsTrustStore,
                                   String brokerClientTlsTrustStorePassword, String brokerClientTlsKeyStoreType,
                                   String brokerClientTlsKeyStore, String brokerClientTlsKeyStorePassword,
                                   String brokerClientTrustCertsFilePath,
                                   String brokerClientKeyFilePath, String brokerClientCertificateFilePath,
                                   boolean isTlsHostnameVerificationEnabled,
                                   String tlsFactoryClassName, String tlsFactoryConfig) {
        // PIP-478: the PIP-337 sslFactoryPlugin config is removed. A stale broker-level key with a
        // non-default value is rejected at config-file load by PulsarConfigurationLoader; the
        // per-cluster ClusterData field is retained but ignored, and warnOnStalePip337ClusterFactory
        // logs it (the one place a stale value cannot fail loud). Its successor is
        // ClusterData.brokerClientTlsFactoryClassName, resolved by
        // resolveBrokerClientTlsFactory below.
        clientBuilder
                .serviceUrl(serviceUrl)
                .allowTlsInsecureConnection(isTlsAllowInsecureConnection)
                .enableTlsHostnameVerification(isTlsHostnameVerificationEnabled)
                .tlsFactoryClassName(tlsFactoryClassName)
                .tlsFactoryConfig(tlsFactoryConfig);
        // PIP-478: propagate the broker-client TLS engine (sslProvider), JSSE (SSLContext) provider
        // (jsseProvider) and JCA (crypto) provider (jcaProvider) so geo-replication clients honor them,
        // mirroring PulsarService.createClientConfigurationData. Without this the replication client silently
        // builds TLS with the default JDK provider (e.g. a FIPS/OpenSSL provider downgrade), and pinning only
        // the JSSE half is FIPS-shaped rather than FIPS-compliant. None of the three has a ClientBuilder
        // setter that reaches the underlying config safely here, so all three are set on it directly — each
        // only when configured, so the brokerClient_* loadConf overrides applied earlier are not clobbered by
        // an unset first-class key.
        ClientConfigurationData replicationConf = ((ClientBuilderImpl) clientBuilder).getClientConfigurationData();
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientSslProvider())) {
            replicationConf.setSslProvider(pulsar.getConfiguration().getBrokerClientSslProvider());
        }
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientJsseProvider())) {
            replicationConf.setJsseProvider(pulsar.getConfiguration().getBrokerClientJsseProvider());
        }
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientJcaProvider())) {
            replicationConf.setJcaProvider(pulsar.getConfiguration().getBrokerClientJcaProvider());
        }
        if (brokerClientTlsEnabledWithKeyStore) {
            clientBuilder.useKeyStoreTls(true)
                    .tlsTrustStoreType(brokerClientTlsTrustStoreType)
                    .tlsTrustStorePath(brokerClientTlsTrustStore)
                    .tlsTrustStorePassword(brokerClientTlsTrustStorePassword)
                    .tlsKeyStoreType(brokerClientTlsKeyStoreType)
                    .tlsKeyStorePath(brokerClientTlsKeyStore)
                    .tlsKeyStorePassword(brokerClientTlsKeyStorePassword);
        } else {
            clientBuilder.tlsTrustCertsFilePath(brokerClientTrustCertsFilePath)
                    .tlsKeyFilePath(brokerClientKeyFilePath)
                    .tlsCertificateFilePath(brokerClientCertificateFilePath);
        }
    }

    private void configAdminTlsSettings(PulsarAdminBuilder adminBuilder, boolean brokerClientTlsEnabledWithKeyStore,
                                        boolean isTlsAllowInsecureConnection,
                                        String brokerClientTlsTrustStoreType, String brokerClientTlsTrustStore,
                                        String brokerClientTlsTrustStorePassword, String brokerClientTlsKeyStoreType,
                                        String brokerClientTlsKeyStore, String brokerClientTlsKeyStorePassword,
                                        String brokerClientTrustCertsFilePath,
                                        String brokerClientKeyFilePath, String brokerClientCertificateFilePath,
                                        boolean isTlsHostnameVerificationEnabled,
                                        String tlsFactoryClassName, String tlsFactoryConfig) {
        // PIP-478: the PIP-337 sslFactoryPlugin config is removed (see configTlsSettings). The cluster's
        // brokerClientTlsFactoryClassName covers this "purpose" too: a ClusterData entry selects one factory
        // for both outbound legs it drives — the binary replication client and this admin (HTTPS) client.
        adminBuilder.tlsFactoryClassName(tlsFactoryClassName)
                .tlsFactoryConfig(tlsFactoryConfig);
        if (brokerClientTlsEnabledWithKeyStore) {
            adminBuilder.useKeyStoreTls(true)
                    .tlsTrustStoreType(brokerClientTlsTrustStoreType)
                    .tlsTrustStorePath(brokerClientTlsTrustStore)
                    .tlsTrustStorePassword(brokerClientTlsTrustStorePassword)
                    .tlsKeyStoreType(brokerClientTlsKeyStoreType)
                    .tlsKeyStorePath(brokerClientTlsKeyStore)
                    .tlsKeyStorePassword(brokerClientTlsKeyStorePassword);
        } else {
            adminBuilder.tlsTrustCertsFilePath(brokerClientTrustCertsFilePath)
                    .tlsKeyFilePath(brokerClientKeyFilePath)
                    .tlsCertificateFilePath(brokerClientCertificateFilePath);
        }
        adminBuilder.allowTlsInsecureConnection(isTlsAllowInsecureConnection)
                .enableTlsHostnameVerification(isTlsHostnameVerificationEnabled);
        // PIP-478: propagate the broker-client TLS engine (sslProvider), JSSE (SSLContext) provider
        // (jsseProvider) and JCA (crypto) provider (jcaProvider) so cross-cluster admin clients honor them,
        // mirroring PulsarService.createClientConfigurationData. Without this the cluster admin silently
        // builds TLS with the default JDK provider (e.g. a FIPS/OpenSSL provider downgrade), and pinning only
        // the JSSE half is FIPS-shaped rather than FIPS-compliant. Set on the underlying config, each only
        // when configured, so the brokerClient_* loadConf overrides applied earlier are not clobbered by an
        // unset first-class key.
        ClientConfigurationData adminConf = ((PulsarAdminBuilderImpl) adminBuilder).getConf();
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientSslProvider())) {
            adminConf.setSslProvider(pulsar.getConfiguration().getBrokerClientSslProvider());
        }
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientJsseProvider())) {
            adminConf.setJsseProvider(pulsar.getConfiguration().getBrokerClientJsseProvider());
        }
        if (StringUtils.isNotBlank(pulsar.getConfiguration().getBrokerClientJcaProvider())) {
            adminConf.setJcaProvider(pulsar.getConfiguration().getBrokerClientJcaProvider());
        }
    }

    public PulsarAdmin getClusterPulsarAdmin(String cluster, Optional<ClusterData> clusterDataOp) {
        PulsarAdmin admin = clusterAdmins.get(cluster);
        if (admin != null) {
            return admin;
        }
        return clusterAdmins.computeIfAbsent(cluster, key -> {
            try {
                ClusterData data = clusterDataOp
                        .orElseThrow(() -> new MetadataStoreException.NotFoundException(cluster));
                warnOnStalePip337ClusterFactory(cluster, data);
                PulsarAdminBuilder builder = PulsarAdmin.builder();

                ServiceConfiguration conf = pulsar.getConfig();
                // Apply all arbitrary configuration. This must be called before setting any fields annotated as
                // @Secret on the ClientConfigurationData object because of the way they are serialized.
                // See https://github.com/apache/pulsar/issues/8509 for more information.
                builder.loadConf(PropertiesUtils.filterAndMapProperties(conf.getProperties(), "brokerClient_"));

                if (data.getAuthenticationPlugin() != null && data.getAuthenticationParameters() != null) {
                    builder.authentication(data.getAuthenticationPlugin(), data.getAuthenticationParameters());
                } else {
                    builder.authentication(pulsar.getConfiguration().getBrokerClientAuthenticationPlugin(),
                            pulsar.getConfiguration().getBrokerClientAuthenticationParameters());
                }

                boolean isTlsEnabled = data.isBrokerClientTlsEnabled() || conf.isBrokerClientTlsEnabled();
                final String adminApiUrl = isTlsEnabled ? data.getServiceUrlTls() : data.getServiceUrl();
                if (StringUtils.isEmpty(adminApiUrl)) {
                    throw new IllegalArgumentException("The adminApiUrl is empty, brokerClientTlsEnabled: "
                            + isTlsEnabled);
                }
                builder.serviceHttpUrl(adminApiUrl);
                if (data.isBrokerClientTlsEnabled()) {
                    configAdminTlsSettings(builder,
                            data.isBrokerClientTlsEnabledWithKeyStore(),
                            data.isTlsAllowInsecureConnection(),
                            data.getBrokerClientTlsTrustStoreType(),
                            data.getBrokerClientTlsTrustStore(),
                            data.getBrokerClientTlsTrustStorePassword(),
                            data.getBrokerClientTlsKeyStoreType(),
                            data.getBrokerClientTlsKeyStore(),
                            data.getBrokerClientTlsKeyStorePassword(),
                            data.getBrokerClientTrustCertsFilePath(),
                            data.getBrokerClientKeyFilePath(),
                            data.getBrokerClientCertificateFilePath(),
                            pulsar.getConfiguration().isTlsHostnameVerificationEnabled(),
                            resolveBrokerClientTlsFactory(data.getBrokerClientTlsFactoryClassName(),
                                    conf.getBrokerClientTlsFactoryClassName()),
                            resolveBrokerClientTlsFactoryConfig(cluster,
                                    data.getBrokerClientTlsFactoryClassName(),
                                    data.getBrokerClientTlsFactoryConfig(),
                                    conf.getBrokerClientTlsFactoryConfig())
                    );
                } else if (conf.isBrokerClientTlsEnabled()) {
                    configAdminTlsSettings(builder,
                            conf.isBrokerClientTlsEnabledWithKeyStore(),
                            conf.isTlsAllowInsecureConnection(),
                            conf.getBrokerClientTlsTrustStoreType(),
                            conf.getBrokerClientTlsTrustStore(),
                            conf.getBrokerClientTlsTrustStorePassword(),
                            conf.getBrokerClientTlsKeyStoreType(),
                            conf.getBrokerClientTlsKeyStore(),
                            conf.getBrokerClientTlsKeyStorePassword(),
                            conf.getBrokerClientTrustCertsFilePath(),
                            conf.getBrokerClientKeyFilePath(),
                            conf.getBrokerClientCertificateFilePath(),
                            pulsar.getConfiguration().isTlsHostnameVerificationEnabled(),
                            resolveBrokerClientTlsFactory(data.getBrokerClientTlsFactoryClassName(),
                                    conf.getBrokerClientTlsFactoryClassName()),
                            resolveBrokerClientTlsFactoryConfig(cluster,
                                    data.getBrokerClientTlsFactoryClassName(),
                                    data.getBrokerClientTlsFactoryConfig(),
                                    conf.getBrokerClientTlsFactoryConfig())
                    );
                }

                // most of the admin request requires to make zk-call so, keep the max read-timeout based on
                // zk-operation timeout
                builder.readTimeout(conf.getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS);

                // PIP-478: route this per-cluster admin client onto the new TLS SPI when opted in.
                pulsar.applyBrokerClientTlsFactoryToAdmin(builder);

                PulsarAdmin adminClient = builder.build();
                log.info().attr("adminApiUrl", adminApiUrl).log("Created client admin instance");
                return adminClient;
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
    }

    /**
     * It creates a topic async and returns CompletableFuture. It also throttles down configured max-concurrent topic
     * loading and puts them into queue once in-process topics are created.
     */
    protected CompletableFuture<Optional<Topic>> loadOrCreatePersistentTopic(TopicLoadingContext context) {
        final var topic = context.getTopicName().toString();
        final var topicFuture = context.getTopicFuture();
        if (context.getOwnershipChecker() == null) {
            context.setOwnershipChecker(pulsar.getNamespaceService().newTopicOwnershipChecker(context.getTopicName()));
        }
        // ServiceUnitNotReadyException is classified as bundle_unloading when the topic future completes.
        context.trace(TopicLoadingTracePoints.OWNERSHIP, checkTopicNsOwnership(context))
                .thenRun(() -> {
                    final Semaphore topicLoadSemaphore = topicLoadRequestSemaphore.get();

                    LatencyTracer.TracePoint queueTrace = context.startTrace(
                            TopicLoadingTracePoints.MAX_CONCURRENT_LOADING_LIMITATION);
                    if (topicLoadSemaphore.tryAcquire()) {
                        context.finishTrace(queueTrace, null);
                        checkOwnershipAndCreatePersistentTopic(context);
                        topicFuture.handle((persistentTopic, ex) -> {
                            // release permit and process pending topic
                            topicLoadSemaphore.release();
                            // do not recreate topic if topic is already migrated and deleted by broker
                            // so, avoid creating a new topic if migration is already started
                            if (ex != null && (ex.getCause() instanceof TopicMigratedException)) {
                                failTopicFuture(topic, topicFuture, ex);
                                return null;
                            }
                            createPendingLoadTopic();
                            return null;
                        });
                    } else {
                        pendingTopicLoadingQueue.add(ImmutablePair.of(context, queueTrace));
                        log.debug().attr("topic", topic).log("topic-loading for added into pending queue");
                        if (pendingTopicLoadsRejected) {
                            // the broker started shutting down concurrently, after the queue had been drained
                            failPendingTopicLoads();
                        }
                    }
                }).exceptionally(ex -> {
                    failTopicFuture(topic, topicFuture, ex);
                    return null;
                });

        return topicFuture;
    }

    /**
     * Resolves the shadow source of a partition from the properties of its partitioned topic metadata.
     * The partitions of a partitioned shadow topic list the ledgers of the source partitions, and the managed
     * ledger of a partition may not contain the shadow source property itself.
     */
    private CompletableFuture<Optional<String>> fetchPartitionShadowSourceAsync(TopicName topicName) {
        if (!topicName.isPartitioned()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        TopicName partitionedTopicName = TopicName.get(topicName.getPartitionedTopicName());
        return fetchPartitionedTopicMetadataAsync(partitionedTopicName).thenApply(metadata -> {
            String sourceTopic = metadata.partitions != PartitionedTopicMetadata.NON_PARTITIONED
                    ? MapUtils.getString(metadata.properties, PROPERTY_SOURCE_TOPIC_KEY) : null;
            if (sourceTopic == null) {
                return Optional.empty();
            }
            return Optional.of(TopicName.getTopicPartitionNameString(sourceTopic, topicName.getPartitionIndex()));
        });
    }

    /** Checks the shadow source in topic metadata without loading the topic. */
    public CompletableFuture<Boolean> isShadowTopicAsync(TopicName topicName) {
        if (!topicName.isPartitioned()) {
            return hasShadowLedgerProperty(topicName);
        }
        var parent = TopicName.get(topicName.getPartitionedTopicName());
        return fetchPartitionedTopicMetadataAsync(parent).thenCompose(metadata -> {
            if (metadata.partitions == PartitionedTopicMetadata.NON_PARTITIONED) {
                return hasShadowLedgerProperty(topicName);
            }
            return CompletableFuture.completedFuture(topicName.getPartitionIndex() < metadata.partitions
                    && MapUtils.getString(metadata.properties, PROPERTY_SOURCE_TOPIC_KEY) != null);
        });
    }

    private CompletableFuture<Boolean> hasShadowLedgerProperty(TopicName topicName) {
        // Resolving the effective storage policy can start a system-topic reader and load the entire bundle.
        // Query the configured factories directly for the immutable shadow source instead.
        String name = topicName.getPersistenceNamingEncoding();
        var checks = managedLedgerStorage.getStorageClasses().stream()
                .map(storage -> storage.getManagedLedgerFactory().getManagedLedgerPropertiesAsync(name)
                        .thenApply(properties -> MapUtils.getString(properties, PROPERTY_SOURCE_TOPIC_KEY) != null))
                .toList();
        return FutureUtil.waitForAll(checks).thenApply(__ -> checks.stream().anyMatch(CompletableFuture::join));
    }

    @VisibleForTesting
    protected CompletableFuture<Map<String, String>> fetchTopicPropertiesAsync(TopicName topicName) {
        if (!topicName.isPartitioned()) {
            return getManagedLedgerFactoryForTopic(topicName).thenCompose(
                    managedLedgerFactory -> managedLedgerFactory.getManagedLedgerPropertiesAsync(
                            topicName.getPersistenceNamingEncoding()));
        } else {
            TopicName partitionedTopicName = TopicName.get(topicName.getPartitionedTopicName());
            return fetchPartitionedTopicMetadataAsync(partitionedTopicName)
                    .thenCompose(metadata -> {
                        if (metadata.partitions == PartitionedTopicMetadata.NON_PARTITIONED) {
                            return getManagedLedgerFactoryForTopic(topicName).thenCompose(
                                    managedLedgerFactory -> managedLedgerFactory.getManagedLedgerPropertiesAsync(
                                            topicName.getPersistenceNamingEncoding()));
                        } else {
                            // Check if the partitioned topic is a ShadowTopic
                            if (MapUtils.getString(metadata.properties, PROPERTY_SOURCE_TOPIC_KEY) != null) {
                                String sourceTopic = metadata.properties.get(PROPERTY_SOURCE_TOPIC_KEY);
                                Map<String, String> result = new HashMap<>();
                                result.put(PROPERTY_SOURCE_TOPIC_KEY, TopicName.getTopicPartitionNameString(
                                        sourceTopic, topicName.getPartitionIndex()));
                                return CompletableFuture.completedFuture(result);
                            }
                            return CompletableFuture.completedFuture(null);
                        }
                    });
        }
    }

    private void checkOwnershipAndCreatePersistentTopic(TopicLoadingContext context) {
        TopicName topicName = context.getTopicName();
        final var topic = topicName.toString();
        final var topicFuture = context.getTopicFuture();
        // ServiceUnitNotReadyException is classified as bundle_unloading when the topic future completes.
        context.trace(TopicLoadingTracePoints.OWNERSHIP, checkTopicNsOwnership(context))
                .thenRun(() -> createPersistentTopic0(context))
                .exceptionally(e -> {
                    failTopicFuture(topic, topicFuture, e);
                    return null;
                });
    }

    @VisibleForTesting
    public void createPersistentTopic0(TopicLoadingContext context) {
        TopicName topicName = context.getTopicName();
        final var topic = topicName.toString();
        final var topicFuture = context.getTopicFuture();
        final var createIfMissing = context.isCreateIfMissing();

        if (isTransactionInternalName(topicName)) {
            failTopicFuture(topic, topicFuture, new NotAllowedException("Can not create transaction system topic "
                    + topic));
            return;
        }

        CompletableFuture<Void> maxTopicsCheck = createIfMissing
                ? context.trace(TopicLoadingTracePoints.MAX_TOPICS_PER_NAMESPACE, checkMaxTopicsPerNamespace(topicName))
                : CompletableFuture.completedFuture(null);

        CompletableFuture<Void> isTopicAlreadyMigrated = context.trace(
                TopicLoadingTracePoints.CHECK_TOPIC_ALREADY_MIGRATED, checkTopicAlreadyMigrated(topicName));
        maxTopicsCheck.thenCompose(__ -> context.trace(TopicLoadingTracePoints.VALIDATE_TOPIC_CONSISTENCY,
                        validateTopicConsistency(topicName)))
                .thenCompose(__ -> isTopicAlreadyMigrated)
                .thenCompose(__ -> {
                    // Validation may refresh partition metadata. Resolve dependent properties afterwards.
                    CompletableFuture<Map<String, String>> propertiesFuture = context.getProperties() == null
                            ? fetchTopicPropertiesAsync(topicName)
                            : CompletableFuture.completedFuture(context.getProperties());
                    return context.trace(TopicLoadingTracePoints.PROPERTIES, propertiesFuture)
                            .thenAccept(context::setProperties);
                })
                .thenCompose(__ -> context.trace(TopicLoadingTracePoints.ML_CONFIG,
                        getManagedLedgerConfig(topicName, context)))
                .thenCombine(context.trace(TopicLoadingTracePoints.TOPIC_EXISTS,
                        pulsar().getNamespaceService().checkTopicExistsAsync(topicName)).thenApply(n -> {
                            boolean found = n.isExists();
                            n.recycle();
                            return found;
                        }), (managedLedgerConfig, exists) -> {
            if (isBrokerEntryMetadataEnabled() || isBrokerPayloadProcessorEnabled()) {
                // init managedLedger interceptor
                Set<BrokerEntryMetadataInterceptor> interceptors = new HashSet<>();
                for (BrokerEntryMetadataInterceptor interceptor : brokerEntryMetadataInterceptors) {
                    // add individual AppendOffsetMetadataInterceptor for each topic
                    if (interceptor instanceof AppendIndexMetadataInterceptor) {
                        interceptors.add(new AppendIndexMetadataInterceptor());
                    } else {
                        interceptors.add(interceptor);
                    }
                }
                managedLedgerConfig.setManagedLedgerInterceptor(
                        new ManagedLedgerInterceptorImpl(interceptors, brokerEntryPayloadProcessors));
            }

            // Set non-recoverable data metrics callback
            if (pulsarStats.getBrokerOperabilityMetrics() != null) {
                managedLedgerConfig.setNonRecoverableDataMetricsCallback(
                    new org.apache.bookkeeper.mledger.NonRecoverableDataMetricsCallback() {
                        @Override
                        public void onSkipNonRecoverableLedger(long ledgerId) {
                            pulsarStats.getBrokerOperabilityMetrics().recordNonRecoverableLedgerSkipped();
                        }

                        @Override
                        public void onSkipNonRecoverableEntries(long entryCount) {
                            pulsarStats.getBrokerOperabilityMetrics().recordNonRecoverableEntriesSkipped(entryCount);
                        }
                    });
            }

            managedLedgerConfig.setCreateIfMissing(createIfMissing);
            if (context.getProperties() != null) {
                managedLedgerConfig.setProperties(context.getProperties());
            }
            String shadowSource = managedLedgerConfig.getShadowSource();
            if (shadowSource != null) {
                if (!pulsar().getConfiguration().isEnableShadowTopics()) {
                    throw new CompletionException(new NotAllowedException("Shadow topics are disabled"));
                }
                managedLedgerConfig.setShadowSourceName(TopicName.get(shadowSource).getPersistenceNamingEncoding());
            }

            topicEventsDispatcher.notify(topic, TopicEvent.LOAD, EventStage.BEFORE);
            // load can fail with topicFuture completed non-exceptionally
            // work around this
            final CompletableFuture<Void> loadFuture = new CompletableFuture<>();
            topicFuture.whenComplete((res, ex) -> {
                if (ex == null) {
                    loadFuture.complete(null);
                } else {
                    loadFuture.completeExceptionally(ex);
                }
            });

            if (createIfMissing) {
                if (!exists) {
                    topicEventsDispatcher.notify(topic, TopicEvent.CREATE, EventStage.BEFORE);
                    topicEventsDispatcher.notifyOnCompletion(topicFuture, topic, TopicEvent.CREATE);
                }
            }
            topicEventsDispatcher.notifyOnCompletion(loadFuture, topic, TopicEvent.LOAD);

            // Once we have the configuration, we can proceed with the async open operation
            ManagedLedgerFactory managedLedgerFactory =
                    getManagedLedgerFactoryForTopic(topicName, managedLedgerConfig.getStorageClassName());
            LoggerBuilder loggerContextBuilder = log.with();
            if (topicName.isSegment()) {
                loggerContextBuilder
                        .attr("topic", TopicName.get(TopicDomain.topic.value(), topicName.getTenant(),
                                topicName.getNamespacePortion(), topicName.getLocalName()).toString())
                        .attr("segment", topicName.getSegmentDescriptor());
            } else {
                loggerContextBuilder.attr("topic", topicName.toString());
            }
            managedLedgerConfig.setLoggerContext(loggerContextBuilder.build());
            // Check the ownership again right before opening the managed ledger: the steps above can wait for the
            // metadata store, and a broker that stopped serving the bundle meanwhile, such as one that another broker
            // took the bundle over from, must not open, and so recover, the new owner's ledger.
            context.trace(TopicLoadingTracePoints.OWNERSHIP_BEFORE_OPEN_ML, checkTopicNsOwnership(context))
                    .thenRun(() -> {
                if (topicFuture.isDone()) {
                    // The load has timed out: opening, and so recovering, the managed ledger now would only be
                    // followed by closing it again. The timed-out future stays cached until the pending load
                    // actions finish, so remove it here to let a new load start.
                    log.debug()
                            .attr("topic", topic)
                            .attr("latency", context.getSnapshot().description())
                            .log("Skip opening the managed ledger since the topic load has already completed");
                    pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
                    return;
                }
                final LatencyTracer.TracePoint openMlTracePoint = context.startTrace(TopicLoadingTracePoints.OPEN_ML);
                managedLedgerFactory.asyncOpen(topicName.getPersistenceNamingEncoding(), managedLedgerConfig,
                        new OpenLedgerCallback() {
                            @Override
                            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                                try {
                                    context.finishTrace(openMlTracePoint, null);
                                    PersistentTopic persistentTopic = isSystemTopic(topic)
                                            ? new SystemTopic(topic, ledger, BrokerService.this)
                                            : newTopic(topic, ledger, BrokerService.this, PersistentTopic.class);
                                    persistentTopic.setCreateFuture(topicFuture);
                                    context.trace(TopicLoadingTracePoints.INIT, persistentTopic.initialize(context))
                                            .thenCompose(__ -> context.trace(
                                                    TopicLoadingTracePoints.PRE_CREATE_COMPACTED_SUB,
                                                    persistentTopic.preCreateSubscriptionForCompactionIfNeeded()))
                                            .thenCompose(__ -> context.trace(TopicLoadingTracePoints.REPLICATION,
                                                    persistentTopic.initializeCheckReplication()))
                                            .thenCompose(v -> context.trace(TopicLoadingTracePoints.DEDUPLICATION,
                                                    persistentTopic.checkDeduplicationStatus()))
                                            .thenRun(() -> {
                                                final var latency = context.getSnapshot();
                                                PublishTraceRule atLoad = brokerTraceRule;
                                                if (atLoad != null) {
                                                    persistentTopic.applyBrokerTraceOnce(atLoad);
                                                }
                                                if (!topicFuture.complete(Optional.of(persistentTopic))) {
                                                    // Check create persistent topic timeout.
                                                    if (topicFuture.isCompletedExceptionally()) {
                                                        log.warn()
                                                                .attr("topic", topic)
                                                                .attr("error", FutureUtil.getException(
                                                                        topicFuture).orElse(null))
                                                                .attr("latency", latency.description())
                                                                .log("The future is already completed with failure, "
                                                                        + "closing the topic");
                                                    } else {
                                                        // It should not happen.
                                                        log.error()
                                                                .attr("topic", topic)
                                                                .log("future is already completed by another"
                                                                        + " thread, which is not expected. Closing"
                                                                        + " the current one");
                                                    }
                                                    executor().submit(() -> {
                                                        persistentTopic.close().whenComplete((ignore, ex) -> {
                                                            topics.remove(topic, topicFuture);
                                                            if (ex != null) {
                                                                log.warn()
                                                                        .attr("topic", topic)
                                                                        .exception(ex)
                                                                        .log("Get an error when closing topic.");
                                                            }
                                                        });
                                                    });
                                                } else {
                                                    PublishTraceRule latest = brokerTraceRule;
                                                    if (latest != atLoad && latest != null) {
                                                        persistentTopic.applyBrokerTraceOnce(latest);
                                                    }
                                                    addTopicToStatsMaps(topicName, persistentTopic);
                                                    if (topicName.isSegment() && scalableTopicService != null) {
                                                        scalableTopicService.scheduleControllerOwnerCheck(
                                                                topicName, persistentTopic);
                                                    }
                                                }
                                            })
                                            .exceptionally((ex) -> {
                                                log.warn()
                                                        .attr("topic", topic)
                                                        .exceptionMessage(ex)
                                                        .log("Topic initialization failed. Removing topic from cache");
                                                requireFreshOwnershipAfterFailedLoad(topic, topicFuture, ex);
                                                executor().submit(() -> {
                                                    persistentTopic.close().whenComplete((ignore, closeEx) -> {
                                                        topics.remove(topic, topicFuture);
                                                        if (closeEx != null) {
                                                            log.warn()
                                                                    .attr("topic", topic)
                                                                    .log("Get an error when closing topic.");
                                                        }
                                                        topicFuture.completeExceptionally(ex);
                                                    });
                                                });
                                                return null;
                                            });
                                } catch (Exception e) {
                                    failTopicFuture(topic, topicFuture, e);
                                }
                            }

                            @Override
                            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                                if (!createIfMissing && exception instanceof ManagedLedgerNotFoundException) {
                                    context.finishTrace(openMlTracePoint, null);
                                    // We were just trying to load a topic and the topic doesn't exist
                                    try {
                                        pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
                                    } catch (RejectedExecutionException e) {
                                        // The Pulsar executor is shut down while the broker is closing. Remove the
                                        // entry inline so that the futures below are always completed.
                                        topics.remove(topic, topicFuture);
                                    }
                                    loadFuture.completeExceptionally(exception);
                                    topicFuture.complete(Optional.empty());
                                } else {
                                    context.finishTrace(openMlTracePoint, exception);
                                    requireFreshOwnershipAfterFailedLoad(topic, topicFuture, exception);
                                    failTopicFuture(topic, topicFuture, new PersistenceException(exception));
                                }
                            }
                        }, () -> isTopicNsOwnedByBrokerAsync(topicName), null);
            }).exceptionally(ex -> {
                failTopicFuture(topic, topicFuture, ex);
                return null;
            });
            return null;
        }).exceptionally((exception) -> {
            boolean migrationFailure = exception.getCause() instanceof TopicMigratedException;
            String msg = migrationFailure ? "Topic is already migrated" :
                "Failed to get topic configuration";
            log.warn()
                    .attr("topic", topic)
                    .log(msg);
            failTopicFuture(topic, topicFuture, exception);
            return null;
        });
    }

    private CompletableFuture<Void> checkTopicAlreadyMigrated(TopicName topicName) {
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())
                || SystemTopicNames.isEventSystemTopic(topicName)
                || NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            return CompletableFuture.completedFuture(null);
        }
        return AbstractTopic.isClusterMigrationEnabled(pulsar, topicName.toString())
                .thenCompose(isMigrated -> {
                    if (isMigrated) {
                        return CompletableFuture.failedFuture(
                                new TopicMigratedException(topicName + " already migrated"));
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    public CompletableFuture<ManagedLedgerConfig> getManagedLedgerConfig(@NonNull TopicName topicName) {
        return getManagedLedgerConfig(topicName, null);
    }

    private CompletableFuture<ManagedLedgerConfig> getManagedLedgerConfig(
            @NonNull TopicName topicName, @Nullable TopicLoadingContext context) {
        if (topicName == null) {
            return FutureUtil.failedFuture(new NullPointerException("topicName"));
        }
        NamespaceName namespace = topicName.getNamespaceObject();
        ServiceConfiguration serviceConfig = pulsar.getConfiguration();

        NamespaceResources nsr = pulsar.getPulsarResources().getNamespaceResources();
        LocalPoliciesResources lpr = pulsar.getPulsarResources().getLocalPolicies();
        final CompletableFuture<Optional<TopicPolicies>> topicPoliciesFuture =
                context == null ? getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.LOCAL_ONLY)
                        : context.trace(TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES,
                                getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.LOCAL_ONLY));
        final CompletableFuture<Optional<TopicPolicies>> globalTopicPoliciesFuture =
                context == null ? getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.GLOBAL_ONLY)
                        : context.trace(TopicLoadingTracePoints.GLOBAL_TOPIC_POLICIES,
                                getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.GLOBAL_ONLY));
        final CompletableFuture<Optional<Policies>> nsPolicies = context == null
                ? nsr.getPoliciesAsync(namespace)
                : context.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES, nsr.getPoliciesAsync(namespace));
        final CompletableFuture<Optional<LocalPolicies>> lcPolicies = context == null
                ? lpr.getLocalPoliciesAsync(namespace)
                : context.trace(TopicLoadingTracePoints.LOCAL_POLICIES, lpr.getLocalPoliciesAsync(namespace));
        return topicPoliciesFuture.thenCombine(globalTopicPoliciesFuture, (topicP, globalTopicP) -> {
            return new ImmutablePair<>(topicP, globalTopicP);
        }).thenCombine(nsPolicies, (topicPoliciesPair, np) -> {
            return new ImmutablePair<>(topicPoliciesPair, np);
        }).thenCombine(lcPolicies, (combined, localPolicies) -> {
            Optional<TopicPolicies> topicP = combined.getLeft().getLeft();
            Optional<TopicPolicies> globalTopicP = combined.getLeft().getRight();
            Optional<Policies> policies = combined.getRight();

            PersistencePolicies persistencePolicies = null;
            RetentionPolicies retentionPolicies = null;
            OffloadPoliciesImpl topicLevelOffloadPolicies = null;
            if (topicP.isPresent() && topicP.get().getPersistence() != null) {
                persistencePolicies = topicP.get().getPersistence();
            } else if (globalTopicP.isPresent() && globalTopicP.get().getPersistence() != null) {
                persistencePolicies = globalTopicP.get().getPersistence();
            }
            if (topicP.isPresent() && topicP.get().getRetentionPolicies() != null) {
                retentionPolicies = topicP.get().getRetentionPolicies();
            } else if (globalTopicP.isPresent() && globalTopicP.get().getRetentionPolicies() != null) {
                retentionPolicies = globalTopicP.get().getRetentionPolicies();
            }
            if (topicP.isPresent() && topicP.get().getOffloadPolicies() != null) {
                topicLevelOffloadPolicies = topicP.get().getOffloadPolicies();
            } else if (globalTopicP.isPresent() && globalTopicP.get().getOffloadPolicies() != null) {
                topicLevelOffloadPolicies = globalTopicP.get().getOffloadPolicies();
            }

            if (persistencePolicies == null) {
                persistencePolicies = policies.map(p -> p.persistence).orElseGet(
                        () -> new PersistencePolicies(serviceConfig.getManagedLedgerDefaultEnsembleSize(),
                                serviceConfig.getManagedLedgerDefaultWriteQuorum(),
                                serviceConfig.getManagedLedgerDefaultAckQuorum(),
                                serviceConfig.getManagedLedgerDefaultMarkDeleteRateLimit()));
            }

            if (retentionPolicies == null) {
                if (SystemTopicNames.isSystemTopic(topicName)) {
                    log.debug().attr("topic", topicName).log("Disable data retention policy for system topic.");
                    retentionPolicies = new RetentionPolicies(0, 0);
                } else {
                    retentionPolicies = policies.map(p -> p.retention_policies).orElseGet(
                            () -> new RetentionPolicies(serviceConfig.getDefaultRetentionTimeInMinutes(),
                                    serviceConfig.getDefaultRetentionSizeInMB())
                    );
                }
            }

            ManagedLedgerConfig managedLedgerConfig = new ManagedLedgerConfig();
            managedLedgerConfig.setEnsembleSize(persistencePolicies.getBookkeeperEnsemble());
            managedLedgerConfig.setWriteQuorumSize(persistencePolicies.getBookkeeperWriteQuorum());
            managedLedgerConfig.setAckQuorumSize(persistencePolicies.getBookkeeperAckQuorum());
            managedLedgerConfig.setStorageClassName(persistencePolicies.getManagedLedgerStorageClassName());

            if (serviceConfig.isStrictBookieAffinityEnabled()) {
                managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyClassName(
                        IsolatedBookieEnsemblePlacementPolicy.class);
                if (localPolicies.isPresent() && localPolicies.get().bookieAffinityGroup != null) {
                    Map<String, Object> properties = new HashMap<>();
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.ISOLATION_BOOKIE_GROUPS,
                            localPolicies.get().bookieAffinityGroup.getBookkeeperAffinityGroupPrimary());
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.SECONDARY_ISOLATION_BOOKIE_GROUPS,
                            localPolicies.get().bookieAffinityGroup.getBookkeeperAffinityGroupSecondary());
                    managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyProperties(properties);
                } else if (isSystemTopic(topicName)) {
                    Map<String, Object> properties = new HashMap<>();
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.ISOLATION_BOOKIE_GROUPS, "*");
                    properties.put(IsolatedBookieEnsemblePlacementPolicy
                            .SECONDARY_ISOLATION_BOOKIE_GROUPS, "*");
                    managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyProperties(properties);
                } else {
                    Map<String, Object> properties = new HashMap<>();
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.ISOLATION_BOOKIE_GROUPS, "");
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.SECONDARY_ISOLATION_BOOKIE_GROUPS, "");
                    managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyProperties(properties);
                }
            } else {
                if (localPolicies.isPresent() && localPolicies.get().bookieAffinityGroup != null) {
                    managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyClassName(
                            IsolatedBookieEnsemblePlacementPolicy.class);
                    Map<String, Object> properties = new HashMap<>();
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.ISOLATION_BOOKIE_GROUPS,
                            localPolicies.get().bookieAffinityGroup.getBookkeeperAffinityGroupPrimary());
                    properties.put(IsolatedBookieEnsemblePlacementPolicy.SECONDARY_ISOLATION_BOOKIE_GROUPS,
                            localPolicies.get().bookieAffinityGroup.getBookkeeperAffinityGroupSecondary());
                    managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyProperties(properties);
                }
            }

            managedLedgerConfig.setThrottleMarkDelete(persistencePolicies.getManagedLedgerMaxMarkDeleteRate() >= 0
                    ? persistencePolicies.getManagedLedgerMaxMarkDeleteRate()
                    : serviceConfig.getManagedLedgerDefaultMarkDeleteRateLimit());
            managedLedgerConfig.setLedgerDeletionSemaphore(this.ledgerDeletionSemaphore);
            managedLedgerConfig.setLedgerDeleteExecutor(this.ledgerDeletionExecutorProvider != null
                    ? this.ledgerDeletionExecutorProvider.getExecutor() : null);
            managedLedgerConfig.setDigestType(serviceConfig.getManagedLedgerDigestType());
            managedLedgerConfig.setPassword(serviceConfig.getManagedLedgerPassword());

            managedLedgerConfig
                    .setMaxUnackedRangesToPersist(serviceConfig.getManagedLedgerMaxUnackedRangesToPersist());
            managedLedgerConfig.setMaxBatchDeletedIndexToPersist(
                    serviceConfig.getManagedLedgerMaxBatchDeletedIndexToPersist());
            managedLedgerConfig
                    .setPersistIndividualAckAsLongArray(serviceConfig.isManagedLedgerPersistIndividualAckAsLongArray());
            managedLedgerConfig.setPersistentUnackedRangesWithMultipleEntriesEnabled(
                    serviceConfig.isPersistentUnackedRangesWithMultipleEntriesEnabled());
            managedLedgerConfig.setMaxUnackedRangesToPersistInMetadataStore(
                    serviceConfig.getManagedLedgerMaxUnackedRangesToPersistInMetadataStore());
            managedLedgerConfig.setMaxEntriesPerLedger(serviceConfig.getManagedLedgerMaxEntriesPerLedger());
            managedLedgerConfig
                    .setMaximumRolloverTime(serviceConfig.getManagedLedgerMaxLedgerRolloverTimeMinutes(),
                            TimeUnit.MINUTES);
            managedLedgerConfig
                    .setMinimumRolloverTime(serviceConfig.getManagedLedgerMinLedgerRolloverTimeMinutes(),
                            TimeUnit.MINUTES);
            managedLedgerConfig.setMaxSizePerLedgerMb(serviceConfig.getManagedLedgerMaxSizePerLedgerMbytes());

            managedLedgerConfig.setMetadataOperationsTimeoutSeconds(
                    serviceConfig.getManagedLedgerMetadataOperationsTimeoutSeconds());
            managedLedgerConfig
                    .setReadEntryTimeoutSeconds(serviceConfig.getManagedLedgerReadEntryTimeoutSeconds());
            managedLedgerConfig
                    .setAddEntryTimeoutSeconds(serviceConfig.getManagedLedgerAddEntryTimeoutSeconds());
            managedLedgerConfig
                    .setMetadataMaxEntriesPerLedger(serviceConfig.getManagedLedgerCursorMaxEntriesPerLedger());

            managedLedgerConfig
                    .setLedgerRolloverTimeout(serviceConfig.getManagedLedgerCursorRolloverTimeInSeconds());
            managedLedgerConfig
                    .setRetentionTime(retentionPolicies.getRetentionTimeInMinutes(), TimeUnit.MINUTES);
            managedLedgerConfig.setRetentionSizeInMB(retentionPolicies.getRetentionSizeInMB());
            managedLedgerConfig.setAutoSkipNonRecoverableData(serviceConfig.isAutoSkipNonRecoverableData());
            managedLedgerConfig.setLedgerForceRecovery(serviceConfig.isManagedLedgerForceRecovery());
            managedLedgerConfig.setLazyCursorRecovery(serviceConfig.isLazyCursorRecovery());
            managedLedgerConfig.setInactiveLedgerRollOverTime(
                    serviceConfig.getManagedLedgerInactiveLedgerRolloverTimeSeconds(), TimeUnit.SECONDS);
            managedLedgerConfig.setInactiveOffloadedLedgerEvictionTime(
                    serviceConfig.getManagedLedgerInactiveOffloadedLedgerEvictionTimeSeconds(),
                    TimeUnit.SECONDS);
            managedLedgerConfig.setReadAheadEnabled(serviceConfig.isManagedLedgerReadAheadEnabled());
            if (serviceConfig.isCacheEvictionByExpectedReadCount()) {
                managedLedgerConfig.setCacheEvictionByMarkDeletedPosition(false);
                managedLedgerConfig.setCacheEvictionByExpectedReadCount(true);
            } else {
                managedLedgerConfig.setCacheEvictionByMarkDeletedPosition(
                        serviceConfig.isCacheEvictionByMarkDeletedPosition());
                managedLedgerConfig.setCacheEvictionByExpectedReadCount(false);
            }
            Long continueCachingAddedEntriesAfterLastActiveCursorLeavesMillis =
                    serviceConfig.getManagedLedgerContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis();
            // default to 2 * managedLedgerCacheEvictionTimeThresholdMillis if the value is unset
            managedLedgerConfig.setContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(
                    continueCachingAddedEntriesAfterLastActiveCursorLeavesMillis != null
                            ? continueCachingAddedEntriesAfterLastActiveCursorLeavesMillis
                            : 2 * serviceConfig.getManagedLedgerCacheEvictionTimeThresholdMillis());
            managedLedgerConfig.setBatchReadEnabled(serviceConfig.isManagedLedgerBatchReadEnabled());
            managedLedgerConfig.setReadEntriesCallbackInline(serviceConfig.isManagedLedgerReadEntriesCallbackInline());
            managedLedgerConfig.setAddEntryHandoverMaxBatchItems(
                    Math.max(0, serviceConfig.getManagedLedgerAddEntryHandoverMaxBatchItems()));
            managedLedgerConfig.setAddEntryHandoverMaxBatchBytesSize(
                    Math.max(0, serviceConfig.getManagedLedgerAddEntryHandoverMaxBatchBytesSize()));
            managedLedgerConfig.setMinimumBacklogCursorsForCaching(
                    serviceConfig.getManagedLedgerMinimumBacklogCursorsForCaching());
            managedLedgerConfig.setMinimumBacklogEntriesForCaching(
                    serviceConfig.getManagedLedgerMinimumBacklogEntriesForCaching());
            managedLedgerConfig.setMaxBacklogBetweenCursorsForCaching(
                    serviceConfig.getManagedLedgerMaxBacklogBetweenCursorsForCaching());

            OffloadPoliciesImpl nsLevelOffloadPolicies =
                    (OffloadPoliciesImpl) policies.map(p -> p.offload_policies).orElse(null);
            OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.mergeConfiguration(
                    topicLevelOffloadPolicies,
                    OffloadPoliciesImpl.oldPoliciesCompatible(nsLevelOffloadPolicies, policies.orElse(null)),
                    getPulsar().getConfig().getProperties());
            if (topicLevelOffloadPolicies != null) {
                try {
                    LedgerOffloader topicLevelLedgerOffLoader = pulsar().createManagedLedgerOffloader(offloadPolicies);
                    managedLedgerConfig.setLedgerOffloader(topicLevelLedgerOffLoader);
                } catch (PulsarServerException e) {
                    throw new RuntimeException(e);
                }
            } else {
                //If the topic level policy is null, use the namespace level
                managedLedgerConfig
                        .setLedgerOffloader(pulsar.getManagedLedgerOffloader(namespace, offloadPolicies));
            }
            if (managedLedgerConfig.getLedgerOffloader() != null
                    && managedLedgerConfig.getLedgerOffloader().isAppendable()
                    && (NamespaceService.isSystemServiceNamespace(namespace.toString())
                            || SystemTopicNames.isSystemTopic(topicName))) {
                managedLedgerConfig.setLedgerOffloader(
                        new NonAppendableLedgerOffloader(managedLedgerConfig.getLedgerOffloader()));
            }

            managedLedgerConfig.setTriggerOffloadOnTopicLoad(serviceConfig.isTriggerOffloadOnTopicLoad());

            managedLedgerConfig.setDeletionAtBatchIndexLevelEnabled(
                    serviceConfig.isAcknowledgmentAtBatchIndexLevelEnabled());
            managedLedgerConfig.setNewEntriesCheckDelayInMillis(
                    serviceConfig.getManagedLedgerNewEntriesCheckDelayInMillis());
            return managedLedgerConfig;
        }).exceptionally(ex -> {
            final Throwable rc = FutureUtil.unwrapCompletionException(ex);
            log.error().attr("topic", topicName)
                    .exceptionMessage(rc)
                    .log("Topic creation encountered an exception"
                            + " by initialize topic policies service");
            final String errorInfo = String.format(
                    "Topic creation encountered an exception by initialize"
                            + " topic policies service. topic_name=%s"
                            + " error_message=%s",
                    topicName, rc.getMessage());
            throw FutureUtil.wrapToCompletionException(
                    new ServiceUnitNotReadyException(errorInfo));
        });
    }

    private void addTopicToStatsMaps(TopicName topicName, Topic topic) {
        long refreshVersion = topicStatsMapsRefreshVersion.get();
        pulsar.getNamespaceService().getBundleAsync(topicName)
                .thenCompose(namespaceBundle -> addTopicToStatsMaps(topicName, topic, namespaceBundle, refreshVersion))
                .exceptionally(ex -> {
                    log.warn()
                            .exception(ex)
                            .log("Got exception when retrieving bundle name during create persistent topic");
                    return null;
                });
    }

    private CompletableFuture<Void> addTopicToStatsMaps(TopicName topicName, Topic topic,
                                                        NamespaceBundle namespaceBundle, long refreshVersion) {
        if (namespaceBundle == null) {
            invalidateOfflineTopicStatCache(topicName);
            return CompletableFuture.completedFuture(null);
        }
        boolean retry;
        boolean skipped = false;
        synchronized (multiLayerTopicsMap) {
            if (refreshVersion != topicStatsMapsRefreshVersion.get()) {
                retry = true;
            } else if (isTopicRemovedOrRemoving(topicName, topic)) {
                retry = false;
                skipped = true;
            } else {
                String serviceUnit = namespaceBundle.toString();
                multiLayerTopicsMap.computeIfAbsent(topicName.getNamespace(),
                        __ -> new ConcurrentHashMap<>()
                ).computeIfAbsent(serviceUnit, __ -> new ConcurrentHashMap<>()
                ).put(topicName.toString(), topic);
                retry = false;
            }
        }
        if (skipped) {
            return CompletableFuture.completedFuture(null);
        }
        if (retry) {
            // A split or transfer refreshed the index while this lookup was in flight. Re-resolve the current
            // bundle instead of recreating an entry for the retired bundle.
            long currentRefreshVersion = topicStatsMapsRefreshVersion.get();
            return pulsar.getNamespaceService().getBundleAsync(topicName)
                    .thenCompose(currentBundle ->
                            addTopicToStatsMaps(topicName, topic, currentBundle, currentRefreshVersion));
        }
        invalidateOfflineTopicStatCache(topicName);
        return CompletableFuture.completedFuture(null);
    }

    private boolean isTopicRemovedOrRemoving(TopicName topicName, Topic topic) {
        if (!(topic instanceof AbstractTopic abstractTopic)) {
            return false;
        }
        CompletableFuture<Optional<Topic>> createFuture = abstractTopic.getCreateFuture();
        // Cleanup evicts the future before clearing the removal marker. Check the marker first so that
        // cleanup finishing between the two reads cannot make a removed topic look live.
        return createFuture != null && (topicCacheRemovalsInProgress.contains(createFuture)
                || topics.get(topicName.toString()) != createFuture);
    }

    public void refreshTopicToStatsMaps(NamespaceBundle oldBundle) {
        requireNonNull(oldBundle);
        try {
            List<Topic> topics;
            synchronized (multiLayerTopicsMap) {
                topicStatsMapsRefreshVersion.incrementAndGet();
                // retrieve all topics under existing old bundle
                topics = getAllTopicsFromNamespaceBundle(oldBundle.getNamespaceObject().toString(),
                        oldBundle.toString());
                // remove old bundle from the map
                final var namespaceTopicsMap = multiLayerTopicsMap.get(oldBundle.getNamespaceObject().toString());
                if (namespaceTopicsMap != null) {
                    namespaceTopicsMap.remove(oldBundle.toString());
                }
                pulsarStats.invalidBundleStats(oldBundle.toString());
            }
            if (!isEmpty(topics)) {
                // add topic under new split bundles which already updated into NamespaceBundleFactory.bundleCache
                topics.forEach(t -> addTopicToStatsMaps(TopicName.get(t.getName()), t));
            }
        } catch (Exception e) {
            log.warn().exception(e).log("Got exception while refreshing topicStats map");
        }
    }

    public PersistentOfflineTopicStats getOfflineTopicStat(TopicName topicName) {
        return offlineTopicStatCache.get(topicName);
    }

    public void cacheOfflineTopicStats(TopicName topicName, PersistentOfflineTopicStats offlineTopicStats) {
        offlineTopicStatCache.put(topicName, offlineTopicStats);
    }

    public void invalidateOfflineTopicStatCache(TopicName topicName) {
        PersistentOfflineTopicStats removed = offlineTopicStatCache.remove(topicName);
        if (removed != null) {
            log.info()
                    .attr("persistenceNamingEncoding", topicName.getPersistenceNamingEncoding())
                    .log("Removed cached offline topic stat for");
        }
    }

    /**
     * Get a reference to a topic that is currently loaded in the broker.
     *
     * This method will not make the broker attempt to load the topic if it's not already.
     */
    public Optional<Topic> getTopicReference(String topic) {
          CompletableFuture<Optional<Topic>> future = topics.get(topic);
        if (future != null && future.isDone() && !future.isCompletedExceptionally()) {
            return future.join();
        } else {
            return Optional.empty();
        }
    }

    /** Install the reload gate before the fenced topic can remove its cache entry. */
    public void requireFreshOwnershipBeforeTopicReadmission(PersistentTopic failedTopic) {
        // The topic may still be loading: a fence seen while it initializes also closes it and removes its load.
        requireFreshOwnershipBeforeReload(failedTopic.getName(), future -> future == failedTopic.getCreateFuture()
                || (future.isDone() && !future.isCompletedExceptionally()
                    && future.join().orElse(null) == failedTopic));
    }

    /**
     * A load that failed because another broker opened the topic's managed ledger must not be retried on the cached
     * ownership. Install the reload gate while the failed load is still cached.
     */
    private void requireFreshOwnershipAfterFailedLoad(String topic, CompletableFuture<Optional<Topic>> topicFuture,
                                                     Throwable error) {
        if (isOwnershipConflict(error)) {
            requireFreshOwnershipBeforeReload(topic, future -> future == topicFuture);
        }
    }

    private void requireFreshOwnershipBeforeReload(String topic,
                                                   Predicate<CompletableFuture<Optional<Topic>>> isFailedEntry) {
        try {
            topics.computeIfPresent(topic, (name, future) -> {
                if (isFailedEntry.test(future)) {
                    pulsar.getNamespaceService().requireFreshOwnershipBeforeReadmission(TopicName.get(name));
                }
                return future;
            });
        } catch (RuntimeException e) {
            // The caller still removes the failed topic or load. Without the gate, a reload uses the cached ownership.
            log.warn().attr("topic", topic).exception(e)
                    .log("Failed to require fresh namespace ownership before reloading the topic after an ownership"
                            + " conflict");
        }
    }

    // A fence, or a version conflict anywhere in the cause chain, shows that another broker opened the ledger. This
    // includes a cursor-metadata conflict during initialization: the cursor lets it escape only after its own
    // ownership check fails, so gating that case is intended.
    private static boolean isOwnershipConflict(Throwable error) {
        return ExceptionUtils.indexOfType(error, ManagedLedgerFencedException.class) >= 0
                || ExceptionUtils.indexOfType(error, ManagedLedgerException.BadVersionException.class) >= 0;
    }

    private void onTopicCacheEntryAdded(String name, CompletableFuture<Optional<Topic>> future) {
        SegmentOwnerState ownerState = segmentOwnerState;
        if (ownerState != null) {
            try {
                ownerState.onTopicCacheEntryAdded(name, future);
            } catch (Exception error) {
                log.debug().attr("topic", name).exceptionMessage(error)
                        .log("Failed to observe cached segment ownership");
            }
        }
    }

    public void onTopicTerminated(Topic topic) {
        SegmentOwnerState ownerState = segmentOwnerState;
        if (ownerState != null) {
            try {
                ownerState.onTopicTerminated(topic);
            } catch (Exception error) {
                log.debug().attr("topic", topic.getName()).exceptionMessage(error)
                        .log("Failed to observe terminated segment ownership");
            }
        }
    }

    public void onMetadataSessionEvent(SessionEvent event) {
        SegmentOwnerState ownerState = segmentOwnerState;
        if (ownerState != null) {
            try {
                ownerState.onMetadataSessionEvent(event);
            } catch (Exception error) {
                log.debug().attr("event", event).exceptionMessage(error)
                        .log("Failed to update segment-owner metadata cache state");
            }
        }
    }

    public void updateRates() {
        SegmentOwnerState ownerState = segmentOwnerState;
        if (ownerState != null) {
            try {
                ownerState.onStatsUpdate();
            } catch (Exception error) {
                log.debug().exceptionMessage(error).log("Failed to repair segment-owner metadata cache misses");
            }
        }
        synchronized (pulsarStats) {
            pulsarStats.updateStats(multiLayerTopicsMap);

            Summary.rotateLatencyCollection();
        }
    }

    public void getDimensionMetrics(Consumer<ByteBuf> consumer) {
        pulsarStats.getDimensionMetrics(consumer);
    }

    public List<Metrics> getTopicMetrics() {
        return pulsarStats.getTopicMetrics();
    }

    public Map<String, NamespaceBundleStats> getBundleStats() {
        return pulsarStats.getBundleStats();
    }

    public Semaphore getLookupRequestSemaphore() {
        return lookupRequestSemaphore.get();
    }

    public void checkGC() {
        forEachTopic(Topic::checkGC);
    }

    public void checkInactiveReplication() {
        forEachTopic(topic -> {
            if (topic instanceof AbstractTopic abstractTopic) {
                abstractTopic.disconnectReplicatorsIfNoTrafficAndBacklog();
            }
        });
    }

    public void checkClusterMigration() {
        forEachTopic(topic -> topic.checkClusterMigration().whenComplete((ignored, error) -> {
            if (error != null) {
                log.warn().attr("topic", topic.getName()).exception(error).log("Failed to check cluster migration");
            }
        }));
    }

    public void checkMessageExpiry() {
        forEachTopic(Topic::checkMessageExpiry);
    }

    public void checkReplicationPolicies() {
        forEachTopic(topic -> topic.checkReplication().whenComplete((ignored, error) -> {
            if (error != null) {
                log.warn().attr("topic", topic.getName()).exception(error).log("Failed to check replication policies");
            }
        }));
    }

    public void checkCompaction() {
        forEachTopic((t) -> {
                if (t instanceof PersistentTopic) {
                    ((PersistentTopic) t).checkCompaction();
                }
            });
    }

    public void checkMessageDeduplicationInfo() {
        forEachTopic(Topic::checkMessageDeduplicationInfo);
    }

    public void checkInactiveSubscriptions() {
        forEachTopic(Topic::checkInactiveSubscriptions);
    }

    /**
     * Iterates over all loaded topics in the broker.
     */
    public void forEachTopic(Consumer<Topic> consumer) {
        topics.forEach((n, t) -> {
            Optional<Topic> topic = extractTopic(t);
            topic.ifPresent(consumer::accept);
        });
    }

    /**
     * Iterates over all loaded topics in the broker, and also over the topics that are still loading once their load
     * completes. This is meant for dynamic configuration listeners: a topic that is still loading has already read
     * the broker-level configuration when it was created, so it would otherwise keep the value from before the
     * update. The consumer runs on the broker executor for a topic that completes its load later, and it reads the
     * current configuration at that time.
     */
    private void forEachTopicIncludingLoading(Consumer<Topic> consumer) {
        topics.forEach((n, t) -> {
            if (t.isDone()) {
                extractTopic(t).ifPresent(consumer);
            } else {
                t.thenAcceptAsync(topic -> topic.ifPresent(consumer), pulsar.getExecutor());
            }
        });
    }

    private final Map<TopicName, CompletableFuture<Void>> publishTraceStarts = new HashMap<>();
    private final Object brokerTraceLock = new Object();
    private volatile PublishTraceRule brokerTraceRule;

    public CompletableFuture<PublishTraceResponse> serializePublishTraceStart(
            TopicName name, Supplier<CompletableFuture<PublishTraceResponse>> action) {
        var done = new CompletableFuture<Void>();
        CompletableFuture<Void> previous;
        synchronized (publishTraceStarts) {
            previous = publishTraceStarts.put(name, done);
        }
        var ready = previous == null ? CompletableFuture.<Void>completedFuture(null) : previous;
        return ready.thenComposeAsync(__ -> action.get(), executor()).whenComplete((result, error) -> {
            synchronized (publishTraceStarts) {
                publishTraceStarts.remove(name, done);
            }
            done.complete(null);
        });
    }

    public Result startBrokerPublishTrace(String target, PublishTraceRule request) {
        synchronized (brokerTraceLock) {
            PublishTraceRule current = brokerTraceRule;
            if (current != null && current.active(System.currentTimeMillis()) != null) {
                return current.matches(request) ? current.result(target, "retained")
                        : Result.failed(target, "A broker rule with different parameters is active", true);
            }
            brokerTraceRule = request;
            forEachPersistentTopic(topic -> topic.applyBrokerTraceOnce(request));
            pulsar.getExecutor().schedule(() -> {
                synchronized (brokerTraceLock) {
                    if (brokerTraceRule == request) {
                        brokerTraceRule = null;
                    }
                }
                forEachPersistentTopic(PersistentTopic::activePublishTraceRule);
            }, Math.max(0, request.expiresAt() - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
            return request.result(target, "started");
        }
    }

    public void forEachPersistentTopic(Consumer<PersistentTopic> consumer) {
        topics.values().stream().map(BrokerService::extractTopic)
                .map(topicOp -> topicOp.filter(topic -> topic instanceof PersistentTopic))
                .forEach(topicOp -> topicOp.ifPresent(topic -> consumer.accept((PersistentTopic) topic)));
    }

    public BacklogQuotaManager getBacklogQuotaManager() {
        return this.backlogQuotaManager;
    }

    public void monitorBacklogQuota() {
        long startTimeMillis = System.currentTimeMillis();
        forEachPersistentTopic(topic -> checkBacklogQuota(topic).whenComplete((unused, throwable) -> {
            if (throwable != null) {
                log.error()
                        .attr("topic", topic.getName())
                        .exception(throwable)
                        .log("Error when checkBacklogQuota() in monitorBacklogQuota");
            }
            backlogQuotaCheckDuration.observe(
                    MILLISECONDS.toSeconds(System.currentTimeMillis() - startTimeMillis));
        }));
    }

    @VisibleForTesting
    CompletableFuture<Void> checkBacklogQuota(PersistentTopic topic) {
        return FutureUtil.supplySafely(() -> {
            // Size eviction waits for BookKeeper, so run it on the quota checker before the backlog age read.
            if (topic.isSizeBacklogExceeded()) {
                var quotaManager = getBacklogQuotaManager();
                quotaManager.handleExceededBacklogQuota(topic,
                        BacklogQuota.BacklogQuotaType.destination_storage, false);
                if (!quotaManager.shouldCheckAgeAfterSizeEviction(topic)) {
                    return topic.updateOldPositionInfo();
                }
            }
            var timeQuotaExceeded = topic.updateOldPositionInfo()
                    .thenCompose(__ -> topic.checkTimeBacklogExceeded(false));
            return timeQuotaExceeded.thenAccept(isExceeded -> {
                if (isExceeded) {
                    getBacklogQuotaManager().handleExceededBacklogQuota(topic,
                            BacklogQuota.BacklogQuotaType.message_age,
                            pulsar.getConfiguration().isPreciseTimeBasedBacklogQuotaCheck());
                } else {
                    log.debug().attr("topic", topic.getName()).log("Quota not exceeded");
                }
            });
        });
    }

    public CompletableFuture<Void> refreshSubscriptionBacklogAge() {
        if (!pulsar.getConfiguration().isExposeSubscriptionBacklogAgeInPrometheus()) {
            return CompletableFuture.completedFuture(null);
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        forEachPersistentTopic(topic -> futures.add(topic.updateSubscriptionOldPositionInfo()));
        return FutureUtil.waitForAll(futures).exceptionally(throwable -> {
            log.warn()
                    .exception(throwable)
                    .log("Error when refreshSubscriptionBacklogAge()");
            return null;
        });
    }

    public CompletableFuture<Boolean> isTopicNsOwnedByBrokerAsync(TopicName topicName) {
        return pulsar.getNamespaceService().isServiceUnitOwnedAsync(topicName)
                .handle((hasOwnership, t) -> {
                    if (t == null) {
                        return hasOwnership;
                    } else {
                        log.warn()
                                .attr("topic", topicName)
                                .exceptionMessage(t)
                                .log("Failed to check the ownership of the topic");
                        return false;
                    }
                });
    }

    public CompletableFuture<Void> checkTopicNsOwnership(final String topic) {
        TopicName topicName = TopicName.get(topic);
        final var namespaceService = pulsar.getNamespaceService();

        return namespaceService.getBundleAsync(topicName).thenCompose(bundle ->
                namespaceService.checkBundleOwnership(topicName, bundle).thenCompose(ownedByThisInstance -> {
                    if (ownedByThisInstance) {
                        return CompletableFuture.completedFuture(null);
                    } else {
                        String msg = String.format("Namespace bundle (%s) for topic (%s) not served by this instance:"
                                + "%s. Please redo the lookup.", bundle, topic, pulsar.getBrokerId());
                        log.warn(msg);
                        return FutureUtil.failedFuture(new ServiceUnitNotReadyException(msg));
                    }
                }));
    }

    private CompletableFuture<Void> checkTopicNsOwnership(TopicLoadingContext context) {
        return FutureUtil.supplySafely(context.getOwnershipChecker()).thenCompose(owned -> {
            if (owned && !context.isClosed() && !context.getTopicFuture().isCompletedExceptionally()) {
                return CompletableFuture.completedFuture(null);
            }
            return FutureUtil.failedFuture(new ServiceUnitNotReadyException(
                    "Namespace ownership changed while loading topic " + context.getTopicName()
                            + ". Please redo the lookup."));
        });
    }

    public CompletableFuture<Integer> unloadServiceUnit(NamespaceBundle serviceUnit,
            boolean disconnectClients,
            boolean closeWithoutWaitingClientDisconnect, long timeout, TimeUnit unit) {
        return unloadServiceUnit(serviceUnit, disconnectClients, closeWithoutWaitingClientDisconnect, timeout, unit,
                getTopicFuturesInBundle(serviceUnit));
    }

    /**
     * Same as {@link #unloadServiceUnit(NamespaceBundle, boolean, boolean, long, TimeUnit)}, but takes the topic
     * futures to unload as given, instead of scanning {@link #topics} again. Callers that also need to run
     * {@link #cleanUnloadedTopicFromCache(NamespaceBundle, Map)} afterward should capture the snapshot once via
     * {@link #getTopicFuturesInBundle(NamespaceBundle)} and pass the very same map to both calls: reusing one
     * snapshot guarantees the cleanup step can neither miss a topic this call targeted, nor evict one it never
     * observed (for example one installed by a newer ownership generation while this call was still running).
     */
    public CompletableFuture<Integer> unloadServiceUnit(NamespaceBundle serviceUnit,
            boolean disconnectClients,
            boolean closeWithoutWaitingClientDisconnect, long timeout, TimeUnit unit,
            Map<String, CompletableFuture<Optional<Topic>>> topicFutures) {
        CompletableFuture<Integer> future = unloadServiceUnit(
                serviceUnit, disconnectClients, closeWithoutWaitingClientDisconnect, topicFutures);
        ScheduledFuture<?> taskTimeout = executor().schedule(() -> {
            if (!future.isDone()) {
                log.warn().attr("serviceUnit", serviceUnit).log("Unloading of has timed out");
                // Complete the future with no error
                future.complete(0);
            }
        }, timeout, unit);

        future.whenComplete((r, ex) -> taskTimeout.cancel(true));
        return future;
    }

    /**
     * Unload all the topic served by the broker service under the given service unit.
     *
     * @param serviceUnit
     * @param disconnectClients disconnect clients
     * @param closeWithoutWaitingClientDisconnect don't wait for clients to disconnect
     *                                           and forcefully close managed-ledger
     * @return
     */
    private CompletableFuture<Integer> unloadServiceUnit(NamespaceBundle serviceUnit,
                                                         boolean disconnectClients,
                                                         boolean closeWithoutWaitingClientDisconnect,
                                                         Map<String, CompletableFuture<Optional<Topic>>>
                                                                 topicFutures) {
        List<CompletableFuture<Void>> closeFutures = new ArrayList<>();
        topicFutures.forEach((name, topicFuture) -> {
            TopicName topicName = TopicName.get(name);
            if (isSkippedOnUnload(topicName)) {
                if (ExtensibleLoadManagerImpl.debug(pulsar.getConfiguration(), log)) {
                    log.info()
                            .attr("topic", topicName)
                            .log("Skip unloading ExtensibleLoadManager internal topics. Such internal topic "
                                    + "should be closed when shutting down the broker.");
                }
                return;
            }

            // Topic needs to be unloaded
            log.info().attr("topic", topicName).log("Unloading topic");
            // get() throws directly on cancellation. Let the close stage below propagate it to waitForAll.
            if (topicFuture.isCompletedExceptionally() && !topicFuture.isCancelled()) {
                try {
                    topicFuture.get();
                } catch (InterruptedException | ExecutionException ex) {
                    if (ex.getCause() instanceof ServiceUnitNotReadyException) {
                        // Topic was already unloaded
                        log.debug().attr("topic", topicName).log("Topic was already unloaded");
                        return;
                    } else {
                        log.warn().attr("topic", topicName).exception(ex).log("Got exception when closing topic");
                    }
                }
            }
            closeFutures.add(topicFuture
                    .thenCompose(t -> t.isPresent() ? t.get().close(
                            disconnectClients, closeWithoutWaitingClientDisconnect)
                            : CompletableFuture.completedFuture(null))
                    .exceptionally(e -> {
                        // Releasing the bundle can fence a cursor open during topic initialization. The loader
                        // cleans up that topic. A fence from closing a loaded topic must still fail the unload.
                        if (topicFuture.isCompletedExceptionally()
                                && ExceptionUtils.indexOfType(e, ManagedLedgerFencedException.class) >= 0) {
                            return null;
                        }
                        if (e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException
                                && e.getMessage().contains("Please redo the lookup")) {
                            log.warn().attr("topic", topicName).log("Topic ownership check failed. Skipping it");
                            return null;
                        }
                        throw FutureUtil.wrapToCompletionException(e);
                    }));
        });

        if (getPulsar().getConfig().isTransactionCoordinatorEnabled()
                && serviceUnit.getNamespaceObject().equals(NamespaceName.SYSTEM_NAMESPACE)) {
            TransactionMetadataStoreService metadataStoreService =
                    this.getPulsar().getTransactionMetadataStoreService();
            // if the store belongs to this bundle, remove and close the store
            this.getPulsar().getTransactionMetadataStoreService().getStores().values().stream().filter(store ->
                    serviceUnit.includes(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN
                            .getPartition((int) (store.getTransactionCoordinatorID().getId()))))
                    .map(TransactionMetadataStore::getTransactionCoordinatorID)
                    .forEach(tcId -> closeFutures.add(metadataStoreService.removeTransactionMetadataStore(tcId)));
        }

        return FutureUtil.waitForAll(closeFutures).thenApply(v -> closeFutures.size());
    }

    /**
     * Captures the topic futures currently cached for the given bundle. Call this before starting an unload so
     * that a later {@link #cleanUnloadedTopicFromCache(NamespaceBundle, Map)} call can remove only the exact
     * futures this unload observed, and never a newer ownership generation's entry installed afterward for the
     * same bundle.
     */
    public Map<String, CompletableFuture<Optional<Topic>>> getTopicFuturesInBundle(NamespaceBundle serviceUnit) {
        Map<String, CompletableFuture<Optional<Topic>>> topicFutures = new HashMap<>();
        topics.forEach((name, topicFuture) -> {
            if (serviceUnit.includes(TopicName.get(name))) {
                topicFutures.put(name, topicFuture);
            }
        });
        return topicFutures;
    }

    /**
     * Cleans up topics that failed to unload from the broker's topic cache, using a snapshot captured at call
     * time.
     *
     * @deprecated use {@link #cleanUnloadedTopicFromCache(NamespaceBundle, Map)} with the snapshot captured via
     * {@link #getTopicFuturesInBundle(NamespaceBundle)} before the unload started, so that a stale cleanup can
     * never evict a topic installed by a newer ownership generation while the unload was still running.
     */
    @Deprecated
    public void cleanUnloadedTopicFromCache(NamespaceBundle serviceUnit) {
        // The snapshot is captured only now, after the unload, so it cannot tell a topic this unload targeted from
        // one a newer ownership generation loaded meanwhile: only remove the topics that are still being closed.
        cleanFencedTopicsFromCache(serviceUnit, getTopicFuturesInBundle(serviceUnit));
    }

    /**
     * Cleans up the topics that failed to unload from the broker's topic cache, when the bundle ownership is being
     * released whatever the outcome of the unload. Only acts on a topic if its currently-cached future is exactly
     * the one captured in {@code topicFutures} (see {@link #getTopicFuturesInBundle(NamespaceBundle)}), so a stale
     * call for an old ownership generation can never evict or close a newer generation's topic.
     *
     * <p>A topic whose close failed has been unfenced to resume serving, but it must neither keep serving a bundle
     * this broker no longer owns nor stay cached to be reused if this broker acquires the bundle again: it is closed
     * again, without waiting for its clients to disconnect, and removed from the cache.
     */
    public void cleanUnloadedTopicFromCache(NamespaceBundle serviceUnit,
            Map<String, CompletableFuture<Optional<Topic>>> topicFutures) {
        cleanUnloadedTopicFromCache(serviceUnit, topicFutures, true);
    }

    /**
     * Cleans up a failed transfer while the bundle remains on this broker. Finish closing transferring topics
     * even if a failed close unfenced them, since they still ignore sends and acknowledgments. Leave other
     * unfenced topics cached so they can keep serving clients.
     */
    public void cleanFencedTopicsFromCache(NamespaceBundle serviceUnit,
            Map<String, CompletableFuture<Optional<Topic>>> topicFutures) {
        cleanUnloadedTopicFromCache(serviceUnit, topicFutures, false);
    }

    private void cleanUnloadedTopicFromCache(NamespaceBundle serviceUnit,
            Map<String, CompletableFuture<Optional<Topic>>> topicFutures, boolean closeFailedTopics) {
        topicFutures.forEach((topic, topicFuture) -> {
            if (isSkippedOnUnload(TopicName.get(topic))) {
                return;
            }
            Optional<Topic> topicRef = extractTopic(topicFuture);
            if (topicRef.isEmpty() || topics.get(topic) != topicFuture) {
                // Not loaded, or already removed or superseded by a newer ownership generation.
                return;
            }
            boolean fenced = topicRef.get() instanceof AbstractTopic abstractTopic && abstractTopic.isFenced();
            boolean shouldForceClose = closeFailedTopics ? !fenced : topicRef.get().isTransferring();
            if (!shouldForceClose && !fenced) {
                return;
            }
            // Claim removal before starting force-close so its callback cannot take over cache cleanup and let
            // cleanUnloadedTopicFromCache() return while topicFuture is still cached. Keep the topic cached while
            // starting the close to avoid exposing the old managed ledger to a concurrent reload; any
            // removeTopicFromCache() call from close() joins this removal's completion future so closeFuture still
            // completes after cache eviction.
            InProgressTopicCacheRemoval removal = new InProgressTopicCacheRemoval(Thread.currentThread());
            if (topicCacheRemovalsInProgress.putIfAbsent(topicFuture, removal) != null) {
                log.debug()
                        .attr("topic", topic)
                        .log("Skip removing topic from cache since cleanup is already in progress.");
                return;
            }
            Throwable failure = null;
            try {
                if (topics.get(topic) != topicFuture) {
                    return;
                }
                if (shouldForceClose) {
                    forceCloseTopicThatFailedToUnload(serviceUnit, topic, topicRef.get());
                }
                log.info()
                        .attr("value", serviceUnit.toString())
                        .attr("topic", topic)
                        .log("Clean unloaded topic from cache.");
                removeTopicFromCacheClaimed(topic, serviceUnit, topicFuture, removal);
            } catch (Throwable t) {
                failure = t;
                throw t;
            } finally {
                completeTopicCacheRemoval(topicFuture, removal, failure);
            }
        });
    }

    private void forceCloseTopicThatFailedToUnload(NamespaceBundle serviceUnit, String topic, Topic topicRef) {
        log.warn()
                .attr("bundle", serviceUnit)
                .attr("topic", topic)
                .log("Force closing a topic that failed to close while unloading its bundle");
        CompletableFuture<Void> closeFuture;
        try {
            // Not waiting for the clients to disconnect, so that failing to disconnect them cannot fail the close.
            closeFuture = topicRef.close(true, true);
        } catch (Throwable e) {
            closeFuture = CompletableFuture.failedFuture(e);
        }
        closeFuture.exceptionally(e -> {
            log.warn()
                    .attr("bundle", serviceUnit)
                    .attr("topic", topic)
                    .exception(e)
                    .log("Failed to force close a topic that failed to close while unloading its bundle");
            return null;
        });
    }

    /**
     * Whether {@link #unloadServiceUnit} leaves the topic open: the ExtensibleLoadManager internal topics are
     * closed only when the broker shuts down.
     */
    private boolean isSkippedOnUnload(TopicName topicName) {
        return ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar)
                && ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString());
    }

    public AuthorizationService getAuthorizationService() {
        return authorizationService;
    }

    /**
     * Removes the topic from the cache only if the topicName and associated createFuture match exactly.
     * The TopicEvent.UNLOAD BEFORE event is triggered while the matching cache entry is still present;
     * the SUCCESS event is triggered after it has been removed.
     *
     * @param topic The topic to be removed.
     * @return A CompletableFuture that completes when the operation is done.
     */
    public CompletableFuture<Void> removeTopicFromCache(AbstractTopic topic) {
        CompletableFuture<Optional<Topic>> createTopicFuture = topic.getCreateFuture();
        if (createTopicFuture == null) {
            log.debug()
                    .attr("topic", topic.getName())
                    .log("Skip removing topic from cache without its expected future.");
            return CompletableFuture.completedFuture(null);
        }
        InProgressTopicCacheRemoval inProgress = topicCacheRemovalsInProgress.get(createTopicFuture);
        if (inProgress != null) {
            if (inProgress.isReentrantListenerCall()) {
                log.debug()
                        .attr("topic", topic.getName())
                        .log("Skip removing topic from cache during reentrant unload listener.");
                return CompletableFuture.completedFuture(null);
            }
            log.debug()
                    .attr("topic", topic.getName())
                    .log("Join in-progress topic cache removal.");
            return inProgress.completionFuture.copy();
        }
        TopicName topicName = TopicName.get(topic.getName());
        return pulsar.getNamespaceService().getBundleAsync(topicName)
                .thenCompose(namespaceBundle ->
                        removeTopicFromCache(topic.getName(), namespaceBundle, createTopicFuture));
    }

    private CompletableFuture<Void> removeTopicFromCache(String topic, NamespaceBundle namespaceBundle,
                                                         CompletableFuture<Optional<Topic>> createTopicFuture) {
        if (createTopicFuture == null) {
            log.debug()
                    .attr("topic", topic)
                    .log("Skip removing topic from cache without its expected future.");
            return CompletableFuture.completedFuture(null);
        }
        InProgressTopicCacheRemoval removal = new InProgressTopicCacheRemoval(Thread.currentThread());
        InProgressTopicCacheRemoval existing = topicCacheRemovalsInProgress.putIfAbsent(createTopicFuture, removal);
        if (existing != null) {
            if (existing.isReentrantListenerCall()) {
                log.debug()
                        .attr("topic", topic)
                        .log("Skip removing topic from cache during reentrant unload listener.");
                return CompletableFuture.completedFuture(null);
            }
            log.debug()
                    .attr("topic", topic)
                    .log("Join in-progress topic cache removal.");
            return existing.completionFuture.copy();
        }
        Throwable failure = null;
        try {
            removeTopicFromCacheClaimed(topic, namespaceBundle, createTopicFuture, removal);
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            completeTopicCacheRemoval(createTopicFuture, removal, failure);
        }
        return removal.completionFuture.copy();
    }

    private void completeTopicCacheRemoval(CompletableFuture<Optional<Topic>> topicFuture,
                                           InProgressTopicCacheRemoval removal,
                                           Throwable failure) {
        topicCacheRemovalsInProgress.remove(topicFuture, removal);
        if (failure != null) {
            removal.completionFuture.completeExceptionally(failure);
        } else {
            removal.completionFuture.complete(null);
        }
    }

    private void removeTopicFromCacheClaimed(String topic, NamespaceBundle namespaceBundle,
                                             CompletableFuture<Optional<Topic>> createTopicFuture,
                                             InProgressTopicCacheRemoval removal) {
        if (topics.get(topic) != createTopicFuture) {
            // A stale close/unload callback must not emit unload side effects for a superseded topic future.
            log.debug()
                    .attr("topic", topic)
                    .log("Skip removing topic from cache since it was already removed or superseded.");
            return;
        }
        String bundleName = namespaceBundle.toString();
        String namespaceName = TopicName.get(topic).getNamespaceObject().toString();

        notifyUnloadStage(removal, topic, EventStage.BEFORE);

        synchronized (multiLayerTopicsMap) {
            final var namespaceMap = multiLayerTopicsMap.get(namespaceName);
            if (namespaceMap != null) {
                final var bundleMap = namespaceMap.get(bundleName);
                if (bundleMap != null) {
                    bundleMap.remove(topic);
                    if (bundleMap.isEmpty()) {
                        namespaceMap.remove(bundleName);
                    }
                }

                if (namespaceMap.isEmpty()) {
                    multiLayerTopicsMap.remove(namespaceName);
                    final ClusterReplicationMetrics clusterReplicationMetrics = pulsarStats
                            .getClusterReplicationMetrics();
                    replicationClients.forEach((cluster, client) -> {
                        clusterReplicationMetrics.remove(clusterReplicationMetrics.getKeyName(namespaceName,
                                cluster));
                    });
                }
            }
        }

        Compactor compactor = pulsar.getNullableCompactor();
        if (compactor != null) {
            compactor.getStats().removeTopic(topic);
        }
        forgetSegmentLoad(topic);

        if (!topics.remove(topic, createTopicFuture)) {
            log.debug()
                    .attr("topic", topic)
                    .log("Skip unload success because the cache entry was already removed or superseded.");
            return;
        }
        notifyUnloadStage(removal, topic, EventStage.SUCCESS);
    }

    private void notifyUnloadStage(InProgressTopicCacheRemoval removal, String topic, EventStage stage) {
        removal.notifyingUnloadListeners = true;
        try {
            topicEventsDispatcher.notify(topic, TopicEvent.UNLOAD, stage);
        } finally {
            removal.notifyingUnloadListeners = false;
        }
    }

    /**
     * Drop the load reporter's last-written cache entry for a segment topic this broker no
     * longer owns (unload / delete). Without this the cache grows unboundedly with segment
     * churn, and on a later re-acquire the first sample could be wrongly suppressed as
     * immaterial.
     */
    private void forgetSegmentLoad(String topic) {
        SegmentLoadReporter reporter = this.segmentLoadReporter;
        if (reporter == null) {
            return;
        }
        TopicName topicName = TopicName.get(topic);
        if (topicName.getDomain() != TopicDomain.segment) {
            return;
        }
        try {
            reporter.forget(SegmentTopicName.getParentTopicName(topicName),
                    SegmentTopicName.getSegmentId(topicName));
        } catch (Exception e) {
            log.debug().attr("segment", topicName).exceptionMessage(e)
                    .log("Failed to forget segment load cache entry");
        }
    }

    public long getNumberOfNamespaceBundles() {
        this.numberOfNamespaceBundles = 0;
        this.multiLayerTopicsMap.forEach((namespaceName, bundles) -> {
            this.numberOfNamespaceBundles += bundles.size();
        });
        return this.numberOfNamespaceBundles;
    }


    private void handleMetadataChanges(Notification n) {
        if (pulsar.getState() != PulsarService.State.Started) {
            String brokerId;
            try {
                brokerId = pulsar.getBrokerId();
            } catch (Exception ex) {
                log.debug().exception(ex).log("Failed to get brokerId");
                // If broker is not running, we cannot get brokerId.
                brokerId = "unknown";
            }
            // Ignore metadata changes when broker is not running
            log.info()
                    .attr("brokerId", brokerId)
                    .attr("state", pulsar.getState())
                    .attr("notification", n)
                    .log("Ignoring metadata change since broker is not running");
            return;
        }
        if (n.getType() == NotificationType.Modified && NamespaceResources.pathIsFromNamespace(n.getPath())) {
            NamespaceName ns = NamespaceResources.namespaceFromPath(n.getPath());
            handlePoliciesUpdates(ns);
        } else if (n.getType() == NotificationType.Modified
                && NamespaceResources.pathIsNamespaceLocalPolicies(n.getPath())) {
            NamespaceName ns = NamespaceResources.namespaceFromLocalPoliciesPath(n.getPath());
            handleLocalPoliciesUpdates(ns);
        } else if (pulsar().getPulsarResources().getDynamicConfigResources().isDynamicConfigurationPath(n.getPath())) {
            handleDynamicConfigurationUpdates();
        } else if (n.getType() == NotificationType.Modified
                && pulsar.getConfiguration().isActiveConsumerFailoverConsistentHashing()) {
            PartitionedTopicResources.topicNameFromPath(n.getPath()).ifPresent(this::handlePartitionsUpdate);
        }
        // Ignore unrelated notifications
    }

    // Consistent hashing assigns the partitions of a topic to the Failover consumers by the partition count, so the
    // loaded partitions re-pick their active consumers when partitions are added.
    private void handlePartitionsUpdate(TopicName partitionedTopicName) {
        fetchPartitionedTopicMetadataAsync(partitionedTopicName, true).thenAcceptAsync(metadata ->
                topics.forEach((name, topicFuture) -> {
                    TopicName topicName = TopicName.get(name);
                    if (topicName.isPartitioned()
                            && topicName.getPartitionedTopicName().equals(partitionedTopicName.toString())) {
                        topicFuture.thenAccept(topic -> topic.ifPresent(t -> t.getSubscriptions().values()
                                .forEach(subscription -> {
                                    if (subscription.getDispatcher()
                                            instanceof AbstractDispatcherSingleActiveConsumer dispatcher) {
                                        dispatcher.onPartitionsUpdate(metadata.partitions);
                                    }
                                })));
                    }
                }), pulsar.getExecutor())
                .exceptionally(ex -> {
                    log.warn().attr("topic", partitionedTopicName).exception(ex)
                            .log("Failed to re-pick the active consumers after a partition update");
                    return null;
                });
    }

    private void handleLocalPoliciesUpdates(NamespaceName namespace) {
        pulsar.getPulsarResources().getLocalPolicies().getLocalPoliciesAsync(namespace)
                .thenAcceptAsync(optLocalPolicies -> {
                    if (!optLocalPolicies.isPresent()) {
                        return;
                    }
                    LocalPolicies localPolicies = optLocalPolicies.get();
                    log.info().attr("namespace", namespace).attr("localPolicies", localPolicies).log("updating with");
                    topics.forEach((name, topicFuture) -> {
                        if (namespace.includes(TopicName.get(name))) {
                            // If the topic is already created, immediately apply the updated policies, otherwise
                            // once the topic is created it'll apply the policies update
                            topicFuture.thenAccept(topic -> {
                                log.debug().attr("name", name).log("Notifying topic that local policies have changed");
                                topic.ifPresent(t -> {
                                    if (t instanceof PersistentTopic persistentTopic) {
                                        runOnTopicPoliciesNotifyThread(t, () -> {
                                            persistentTopic.onLocalPoliciesUpdate();
                                        });
                                    }
                                });
                            });
                        }
                    });
                }, pulsar.getExecutor());
    }

    private void handlePoliciesUpdates(NamespaceName namespace) {
        pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(namespace)
                .thenAcceptAsync(optPolicies -> {
                    if (!optPolicies.isPresent() || optPolicies.get().deleted) {
                        return;
                    }

                    Policies policies = optPolicies.get();
                    log.info().attr("namespace", namespace).attr("policies", policies)
                            .log("Updating namespace with policies");

                    topics.forEach((name, topicFuture) -> {
                        TopicName topicName = TopicName.get(name);
                        if (namespace.includes(topicName)) {
                            // If the topic is already created, immediately apply the updated policies, otherwise
                            // once the topic is created it'll apply the policies update
                            topicFuture.thenAccept(topic -> {
                                log.debug().attr("topic", name).log("Notifying topic that policies have changed");

                                topic.ifPresent(t -> {
                                    runOnTopicPoliciesNotifyThread(t, () -> {
                                        t.onPoliciesUpdate(policies);
                                    });
                                });
                            });
                        }
                    });

                    // sometimes, some brokers don't receive policies-update watch and miss to remove
                    // replication-cluster and still own the bundle. That can cause data-loss for TODO: git-issue
                    unloadDeletedReplNamespace(policies, namespace);
                }, pulsar.getExecutor());
    }

    private void runOnTopicPoliciesNotifyThread(Topic t, Runnable runnable) {
        ExecutorService policiesNotifyThread;
        if (t instanceof AbstractTopic abstractTopic) {
            policiesNotifyThread = abstractTopic.getPoliciesNotifyThread();
        } else {
            policiesNotifyThread = getTopicPoliciesNotifyThread(
                    SegmentTopicPolicies.topicPoliciesName(TopicName.get(t.getName())));
        }
        policiesNotifyThread.execute(runnable);
    }

    private void handleDynamicConfigurationUpdates() {
        DynamicConfigurationResources dynamicConfigResources = null;
        try {
            dynamicConfigResources = pulsar()
                    .getPulsarResources()
                    .getDynamicConfigResources();
        } catch (Exception e) {
            log.warn().exception(e).log("Failed to read dynamic broker configuration");
        }

        if (dynamicConfigResources != null) {
            dynamicConfigResources.getDynamicConfigurationAsync()
                .thenAccept(optMap -> {
                    // Case some dynamic configs have been removed.
                    dynamicConfigurationMap.forEach((configKey, fieldWrapper) -> {
                        boolean configRemoved = optMap.isEmpty() || !optMap.get().containsKey(configKey);
                        if (fieldWrapper.lastDynamicValue != null && configRemoved) {
                            configValueChanged(configKey, null);
                        }
                    });
                    // Some configs have been changed.
                    if (!optMap.isPresent()) {
                        return;
                    }
                    Map<String, String> data = optMap.get();
                    data.forEach((configKey, value) -> {
                        configValueChanged(configKey, value);
                    });
                });
        }
    }

    @SuppressWarnings("unchecked")
    private void configValueChanged(String configKey, String newValueStr) {
        ConfigField configFieldWrapper = dynamicConfigurationMap.get(configKey);
        if (configFieldWrapper == null) {
            log.warn().attr("configKey", configKey).log("does not exist in dynamicConfigurationMap, skip this config.");
            return;
        }
        Consumer listener = configRegisteredListeners.get(configKey);
        try {
            // Convert existingValue and newValue.
            final Object existingValue;
            final Object newValue;
            if (configFieldWrapper.field != null) {
                if (StringUtils.isBlank(newValueStr)) {
                    newValue = configFieldWrapper.defaultValue;
                } else {
                    newValue = FieldParser.value(newValueStr, configFieldWrapper.field);
                }
                existingValue = configFieldWrapper.field.get(pulsar.getConfiguration());
                configFieldWrapper.field.set(pulsar.getConfiguration(), newValue);
            } else {
                // This case only occurs when it is a customized item.
                // See: https://github.com/apache/pulsar/blob/master/pip/pip-300.md.
                log.info()
                        .attr("configKey", configKey)
                        .attr("newValueStr", newValueStr)
                        .log("Skip update customized dynamic configuration in memory, only trigger an event "
                                + "to listeners.");
                existingValue = configFieldWrapper.lastDynamicValue;
                newValue = newValueStr == null ? configFieldWrapper.defaultValue : newValueStr;
            }
            // Record the latest dynamic config.
            configFieldWrapper.lastDynamicValue = newValueStr;

            if (newValueStr == null) {
                log.info()
                        .attr("configKey", configKey)
                        .log("Successfully remove the dynamic configuration, and revert to the default value");
            } else {
                log.info()
                        .attr("configKey", configKey)
                        .attr("newValueStr", newValueStr)
                        .log("Successfully updated configuration");
            }

            if (listener != null && !Objects.equals(existingValue, newValue)) {
                // So far, all config items that related to configuration listeners, their default value is not null.
                // And the customized config can be null before.
                // So call "listener.accept(null)" is okay.
                listener.accept(newValue);
            }
        } catch (Exception e) {
            log.error().attr("configKey", configKey).exception(e).log("Failed to update config");
        }
    }

    /**
     * Unloads the namespace bundles if local cluster is not part of replication-cluster list into the namespace.
     * So, broker that owns the bundle and doesn't receive the zk-watch will unload the namespace.
     * @param data
     * @param namespace
     */
    private void unloadDeletedReplNamespace(Policies data, NamespaceName namespace) {
        final String localCluster = this.pulsar.getConfiguration().getClusterName();
        if (pulsar.getBrokerService().isCurrentClusterAllowed(namespace, data)) {
            return;
        }
        pulsar().getNamespaceService().getNamespaceBundleFactory()
                .getBundlesAsync(namespace).thenAccept(bundles -> {
            bundles.getBundles().forEach(bundle -> {
                pulsar.getNamespaceService().isNamespaceBundleOwned(bundle).thenAccept(isExist -> {
                    if (isExist) {
                        this.pulsar().getExecutor().execute(() -> {
                            // Don't block the executor while the bundle unloads: the unload needs this executor
                            // to close the bundle's topics, and it may have a single thread.
                            CompletableFuture<Void> unloadFuture;
                            try {
                                unloadFuture = pulsar().getAdminClient().namespaces()
                                        .unloadNamespaceBundleAsync(namespace.toString(), bundle.getBundleRange());
                            } catch (Exception e) {
                                unloadFuture = CompletableFuture.failedFuture(e);
                            }
                            unloadFuture.exceptionally(e -> {
                                log.error()
                                        .attr("value", bundle.toString())
                                        .attr("localCluster", localCluster)
                                        .exceptionMessage(e)
                                        .log("Failed to unload namespace-bundle that not owned by");
                                return null;
                            });
                        });
                    }
                });
            });
        });
    }

    public PulsarService pulsar() {
        return pulsar;
    }

    public EventLoopGroup executor() {
        return workerGroup;
    }

    public boolean isAuthenticationEnabled() {
        return pulsar.getConfiguration().isAuthenticationEnabled();
    }

    public boolean isAuthorizationEnabled() {
        return pulsar.getConfiguration().isAuthorizationEnabled();
    }

    public int getKeepAliveIntervalSeconds() {
        return keepAliveIntervalSeconds;
    }

    public String generateUniqueProducerName() {
        return producerNameGenerator.getNextId();
    }

    public Map<String, TopicStatsImpl> getTopicStats() {
        return getTopicStats(new GetStatsOptions(false, false, false, false, false));
    }

    /**
     * Collects the stats of every topic with the given options. Periodic callers that only read scalar counters
     * or rates can pass {@link #SCALAR_STATS_OPTIONS} to avoid building the publisher and consumer details.
     */
    public Map<String, TopicStatsImpl> getTopicStats(GetStatsOptions getStatsOptions) {
        HashMap<String, TopicStatsImpl> stats = new HashMap<>();

        forEachTopic(topic -> stats.put(topic.getName(), topic.getStats(getStatsOptions)));

        return stats;
    }

    public AuthenticationService getAuthenticationService() {
        return authenticationService;
    }

    public List<Topic> getAllTopicsFromNamespaceBundle(String namespace, String bundle) {
        final var map1 = multiLayerTopicsMap.get(namespace);
        if (map1 == null) {
            return Collections.emptyList();
        }

        final var map2 = map1.get(bundle);
        if (map2 == null) {
            return Collections.emptyList();
        }

        return map2.values().stream().toList();
    }

    /**
     * Update dynamic-ServiceConfiguration with value present into zk-configuration-map and register listeners on
     * dynamic-ServiceConfiguration field to take appropriate action on change of zk-configuration-map.
     */
    private void updateConfigurationAndRegisterListeners() {
        // (1) Dynamic-config value validation: add validator if updated value required strict check before considering
        // validate configured load-manager classname present into classpath
        addDynamicConfigValidator("loadManagerClassName", (className) -> {
            try {
                Class.forName(className);
            } catch (ClassNotFoundException | NoClassDefFoundError e) {
                log.warn()
                        .attr("className", className)
                        .exceptionMessage(e)
                        .log("Configured load-manager class not found");
                return false;
            }
            return true;
        });
        addDynamicConfigValidator("managedLedgerAddEntryHandoverMaxBatchItems", (value) -> {
            try {
                return Integer.parseInt(value) >= 0;
            } catch (NumberFormatException e) {
                return false;
            }
        });
        addDynamicConfigValidator("managedLedgerAddEntryHandoverMaxBatchBytesSize", (value) -> {
            try {
                return Long.parseLong(value) >= 0;
            } catch (NumberFormatException e) {
                return false;
            }
        });
        // reject an entry filter name that is not an installed entry filter, otherwise every topic load fails
        addDynamicConfigValidator("entryFilterNames", (value) -> {
            if (StringUtils.isBlank(value)) {
                return true;
            }
            try {
                // validate the names the way the broker configuration parses them: trimmed around the commas
                entryFilterProvider.validateEntryFilters(
                        String.join(",", FieldParser.stringToList(value, String.class)));
            } catch (InvalidEntryFilterException e) {
                log.warn()
                        .attr("entryFilterNames", value)
                        .exceptionMessage(e)
                        .log("Configured entry filter not found");
                return false;
            }
            return true;
        });
        addDynamicConfigValidator("subscriptionPatternMaxLength", (value) -> {
            if (StringUtils.isBlank(value)) {
                return true;
            }
            try {
                Integer parsed = FieldParser.stringToInteger(value);
                return parsed == null || parsed >= 0;
            } catch (NumberFormatException e) {
                return false;
            }
        });

        // an invalid name is ignored when the broker level value is applied, so a list without a valid name would
        // reject every subscription
        addDynamicConfigValidator("subscriptionTypesEnabled", (value) -> {
            if (StringUtils.isBlank(value)) {
                return false;
            }
            for (String subType : value.split(",", -1)) {
                try {
                    SubType.valueOf(subType.trim());
                } catch (IllegalArgumentException e) {
                    return false;
                }
            }
            return true;
        });

        // (2) Listener Registration
        // add listener on "maxConcurrentLookupRequest" value change
        registerConfigurationListener("maxConcurrentLookupRequest",
                (maxConcurrentLookupRequest) -> lookupRequestSemaphore.set(
                        new Semaphore((int) maxConcurrentLookupRequest, false)));
        // add listener on "maxConcurrentTopicLoadRequest" value change
        registerConfigurationListener("maxConcurrentTopicLoadRequest",
                (maxConcurrentTopicLoadRequest) -> topicLoadRequestSemaphore.set(
                        new Semaphore((int) maxConcurrentTopicLoadRequest, false)));
        registerConfigurationListener("loadManagerClassName", className -> {
            // A replacement stops the current load manager before it starts the new one: two replacements running
            // together would both stop the same one and leave both new ones running
            loadManagerReplacements.sequential(() -> CompletableFuture.runAsync(() -> {
                LoadManager newLoadManager = null;
                try {
                    newLoadManager = LoadManager.create(pulsar);
                    log.info().attr("className", className).log("Created load manager");
                    pulsar.getLoadManager().get().stop();
                    newLoadManager.start();
                } catch (Exception ex) {
                    log.warn().exception(ex).log("Failed to change load manager");
                    try {
                        if (newLoadManager != null) {
                            newLoadManager.stop();
                            newLoadManager = null;
                        }
                    } catch (PulsarServerException e) {
                        log.warn().exception(e).log("Failed to close created load manager");
                    }
                }
                if (newLoadManager != null) {
                    pulsar.getLoadManager().set(newLoadManager);
                }
            }, pulsar.getExecutor()));
        });


        ManagedLedgerFactory defaultManagedLedgerFactory =
                managedLedgerStorage.getDefaultStorageClass().getManagedLedgerFactory();

        //  add listener to notify broker managedLedgerCacheSizeMB dynamic config
        registerConfigurationListener("managedLedgerCacheSizeMB", (managedLedgerCacheSizeMB) -> {
            defaultManagedLedgerFactory.getEntryCacheManager()
                    .updateCacheSizeAndThreshold(((int) managedLedgerCacheSizeMB) * 1024L * 1024L);
        });

        registerConfigurationListener("maxMessagePublishBufferSizeInMB", ignored -> {
            var controller = requestFrameMemoryController;
            if (controller != null) {
                controller.limitChanged();
            }
        });

        registerConfigurationListener("managedLedgerCacheCopyEntries", copyEntries -> {
            if (defaultManagedLedgerFactory.getEntryCacheManager() instanceof RangeEntryCacheManagerImpl manager) {
                manager.updateCopyEntriesInCache((boolean) copyEntries);
            }
        });

        //  add listener to notify broker managedLedgerCacheEvictionWatermark dynamic config
        registerConfigurationListener(
                "managedLedgerCacheEvictionWatermark", (cacheEvictionWatermark) -> {
                    defaultManagedLedgerFactory.getEntryCacheManager()
                            .updateCacheEvictionWatermark((double) cacheEvictionWatermark);
                });

        //  add listener to notify broker managedLedgerCacheEvictionTimeThresholdMillis dynamic config
        registerConfigurationListener(
                "managedLedgerCacheEvictionTimeThresholdMillis", (cacheEvictionTimeThresholdMills) -> {
                    defaultManagedLedgerFactory.updateCacheEvictionTimeThreshold(MILLISECONDS
                            .toNanos((long) cacheEvictionTimeThresholdMills));
                });
        //  add listener to notify broker managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes
        //  dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes",
                (managedLedgerCacheEvictionMaxRequeueCount) -> {
                    defaultManagedLedgerFactory.updateCacheEvictionExtendTTLOfEntriesWithRemainingExpectedReadsMaxTimes(
                            (int) managedLedgerCacheEvictionMaxRequeueCount);
                });
        //  add listener to notify broker managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed
        //  dynamic config
        registerConfigurationListener("managedLedgerCacheEvictionExtendTTLOfRecentlyAccessed",
                (extendTTLOfRecentlyAccessed) -> {
                    defaultManagedLedgerFactory.updateCacheEvictionExtendTTLOfRecentlyAccessed(
                            (boolean) extendTTLOfRecentlyAccessed);
                });

        // add listener to update message-dispatch-rate in msg for topic
        registerConfigurationListener("dispatchThrottlingRatePerTopicInMsg", (dispatchRatePerTopicInMsg) -> {
            updateTopicMessageDispatchRate();
        });
        // add listener to update message-dispatch-rate in byte for topic
        registerConfigurationListener("dispatchThrottlingRatePerTopicInByte", (dispatchRatePerTopicInByte) -> {
            updateTopicMessageDispatchRate();
        });
        // add listener to update the dispatch rate limiters of topics, subscriptions and replicators
        registerConfigurationListener("dispatchThrottlingRateRelativeToPublishRate", (relativeToPublishRate) -> {
            updateRelativeToPublishRateDispatchRates();
        });
        // add listener to update managed-ledger config to skipNonRecoverableLedgers
        registerConfigurationListener("autoSkipNonRecoverableData", (skipNonRecoverableLedger) -> {
            updateManagedLedgerConfig();
        });
        // add listeners to update managed-ledger config to managedLedgerAddEntryHandoverMaxBatchItems and
        // managedLedgerAddEntryHandoverMaxBatchBytesSize; managed ledgers apply them when they are opened, so ledgers
        // that are already open keep the values they opened with
        registerConfigurationListener("managedLedgerAddEntryHandoverMaxBatchItems", (addEntryHandoverMaxBatchItems) -> {
            updateManagedLedgerConfig();
        });
        registerConfigurationListener("managedLedgerAddEntryHandoverMaxBatchBytesSize",
                (addEntryHandoverMaxBatchBytesSize) -> updateManagedLedgerConfig());
        // add listener to update message-dispatch-rate in msg for subscription
        registerConfigurationListener("dispatchThrottlingRatePerSubscriptionInMsg", (dispatchRatePerTopicInMsg) -> {
            updateSubscriptionMessageDispatchRate();
        });
        // add listener to update message-dispatch-rate in byte for subscription
        registerConfigurationListener("dispatchThrottlingRatePerSubscriptionInByte", (dispatchRatePerTopicInByte) -> {
            updateSubscriptionMessageDispatchRate();
        });
        // add listener to apply "allowOverrideEntryFilters" to the existing subscriptions
        registerConfigurationListener("allowOverrideEntryFilters", allowOverrideEntryFilters -> {
            updateSubscriptionEntryFilters();
        });
        // add listener to update "dispatcherPauseOnAckStatePersistentEnabled" in byte for subscription
        registerConfigurationListener("dispatcherPauseOnAckStatePersistentEnabled", (dispatchRatePerTopicInByte) -> {
            updateDispatchPauseOnAckStatePersistentEnabled();
        });

        // add listener to update message-dispatch-rate in msg for replicator
        registerConfigurationListener("dispatchThrottlingRatePerReplicatorInMsg",
                (dispatchRatePerTopicInMsg) -> {
                    updateReplicatorMessageDispatchRate();
                });
        // add listener to update message-dispatch-rate in byte for replicator
        registerConfigurationListener("dispatchThrottlingRatePerReplicatorInByte",
                (dispatchRatePerTopicInByte) -> {
                    updateReplicatorMessageDispatchRate();
                });

        // add listener to update topic publish-rate dynamic config
        registerConfigurationListener("maxPublishRatePerTopicInMessages",
            maxPublishRatePerTopicInMessages -> updateMaxPublishRatePerTopicInMessages()
        );
        registerConfigurationListener("maxPublishRatePerTopicInBytes",
            maxPublishRatePerTopicInMessages -> updateMaxPublishRatePerTopicInMessages()
        );

        // add listener to update subscribe-rate dynamic config
        registerConfigurationListener("subscribeThrottlingRatePerConsumer",
            subscribeThrottlingRatePerConsumer -> updateSubscribeRate());
        registerConfigurationListener("subscribeRatePeriodPerConsumerInSecond",
            subscribeRatePeriodPerConsumerInSecond -> updateSubscribeRate());

        // add listener to notify broker publish-rate dynamic config
        registerConfigurationListener("brokerPublisherThrottlingMaxMessageRate",
                (brokerPublisherThrottlingMaxMessageRate) ->
                        updateBrokerPublisherThrottlingMaxRate());
        registerConfigurationListener("brokerPublisherThrottlingMaxByteRate",
                (brokerPublisherThrottlingMaxByteRate) ->
                        updateBrokerPublisherThrottlingMaxRate());
        // add listener to notify broker dispatch-rate dynamic config
        registerConfigurationListener("dispatchThrottlingRateInMsg",
                (dispatchThrottlingRateInMsg) ->
                        updateBrokerDispatchThrottlingMaxRate());
        registerConfigurationListener("dispatchThrottlingRateInByte",
                (dispatchThrottlingRateInByte) ->
                        updateBrokerDispatchThrottlingMaxRate());

        // add listener to notify topic subscriptionTypesEnabled changed.
        registerConfigurationListener("subscriptionTypesEnabled", this::updateBrokerSubscriptionTypesEnabled);

        // add listener to apply the broker entry filters to the loaded topics and their subscriptions
        registerConfigurationListener("entryFilterNames", this::updateBrokerEntryFilters);

        // add listener to update the broker-level inactive topic policies of the loaded topics
        registerConfigurationListener("brokerDeleteInactiveTopicsEnabled",
                (brokerDeleteInactiveTopicsEnabled) -> updateBrokerInactiveTopicPolicies());
        registerConfigurationListener("brokerDeleteInactiveTopicsMode",
                (brokerDeleteInactiveTopicsMode) -> updateBrokerInactiveTopicPolicies());
        registerConfigurationListener("brokerDeleteInactiveTopicsMaxInactiveDurationSeconds",
                (brokerDeleteInactiveTopicsMaxInactiveDurationSeconds) -> updateBrokerInactiveTopicPolicies());

        // add listener to notify partitioned topic defaultNumPartitions changed
        registerConfigurationListener("defaultNumPartitions", defaultNumPartitions -> {
            this.updateDefaultNumPartitions((int) defaultNumPartitions);
        });

        // add listener to notify partitioned topic maxNumPartitionsPerPartitionedTopic changed
        registerConfigurationListener("maxNumPartitionsPerPartitionedTopic", maxNumPartitions -> {
            this.updateMaxNumPartitionsPerPartitionedTopic((int) maxNumPartitions);
        });

        // add listener to notify web service httpRequestsFailOnUnknownPropertiesEnabled changed.
        registerConfigurationListener("httpRequestsFailOnUnknownPropertiesEnabled", enabled -> {
            pulsar.getWebService().updateHttpRequestsFailOnUnknownPropertiesEnabled((boolean) enabled);
        });

        // add listener to notify web service httpRequestsFailOnUnknownPropertiesEnabled changed.
        registerConfigurationListener("configurationMetadataSyncEventTopic", enabled -> {
            pulsar.initConfigMetadataSynchronizerIfNeeded();
        });

        // add more listeners here

        // (3) create dynamic-config if not exist.
        createDynamicConfigPathIfNotExist();

        // (4) update ServiceConfiguration value by reading zk-configuration-map and trigger corresponding listeners.
        handleDynamicConfigurationUpdates();
    }

    private void updateDefaultNumPartitions(int numPartitions) {
        int maxNumPartitions = pulsar.getConfiguration().getMaxNumPartitionsPerPartitionedTopic();
        if (maxNumPartitions == 0 || maxNumPartitions > numPartitions) {
            this.pulsar.getConfiguration().setDefaultNumPartitions(numPartitions);
        } else {
            this.pulsar.getConfiguration().setDefaultNumPartitions(maxNumPartitions);
        }
    }

    private void updateMaxNumPartitionsPerPartitionedTopic(int maxNumPartitions) {
        if (maxNumPartitions == 0) {
            this.pulsar.getConfiguration().setMaxNumPartitionsPerPartitionedTopic(maxNumPartitions);
            return;
        }
        if (this.pulsar.getConfiguration().getDefaultNumPartitions() > maxNumPartitions) {
            this.pulsar.getConfiguration().setDefaultNumPartitions(maxNumPartitions);
        }
        this.pulsar.getConfiguration().setMaxNumPartitionsPerPartitionedTopic(maxNumPartitions);
    }

    private void updateBrokerDispatchThrottlingMaxRate() {
        if (brokerDispatchRateLimiter == null) {
            brokerDispatchRateLimiter = dispatchRateLimiterFactory.createBrokerDispatchRateLimiter(this);
        } else {
            brokerDispatchRateLimiter.updateDispatchRate();
        }
    }

    private void updateMaxPublishRatePerTopicInMessages() {
        this.pulsar().getExecutor().execute(() ->
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerPublishRate();
                    ((AbstractTopic) topic).updatePublishRateLimiter();
                }
            }));
    }

    private void updateSubscribeRate() {
        this.pulsar().getExecutor().execute(() ->
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof PersistentTopic) {
                    ((PersistentTopic) topic).updateBrokerSubscribeRate();
                    ((PersistentTopic) topic).updateSubscribeRateLimiter();
                }
            }));
    }

    private void updateBrokerPublisherThrottlingMaxRate() {
        int currentMaxMessageRate = pulsar.getConfiguration().getBrokerPublisherThrottlingMaxMessageRate();
        long currentMaxByteRate = pulsar.getConfiguration().getBrokerPublisherThrottlingMaxByteRate();

        final PublishRate publishRate = new PublishRate(currentMaxMessageRate, currentMaxByteRate);

        log.info().attr("publishRate", publishRate).log("Update broker publish rate limiting");
        brokerPublishRateLimiter.update(publishRate);
    }

    private void updateTopicMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerDispatchRate();
                    ((AbstractTopic) topic).updateDispatchRateLimiter();
                }
            });
        });
    }

    private void updateSubscriptionEntryFilters() {
        this.pulsar().getExecutor().execute(() -> {
            forEachTopic(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).refreshSubscriptionEntryFilters();
                }
            });
        });
    }

    /**
     * Applies a changed {@code dispatchThrottlingRateRelativeToPublishRate} to the dispatch rate limiters of all
     * loaded topics, subscriptions and replicators. A limiter is only rebuilt when its effective dispatch rate
     * changed, so a limiter governed by an explicit topic or namespace policy keeps its available quota.
     */
    private void updateRelativeToPublishRateDispatchRates() {
        this.pulsar().getExecutor().execute(() -> forEachTopicIncludingLoading(topic -> {
            if (!(topic instanceof AbstractTopic abstractTopic)) {
                return;
            }
            // topic
            DispatchRateImpl topicRate = abstractTopic.getDispatchRate();
            abstractTopic.updateBrokerDispatchRate();
            if (!Objects.equals(topicRate, abstractTopic.getDispatchRate())) {
                abstractTopic.updateDispatchRateLimiter();
            }
            // subscriptions
            Map<String, DispatchRateImpl> subscriptionRates = new HashMap<>();
            topic.getSubscriptions().forEach((subName, subscription) ->
                    subscriptionRates.put(subName, abstractTopic.getSubscriptionDispatchRate(subName)));
            abstractTopic.updateBrokerSubscriptionDispatchRate();
            topic.getSubscriptions().forEach((subName, subscription) -> {
                Dispatcher dispatcher = subscription.getDispatcher();
                if (dispatcher != null && !Objects.equals(subscriptionRates.get(subName),
                        abstractTopic.getSubscriptionDispatchRate(subName))) {
                    dispatcher.updateRateLimiter();
                }
            });
            // replicators
            DispatchRateImpl replicatorRate = abstractTopic.getReplicatorDispatchRate();
            abstractTopic.updateBrokerReplicatorDispatchRate();
            if (!Objects.equals(replicatorRate, abstractTopic.getReplicatorDispatchRate())) {
                topic.getReplicators().forEach((name, replicator) -> replicator.updateRateLimiter());
                topic.getShadowReplicators().forEach((name, replicator) -> replicator.updateRateLimiter());
            }
        }));
    }

    private void updateDispatchPauseOnAckStatePersistentEnabled() {
        this.pulsar().getExecutor().execute(() -> {
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof PersistentTopic) {
                    // Update policies.
                    PersistentTopic persistentTopic = (PersistentTopic) topic;
                    persistentTopic.updateBrokerDispatchPauseOnAckStatePersistentEnabled();
                }
            });
        });
    }

    private void updateBrokerSubscriptionTypesEnabled(Object subscriptionTypesEnabled) {
        this.pulsar().getExecutor().execute(() -> {
            // update subscriptionTypesEnabled
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerSubscriptionTypesEnabled();
                }
            });
        });
    }

    private void updateBrokerEntryFilters(Object entryFilterNames) {
        this.pulsar().getExecutor().execute(() -> {
            final List<EntryFilter> replaced;
            synchronized (entryFilterUpdateLock) {
                try {
                    replaced = entryFilterProvider.reloadBrokerEntryFilters();
                } catch (Throwable t) {
                    log.error().exception(t).log("Failed to reload the broker entry filters, keep the previous ones");
                    return;
                }
            }
            // A topic that is still loading has seeded its broker-level entry filters from the configuration before
            // this update, so it is updated once it is loaded.
            topics.values().forEach(topicFuture -> topicFuture.thenAcceptAsync(
                    topic -> topic.ifPresent(this::applyBrokerEntryFilters), pulsar().getExecutor()));
            closeReplacedEntryFilters(replaced);
        });
    }

    /**
     * Close entry filters that were replaced by a new set. The dispatchers may be filtering a batch with the replaced
     * filters, so they are closed after a delay.
     */
    void closeReplacedEntryFilters(List<EntryFilter> replaced) {
        if (replaced.isEmpty()) {
            return;
        }
        try {
            pulsar().getExecutor().schedule(() -> EntryFilterProvider.closeEntryFilters(replaced),
                    REPLACED_ENTRY_FILTERS_CLOSE_DELAY_SECONDS, TimeUnit.SECONDS);
        } catch (RejectedExecutionException e) {
            // The broker is shutting down, so nothing is dispatching with the replaced filters any more.
            EntryFilterProvider.closeEntryFilters(replaced);
        }
    }

    private void applyBrokerEntryFilters(Topic topic) {
        // Both the topic and the dispatchers read the latest configuration here. The lock keeps two updates from
        // interleaving on the same topic, so the last one to run leaves the state of the latest configuration.
        synchronized (entryFilterUpdateLock) {
            try {
                if (topic instanceof AbstractTopic abstractTopic) {
                    abstractTopic.updateBrokerEntryFilters();
                }
                topic.getSubscriptions().values().forEach(subscription -> {
                    if (subscription.getDispatcher() instanceof EntryFilterSupport entryFilterSupport) {
                        entryFilterSupport.refreshEntryFilters();
                    }
                });
            } catch (Throwable t) {
                log.error().attr("topic", topic.getName()).exception(t)
                        .log("Failed to apply the broker entry filters to the topic");
            }
        }
    }

    private void updateBrokerInactiveTopicPolicies() {
        this.pulsar().getExecutor().execute(() -> forEachTopicIncludingLoading(topic -> {
            if (topic instanceof AbstractTopic abstractTopic) {
                abstractTopic.updateBrokerInactiveTopicPolicies();
            }
        }));
    }

    private void updateSubscriptionMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic subscription
            forEachTopicIncludingLoading(topic -> {
                if (topic instanceof AbstractTopic) {
                    ((AbstractTopic) topic).updateBrokerSubscriptionDispatchRate();
                }
                topic.getSubscriptions().forEach((subName, persistentSubscription) -> {
                    Dispatcher dispatcher = persistentSubscription.getDispatcher();
                    if (dispatcher != null) {
                        dispatcher.updateRateLimiter();
                    }
                });
            });
        });
    }

    private void updateReplicatorMessageDispatchRate() {
        this.pulsar().getExecutor().execute(() -> {
            // update message-rate for each topic Replicator in Geo-replication
            forEachTopicIncludingLoading(topic -> {
                    if (topic instanceof AbstractTopic) {
                        ((AbstractTopic) topic).updateBrokerReplicatorDispatchRate();
                    }
                    topic.getReplicators().forEach((name, persistentReplicator) ->
                        persistentReplicator.updateRateLimiter());
                    topic.getShadowReplicators().forEach((name, persistentReplicator) ->
                        persistentReplicator.updateRateLimiter());
                }
            );
        });
    }

    private void updateManagedLedgerConfig() {
        this.pulsar().getExecutor().execute(() -> {
            // update managed-ledger config of each topic

            forEachTopicIncludingLoading(topic -> {
                try {
                    if (topic instanceof PersistentTopic) {
                        PersistentTopic persistentTopic = (PersistentTopic) topic;
                        // update skipNonRecoverableLedger configuration
                        ManagedLedgerConfig managedLedgerConfig = persistentTopic.getManagedLedger().getConfig();
                        managedLedgerConfig.setAutoSkipNonRecoverableData(
                                pulsar.getConfiguration().isAutoSkipNonRecoverableData());
                        // update addEntryHandoverMaxBatchItems and addEntryHandoverMaxBatchBytesSize configuration,
                        // which applies when a managed ledger is opened
                        managedLedgerConfig.setAddEntryHandoverMaxBatchItems(
                                Math.max(0, pulsar.getConfiguration().getManagedLedgerAddEntryHandoverMaxBatchItems()));
                        managedLedgerConfig.setAddEntryHandoverMaxBatchBytesSize(Math.max(0,
                                pulsar.getConfiguration().getManagedLedgerAddEntryHandoverMaxBatchBytesSize()));
                    }
                } catch (Exception e) {
                    log.warn().attr("topic", topic.getName()).exception(e)
                            .log("failed to update managed-ledger config");
                }
            });
        });
    }

    /**
     * Allows a listener to listen on update of {@link ServiceConfiguration} change, so listener can take appropriate
     * action if any specific config-field value has been changed.
     *
     * On notification, listener should first check if config value has been changed and after taking appropriate
     * action, listener should update config value with new value if it has been changed (so, next time listener can
     * compare values on configMap change).
     *
     * Note: The new value that the {@param listener} may accept could be a null value.
     *
     * @param <T>
     *
     * @param configKey
     *            : configuration field name
     * @param listener
     *            : listener which takes appropriate action on config-value change
     */
    public <T> void registerConfigurationListener(String configKey, Consumer<T> listener) {
        validateConfigKey(configKey);
        configRegisteredListeners.put(configKey, listener);
    }

    private void addDynamicConfigValidator(String key, Predicate<String> validator) {
        validateConfigKey(key);
        dynamicConfigurationMap.get(key).validator = validator;
    }

    private void validateConfigKey(String key) {
        if (!dynamicConfigurationMap.containsKey(key)) {
            throw new IllegalArgumentException(key + " doesn't exits in the dynamicConfigurationMap");
        }
    }

    /**
     * Allows the third-party plugin to register a custom dynamic configuration.
     */
    public void registerCustomDynamicConfiguration(String key, Predicate<String> validator) {
        if (dynamicConfigurationMap.containsKey(key)) {
            throw new IllegalArgumentException(key + " already exists in the dynamicConfigurationMap");
        }
        ConfigField configField = ConfigField.newCustomConfigField(null);
        configField.validator = validator;
        dynamicConfigurationMap.put(key, configField);
    }

    private void createDynamicConfigPathIfNotExist() {
        try {
            Optional<Map<String, String>> configCache =
                    pulsar().getPulsarResources().getDynamicConfigResources().getDynamicConfiguration();

            // create dynamic-config if not exist.
            if (!configCache.isPresent()) {
                pulsar().getPulsarResources().getDynamicConfigResources()
                        .setDynamicConfigurationWithCreate(n -> new HashMap<>());
            }
        } catch (Exception e) {
            log.warn().exception(e).log("Failed to read dynamic broker configuration");
        }
    }

    public DelayedDeliveryTrackerFactory getDelayedDeliveryTrackerFactory() {
        return delayedDeliveryTrackerFactory;
    }

    public List<String> getDynamicConfiguration() {
        return dynamicConfigurationMap.keySet().stream().toList();
    }

    public Map<String, String> getRuntimeConfiguration() {
        Map<String, String> configMap = new HashMap<>();
        ConcurrentHashMap<String, Object> runtimeConfigurationMap = getRuntimeConfigurationMap();
        runtimeConfigurationMap.forEach((key, value) -> {
            configMap.put(key, String.valueOf(value));
        });
        return configMap;
    }

    public boolean isDynamicConfiguration(String key) {
        return dynamicConfigurationMap.containsKey(key);
    }

    public boolean validateDynamicConfiguration(String key, String value) {
        return getDynamicConfigurationValidationError(key, value).isEmpty();
    }

    /**
     * @return validation error message if the value is invalid, otherwise empty. Keys that are not dynamic
     *         configurations are not validated here.
     */
    public Optional<String> getDynamicConfigurationValidationError(String key, String value) {
        ConfigField configField = dynamicConfigurationMap.get(key);
        if (configField == null) {
            return Optional.empty();
        }
        if (configField.field != null) {
            Optional<String> fieldValidationError = FieldContextValidator.validateString(configField.field, value);
            if (fieldValidationError.isPresent()) {
                return fieldValidationError;
            }
        }
        if (configField.validator != null && !configField.validator.test(value)) {
            return Optional.of("Invalid dynamic-config value for " + key);
        }
        return Optional.empty();
    }

    private Map<String, ConfigField> prepareDynamicConfigurationMap() {
        final var dynamicConfigurationMap = new ConcurrentHashMap<String, ConfigField>();
        try {
            for (Field field : ServiceConfiguration.class.getDeclaredFields()) {
                if (field != null && field.isAnnotationPresent(FieldContext.class)) {
                    field.setAccessible(true);
                    if (field.getAnnotation(FieldContext.class).dynamic()) {
                        Object defaultValue = field.get(pulsar.getConfiguration());
                        dynamicConfigurationMap.put(field.getName(), new ConfigField(field, defaultValue));
                    }
                }
            }
        } catch (IllegalArgumentException | IllegalAccessException ex) {
            // This error never occurs.
            log.error().exception(ex).log("Failed to initialize dynamic configuration map");
            throw new RuntimeException(ex);
        }
        return dynamicConfigurationMap;
    }

    private ConcurrentHashMap<String, Object> getRuntimeConfigurationMap() {
        final var runtimeConfigurationMap = new ConcurrentHashMap<String, Object>();
        for (Field field : ServiceConfiguration.class.getDeclaredFields()) {
            if (field != null && field.isAnnotationPresent(FieldContext.class)) {
                field.setAccessible(true);
                try {
                    Object configValue = field.get(pulsar.getConfiguration());
                    runtimeConfigurationMap.put(field.getName(), configValue == null ? "" : configValue);
                } catch (Exception e) {
                    log.error()
                            .attr("name", field.getName())
                            .exceptionMessage(e)
                            .log("Failed to get value of field");
                }
            }
        }
        return runtimeConfigurationMap;
    }

    /**
     * Create pending topic and on completion it picks the next one until processes all topics in
     * {@link #pendingTopicLoadingQueue}.<br/>
     * It also tries to acquire {@link #topicLoadRequestSemaphore} so throttle down newly incoming topics and release
     * permit if it was successful to acquire it.
     */
    private void createPendingLoadTopic() {
        if (pendingTopicLoadsRejected) {
            failPendingTopicLoads();
            return;
        }
        Pair<TopicLoadingContext, LatencyTracer.TracePoint> contextAndPointPair = pollPendingTopicLoad();
        if (contextAndPointPair == null) {
            return;
        }

        TopicLoadingContext topicLoadingContext = contextAndPointPair.getLeft();
        final String topic = topicLoadingContext.getTopicName().toString();
        // ServiceUnitNotReadyException is classified as bundle_unloading when the topic future completes.
        topicLoadingContext.trace(TopicLoadingTracePoints.OWNERSHIP,
                checkTopicNsOwnership(topicLoadingContext)).thenRun(() -> {
            CompletableFuture<Optional<Topic>> pendingFuture = topicLoadingContext.getTopicFuture();
            final Semaphore topicLoadSemaphore = topicLoadRequestSemaphore.get();
            final boolean acquiredPermit = topicLoadSemaphore.tryAcquire();
            checkOwnershipAndCreatePersistentTopic(topicLoadingContext);
            pendingFuture.handle((persistentTopic, ex) -> {
                // release permit and process next pending topic
                if (acquiredPermit) {
                    topicLoadSemaphore.release();
                }
                createPendingLoadTopic();
                return null;
            });
        }).exceptionally(e -> {
            log.error().attr("topic", topic).exception(e).log("Failed to create pending topic");
            // Ownership failed before a managed ledger was opened; no resource cleanup still owns this entry.
            failTopicFuture(topic, topicLoadingContext.getTopicFuture(), e);
            // schedule to process next pending topic
            inactivityMonitor.schedule(this::createPendingLoadTopic, 100, MILLISECONDS);
            return null;
        });
    }

    @VisibleForTesting
    int getPendingTopicLoadCount() {
        return pendingTopicLoadingQueue.size();
    }

    /**
     * Polls the next pending topic load whose topic future is not yet completed. A load that timed out while
     * it was queued is dropped instead of being started: its timed-out future would otherwise stay cached until
     * the managed ledger had been opened and closed again.
     */
    private Pair<TopicLoadingContext, LatencyTracer.TracePoint> pollPendingTopicLoad() {
        Pair<TopicLoadingContext, LatencyTracer.TracePoint> contextAndPointPair;
        while ((contextAndPointPair = pendingTopicLoadingQueue.poll()) != null) {
            TopicLoadingContext topicLoadingContext = contextAndPointPair.getLeft();
            topicLoadingContext.finishTrace(contextAndPointPair.getRight(), null);
            CompletableFuture<Optional<Topic>> topicFuture = topicLoadingContext.getTopicFuture();
            if (!topicFuture.isDone()) {
                return contextAndPointPair;
            }
            String topic = topicLoadingContext.getTopicName().toString();
            log.debug()
                    .attr("topic", topic)
                    .log("Skip loading the pending topic since its topic load has already completed");
            pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
        }
        return null;
    }

    /**
     * Fails the pending topic loads, and the ones queued later, when the broker is shutting down, so that they
     * don't wait for the topic load timeout and clients can look the topics up again.
     */
    private void rejectPendingTopicLoads() {
        pendingTopicLoadsRejected = true;
        failPendingTopicLoads();
    }

    private void failPendingTopicLoads() {
        Pair<TopicLoadingContext, LatencyTracer.TracePoint> contextAndPointPair;
        while ((contextAndPointPair = pendingTopicLoadingQueue.poll()) != null) {
            TopicLoadingContext topicLoadingContext = contextAndPointPair.getLeft();
            topicLoadingContext.finishTrace(contextAndPointPair.getRight(), null);
            String topic = topicLoadingContext.getTopicName().toString();
            CompletableFuture<Optional<Topic>> topicFuture = topicLoadingContext.getTopicFuture();
            topicFuture.completeExceptionally(new ServiceUnitNotReadyException("Broker is shutting down"));
            try {
                pulsar.getExecutor().execute(() -> topics.remove(topic, topicFuture));
            } catch (RejectedExecutionException e) {
                // the broker has already been closed
            }
        }
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(
            TopicName topicName) {
        return fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(topicName, ALLOW_NEW_TOPIC);
    }

    /**
     * Like {@link #fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(TopicName)}, but auto-creation is also
     * subject to {@code newTopicCheck} when the topic would be created from nothing, see
     * {@link #isAllowAutoTopicCreationAsync(TopicName, Supplier)}. It is only consulted once the topic is known to
     * exist neither in this cluster nor in a remote one.
     */
    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(
            TopicName topicName, Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        if (pulsar.getNamespaceService() == null) {
            return FutureUtil.failedFuture(new NamingException("namespace service is not ready"));
        }
        return pulsar.getNamespaceService().checkTopicExistsAsync(topicName).thenComposeAsync(topicExistsInfo -> {
            final boolean topicExists = topicExistsInfo.isExists();
            final TopicType topicType = topicExistsInfo.getTopicType();
            final Integer partitions = topicExistsInfo.getPartitions();
            topicExistsInfo.recycle();

            // Topic exists.
            if (topicExists) {
                if (topicType.equals(TopicType.PARTITIONED)) {
                    return CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitions));
                }
                return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
            }

            // Try created if allowed to create a partitioned topic automatically.
            return pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject())
                .thenComposeAsync(policies -> {
                    // Whether the settings would create the topic from nothing, in which case newTopicCheck is
                    // consulted once we know the topic does not exist in a remote cluster either.
                    AtomicBoolean isNewTopic = new AtomicBoolean();
                    return isAllowAutoTopicCreationAsync(topicName, policies, () -> {
                                isNewTopic.set(true);
                                return CompletableFuture.completedFuture(true);
                            }).thenComposeAsync(allowed -> {
                        // Not Allow auto-creation.
                        if (!allowed) {
                            // Do not change the original behavior, or default return a non-partitioned topic.
                            return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
                        }

                        return getRemotePartitionedTopicMetadataForAutoCreation(topicName, policies)
                            .thenCompose(remoteTopicExistsInfo -> {
                                // If remote topic exists, prioritize topic shape from remote clusters.
                                if (remoteTopicExistsInfo.isExists()) {
                                    if (remoteTopicExistsInfo.getTopicType() == TopicType.PARTITIONED) {
                                        return createPartitionedTopicMetadataAsync(topicName,
                                            remoteTopicExistsInfo.getPartitions());
                                    }
                                    return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
                                }
                                return (isNewTopic.get() ? newTopicCheck.get()
                                        : CompletableFuture.completedFuture(true)).thenCompose(isNewTopicAllowed -> {
                                    if (!isNewTopicAllowed) {
                                        // The same answer as when the settings forbid auto-creation.
                                        return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
                                    }

                                    // Allow auto create non-partitioned topic.
                                    boolean autoCreatePartitionedTopic = pulsar.getBrokerService()
                                            .isDefaultTopicTypePartitioned(topicName, policies);
                                    if (!autoCreatePartitionedTopic || topicName.isPartitioned()) {
                                        return CompletableFuture.completedFuture(new PartitionedTopicMetadata(0));
                                    }

                                    // Create partitioned metadata.
                                    return pulsar.getBrokerService().createDefaultPartitionedTopicAsync(topicName,
                                            policies);
                                });
                            }).exceptionallyCompose(ex -> {
                                // The partitioned topic might be created concurrently.
                                if (ex.getCause() instanceof MetadataStoreException.AlreadyExistsException) {
                                    log.info()
                                            .attr("topic", topicName)
                                            .log("The partitioned topic is already created, try to refresh "
                                                    + "the cache and read again.");
                                    CompletableFuture<PartitionedTopicMetadata> recheckFuture =
                                            fetchPartitionedTopicMetadataAsync(topicName, true);
                                    recheckFuture.exceptionally(ex2 -> {
                                        // Just for printing a log if error occurs.
                                        log.error()
                                                .attr("topic", topicName)
                                                .exception(ex)
                                                .log("Fetch partitioned topic metadata failed");
                                        return null;
                                    });
                                    return recheckFuture;
                                } else {
                                    log.error()
                                            .attr("topic", topicName)
                                            .exception(ex)
                                            .log("operation of creating partitioned topic metadata failed");
                                    return CompletableFuture.failedFuture(ex);
                                }
                            });
                    }, pulsar.getExecutor()).exceptionallyCompose(ex -> {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("operation of get partitioned metadata failed due to calling"
                                        + "isAllowAutoTopicCreationAsync failed");
                        return CompletableFuture.failedFuture(ex);
                    });
            }, pulsar.getExecutor());
        }, pulsar.getExecutor());
    }

    @SuppressWarnings("deprecation")
    private CompletableFuture<PartitionedTopicMetadata> createDefaultPartitionedTopicAsync(TopicName topicName,
                                                                                        Optional<Policies> policies) {
        final int defaultNumPartitions = pulsar.getBrokerService().getDefaultNumPartitions(topicName, policies);
        return createPartitionedTopicMetadataAsync(topicName, defaultNumPartitions);
    }

    private CompletableFuture<PartitionedTopicMetadata> createPartitionedTopicMetadataAsync(TopicName topicName,
                                                                                            int numPartitions) {
        final int maxPartitions = pulsar().getConfig().getMaxNumPartitionsPerPartitionedTopic();
        if (numPartitions <= 0) {
            return FutureUtil.failedFuture(
                    new IllegalArgumentException("Default number of partitions should be more than 0"));
        }
        if (maxPartitions > 0 && numPartitions > maxPartitions) {
            return FutureUtil.failedFuture(
                    new IllegalArgumentException("Number of partitions should be less than or equal to "
                            + maxPartitions));
        }

        PartitionedTopicMetadata configMetadata = new PartitionedTopicMetadata(numPartitions);

        return checkMaxTopicsPerNamespace(topicName, numPartitions, true)
                .thenCompose(__ -> {
                    PartitionedTopicResources partitionResources = pulsar.getPulsarResources().getNamespaceResources()
                            .getPartitionedTopicResources();
                    return partitionResources.createPartitionedTopicAsync(topicName, configMetadata)
                            .thenApply(v -> {
                                log.info()
                                        .attr("topic", topicName)
                                        .log("partitioned metadata successfully created for");
                                return configMetadata;
                            });
                });
    }

    private CompletableFuture<TopicExistsInfo> getRemotePartitionedTopicMetadataForAutoCreation(
            TopicName topicName, Optional<Policies> policies) {
        if (!pulsar.getConfig().isCreateTopicToRemoteClusterForReplication()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        if (topicName.isPartitioned() || !topicName.isPersistent() || policies.isEmpty()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        Set<String> replicationClusters = policies.get().replication_clusters;
        if (replicationClusters == null || replicationClusters.isEmpty()) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        String localCluster = pulsar.getConfiguration().getClusterName();
        if (!replicationClusters.contains(localCluster) || replicationClusters.size() <= 1) {
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        List<String> remoteClusters = replicationClusters.stream()
                .filter(cluster -> !cluster.equals(localCluster))
                .sorted()
                .toList();
        return findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, 0, null);
    }

    private CompletableFuture<TopicExistsInfo> findRemoteTopicMetadataForAutoCreation(
            TopicName topicName, List<String> remoteClusters, int index, Throwable errOccurred) {
        if (index >= remoteClusters.size()) {
            if (errOccurred != null) {
                log.error()
                        .attr("topic", topicName)
                        .attr("remoteClusters", remoteClusters)
                        .log("Failed to check remote topic partitioned metadata on cluster. Fallback to "
                                + "default auto topic creation policy.");
            }
            return CompletableFuture.completedFuture(TopicExistsInfo.newTopicNotExists());
        }
        final String remoteCluster = remoteClusters.get(index);
        return pulsar.getPulsarResources().getClusterResources().getClusterAsync(remoteCluster)
            .thenCompose(clusterData -> {
                if (clusterData.isEmpty()) {
                    log.warn()
                            .attr("topic", topicName)
                            .attr("remoteCluster", remoteCluster)
                            .log("Skip checking remote cluster because cluster data is missing");
                    return findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, index + 1, null);
                }
                PulsarClient client = getReplicationClient(remoteCluster, clusterData);
                CompletableFuture<TopicExistsInfo> future = new CompletableFuture<>();
                client.getPartitionsForTopic(topicName.toString(), false).handle((topics, t) -> {
                    if (t != null) {
                        Throwable actEx = FutureUtil.unwrapCompletionException(t);
                        if (actEx instanceof PulsarClientException.NotFoundException
                            | actEx instanceof PulsarClientException.TopicDoesNotExistException
                            | actEx instanceof PulsarAdminException.NotFoundException) {
                            future.complete(TopicExistsInfo.newTopicNotExists());
                        } else {
                            FutureUtil.completeAfter(future,
                                findRemoteTopicMetadataForAutoCreation(topicName, remoteClusters, index + 1, actEx));
                        }
                        return null;
                    }
                    if (topics.isEmpty()) {
                        future.complete(TopicExistsInfo.newTopicNotExists());
                    } else if (topics.size() == 1 && !TopicName.get(topics.get(0)).isPartitioned()) {
                        future.complete(TopicExistsInfo.newNonPartitionedTopicExists());
                    } else {
                        int maxPartitionNum = 0;
                        for (String topic : topics) {
                            maxPartitionNum = Math.max(maxPartitionNum, TopicName.get(topic).getPartitionIndex());
                        }
                        future.complete(TopicExistsInfo.newPartitionedTopicExists(maxPartitionNum + 1));
                    }
                    return null;
                });
                return future;
            });
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataAsync(TopicName topicName) {
        return fetchPartitionedTopicMetadataAsync(topicName, false);
    }

    public CompletableFuture<PartitionedTopicMetadata> fetchPartitionedTopicMetadataAsync(TopicName topicName,
                                                                                      boolean refreshCacheAndGet) {
        // gets the number of partitions from the configuration cache
        return pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .getPartitionedTopicMetadataAsync(topicName, refreshCacheAndGet).thenApply(metadata -> {
                    // if the partitioned topic is not found in metadata, then the topic is not partitioned
                    return metadata.orElseGet(() -> new PartitionedTopicMetadata());
                });
    }

    public PartitionedTopicMetadata fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(TopicName topicName) {
        return pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .getPartitionedTopicMetadataIfCacheAndAsyncLoad(topicName).orElseGet(PartitionedTopicMetadata::new);
    }

    public OrderedExecutor getTopicOrderedExecutor() {
        return topicOrderedExecutor;
    }

    /**
     * Returns the single executor thread used to apply topic-policy updates for the given topic. All
     * topic-policy notifications and policy application for a topic must run on this deterministically-chosen
     * thread so that they are serialized and never run concurrently. Centralizing the topic-to-thread mapping
     * here keeps it consistent between {@link AbstractTopic} and
     * {@link SystemTopicBasedTopicPoliciesService} so the two cannot accidentally diverge.
     */
    public ExecutorService getTopicPoliciesNotifyThread(TopicName topicName) {
        TopicName baseTopicName;
        if (topicName.isPartitioned()) {
            // for partitioned topics, we need to use the base topic name
            baseTopicName = TopicName.get(topicName.getPartitionedTopicName());
        } else {
            baseTopicName = topicName;
        }
        return topicOrderedExecutor.chooseThread(baseTopicName);
    }

    @VisibleForTesting
    Map<String, CompletableFuture<Optional<Topic>>> getTopicsMap() {
        return topics;
    }

    @VisibleForTesting
    long getTotalUnackedMessages() {
        return totalUnackedMessages.sum();
    }

    /**
     * If per-broker unacked message reached to limit then it blocks dispatcher if its unacked message limit has been
     * reached to {@link #maxUnackedMsgsPerDispatcher}.
     *
     * @param dispatcher
     * @param numberOfMessages
     */
    public void addUnAckedMessages(AbstractPersistentDispatcherMultipleConsumers dispatcher, int numberOfMessages) {
        // don't block dispatchers if maxUnackedMessages = 0
        if (maxUnackedMessages > 0) {
            totalUnackedMessages.add(numberOfMessages);

            // block dispatcher: if broker is already blocked and dispatcher reaches to max dispatcher limit when broker
            // is blocked
            if (blockedDispatcherOnHighUnackedMsgs.get() && !dispatcher.isBlockedDispatcherOnUnackedMsgs()
                    && dispatcher.getTotalUnackedMessages() > maxUnackedMsgsPerDispatcher) {
                lock.readLock().lock();
                try {
                    log.info()
                            .attr("name", dispatcher.getName())
                            .attr("totalUnackedMessages", dispatcher.getTotalUnackedMessages())
                            .log("dispatcher reached to max unack msg limit on blocked-broker");
                    dispatcher.blockDispatcherOnUnackedMsgs();
                    blockedDispatchers.add(dispatcher);
                } finally {
                    lock.readLock().unlock();
                }
            }
        }
    }

    /**
     * When the broker reaches {@link #maxUnackedMessages}, block dispatchers above
     * {@link #maxUnackedMsgsPerDispatcher}. Unblock them when the broker count reaches zero or falls
     * below half the broker limit (rounded down).
     */
    public void checkUnAckMessageDispatching() {

        // don't block dispatchers if maxUnackedMessages = 0
        if (maxUnackedMessages <= 0) {
            return;
        }
        long unAckedMessages = totalUnackedMessages.sum();
        if (unAckedMessages >= maxUnackedMessages && blockedDispatcherOnHighUnackedMsgs.compareAndSet(false, true)) {
            // block dispatcher with higher unack-msg when it reaches broker-unack msg limit
            log.info()
                    .attr("maxUnackedMessages", maxUnackedMessages)
                    .attr("maxUnackedMsgsPerDispatcher", maxUnackedMsgsPerDispatcher)
                    .log("Starting blocking dispatchers with unacked msgs due to reached max broker limit");
            executor().execute(() -> blockDispatchersWithLargeUnAckMessages());
        } else if (blockedDispatcherOnHighUnackedMsgs.get()
                && (unAckedMessages == 0 || unAckedMessages < maxUnackedMessages / 2)) {
            // unblock broker-dispatching if received enough acked messages back
            if (blockedDispatcherOnHighUnackedMsgs.compareAndSet(true, false)) {
                unblockDispatchersOnUnAckMessages(blockedDispatchers.stream().toList());
            }
        }

    }

    public boolean isBrokerDispatchingBlocked() {
        return blockedDispatcherOnHighUnackedMsgs.get();
    }

    private void blockDispatchersWithLargeUnAckMessages() {
        lock.readLock().lock();
        try {
            forEachTopic(topic -> {
                topic.getSubscriptions().forEach((subName, persistentSubscription) -> {
                    if (persistentSubscription.getDispatcher()
                            instanceof AbstractPersistentDispatcherMultipleConsumers) {
                        AbstractPersistentDispatcherMultipleConsumers dispatcher =
                                (AbstractPersistentDispatcherMultipleConsumers) persistentSubscription.getDispatcher();
                        int dispatcherUnAckMsgs = dispatcher.getTotalUnackedMessages();
                        if (dispatcherUnAckMsgs > maxUnackedMsgsPerDispatcher) {
                            log.info()
                                    .attr("name", dispatcher.getName())
                                    .attr("totalUnackedMessages", dispatcher.getTotalUnackedMessages())
                                    .log("Blocking dispatcher due to reached max broker limit");
                            dispatcher.blockDispatcherOnUnackedMsgs();
                            blockedDispatchers.add(dispatcher);
                        }
                    }
                });
            });
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Unblocks the dispatchers and removes it from the {@link #blockedDispatchers} list.
     *
     * @param dispatcherList
     */
    public void unblockDispatchersOnUnAckMessages(List<AbstractPersistentDispatcherMultipleConsumers> dispatcherList) {
        lock.writeLock().lock();
        try {
            dispatcherList.forEach(dispatcher -> {
                dispatcher.unBlockDispatcherOnUnackedMsgs();
                dispatcher.readMoreEntriesAsync();
                log.info().attr("name", dispatcher.getName()).log("Dispatcher is unblocked");
                blockedDispatchers.remove(dispatcher);
            });
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Initializes the in-memory delayed delivery tracker factory when
     * BucketDelayedDeliveryTrackerFactory.newTracker failed.
     */
    public synchronized void initializeFallbackDelayedDeliveryTrackerFactory() {
        if (fallbackDelayedDeliveryTrackerFactory != null) {
            return;
        }

        DelayedDeliveryTrackerFactory factory = new InMemoryDelayedDeliveryTrackerFactory();
        try {
            factory.initialize(pulsar);
            this.fallbackDelayedDeliveryTrackerFactory = factory;
        } catch (Exception e) {
            // it should never go here
            log.error().exception(e).log("Failed to initialize InMemoryDelayedDeliveryTrackerFactory");
        }
    }

    private static class ConfigField {
        // field holds the pulsar dynamic configuration.
        final Field field;

        // It is the dynamic config value if set.
        // It is null if has does not set a dynamic config, even if the value of "pulsar.config" is present.
        volatile String lastDynamicValue;

        // The default value of "pulsar.config", which is initialized when the broker is starting.
        // After the dynamic config has been removed, revert the config to this default value.
        final Object defaultValue;

        Predicate<String> validator;

        public ConfigField(Field field, Object defaultValue) {
            super();
            this.field = field;
            this.defaultValue = defaultValue;
        }

        public static ConfigField newCustomConfigField(String customValue) {
            ConfigField configField = new ConfigField(null, null);
            configField.lastDynamicValue = customValue;
            return configField;
        }
    }

    /**
     * Safely extract optional topic instance from a future, in a way to avoid unchecked exceptions and race conditions.
     */
    public static Optional<Topic> extractTopic(CompletableFuture<Optional<Topic>> topicFuture) {
        if (topicFuture.isDone() && !topicFuture.isCompletedExceptionally()) {
            return topicFuture.join();
        } else {
            return Optional.empty();
        }
    }

    public Optional<Integer> getListenPort() {
        if (listenChannel != null) {
            return Optional.of(((InetSocketAddress) listenChannel.localAddress()).getPort());
        } else {
            return Optional.empty();
        }
    }

    public Optional<Integer> getListenPortTls() {
        if (listenChannelTls != null) {
            return Optional.of(((InetSocketAddress) listenChannelTls.localAddress()).getPort());
        } else {
            return Optional.empty();
        }
    }

    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(final String topic) {
        TopicName topicName = TopicName.get(topic);
        return isAllowAutoTopicCreationAsync(topicName);
    }

    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(final TopicName topicName) {
        return isAllowAutoTopicCreationAsync(topicName, ALLOW_NEW_TOPIC);
    }

    /**
     * Like {@link #isAllowAutoTopicCreationAsync(TopicName)}, but consults {@code newTopicCheck} too when the topic
     * would be created from nothing, because the auto topic creation settings allow it. It is not consulted, and
     * does not change the result, when the topic is one the broker re-materializes from existing metadata (a
     * partition of an existing partitioned topic, an active segment of a scalable topic) or a system topic.
     */
    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(
            final TopicName topicName, final Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        return pulsar.getPulsarResources().getNamespaceResources()
                        .getPoliciesAsync(topicName.getNamespaceObject())
                .thenCompose(policies -> isAllowAutoTopicCreationAsync(topicName, policies, newTopicCheck));
    }

    private CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(
            final TopicName topicName, final Optional<Policies> policies,
            final Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        if (policies.isPresent() && policies.get().deleted) {
            log.info()
                    .attr("namespaceObject", topicName.getNamespaceObject())
                    .log("Preventing AutoTopicCreation on a namespace that is being deleted");
            return CompletableFuture.completedFuture(false);
        }

        // A topic whose name has surrounding whitespace could never be used: Pulsar clients trim topic names, so
        // producing to or consuming from it would target the trimmed name instead. Refuse to auto-create it, which
        // also covers clients that do not trim the name themselves.
        // Note that topics which already have such a name are unaffected: they are loaded, not created here.
        if (!TopicName.isValidForCreation(topicName)) {
            log.warn()
                    .attr("topic", topicName)
                    .log("Preventing AutoTopicCreation of a topic whose name has surrounding whitespace");
            return CompletableFuture.completedFuture(false);
        }

        // ExtensibleLoadManagerImpl.internal topics expects to be non-partitioned-topics now.
        // We don't allow the auto-creation here.
        // ExtensibleLoadManagerImpl.start() is responsible to create the internal system topics.
        if (ExtensibleLoadManagerImpl.isInternalTopic(topicName.toString())) {
            return CompletableFuture.completedFuture(false);
        }

        // Segment topics (PIP-468 scalable topics) are normally created explicitly by the
        // ScalableTopicController, never blanket-auto-created on connect — a producer/consumer
        // racing a controller-driven delete (post-prune retention GC, force-delete, or the
        // sealed parent of a split/merge) must not silently resurrect a torn-down segment and
        // mask the deletion. The one allowed exception is reconciliation: if the parent DAG
        // still lists this segment as ACTIVE, its backing topic legitimately should exist, so
        // a connect may (re)materialize it. This self-heals an active segment whose backing
        // topic was never created or went missing (e.g. a createScalableTopic that wrote
        // metadata then failed to materialize segments), without resurrecting sealed or pruned
        // ones — those are marked sealed or absent from the layout, so the check below rejects
        // them. (Narrow window: the controller terminates a split/merge parent's topic just
        // before flipping its metadata to sealed, so a connect in that gap could briefly reopen
        // it; the next layout update moves clients off it.)
        if (topicName.getDomain() == TopicDomain.segment) {
            if (!pulsar.getConfiguration().isScalableTopicsEnabled()) {
                return CompletableFuture.completedFuture(false);
            }
            ScalableTopicResources scalableResources =
                    pulsar.getPulsarResources().getScalableTopicResources();
            if (scalableResources == null) {
                return CompletableFuture.completedFuture(false);
            }
            TopicName parent = SegmentTopicName.getParentTopicName(topicName);
            long segmentId = SegmentTopicName.getSegmentId(topicName);
            return scalableResources.getScalableTopicMetadataAsync(parent)
                    .thenApply(optMd -> optMd
                            .map(md -> md.getSegments().get(segmentId))
                            .map(seg -> seg.isActive())
                            .orElse(false));
        }

        // PIP-475: never auto-create a persistent:// topic that has been migrated to a
        // scalable topic — recreating it would shadow the scalable topic and let a stray v4
        // client write to a name that is now owned by topic://t/n/x. The migrated topic's
        // old ledgers are terminated (not deleted) at migration time, so this only bites
        // once retention GC removes them and a v4 client looks the name up again. The check
        // is metadata-cache-backed (present and absent verdicts are both cached).
        if (topicName.getDomain() == TopicDomain.persistent
                && pulsar.getConfiguration().isScalableTopicsEnabled()) {
            ScalableTopicResources scalableResources =
                    pulsar.getPulsarResources().getScalableTopicResources();
            if (scalableResources != null) {
                return scalableResources.getScalableTopicMetadataAsync(topicName.toScalableTopic())
                        .thenCompose(scalableMetadata -> scalableMetadata.isPresent()
                                ? CompletableFuture.completedFuture(false)
                                : isAllowAutoTopicCreationResolvedAsync(topicName, policies, newTopicCheck));
            }
        }
        return isAllowAutoTopicCreationResolvedAsync(topicName, policies, newTopicCheck);
    }

    private CompletableFuture<Boolean> isAllowAutoTopicCreationResolvedAsync(
            final TopicName topicName, final Optional<Policies> policies,
            final Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        //Other system topics can be created automatically
        if (pulsar.getConfiguration().isSystemTopicEnabled() && isSystemTopic(topicName)) {
            return CompletableFuture.completedFuture(true);
        }

        final boolean allowed;
        AutoTopicCreationOverride autoTopicCreationOverride = getAutoTopicCreationOverride(topicName, policies);
        if (autoTopicCreationOverride != null) {
            allowed = autoTopicCreationOverride.isAllowAutoTopicCreation();
        } else {
            allowed = pulsar.getConfiguration().isAllowAutoTopicCreation();
        }

        if (topicName.isPartitioned()) {
            TopicName partitionedTopic = TopicName.get(topicName.getPartitionedTopicName());
            // cannot re-create topic while it is being deleted
            return pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .getPartitionedTopicMetadataAsync(partitionedTopic, true)
                .thenCompose(partitionedTopicMetadata -> {
                    if (partitionedTopicMetadata.isEmpty()) {
                        return allowed ? newTopicCheck.get() : CompletableFuture.completedFuture(false);
                    }
                    if (partitionedTopicMetadata.get().deleted) {
                        return CompletableFuture.completedFuture(false);
                    }
                    return CompletableFuture.completedFuture(
                            partitionedTopicMetadata.get().partitions > topicName.getPartitionIndex());
                });
        } else {
            return allowed ? newTopicCheck.get() : CompletableFuture.completedFuture(false);
        }

    }

    public boolean isDefaultTopicTypePartitioned(final TopicName topicName, final Optional<Policies> policies) {
        if (topicName.getPartitionedTopicName().endsWith(DLQ_GROUP_TOPIC_SUFFIX)
                || topicName.getPartitionedTopicName().endsWith(RETRY_GROUP_TOPIC_SUFFIX)) {
            return false;
        }
        AutoTopicCreationOverride autoTopicCreationOverride = getAutoTopicCreationOverride(topicName, policies);
        if (autoTopicCreationOverride != null) {
            return TopicType.PARTITIONED.toString().equals(autoTopicCreationOverride.getTopicType());
        } else {
            return pulsar.getConfiguration().isDefaultTopicTypePartitioned();
        }
    }

    public int getDefaultNumPartitions(final TopicName topicName, final Optional<Policies> policies) {
        AutoTopicCreationOverride autoTopicCreationOverride = getAutoTopicCreationOverride(topicName, policies);
        if (autoTopicCreationOverride != null) {
            return autoTopicCreationOverride.getDefaultNumPartitions();
        } else {
            return pulsar.getConfiguration().getDefaultNumPartitions();
        }
    }

    private AutoTopicCreationOverride getAutoTopicCreationOverride(final TopicName topicName,
                                                                   Optional<Policies> policies) {
        // If namespace policies have the field set, it will override the broker-level setting
        if (policies.isPresent() && policies.get().autoTopicCreationOverride != null) {
            return policies.get().autoTopicCreationOverride;
        }
        log.debug().attr("topic", topicName).log("No autoTopicCreateOverride policy found for");
        return null;
    }

    public @NonNull CompletableFuture<Boolean> isAllowAutoSubscriptionCreationAsync(@NonNull TopicName tpName) {
        if (tpName == null) {
            return FutureUtil.failedFuture(new NullPointerException("tpName"));
        }
        // Policies priority: topic level -> namespace level -> broker level
        if (ExtensibleLoadManagerImpl.isInternalTopic(tpName.toString())) {
            return CompletableFuture.completedFuture(true);
        }
        return pulsar.getTopicPoliciesService()
                .getTopicPoliciesAsync(tpName, TopicPoliciesService.GetType.LOCAL_ONLY)
                .thenCompose(optionalTopicPolicies -> {
                    Boolean allowed = optionalTopicPolicies.map(TopicPolicies::getAutoSubscriptionCreationOverride)
                            .map(AutoSubscriptionCreationOverrideImpl::isAllowAutoSubscriptionCreation)
                            .orElse(null);
                    if (allowed != null) {
                        return CompletableFuture.completedFuture(allowed);
                    }
                    // namespace level policies
                    return pulsar.getPulsarResources().getNamespaceResources().getPoliciesAsync(
                            tpName.getNamespaceObject()
                    ).thenApply(optionalPolicies -> optionalPolicies.map(__ -> __.autoSubscriptionCreationOverride)
                            .map(AutoSubscriptionCreationOverride::isAllowAutoSubscriptionCreation)
                            // broker level policies
                            .orElse(pulsar.getConfiguration().isAllowAutoSubscriptionCreation()));
                });
    }

    public boolean isSystemTopic(String topic) {
        return isSystemTopic(TopicName.get(topic));
    }

    public boolean isSystemTopic(TopicName topicName) {
        return NamespaceService.isSystemServiceNamespace(topicName.getNamespace())
                || SystemTopicNames.isSystemTopic(topicName);
    }

    public CompletableFuture<SchemaVersion> deleteSchema(TopicName topicName) {
        // delete schema at the upper level when deleting the partitioned topic. Likewise, every segment
        // shares the schema of its scalable topic, which deletes it along with the topic.
        if (topicName.isPartitioned() || topicName.isSegment()) {
            return CompletableFuture.completedFuture(null);
        }
        String base = topicName.getPartitionedTopicName();
        String id = TopicName.get(base).getSchemaName();
        return isSchemaOwnedByScalableTopicAsync(topicName).thenCompose(ownedByScalableTopic -> {
            if (ownedByScalableTopic) {
                log.debug().attr("topic", topicName).attr("schemaId", id)
                        .log("Keeping schema of the scalable topic with the same name");
                return CompletableFuture.completedFuture(null);
            }
            return getPulsar().getSchemaRegistryService().deleteSchemaStorage(id).whenComplete((vid, ex) -> {
                if (vid != null && ex == null) {
                    // It's different from `SchemasResource.deleteSchema`
                    // because when we delete a topic, the schema
                    // history is meaningless. But when we delete a schema of a topic, a new schema could be
                    // registered in the future.
                    log.info().attr("schemaId", id).log("Deleted schema storage");
                }
            });
        });
    }

    /**
     * Whether the schema of a regular ({@code persistent://} or {@code non-persistent://}) topic belongs to a
     * scalable topic with the same name. Both names map to the same schema id ({@link TopicName#getSchemaName()}),
     * and the scalable topic keeps using that schema after the regular topic is gone, e.g. once a regular topic
     * has been migrated to a scalable topic (PIP-475), so deleting the regular topic must leave it in place: it is
     * deleted along with the scalable topic.
     */
    private CompletableFuture<Boolean> isSchemaOwnedByScalableTopicAsync(TopicName topicName) {
        if (topicName.isScalable() || topicName.isSegment()
                || !pulsar.getConfiguration().isScalableTopicsEnabled()) {
            return CompletableFuture.completedFuture(false);
        }
        ScalableTopicResources scalableResources = pulsar.getPulsarResources().getScalableTopicResources();
        if (scalableResources == null) {
            return CompletableFuture.completedFuture(false);
        }
        return scalableResources.scalableTopicExistsAsync(topicName.toScalableTopic());
    }

    private CompletableFuture<Boolean> checkNonPartitionedTopicExists(TopicName topicName) {
        return pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName);
    }

    private CompletableFuture<Void> checkMaxTopicsPerNamespace(TopicName topicName) {
        if (isSystemTopic(topicName)) {
            return CompletableFuture.completedFuture(null);
        }
        return checkNonPartitionedTopicExists(topicName).thenCompose(exists -> exists
                ? CompletableFuture.completedFuture(null)
                : checkMaxTopicsPerNamespace(topicName, 1, false));
    }

    private CompletableFuture<Void> checkMaxTopicsPerNamespace(TopicName topicName, int numPartitions,
                                                               boolean validateSystemTopic) {
        if (validateSystemTopic) {
            if (isSystemTopic(topicName)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        return pulsar.getPulsarResources().getNamespaceResources()
                .getPoliciesAsync(topicName.getNamespaceObject())
                .thenCompose(optPolicies -> {
                    int maxTopicsPerNamespace = optPolicies.map(p -> p.max_topics_per_namespace)
                            .orElse(pulsar.getConfig().getMaxTopicsPerNamespace());

                    if (maxTopicsPerNamespace > 0 && !isSystemTopic(topicName)) {
                        return pulsar().getPulsarResources().getTopicResources()
                                .getExistingPartitions(topicName)
                                .thenCompose(topics -> {
                                    // exclude created system topic
                                    long topicsCount = topics.stream()
                                            .filter(t -> !isSystemTopic(TopicName.get(t)))
                                            .count();
                                    if (topicsCount + numPartitions > maxTopicsPerNamespace) {
                                        log.error()
                                                .attr("topic", topicName)
                                                .log("Failed to create persistent topic, "
                                                        + "exceed maximum number of topics in namespace");
                                        return FutureUtil.failedFuture(
                                                new NotAllowedException(
                                                        "Exceed maximum number of topics in namespace."));
                                    } else {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                });
                    } else {
                        return CompletableFuture.completedFuture(null);
                    }
                });
    }

    public void setInterceptor(BrokerInterceptor interceptor) {
        this.interceptor = interceptor;
    }

    public Set<BrokerEntryMetadataInterceptor> getBrokerEntryMetadataInterceptors() {
        return brokerEntryMetadataInterceptors;
    }

    public boolean isBrokerEntryMetadataEnabled() {
        return !brokerEntryMetadataInterceptors.isEmpty();
    }

    public boolean isBrokerPayloadProcessorEnabled() {
        return !brokerEntryPayloadProcessors.isEmpty();
    }

    public void recordConnectionPaused() {
        rateLimitedConnectionsCounter.add(1, ConnectionRateLimitOperationName.PAUSED.attributes);
    }

    public void recordConnectionResumed() {
        rateLimitedConnectionsCounter.add(1, ConnectionRateLimitOperationName.RESUMED.attributes);
    }

    public void recordConnectionThrottled() {
        rateLimitedConnectionsCounter.add(1, ConnectionRateLimitOperationName.THROTTLED.attributes);
        throttledConnectionsGauge.inc();
    }

    public void recordConnectionUnthrottled() {
        rateLimitedConnectionsCounter.add(1, ConnectionRateLimitOperationName.UNTHROTTLED.attributes);
        throttledConnectionsGauge.dec();
    }

    @SuppressWarnings("unchecked")
    @VisibleForTesting
    public <T extends Topic> T newTopic(String topic, ManagedLedger ledger, BrokerService brokerService,
            Class<T> topicClazz) throws PulsarServerException {
        if (topicFactory != null) {
            try {
                Topic newTopic = topicFactory.create(topic, ledger, brokerService, topicClazz);
                if (newTopic != null) {
                    return (T) newTopic;
                }
            } catch (Throwable e) {
                log.warn().attr("topic", topic).exception(e).log("Failed to create persistent topic using factory");
                throw new PulsarServerException("Topic factory failed to create topic ", e);
            }
        }
        return topicClazz == NonPersistentTopic.class ? (T) new NonPersistentTopic(topic, BrokerService.this)
                : (T) new PersistentTopic(topic, ledger, brokerService);
    }

    private TopicFactory createPersistentTopicFactory() throws Exception {
        String topicFactoryClassName = pulsar.getConfig().getTopicFactoryClassName();
        if (StringUtils.isNotBlank(topicFactoryClassName)) {
            try {
                return (TopicFactory) Class.forName(topicFactoryClassName)
                        .getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                log.warn()
                        .attr("topicFactoryClassName", topicFactoryClassName)
                        .exception(e)
                        .log("Failed to initialize topic factory class");
                throw e;
            }
        }
        return null;
    }

    @VisibleForTesting
    public void setPulsarChannelInitializerFactory(PulsarChannelInitializer.Factory factory) {
        this.pulsarChannelInitFactory = factory;
    }

    /**
     * Whether the current cluster is allowed to access the topic, by the same rule that is applied when the topic is
     * loaded: the effective replication clusters (topic level, then global topic level, then namespace level) or the
     * namespace-level allowed clusters contain the current cluster.
     */
    public CompletableFuture<Boolean> isCurrentClusterAllowed(@NonNull TopicName topicName) {
        final String cluster = pulsar.getConfig().getClusterName();
        final CompletableFuture<Optional<TopicPolicies>> topicPoliciesFuture =
                getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.LOCAL_ONLY);
        final CompletableFuture<Optional<TopicPolicies>> globalTopicPoliciesFuture =
                getTopicPoliciesBypassSystemTopic(topicName, TopicPoliciesService.GetType.GLOBAL_ONLY);
        final CompletableFuture<Optional<Policies>> nsPoliciesFuture = pulsar.getPulsarResources()
                .getNamespaceResources().getPoliciesAsync(topicName.getNamespaceObject());
        return CompletableFuture.allOf(topicPoliciesFuture, globalTopicPoliciesFuture, nsPoliciesFuture)
                .thenApply(__ -> {
                    Optional<Policies> nsPolicies = nsPoliciesFuture.join();
                    List<String> topicClusters = topicPoliciesFuture.join()
                            .map(TopicPolicies::getReplicationClusters)
                            .or(() -> globalTopicPoliciesFuture.join().map(TopicPolicies::getReplicationClusters))
                            .orElse(null);
                    Collection<String> replicationClusters = topicClusters != null ? topicClusters
                            : nsPolicies.map(p -> p.replication_clusters).orElse(null);
                    // A topic without replication clusters is loaded without checking the cluster either.
                    if (isEmpty(replicationClusters)) {
                        return true;
                    }
                    return replicationClusters.contains(cluster)
                            || nsPolicies.map(p -> p.allowed_clusters.contains(cluster)).orElse(false);
                });
    }

    /***
     * After PIP-321 Introduce allowed-cluster at the namespace level, the condition that whether the cluster is
     * allowed to access by the current cluster was defined by two fields:
     * - {@link Policies#replication_clusters}
     * - {@link Policies#allowed_clusters}
     * {@link Policies#allowed_clusters} has higher priority. Once it's set, {@link Policies#replication_clusters} only
     * means the default replication clusters for the topics under the namespace.
     */
    public boolean isCurrentClusterAllowed(NamespaceName nsName, Policies nsPolicies) {
        // If allowed clusters has been set, only check allowed clusters.
        if (!nsPolicies.allowed_clusters.isEmpty()) {
            return nsPolicies.allowed_clusters.contains(pulsar.getConfig().getClusterName());
        }
        // Otherwise, replication clusters means allowed clusters.
        return nsPolicies.replication_clusters.contains(pulsar.getConfig().getClusterName());
    }

    public void setCurrentClusterAllowedWhenCreating(NamespaceName nsName, Policies nsPolicies) {
        if (nsPolicies.replication_clusters.isEmpty()) {
            nsPolicies.replication_clusters.add(pulsar.getConfig().getClusterName());
        }
        if (nsPolicies.allowed_clusters.isEmpty()) {
            return;
        }
        if (!nsPolicies.allowed_clusters.contains(pulsar.getConfig().getClusterName())) {
            nsPolicies.allowed_clusters.add(pulsar.getConfig().getClusterName());
        }
    }
}
