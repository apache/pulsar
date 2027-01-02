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
package org.apache.pulsar.broker.service.persistent;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl.TOPIC;
import static org.apache.pulsar.broker.service.persistent.SubscribeRateLimiter.isSubscribeRateEnabled;
import static org.apache.pulsar.common.naming.SystemTopicNames.isEventSystemTopic;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import com.carrotsearch.hppc.ObjectObjectHashMap;
import com.carrotsearch.hppc.cursors.ObjectObjectCursor;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.FastThreadLocal;
import java.lang.ref.WeakReference;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import lombok.Getter;
import lombok.Value;
import org.apache.bookkeeper.client.BKException.BKNoSuchLedgerExistsException;
import org.apache.bookkeeper.client.BKException.BKNoSuchLedgerExistsOnMetadataServerException;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OffloadCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.UpdatePropertiesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedByAnotherWriterException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer.CursorInfo;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerBacklogSizeEstimator;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.impl.NonDurableCursorImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.bucket.BookkeeperBucketSnapshotStorage;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateDataConflictResolver;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.AlreadyRunningException;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.NamingException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionAlreadyExistsException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionConflictUnloadException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionNotFoundException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBacklogQuotaExceededException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicClosedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.BrokerServiceException.UnsupportedSubscriptionException;
import org.apache.pulsar.broker.service.BrokerServiceException.UnsupportedVersionException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.PersistentTopicAttributes;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.PublishTraceRule;
import org.apache.pulsar.broker.service.PublishTraceRule.Scope;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.StreamingStats;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.SubscriptionOption;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicLoadingContext;
import org.apache.pulsar.broker.service.TopicLoadingTracePoints;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.NotExistSchemaException;
import org.apache.pulsar.broker.stats.ClusterReplicationMetrics;
import org.apache.pulsar.broker.stats.NamespaceStats;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.FindReason;
import org.apache.pulsar.broker.stats.ReplicationMetrics;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.impl.TransactionBufferDisable;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStore;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException.ConflictException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.LedgerInfo;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaStorage;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.topics.TopicCompactionStrategy;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopicContext;
import org.apache.pulsar.compaction.CompactedTopicImpl;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.CompactorMXBean;
import org.apache.pulsar.compaction.PulsarTopicCompactionService;
import org.apache.pulsar.compaction.TopicCompactionService;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.utils.StatsOutputStream;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;


public class PersistentTopic extends AbstractTopic implements Topic, AddEntryCallback {

    private PublishTraceRule lastBrokerTraceCheck;
    private volatile PublishTraceRule publishTraceRule;
    private static final AtomicReferenceFieldUpdater<PersistentTopic, PublishTraceRule> TRACE_RULE =
            AtomicReferenceFieldUpdater.newUpdater(PersistentTopic.class, PublishTraceRule.class, "publishTraceRule");

    private static final Logger LOG = Logger.get(PersistentTopic.class);
    protected final Logger log;

    // Whether a write showed that another broker took the topic over, which is reported once
    private final AtomicBoolean ownershipTakeoverReported = new AtomicBoolean();

    // Managed ledger associated with the topic
    protected final ManagedLedger ledger;

    // Subscriptions to this topic
    private final Map<String, PersistentSubscription> subscriptions = new ConcurrentHashMap<>();

    // Guarded by ledger; each open owns its reservation until its callback publishes or fails.
    private final Multimap<String, OpenCursorCallback> pendingDurableCursorOpens = HashMultimap.create();

    private final Map<String/*RemoteCluster*/, Replicator> replicators = new ConcurrentHashMap<>();
    private final Map<String/*RemoteCluster*/, CompletableFuture<Void>> replicatorRemovals =
            new ConcurrentHashMap<>();
    private final Map<String/*ShadowTopic*/, Replicator> shadowReplicators = new ConcurrentHashMap<>();
    private final Object replicationCheckLock = new Object();
    private CompletableFuture<Void> replicationCheckTail = CompletableFuture.completedFuture(null);
    @Getter
    private volatile List<String> shadowTopics;
    private final TopicName shadowSourceTopic;

    public static final String DEDUPLICATION_CURSOR_NAME = "pulsar.dedup";
    private volatile int lastMessageTtlInSeconds;

    public static boolean isDedupCursorName(String name) {
        return DEDUPLICATION_CURSOR_NAME.equals(name);
    }
    private static final String TOPIC_EPOCH_PROPERTY_NAME = "pulsar.topic.epoch";

    private static final double MESSAGE_EXPIRY_THRESHOLD = 1.5;

    private static final long POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS = 60;

    private static final String MIGRATION_CLUSTER_NAME = "migration-cluster";
    private volatile boolean migrationSubsCreated = false;

    // topic has every published chunked message since topic is loaded
    public boolean msgChunkPublished;

    private Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();
    private final Object dispatchRateLimiterLock = new Object();
    private Optional<SubscribeRateLimiter> subscribeRateLimiter = Optional.empty();
    private final Object subscribeRateLimiterLock = new Object();
    @Getter
    private final long backloggedCursorThresholdEntries;
    public static final int MESSAGE_RATE_BACKOFF_MS = 1000;

    protected final MessageDeduplication messageDeduplication;

    private static final Long COMPACTION_NEVER_RUN = -0xfebecffeL;
    volatile CompletableFuture<Long> currentCompaction = CompletableFuture.completedFuture(
            COMPACTION_NEVER_RUN);
    final AtomicBoolean disablingCompaction = new AtomicBoolean(false);
    private TopicCompactionService topicCompactionService;

    // TODO: Create compaction strategy from topic policy when exposing strategic compaction to users.
    private static Map<String, TopicCompactionStrategy> strategicCompactionMap = Map.of(
            TOPIC,
            new ServiceUnitStateDataConflictResolver());

    private CompletableFuture<MessageIdImpl> currentOffload = CompletableFuture.completedFuture(
            (MessageIdImpl) MessageId.earliest);

    private volatile Optional<ReplicatedSubscriptionsController> replicatedSubscriptionsController = Optional.empty();

    private static final FastThreadLocal<TopicStatsHelper> threadLocalTopicStats =
            new FastThreadLocal<TopicStatsHelper>() {
                @Override
                protected TopicStatsHelper initialValue() {
                    return new TopicStatsHelper();
                }
            };

    private final AtomicLong pendingWriteOps = new AtomicLong(0);
    private final AtomicLong pendingNonMarkerWriteOps = new AtomicLong(0);
    private volatile double lastUpdatedAvgPublishRateInMsg = 0;
    private volatile double lastUpdatedAvgPublishRateInByte = 0;

    @Getter
    private volatile boolean isClosingOrDeleting = false;

    private ScheduledFuture<?> fencedTopicMonitoringTask = null;

    @Getter
    protected final TransactionBuffer transactionBuffer;
    @Getter
    private final TopicTransactionBuffer.MaxReadPositionCallBack maxReadPositionCallBack =
            (oldPosition, newPosition) -> updateMaxReadPositionMovedForwardTimestamp();

    // Record the last time max read position moved forward while replicated-subscription snapshots are active.
    // Controller creation seeds this timestamp so that data published before activation is included in a snapshot.
    @Getter
    private volatile long lastMaxReadPositionMovedForwardTimestamp = 0;

    // Preserve data activity for this topic instance even if its entries are trimmed before controller activation.
    private volatile boolean maxReadPositionMovedForward = false;

    @Getter
    private final ExecutorService orderedExecutor;

    private volatile CloseFutures closeFutures;

    // Once the ledger is deleted, failures can only retry cleanup; clients must never resume on this instance.
    private volatile boolean managedLedgerDeleted;
    // Set when this instance starts to close its managed ledger, and never cleared: from then on, another instance can
    // load the topic. The ledger's own state doesn't tell, since a ledger that is fenced stays Fenced when closed.
    private volatile boolean managedLedgerClosed;
    // Guarded by lock.writeLock(). Each attempt includes partitioned-topic deletion-marker cleanup.
    private CompletableFuture<Void> deletionFuture;
    // Accessed only by serialized deletion attempts; successful steps must not require idempotent cleanup.
    private boolean dispatchRateLimiterClosedOnDelete;
    private boolean subscribeRateLimiterClosedOnDelete;
    private boolean topicPolicyListenerUnregisteredOnDelete;

    @Getter
    private final PersistentTopicMetrics persistentTopicMetrics = new PersistentTopicMetrics();

    private volatile PersistentTopicAttributes persistentTopicAttributes = null;
    private static final AtomicReferenceFieldUpdater<PersistentTopic, PersistentTopicAttributes>
            PERSISTENT_TOPIC_ATTRIBUTES_FIELD_UPDATER = AtomicReferenceFieldUpdater.newUpdater(
                    PersistentTopic.class, PersistentTopicAttributes.class, "persistentTopicAttributes");

    // The topic's oldest position information, if null, indicates that there is no cursor or no backlog.
    private volatile OldestPositionInfo oldestPositionInfo;
    private static final AtomicReferenceFieldUpdater<PersistentTopic, OldestPositionInfo>
            TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER = AtomicReferenceFieldUpdater.newUpdater(
            PersistentTopic.class,
            OldestPositionInfo.class,
            "oldestPositionInfo");
    private volatile Map<String, OldestPositionInfo> subscriptionOldestPositionInfos;

    /** The deletion of a topic with a fenced managed ledger only closed the topic. */
    private static class ClosedForDeletionException extends TopicFencedException {
        ClosedForDeletionException() {
            super("Topic is closed before its deletion, since its managed ledger is fenced");
        }
    }

    @Value
    private static class OldestPositionInfo {
        Position oldestCursorMarkDeletePosition;
        String cursorName;
        long positionPublishTimestampInMillis;
        long dataVersion;
    }

    @Value
    private static class EstimateTimeBasedBacklogQuotaCheckResult {
        boolean truncateBacklogToMatchQuota;
        Long estimatedOldestUnacknowledgedMessageTimestamp;
    }

    // The last position that can be dispatched to consumers
    private volatile Position lastDispatchablePosition;
    private final AtomicLong lastDispatchablePositionVersion = new AtomicLong();

    // Cache the latest publish timestamp for idle topics to avoid repeated storage reads.
    // This cache is only used when the ledger doesn't have the timestamp (ledgerLastAddTime <= 0),
    // which typically happens for topics with no recent write activity.
    // For active topics, the ledger provides the timestamp directly, so this cache is cleared.
    private volatile long cachedLastPublishTimestamp;

    private final CompletableFuture<Void> initialReplicationCheck = new CompletableFuture<>();
    private final AtomicBoolean initialReplicationCheckInitialized = new AtomicBoolean(false);

    /**
     * Set while a deletion triggered by {@link #removeTopicIfLocalClusterNotAllowed()} is in progress, and while
     * a failed one is waiting to be retried. Failures before ledger deletion in {@link #delete} un-fence the topic, and
     * un-fencing runs {@link #checkReplication()} again, which would start the same deletion again straight away.
     * Without this guard, a deletion that keeps failing is retried in a tight loop for as long as the local
     * cluster stays out of the replication clusters.
     */
    private final AtomicBoolean clusterRemovalDeletionInProgress = new AtomicBoolean(false);

    /***
     * We use 3 futures to prevent a new closing if there is an in-progress deletion or closing.  We make Pulsar return
     * the in-progress one when it is called the second time.
     *
     * The topic closing will be called the below scenarios:
     * 1. Calling "pulsar-admin topics unload". Relate to {@link CloseFutures#waitDisconnectClients}.
     * 2. Namespace bundle transfer or unloading.
     *   a. The unloading topic triggered by unloading namespace bundles will not wait for clients disconnect. Relate
     *     to {@link CloseFutures#notWaitDisconnectClients}.
     *   b. The unloading topic triggered by unloading namespace bundles was separated into two steps when using
     *     {@link ExtensibleLoadManagerImpl}.
     *     b-1. step-1: fence the topic on the original Broker, and do not trigger reconnections of clients. Relate
     *       to {@link CloseFutures#transferring}. This step is a half closing.
     *     b-2. step-2: send the owner broker information to clients and disconnect clients. Relate
     *       to {@link CloseFutures#notWaitDisconnectClients}.
     *
     * The three futures will be setting as the below rule:
     * Event: Topic close.
     * - If the first one closing is called by "close and not disconnect clients":
     *   - {@link CloseFutures#transferring} will be initialized as "close and not disconnect clients".
     *   - {@link CloseFutures#waitDisconnectClients} ang {@link CloseFutures#notWaitDisconnectClients} will be empty,
     *     the second closing will do a new close after {@link CloseFutures#transferring} is completed.
     * - If the first one closing is called by "close and not wait for clients disconnect":
     *   - {@link CloseFutures#waitDisconnectClients} will be initialized as "waiting for clients disconnect".
     *   - {@link CloseFutures#notWaitDisconnectClients} ang {@link CloseFutures#transferring} will be
     *     initialized as "not waiting for clients disconnect" .
     * - If the first one closing is called by "close and wait for clients disconnect", the three futures will be
     *   initialized as "waiting for clients disconnect".
     * Event: Topic delete.
     *  the three futures will be initialized as "waiting for clients disconnect".
     */
    private class CloseFutures {
        private final CompletableFuture<Void> transferring;
        private final CompletableFuture<Void> notWaitDisconnectClients;
        private final CompletableFuture<Void> waitDisconnectClients;

        public CloseFutures(CompletableFuture<Void> transferring, CompletableFuture<Void> waitDisconnectClients,
                            CompletableFuture<Void> notWaitDisconnectClients) {
            this.transferring = transferring;
            this.waitDisconnectClients = waitDisconnectClients;
            this.notWaitDisconnectClients = notWaitDisconnectClients;
        }
    }

    private static class TopicStatsHelper {
        public double averageMsgSize;
        public double aggMsgRateIn;
        public double aggMsgThroughputIn;
        public double aggMsgThrottlingFailure;
        public double aggMsgRateOut;
        public double aggMsgThroughputOut;
        public final ObjectObjectHashMap<String, PublisherStatsImpl> remotePublishersStats;

        public TopicStatsHelper() {
            remotePublishersStats = new ObjectObjectHashMap<>();
            reset();
        }

        public void reset() {
            averageMsgSize = 0;
            aggMsgRateIn = 0;
            aggMsgThroughputIn = 0;
            aggMsgRateOut = 0;
            aggMsgThrottlingFailure = 0;
            aggMsgThroughputOut = 0;
            remotePublishersStats.clear();
        }
    }

    public PersistentTopic(String topic, ManagedLedger ledger, BrokerService brokerService) {
        super(topic, brokerService);
        this.log = LOG.with().ctx(super.log).build();
        // null check for backwards compatibility with tests which mock the broker service
        this.orderedExecutor = brokerService.getTopicOrderedExecutor() != null
                ? brokerService.getTopicOrderedExecutor().chooseThread(topic)
                : null;
        this.ledger = ledger;
        this.backloggedCursorThresholdEntries =
                brokerService.pulsar().getConfiguration().getManagedLedgerCursorBackloggedThreshold();
        this.messageDeduplication = new MessageDeduplication(brokerService.pulsar(), this, ledger);
        if (ledger.getProperties().containsKey(TOPIC_EPOCH_PROPERTY_NAME)) {
            topicEpoch = Optional.of(Long.parseLong(ledger.getProperties().get(TOPIC_EPOCH_PROPERTY_NAME)));
        }

        TopicName topicName = TopicName.get(topic);
        if (brokerService.getPulsar().getConfiguration().isTransactionCoordinatorEnabled()
                && !isEventSystemTopic(topicName)
                && !SystemTopicNames.isTransactionInternalName(topicName)
                && !SystemTopicNames.isTransactionBufferOrPendingAckSystemTopicName(topicName)
                && !NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())
                && !ExtensibleLoadManagerImpl.isInternalTopic(topic)) {
            this.transactionBuffer = brokerService.getPulsar()
                    .getTransactionBufferProvider().newTransactionBuffer(this);
        } else {
            this.transactionBuffer = new TransactionBufferDisable(this);
        }
        transactionBuffer.syncMaxReadPositionForNormalPublish(ledger.getLastConfirmedEntry(), true);
        if (ledger.getConfig().getShadowSource() != null) {
            shadowSourceTopic = TopicName.get(ledger.getConfig().getShadowSource());
        } else {
            shadowSourceTopic = null;
        }
    }

    @VisibleForTesting
    PersistentTopic(String topic, BrokerService brokerService, ManagedLedger ledger,
                    MessageDeduplication messageDeduplication) {
        super(topic, brokerService);
        this.log = LOG.with().ctx(super.log).build();
        // null check for backwards compatibility with tests which mock the broker service
        this.orderedExecutor = brokerService.getTopicOrderedExecutor() != null
                ? brokerService.getTopicOrderedExecutor().chooseThread(topic)
                : null;
        this.ledger = ledger;
        this.messageDeduplication = messageDeduplication;
        this.backloggedCursorThresholdEntries =
                brokerService.pulsar().getConfiguration().getManagedLedgerCursorBackloggedThreshold();

        if (brokerService.pulsar().getConfiguration().isTransactionCoordinatorEnabled()) {
            this.transactionBuffer = brokerService.getPulsar()
                    .getTransactionBufferProvider().newTransactionBuffer(this);
        } else {
            this.transactionBuffer = new TransactionBufferDisable(this);
        }
        shadowSourceTopic = null;
    }

    @Override
    public CompletableFuture<Void> initialize() {
        return initialize(null);
    }

    public CompletableFuture<Void> initialize(@Nullable TopicLoadingContext loadingContext) {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        futures.add(brokerService.getPulsar().newTopicCompactionService(topic).thenAccept(service -> {
            PersistentTopic.this.topicCompactionService = service;
            this.createPersistentSubscriptions();
        }));

        CompletableFuture<Optional<Policies>> namespacePoliciesFuture = brokerService.pulsar().getPulsarResources()
                .getNamespaceResources().getPoliciesAsync(TopicName.get(topic).getNamespaceObject());
        if (loadingContext != null) {
            namespacePoliciesFuture = loadingContext.trace(TopicLoadingTracePoints.NAMESPACE_POLICIES,
                    namespacePoliciesFuture);
        }
        final CompletableFuture<Optional<Policies>> trackedNamespacePoliciesFuture = namespacePoliciesFuture;
        return FutureUtil.waitForAll(futures).thenCompose(__ ->
            trackedNamespacePoliciesFuture.thenAcceptAsync(optPolicies -> {
                    if (!optPolicies.isPresent()) {
                        isEncryptionRequired = false;
                        updatePublishRateLimiter();
                        updateResourceGroupLimiter(new Policies());
                        initializeDispatchRateLimiterIfNeeded();
                        updateSubscribeRateLimiter();
                        return;
                    }

                    Policies policies = optPolicies.get();

                    this.updateTopicPolicyByNamespacePolicy(policies);

                    initializeDispatchRateLimiterIfNeeded();

                    updateSubscribeRateLimiter();

                    updatePublishRateLimiter();

                    updateResourceGroupLimiter(policies);

                    this.isEncryptionRequired = policies.encryption_required;

                    isAllowAutoUpdateSchema = policies.is_allow_auto_update_schema;
                    isAllowAutoUpdateSchemaWithReplicator = policies.is_allow_auto_update_schema_with_replicator;
                }, getPoliciesNotifyThread())
                .thenCompose(ignore -> loadingContext == null ? initTopicPolicy()
                        : loadingContext.trace(TopicLoadingTracePoints.LOCAL_TOPIC_POLICIES, initTopicPolicy()))
                .thenCompose(ignore -> removeOrphanReplicationCursors()));
    }

    private void initializeDispatchRateLimiterIfNeeded() {
        synchronized (dispatchRateLimiterLock) {
            if (managedLedgerDeleted) {
                return;
            }
            // dispatch rate limiter for topic
            if (!dispatchRateLimiter.isPresent()
                && DispatchRateLimiter.isDispatchRateEnabled(topicPolicies.getDispatchRate().get())) {
                this.dispatchRateLimiter = Optional.of(
                        getBrokerService().getDispatchRateLimiterFactory().createTopicDispatchRateLimiter(this));
            }
        }
    }

    @VisibleForTesting
    public AtomicLong getPendingWriteOps() {
        return pendingWriteOps;
    }

    @VisibleForTesting
    public AtomicLong getPendingNonMarkerWriteOps() {
        return pendingNonMarkerWriteOps;
    }

    private void createPersistentSubscriptions() {
        for (ManagedCursor cursor : ledger.getCursors()) {
                if (cursor.getName().equals(DEDUPLICATION_CURSOR_NAME)
                        || AbstractReplicator.isReplicatorCursor(replicatorPrefix, cursor.getName())) {
                    // This is not a regular subscription, we are going to
                    // ignore it for now and let the message dedup logic to take care of it
                } else {
                    final String subscriptionName = Codec.decode(cursor.getName());
                    Optional<Boolean> replicatedSubscriptionConfiguration =
                            PersistentSubscription.getReplicatedSubscriptionConfiguration(cursor);
                    Boolean replicated = replicatedSubscriptionConfiguration.orElse(null);
                    subscriptions.put(subscriptionName,
                            createPersistentSubscription(subscriptionName, cursor, replicated,
                                    cursor.getCursorProperties()));
                    // subscription-cursor gets activated by default: deactivate as there is no active subscription
                    // right now
                    subscriptions.get(subscriptionName).deactivateCursor();
                }
        }
        checkReplicatedSubscriptionControllerState();
    }

    private CompletableFuture<Void> removeOrphanReplicationCursors() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        List<String> replicationClusters = topicPolicies.getReplicationClusters().get();
        for (ManagedCursor cursor : ledger.getCursors()) {
            Optional<String> remoteCluster =
                    PersistentReplicator.getRemoteCluster(replicatorPrefix, cursor.getName());
            if (remoteCluster.isPresent() && !replicationClusters.contains(remoteCluster.get())) {
                log.warn()
                        .attr("remoteCluster", remoteCluster.get())
                        .log("Remove the orphan replicator because the cluster does not exist");
                futures.add(removeReplicator(remoteCluster.get()));
            }
        }
        return FutureUtil.waitForAll(futures);
    }

    /**
     * Unload a subscriber.
     * @throws SubscriptionNotFoundException If subscription not founded.
     * @throws UnsupportedSubscriptionException If the subscription is typed compaction.
     * @throws SubscriptionConflictUnloadException Conflict topic-close, topic-delete, another-subscribe-unload,
     *     cannot unload subscription now
     */
    public CompletableFuture<Void> unloadSubscription(@NonNull String subName) {
        final PersistentSubscription sub = subscriptions.get(subName);
        if (sub == null) {
            return CompletableFuture.failedFuture(
                    new SubscriptionNotFoundException(String.format("Subscription %s not found", subName)));
        }
        if (Compactor.COMPACTION_SUBSCRIPTION.equals(sub.getName())){
            return CompletableFuture.failedFuture(
                    new UnsupportedSubscriptionException(String.format("Unsupported subscription: %s", subName)));
        }
        // Fence old subscription -> Rewind cursor -> Replace with a new subscription.
        return sub.close(true, Optional.empty()).thenCompose(ignore -> {
            if (!lock.writeLock().tryLock()) {
                return CompletableFuture.failedFuture(new SubscriptionConflictUnloadException(String.format("Conflict"
                        + " topic-close, topic-delete, another-subscribe-unload, cannot unload subscription %s now",
                        subName)));
            }
            try {
                if (isFenced) {
                    return CompletableFuture.failedFuture(new TopicFencedException(String.format(
                            "Topic[%s] is fenced, can not unload subscription %s now", topic, subName)));
                }
                if (sub != subscriptions.get(subName)) {
                    // Another task already finished.
                    return CompletableFuture.failedFuture(new SubscriptionConflictUnloadException(String.format(
                            "Another unload subscriber[%s] has been finished, do not repeat call.", subName)));
                }
                sub.getCursor().rewind();
                PersistentSubscription subNew = PersistentTopic.this.createPersistentSubscription(sub.getName(),
                        sub.getCursor(), sub.isReplicated(), sub.getSubscriptionProperties());
                subscriptions.put(subName, subNew);
                return CompletableFuture.completedFuture(null);
            } finally {
                lock.writeLock().unlock();
            }
        });
    }


    /**
     * Create a new subscription instance for the topic.
     * This protected method can be overridden in tests to return a special test implementation instance.
     * @param subscriptionName the name of the subscription
     * @param cursor the cursor to use for the subscription
     * @param replicated the subscription replication flag
     * @param subscriptionProperties the subscription properties. No longer used to build the subscription — the cursor
     *                               already carries them — but retained so overriding implementations keep working.
     * @return the subscription instance
     */
    protected PersistentSubscription createPersistentSubscription(String subscriptionName, ManagedCursor cursor,
            Boolean replicated, Map<String, String> subscriptionProperties) {
        requireNonNull(topicCompactionService);
        if (isCompactionSubscription(subscriptionName)
                && topicCompactionService instanceof PulsarTopicCompactionService pulsarTopicCompactionService) {
            CompactedTopicImpl compactedTopic = pulsarTopicCompactionService.getCompactedTopic();
            return new PulsarCompactorSubscription(this, compactedTopic, subscriptionName, cursor);
        } else {
            return new PersistentSubscription(this, subscriptionName, cursor, replicated);
        }
    }

    public static boolean isCompactionSubscription(String subscriptionName) {
        return COMPACTION_SUBSCRIPTION.equals(subscriptionName);
    }

    @Override
    public void publishMessage(ByteBuf headersAndPayload, PublishContext publishContext) {
        // Capture the marker flag once: the publish context is pooled and may be recycled (and re-obtained for a
        // different message) as soon as completed() runs, so reading isMarkerMessage() again at decrement time can
        // observe another message's flag and drive the non-marker counter negative.
        boolean isMarkerMessage = publishContext.isMarkerMessage();
        pendingWriteOps.incrementAndGet();
        if (!isMarkerMessage) {
            pendingNonMarkerWriteOps.incrementAndGet();
        }
        if (isFenced) {
            publishContext.completed(new TopicFencedException("fenced"), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }
        if (isExceedMaximumMessageSize(headersAndPayload.readableBytes(), publishContext)) {
            publishContext.completed(new NotAllowedException("Exceed maximum message size"), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }
        if (isExceedMaximumDeliveryDelay(headersAndPayload)) {
            publishContext.completed(
                    new NotAllowedException(
                            String.format("Exceeds max allowed delivery delay of %s milliseconds",
                                    getDelayedDeliveryMaxDelayInMillis())), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }

        PublishTrace trace = publishContext.getPublishTrace();
        long dedupStart = PublishTrace.now(trace);
        MessageDeduplication.MessageDupStatus status =
                messageDeduplication.isDuplicate(publishContext, headersAndPayload);
        if (trace != null) {
            trace.dedup(dedupStart, status == MessageDeduplication.MessageDupStatus.Dup);
        }
        switch (status) {
            case NotDup:
                asyncAddEntry(headersAndPayload, publishContext);
                break;
            case Dup:
                // Immediately acknowledge duplicated message
                publishContext.completed(null, -1, -1);
                decrementPendingWriteOpsAndCheck(isMarkerMessage);
                break;
            default:
                publishContext.completed(
                        new MessageDeduplication.MessageDupUnknownException(
                                topic, publishContext.getProducerName()), -1, -1);
                decrementPendingWriteOpsAndCheck(isMarkerMessage);

        }
    }

    public void updateSubscribeRateLimiter() {
        SubscribeRate subscribeRate = getSubscribeRate();
        synchronized (subscribeRateLimiterLock) {
            if (managedLedgerDeleted) {
                return;
            }
            if (isSubscribeRateEnabled(subscribeRate)) {
                if (subscribeRateLimiter.isPresent()) {
                    this.subscribeRateLimiter.get().onSubscribeRateUpdate(subscribeRate);
                } else {
                    this.subscribeRateLimiter = Optional.of(new SubscribeRateLimiter(this));
                }
            } else {
                if (subscribeRateLimiter.isPresent()) {
                    subscribeRateLimiter.get().close();
                    subscribeRateLimiter = Optional.empty();
                }
            }
        }
    }

    private void asyncAddEntry(ByteBuf headersAndPayload, PublishContext publishContext) {
        // The transaction buffer can be holding back transactional messages published before this one: it adds the
        // entry after theirs.
        transactionBuffer.addEntryInPublishOrder(ledger, headersAndPayload,
            (int) publishContext.getNumberOfMessages(), this, publishContext);
    }

    public void asyncReadEntry(Position position, AsyncCallbacks.ReadEntryCallback callback, Object ctx) {
        ledger.asyncReadEntry(position, callback, ctx);
    }

    public Position getPositionAfterN(Position startPosition, long n) throws ManagedLedgerException {
        return ledger.getPositionAfterN(startPosition, n, PositionBound.startExcluded);
    }

    public Position getFirstPosition() throws ManagedLedgerException {
        return ledger.getFirstPosition();
    }

    public long getNumberOfEntries() {
        return ledger.getNumberOfEntries();
    }

    // Takes the marker flag captured at publish time: the publish context may already be recycled by the time this
    // runs, so it must not be read here.
    private void decrementPendingWriteOpsAndCheck(boolean isMarkerMessage) {
        long pending = pendingWriteOps.decrementAndGet();
        if (!isMarkerMessage) {
            pendingNonMarkerWriteOps.decrementAndGet();
        }
        if (pending == 0 && isFenced && !isClosingOrDeleting) {
            synchronized (this) {
                if (isFenced && !isClosingOrDeleting) {
                    messageDeduplication.resetHighestSequenceIdPushed();
                    log.info("Un-fencing topic...");
                    // signal to managed ledger that we are ready to resume by creating a new ledger
                    ledger.readyToCreateNewLedger();

                    unfence();
                }

            }
        }
    }

    private void updateMaxReadPositionMovedForwardTimestamp() {
        // Set this before checking the controller so that activation's second seed cannot miss an inactive publish.
        // Once set, later callbacks only read this flag; ordinary topics still avoid reading the wall clock.
        if (!maxReadPositionMovedForward) {
            maxReadPositionMovedForward = true;
        }
        if (replicatedSubscriptionsController.isEmpty()) {
            return;
        }
        lastMaxReadPositionMovedForwardTimestamp = Clock.systemUTC().millis();
    }

    private void seedMaxReadPositionMovedForwardTimestamp() {
        // Retained entries also cover topics loaded from storage. Activity observed by this instance must survive
        // ledger trimming. Recheck after publishing the controller reference to cover advances during construction.
        if (maxReadPositionMovedForward || ledger.getNumberOfEntries() > 0) {
            lastMaxReadPositionMovedForwardTimestamp = Clock.systemUTC().millis();
        }
    }

    private void observeReplicationBacklog(Position position) {
        if (!replicators.isEmpty()) {
            replicators.forEach((cluster, replicator) -> ((PersistentReplicator) replicator).entryPersisted(position));
        }
    }

    @Override
    public void addComplete(Position pos, ByteBuf entryData, Object ctx) {
        PublishContext publishContext = (PublishContext) ctx;
        PublishTrace trace = publishContext.getPublishTrace();
        long topicStart = PublishTrace.now(trace);
        // See publishMessage: capture the flag before completed() hands the (pooled) context back.
        boolean isMarkerMessage = publishContext.isMarkerMessage();
        Position position = pos;

        // Message has been successfully persisted
        observeReplicationBacklog(position);
        long persisted = PublishTrace.now(trace);
        messageDeduplication.recordMessagePersisted(publishContext, position);
        PublishTrace.finish(trace, Stage.RECORD_PERSISTED_DEDUPLICATION, persisted);
        long syncStart = PublishTrace.now(trace);

        // in order to sync the max position when cursor read entries
        transactionBuffer.syncMaxReadPositionForNormalPublish(ledger.getLastConfirmedEntry(),
                isMarkerMessage);
        PublishTrace.finish(trace, Stage.SYNC_MAX_READ_POSITION, syncStart);
        publishContext.setMetadataFromEntryData(entryData);
        PublishTrace.finish(trace, Stage.TOPIC_COMPLETE, topicStart);
        publishContext.completed(null, position.getLedgerId(), position.getEntryId());
        decrementPendingWriteOpsAndCheck(isMarkerMessage);
    }

    @Override
    public synchronized void addFailed(ManagedLedgerException exception, Object ctx) {
        /* If the topic is being transferred(in the Releasing bundle state),
         we don't want to forcefully close topic here.
         Instead, we will rely on the service unit state channel's bundle(topic) transfer protocol.
         At the end of the transfer protocol, at Owned state, the source broker should close the topic properly.
         */
        PublishContext callback = (PublishContext) ctx;
        // See publishMessage: capture the flag before completed() hands the (pooled) context back. The deferred
        // decrement below runs after the producers are disconnected, long after completed() was invoked.
        boolean isMarkerMessage = callback.isMarkerMessage();
        if (transferring) {
            log.debug()
                    .exception(exception)
                    .log("Failed to persist msg in store while transferring");
            callback.completed(new TopicClosedException(exception), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }

        if (exception instanceof ManagedLedgerFencedException) {
            brokerService.requireFreshOwnershipBeforeTopicReadmission(this);
            if (exception instanceof ManagedLedgerFencedByAnotherWriterException
                    && brokerService.getTopicReference(topic).orElse(null) == this
                    && ownershipTakeoverReported.compareAndSet(false, true)) {
                // Only the loaded instance of the topic reports: an instance that an unload already replaced, whose
                // write failure is reported late, belongs to an older ownership generation of the bundle.
                // Another broker fenced the ledger after this broker lost its metadata session: it took the topic's
                // bundle over, so stop serving the bundle instead of answering lookups for it with this broker
                try {
                    brokerService.getPulsar().getNamespaceService().handleOwnershipTakenOver(TopicName.get(topic));
                } catch (RuntimeException e) {
                    log.warn().exception(e).log("Failed to stop serving the bundle that another broker took over");
                }
            }
            // If the managed ledger has been fenced, we cannot continue using it. We need to close and reopen
            close();
            callback.completed(new TopicFencedException(exception.getMessage()), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
        } else {
            // fence topic when failed to write a message to BK
            fence();
            // close all producers
            CompletableFuture<Void> disconnectProducersFuture;
            if (producers.size() > 0) {
                // send migration url metadata to producers before disconnecting them
                CompletableFuture<Void> sendMigrationUrlFuture;
                if (isMigrated() && shouldProducerMigrate()) {
                    sendMigrationUrlFuture = getMigratedClusterUrlAsync().thenAccept(clusterUrl ->
                            producers.forEach((__, producer) -> producer.topicMigrated(clusterUrl)));
                } else {
                    if (isMigrated()) {
                        log.info("Topic is migrated but replication-backlog exists or "
                                + "subs not created, closing producers");
                    }
                    sendMigrationUrlFuture = CompletableFuture.completedFuture(null);
                }
                disconnectProducersFuture = sendMigrationUrlFuture.thenCompose(v -> {
                    List<CompletableFuture<Void>> futures = new ArrayList<>();
                    producers.forEach((__, producer) -> futures.add(producer.disconnect()));
                    return FutureUtil.waitForAll(futures);
                });
            } else {
                disconnectProducersFuture = CompletableFuture.completedFuture(null);
            }
            disconnectProducersFuture.handle((BiFunction<Void, Throwable, Void>) (aVoid, throwable) -> {
                decrementPendingWriteOpsAndCheck(isMarkerMessage);
                return null;
            });

            if (exception instanceof ManagedLedgerAlreadyClosedException) {
                log.debug()
                        .exceptionMessage(exception)
                        .log("Failed to persist msg in store");

                callback.completed(new TopicClosedException(exception), -1, -1);
                return;

            } else {
                log.warn()
                        .exceptionMessage(exception)
                        .log("Failed to persist msg in store");
            }

            if (exception instanceof ManagedLedgerTerminatedException && !isMigrated()) {
                // Signal the producer that this topic is no longer available
                callback.completed(new TopicTerminatedException(exception), -1, -1);
            } else {
                // Use generic persistence exception
                callback.completed(new PersistenceException(exception), -1, -1);
            }
        }
    }

    @Override
    public CompletableFuture<Optional<Long>> addProducer(Producer producer,
            CompletableFuture<Void> producerQueuedFuture) {
        return super.addProducer(producer, producerQueuedFuture).thenCompose(topicEpoch -> {
            messageDeduplication.producerAdded(producer.getProducerName());
            return CompletableFuture.completedFuture(topicEpoch);
        });
    }

    @Override
    public CompletableFuture<Void> checkIfTransactionBufferRecoverCompletely() {
        return getTransactionBuffer().checkIfTBRecoverCompletely();
    }

    @Override
    protected CompletableFuture<Long> incrementTopicEpoch(Optional<Long> currentEpoch) {
        long newEpoch = currentEpoch.orElse(-1L) + 1;
        return setTopicEpoch(newEpoch);
    }

    @Override
    protected CompletableFuture<Long> setTopicEpoch(long newEpoch) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        ledger.asyncSetProperty(TOPIC_EPOCH_PROPERTY_NAME, String.valueOf(newEpoch), new UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                log.info().attr("newEpoch", newEpoch).log("Updated topic epoch to");
                future.complete(newEpoch);
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                log.warn()
                        .attr("newEpoch", newEpoch)
                        .exceptionMessage(exception)
                        .log("Failed to update topic epoch");
                future.completeExceptionally(exception);
            }
        }, null);

        return future;
    }

    private boolean hasRemoteProducers() {
        if (producers.isEmpty()) {
            return false;
        }
        for (Producer producer : producers.values()) {
            if (producer.isRemote()) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected void handleProducerRemoved(Producer producer) {
        super.handleProducerRemoved(producer);
        messageDeduplication.producerRemoved(producer.getProducerName());
    }

    @Override
    public CompletableFuture<Consumer> subscribe(SubscriptionOption option) {
        return internalSubscribe(option.getCnx(), option.getSubscriptionName(), option.getConsumerId(),
                option.getSubType(), option.getPriorityLevel(), option.getConsumerName(), option.isDurable(),
                option.getStartMessageId(), option.getMetadata(), option.isReadCompacted(),
                option.getInitialPosition(), option.getStartMessageRollbackDurationSec(),
                option.getReplicatedSubscriptionStateArg(), option.getKeySharedMeta(),
                option.getSubscriptionProperties().orElse(Collections.emptyMap()),
                option.getConsumerEpoch(), option.getSchemaType(), option.getConsumerInstanceId());
    }

    @SuppressWarnings("deprecation")
    private CompletableFuture<Consumer> internalSubscribe(final TransportCnx cnx, String subscriptionName,
                                                          long consumerId, SubType subType, int priorityLevel,
                                                          String consumerName, boolean isDurable,
                                                          MessageId startMessageId,
                                                          Map<String, String> metadata, boolean readCompacted,
                                                          InitialPosition initialPosition,
                                                          long startMessageRollbackDurationSec,
                                                          Boolean replicatedSubscriptionStateArg,
                                                          KeySharedMeta keySharedMeta,
                                                          Map<String, String> subscriptionProperties,
                                                          long consumerEpoch,
                                                          SchemaType schemaType, String consumerInstanceId) {
        if (readCompacted && !(subType == SubType.Failover || subType == SubType.Exclusive)) {
            return FutureUtil.failedFuture(new NotAllowedException(
                    "readCompacted only allowed on failover or exclusive subscriptions"));
        }

        return brokerService.checkTopicNsOwnership(getName()).thenCompose(__ -> {
            Boolean replicatedSubscriptionState = replicatedSubscriptionStateArg;
            if (replicatedSubscriptionState != null && replicatedSubscriptionState
                    && !brokerService.pulsar().getConfiguration().isEnableReplicatedSubscriptions()) {
                log.warn("Replicated Subscription is disabled by broker.");
                replicatedSubscriptionState = false;
            }

            if (subType == SubType.Key_Shared
                    && !brokerService.pulsar().getConfiguration().isSubscriptionKeySharedEnable()) {
                return FutureUtil.failedFuture(
                        new NotAllowedException("Key_Shared subscription is disabled by broker."));
            }

            try {
                if (!SystemTopicNames.isTopicPoliciesSystemTopic(topic)
                        && !checkSubscriptionTypesEnable(subType)) {
                    return FutureUtil.failedFuture(
                            new NotAllowedException("Topic[{" + topic + "}] doesn't support "
                                    + subType.name() + " sub type!"));
                }
            } catch (Exception e) {
                return FutureUtil.failedFuture(e);
            }

            if (isBlank(subscriptionName)) {
                log.debug("Empty subscription name");
                return FutureUtil.failedFuture(new NamingException("Empty subscription name"));
            }

            if (hasBatchMessagePublished && !cnx.isBatchMessageCompatibleVersion()) {
                log.debug()
                        .attr("subscription", subscriptionName)
                        .log("Consumer doesn't support batch-message");
                return FutureUtil.failedFuture(
                        new UnsupportedVersionException("Consumer doesn't support batch-message"));
            }

            if (AbstractReplicator.isReplicatorCursor(replicatorPrefix, subscriptionName)
                    || subscriptionName.equals(DEDUPLICATION_CURSOR_NAME)) {
                log.warn()
                        .attr("subscription", subscriptionName)
                        .log("Failed to create subscription for");
                return FutureUtil.failedFuture(
                        new NamingException("Subscription with reserved subscription name attempted"));
            }

            // The subscribe rate limit must not apply to the broker-internal compaction subscription: the
            // compactor's reader re-subscribes after the phase-two seek, and throttling that re-subscribe stalls
            // the compaction, which in turn blocks forced topic/namespace deletion waiting on the in-flight
            // compaction. System topics are exempt as well, consistent with the publish/dispatch rate limiters,
            // since throttling broker-internal readers (e.g. on __change_events) can stall topic policy updates.
            if (subscribeRateLimiter.isPresent()
                    && !isSystemTopic()
                    && !isCompactionSubscription(subscriptionName)
                    && cnx.clientAddress() != null && cnx.clientAddress().toString().contains(":")) {
                SubscribeRateLimiter.ConsumerIdentifier consumer = new SubscribeRateLimiter.ConsumerIdentifier(
                        cnx.clientAddress().toString().split(":")[0], consumerName, consumerId);
                if (!subscribeRateLimiter.get().subscribeAvailable(consumer)
                        || !subscribeRateLimiter.get().tryAcquire(consumer)) {
                    log.warn()
                            .attr("subscription", subscriptionName)
                            .attr("consumer", consumer)
                            .attr("subscribeRate", subscribeRateLimiter.get().getSubscribeRate())
                            .attr("arg4", subscribeRateLimiter.get().getAvailableSubscribeRateLimit(consumer))
                            .log("Failed to create subscription for limited by, available");
                    return FutureUtil.failedFuture(
                            new NotAllowedException("Subscribe limited by subscribe rate limit per consumer."));
                }
            }

            lock.readLock().lock();
            try {
                if (isFenced) {
                    log.warn("Attempting to subscribe to a fenced topic");
                    return FutureUtil.failedFuture(new TopicFencedException("Topic is temporarily unavailable"));
                }
                handleConsumerAdded(subscriptionName, consumerName);
            } finally {
                lock.readLock().unlock();
            }

            CompletableFuture<? extends Subscription> opening;
            try {
                opening = isDurable
                        ? getDurableSubscription(subscriptionName, initialPosition, startMessageRollbackDurationSec,
                        replicatedSubscriptionState, subscriptionProperties, false)
                        : getNonDurableSubscription(subscriptionName, startMessageId, initialPosition,
                        startMessageRollbackDurationSec, readCompacted, subscriptionProperties, cnx, consumerId);
            } catch (RuntimeException e) {
                // The failure handler below is what uncounts the consumer.
                opening = FutureUtil.failedFuture(e);
            }
            CompletableFuture<? extends Subscription> subscriptionFuture = opening;

            AtomicReference<Consumer> created = new AtomicReference<>();
            CompletableFuture<Consumer> future = subscriptionFuture.thenCompose(subscription -> {
                Consumer consumer = new Consumer(subscription, subType, topic, consumerId, priorityLevel,
                        consumerName, isDurable, cnx, cnx.getAuthRole(), metadata,
                        readCompacted, keySharedMeta, startMessageId, consumerEpoch, schemaType,
                        consumerInstanceId);
                consumer.setRollbackRequested(startMessageRollbackDurationSec > 0);
                created.set(consumer);

                return addConsumerToSubscription(subscription, consumer).thenCompose(v -> {
                    if (subscription instanceof PersistentSubscription persistentSubscription) {
                        checkBackloggedCursor(persistentSubscription);
                    }
                    if (!cnx.isActive()) {
                        try {
                            consumer.close();
                        } catch (BrokerServiceException e) {
                            if (e instanceof ConsumerBusyException) {
                                log.warn()
                                        .attr("subscription", subscriptionName)
                                        .attr("consumerId", consumerId)
                                        .attr("consumerName", consumerName)
                                        .exceptionMessage(e)
                                        .log("Consumer already connected");
                            } else if (e instanceof SubscriptionBusyException) {
                                log.warn()
                                        .attr("subscription", subscriptionName)
                                        .exceptionMessage(e)
                                        .log("");
                            }

                            return FutureUtil.failedFuture(e);
                        }
                        log.debug()
                                .attr("subscription", subscriptionName)
                                .attr("consumerName", consumer.consumerName())
                                .attr("arg3", currentUsageCount())
                                .log("Subscribe failed -- count");

                        return FutureUtil.failedFuture(
                                new BrokerServiceException.ConnectionClosedException(
                                        "Connection was closed while the opening the cursor "));
                    } else {
                        checkReplicatedSubscriptionControllerState();
                        log.debug()
                                .attr("subscription", subscriptionName)
                                .attr("consumerId", consumerId)
                                .log("Created new subscription for");
                        return CompletableFuture.completedFuture(consumer);
                    }
                });
            });

            future.exceptionally(ex -> {
                // Its removal from the subscription may have uncounted the consumer already.
                if (created.get() == null || created.get().releaseUsageCount()) {
                    decrementUsageCount();
                }

                if (ex.getCause() instanceof ConsumerBusyException) {
                    log.warn()
                            .attr("subscription", subscriptionName)
                            .attr("consumerId", consumerId)
                            .attr("consumerName", consumerName)
                            .exceptionMessage(ex.getCause())
                            .log("Consumer already connected");
                    Consumer consumer = null;
                    try {
                        consumer = subscriptionFuture.isDone() ? getActiveConsumer(subscriptionFuture.get()) : null;
                        // cleanup consumer if connection is already closed
                        if (consumer != null && !consumer.cnx().isActive()) {
                            consumer.close();
                        }
                    } catch (Exception be) {
                        log.error()
                                .attr("consumer", consumer)
                                .exceptionMessage(be)
                                .log("Failed to clean up consumer on closed connection");
                    }
                } else if (ex.getCause() instanceof SubscriptionBusyException) {
                    log.warn()
                            .attr("subscription", subscriptionName)
                            .exceptionMessage(ex)
                            .log("");
                } else if (ex.getCause() instanceof BrokerServiceException.SubscriptionFencedException
                        && isCompactionSubscription(subscriptionName)) {
                    log.warn()
                            .exceptionMessage(ex)
                            .log("Failed to create compaction subscription");
                } else if (ex.getCause() instanceof ManagedLedgerFencedException) {
                    // If the topic has been fenced, we cannot continue using it. We need to close and reopen
                    brokerService.requireFreshOwnershipBeforeTopicReadmission(this);
                    log.warn()
                            .attr("subscription", subscriptionName)
                            .exceptionMessage(ex)
                            .log("has been fenced. closing the topic");
                    close();
                } else if (ex.getCause() instanceof BrokerServiceException.ConnectionClosedException) {
                    log.warn()
                            .attr("subscription", subscriptionName)
                            .log("Connection was closed while the opening the cursor");
                } else if (ex.getCause() instanceof BrokerServiceException.NotAllowedException) {
                    log.info()
                            .attr("subscription", subscriptionName)
                            .exceptionMessage(ex.getCause())
                            .log("Not allowed to create subscription");
                } else {
                    log.error()
                            .attr("subscription", subscriptionName)
                            .exception(ex)
                            .log("Failed to create subscription");
                }
                return null;
            });
            return future;
        });
    }

    @SuppressWarnings("deprecation")
    @Override
    public CompletableFuture<Consumer> subscribe(final TransportCnx cnx, String subscriptionName, long consumerId,
                                                 SubType subType, int priorityLevel, String consumerName,
                                                 boolean isDurable, MessageId startMessageId,
                                                 Map<String, String> metadata, boolean readCompacted,
                                                 InitialPosition initialPosition,
                                                 long startMessageRollbackDurationSec,
                                                 boolean replicatedSubscriptionStateArg,
                                                 KeySharedMeta keySharedMeta) {
        return internalSubscribe(cnx, subscriptionName, consumerId, subType, priorityLevel, consumerName,
                isDurable, startMessageId, metadata, readCompacted, initialPosition, startMessageRollbackDurationSec,
                replicatedSubscriptionStateArg, keySharedMeta, null, DEFAULT_CONSUMER_EPOCH, null, null);
    }

    private CompletableFuture<Subscription> getDurableSubscription(String subscriptionName,
                                                                   InitialPosition initialPosition,
                                                                   long startMessageRollbackDurationSec,
                                                                   Boolean replicated,
                                                                   Map<String, String> subscriptionProperties,
                                                                   boolean failIfExists) {
        CompletableFuture<Subscription> subscriptionFuture = new CompletableFuture<>();
        if (checkMaxSubscriptionsPerTopicExceed(subscriptionName)) {
            subscriptionFuture.completeExceptionally(new NotAllowedException(
                    "Exceed the maximum number of subscriptions of the topic: " + topic));
            return subscriptionFuture;
        }

        Map<String, Long> properties = PersistentSubscription.getBaseCursorProperties(replicated);
        OpenCursorCallback callback = new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                try {
                    log.debug().attr("subscription", subscriptionName).log("Opened cursor");

                    MutableBoolean created = new MutableBoolean();
                    PersistentSubscription subscription = subscriptions.get(subscriptionName);
                    if (subscription == null) {
                        subscription = subscriptions.computeIfAbsent(subscriptionName, name -> {
                            created.setTrue();
                            return createPersistentSubscription(subscriptionName, cursor, replicated,
                                    subscriptionProperties);
                        });
                    } else {
                        // if subscription exists, check if it's a non-durable subscription
                        if (subscription.getCursor() != null && !subscription.getCursor().isDurable()) {
                            subscriptionFuture.completeExceptionally(new NotAllowedException(
                                    "NonDurable subscription with the same name already exists."));
                            return;
                        }
                    }
                    if (failIfExists && created.isFalse()) {
                        // The subscription existed, or an overlapping call added it while this one opened the cursor
                        subscriptionFuture.completeExceptionally(new SubscriptionAlreadyExistsException(
                                "Subscription " + subscriptionName + " already exists"));
                        return;
                    }
                    if (replicated != null && replicated && !subscription.isReplicated()) {
                        // Flip the subscription state
                        subscription.setReplicated(replicated);
                    }

                    if (startMessageRollbackDurationSec > 0) {
                        resetSubscriptionCursor(subscription, subscriptionFuture, startMessageRollbackDurationSec);
                    } else {
                        subscriptionFuture.complete(subscription);
                    }
                } finally {
                    synchronized (ledger) {
                        pendingDurableCursorOpens.remove(subscriptionName, this);
                    }
                }
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                synchronized (ledger) {
                    pendingDurableCursorOpens.remove(subscriptionName, this);
                }
                log.warn()
                        .attr("subscription", subscriptionName)
                        .exceptionMessage(exception)
                        .log("Failed to create subscription for");
                // The usage count isn't decremented here: only a subscribe counts a consumer, and it uncounts it
                // itself when this fails.
                if (exception instanceof ManagedLedgerFencedException) {
                    brokerService.requireFreshOwnershipBeforeTopicReadmission(PersistentTopic.this);
                }
                subscriptionFuture.completeExceptionally(new PersistenceException(exception));
                if (exception instanceof ManagedLedgerFencedException) {
                    // If the managed ledger has been fenced, we cannot continue using it. We need to close and reopen
                    close();
                }
            }
        };

        boolean nonDurableSubscriptionExists;
        Throwable cursorOpenFailure = null;
        synchronized (ledger) {
            PersistentSubscription subscription = subscriptions.get(subscriptionName);
            nonDurableSubscriptionExists = subscription != null && subscription.getCursor() != null
                    && !subscription.getCursor().isDurable();
            if (!nonDurableSubscriptionExists) {
                // Keep the name reserved after asyncOpenCursor releases the ledger monitor.
                pendingDurableCursorOpens.put(subscriptionName, callback);
                try {
                    ledger.asyncOpenCursor(Codec.encode(subscriptionName), initialPosition, properties,
                            subscriptionProperties, callback, null);
                } catch (Throwable error) {
                    pendingDurableCursorOpens.remove(subscriptionName, callback);
                    cursorOpenFailure = error;
                }
            }
        }
        if (nonDurableSubscriptionExists) {
            subscriptionFuture.completeExceptionally(
                    new NotAllowedException("NonDurable subscription with the same name already exists."));
        } else if (cursorOpenFailure != null) {
            callback.openCursorFailed(ManagedLedgerException.getManagedLedgerException(cursorOpenFailure), null);
        }
        return subscriptionFuture;
    }

    private CompletableFuture<? extends Subscription> getNonDurableSubscription(String subscriptionName,
            MessageId startMessageId, InitialPosition initialPosition, long startMessageRollbackDurationSec,
            boolean isReadCompacted, Map<String, String> subscriptionProperties, TransportCnx cnx, long consumerId) {
        log.info()
                .attr("subscription", subscriptionName)
                .attr("startMessageId", startMessageId)
                .attr("subscriptionProperties", subscriptionProperties)
                .log("Creating non-durable subscription at msg id");

        CompletableFuture<Subscription> subscriptionFuture = new CompletableFuture<>();
        if (checkMaxSubscriptionsPerTopicExceed(subscriptionName)) {
            subscriptionFuture.completeExceptionally(new NotAllowedException(
                    "Exceed the maximum number of subscriptions of the topic: " + topic));
            return subscriptionFuture;
        }

        synchronized (ledger) {
            if (pendingDurableCursorOpens.containsKey(subscriptionName)) {
                return FutureUtil.failedFuture(
                        new NotAllowedException("Durable subscription with the same name is being created."));
            }
            // Create a new non-durable cursor only for the first consumer that connects
            PersistentSubscription subscription = subscriptions.get(subscriptionName);
            CompletableFuture<Void> initPropertiesFuture = CompletableFuture.completedFuture(null);

            if (subscription == null) {
                MessageIdImpl msgId = startMessageId != null ? (MessageIdImpl) startMessageId
                        : (MessageIdImpl) MessageId.latest;

                long ledgerId = msgId.getLedgerId();
                long entryId = msgId.getEntryId();
                // Ensure that the start message id starts from a valid entry.
                if (ledgerId >= 0 && entryId >= 0
                        && msgId instanceof BatchMessageIdImpl) {
                    // When the start message is relative to a batch, we need to take one step back on the previous
                    // message,
                    // because the "batch" might not have been consumed in its entirety.
                    // The client will then be able to discard the first messages if needed.
                    entryId = msgId.getEntryId() - 1;
                }

                Position startPosition = PositionFactory.create(ledgerId, entryId);
                ManagedCursor cursor = null;
                try {
                    // Use the same cursor naming convention as durable subscriptions
                    cursor = ledger.newNonDurableCursor(startPosition, Codec.encode(subscriptionName),
                            initialPosition, isReadCompacted);
                } catch (ManagedLedgerException e) {
                    return FutureUtil.failedFuture(e);
                }

                // A different compacted reader must not inherit the cached cursor's previous time seek.
                if (isReadCompacted && cursor instanceof NonDurableCursorImpl reader
                        && !reader.wasResetFor(cnx, consumerId)) {
                    reader.recordReset(false, null, -1);
                }
                subscription = new PersistentSubscription(this, subscriptionName, cursor, false);
                subscriptions.put(subscriptionName, subscription);

                if (subscriptionProperties != null && !subscriptionProperties.isEmpty()) {
                    // Trade-off: subscriptionProperties should be received by the cursor at creation time,
                    // the way durable cursors take cursorProperties through ManagedLedger#asyncOpenCursor.
                    // ManagedLedger#newNonDurableCursor has no equivalent parameter, so we seed the cursor
                    // with a post-construction setCursorProperties call.
                    initPropertiesFuture = cursor.setCursorProperties(subscriptionProperties);
                }
            } else {
                // if subscription exists, check if it's a durable subscription
                if (subscription.getCursor() != null && subscription.getCursor().isDurable()) {
                    return FutureUtil.failedFuture(
                            new NotAllowedException("Durable subscription with the same name already exists."));
                }
            }

            final PersistentSubscription finalSubscription = subscription;
            // Older readers resend the initial rollback when reattaching after an explicit seek.
            boolean resumeCompactedReader = isReadCompacted
                    && subscription.getCursor() instanceof NonDurableCursorImpl reader
                    && reader.wasResetFor(cnx, consumerId);
            if (startMessageRollbackDurationSec > 0 && !resumeCompactedReader) {
                initPropertiesFuture.whenComplete((__, ex) -> {
                    if (ex != null) {
                        subscriptionFuture.completeExceptionally(ex);
                    } else {
                        resetSubscriptionCursor(finalSubscription, subscriptionFuture,
                                startMessageRollbackDurationSec);
                    }
                });
                return subscriptionFuture;
            } else {
                return initPropertiesFuture.thenApply(__ -> finalSubscription);
            }
        }
    }

    private void resetSubscriptionCursor(Subscription subscription, CompletableFuture<Subscription> subscriptionFuture,
                                         long startMessageRollbackDurationSec) {
        long timestamp = System.currentTimeMillis()
                - SECONDS.toMillis(startMessageRollbackDurationSec);
        final Subscription finalSubscription = subscription;
        subscription.resetCursor(timestamp).handle((s, ex) -> {
            if (ex != null) {
                log.warn()
                        .attr("name", subscription.getName())
                        .attr("startMessageRollbackDurationSec", startMessageRollbackDurationSec)
                        .exceptionMessage(ex)
                        .log("Failed to reset cursor position at timestamp, caused by");
            }
            subscriptionFuture.complete(finalSubscription);
            return null;
        });
    }

    @Override
    public CompletableFuture<Subscription> createSubscription(String subscriptionName, InitialPosition initialPosition,
                                                              boolean replicateSubscriptionState,
                                                              Map<String, String> subscriptionProperties) {
        return getDurableSubscription(subscriptionName, initialPosition,
                0 /*avoid reseting cursor*/, replicateSubscriptionState, subscriptionProperties, false);
    }

    /**
     * Creates a durable subscription that doesn't exist yet. Unlike {@link #createSubscription}, which completes with
     * the existing subscription, it fails with {@link SubscriptionAlreadyExistsException} when the subscription exists,
     * also when an overlapping call creates it first: only the call that creates the subscription gets it.
     */
    public CompletableFuture<Subscription> createNewSubscription(String subscriptionName,
                                                                 InitialPosition initialPosition,
                                                                 boolean replicateSubscriptionState,
                                                                 Map<String, String> subscriptionProperties) {
        return getDurableSubscription(subscriptionName, initialPosition,
                0 /*avoid reseting cursor*/, replicateSubscriptionState, subscriptionProperties, true);
    }

    /**
     * Delete the cursor ledger for a given subscription.
     *
     * @param subscriptionName Subscription for which the cursor ledger is to be deleted
     * @return Completable future indicating completion of unsubscribe operation Completed exceptionally with:
     *         TopicFencedException if this topic has closed its managed ledger
     *         ManagedLedgerException if cursor ledger delete fails
     */
    @Override
    public CompletableFuture<Void> unsubscribe(String subscriptionName) {
        return unsubscribe(subscriptionName, subscriptions.get(subscriptionName));
    }

    @VisibleForTesting
    public CompletableFuture<Void> unsubscribe(String subscriptionName, PersistentSubscription expectedSubscription) {
        if (managedLedgerClosed) {
            // The pending ack store and the delayed delivery snapshots are deleted by name and ledger ID, which would
            // take them from the subscription of the topic that is loaded after this one.
            return FutureUtil.failedFuture(new TopicFencedException("Topic is closed"));
        }
        CompletableFuture<Void> unsubscribeFuture = new CompletableFuture<>();

        TopicName tn = TopicName.get(MLPendingAckStore
                .getTransactionPendingAckStoreSuffix(topic, subscriptionName));
        // The subscription may have a pending ack store from before transactions were disabled.
        ManagedLedgerConfig topicConfig = ledger.getConfig();
        // The pending ack store is a separate managed ledger that owns its ledgers. The config of a shadow
        // topic carries its shadow source, so a config without topic properties is used in that case. The
        // storage class and the offloader of the topic are kept, since new pending ack stores are created
        // with the config of the topic.
        CompletableFuture<ManagedLedgerConfig> pendingAckStoreConfigFuture = topicConfig.getShadowSource() == null
                ? CompletableFuture.completedFuture(topicConfig)
                : brokerService.getManagedLedgerConfig(tn).thenApply(pendingAckStoreConfig -> {
                    pendingAckStoreConfig.setStorageClassName(topicConfig.getStorageClassName());
                    pendingAckStoreConfig.setLedgerOffloader(topicConfig.getLedgerOffloader());
                    return pendingAckStoreConfig;
                });
        pendingAckStoreConfigFuture.thenAccept(managedLedgerConfig -> {
            ManagedLedgerFactory managedLedgerFactory = getBrokerService()
                    .getManagedLedgerFactoryForTopic(tn, managedLedgerConfig.getStorageClassName());
            managedLedgerFactory.asyncDelete(tn.getPersistenceNamingEncoding(),
                CompletableFuture.completedFuture(managedLedgerConfig),
                new AsyncCallbacks.DeleteLedgerCallback() {
                    @Override
                    public void deleteLedgerComplete(Object ctx) {
                        asyncDeleteCursorWithClearDelayedMessage(subscriptionName, expectedSubscription,
                                unsubscribeFuture);
                    }

                    @Override
                    public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        if (exception instanceof MetadataNotFoundException) {
                            asyncDeleteCursorWithClearDelayedMessage(subscriptionName, expectedSubscription,
                                    unsubscribeFuture);
                            return;
                        }

                        unsubscribeFuture.completeExceptionally(exception);
                        log.error()
                                .attr("subscription", subscriptionName)
                                .exception(exception)
                                .log("Error deleting subscription pending ack store");
                    }
                }, null);
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            unsubscribeFuture.completeExceptionally(cause);
            log.error()
                    .attr("subscription", subscriptionName)
                    .exception(cause)
                    .log("Error deleting subscription pending ack store");
            return null;
        });

        return unsubscribeFuture;
    }

    private void asyncDeleteCursorWithClearDelayedMessage(String subscriptionName,
                                                          PersistentSubscription expectedSubscription,
                                                          CompletableFuture<Void> unsubscribeFuture) {
        PersistentSubscription persistentSubscription = subscriptions.get(subscriptionName);
        if (persistentSubscription == null || persistentSubscription != expectedSubscription) {
            log.debug()
                    .attr("subscription", subscriptionName)
                    .log("Subscription is already removed or replaced, skip delete cursor");
            unsubscribeFuture.complete(null);
            return;
        }

        if (!(brokerService.getDelayedDeliveryTrackerFactory()
                instanceof BucketDelayedDeliveryTrackerFactory bucketDelayedDeliveryTrackerFactory)) {
            // The subscription can still have bucket snapshots from the time when the broker was configured with the
            // bucket tracker. Only the cursor properties reference them, so delete them before the cursor.
            BookkeeperBucketSnapshotStorage.deleteBucketSnapshots(brokerService.getPulsar(), topic, subscriptionName,
                    persistentSubscription.getCursor().getCursorProperties()).whenComplete((__, ex) -> {
                        if (ex != null) {
                            unsubscribeFuture.completeExceptionally(ex);
                            return;
                        }
                        // The cursor is deleted by name. Another call can have deleted the subscription while this one
                        // waited, and a subscription of the same name can have been created since: keep that one.
                        PersistentSubscription current = subscriptions.get(subscriptionName);
                        if (current == null || current.getCursor() != persistentSubscription.getCursor()) {
                            unsubscribeFuture.complete(null);
                        } else {
                            asyncDeleteCursorWithCleanCompactionLedger(persistentSubscription, unsubscribeFuture);
                        }
                    });
            return;
        }

        // Only the cursor properties reference the bucket snapshots, so delete the snapshots before the cursor. The
        // current policy and dispatcher don't tell whether there are any: the snapshots can predate a policy change,
        // and a dispatcher clears only the snapshots of its own tracker.
        Dispatcher dispatcher = persistentSubscription.getDispatcher();
        CompletableFuture<Void> clearFuture = dispatcher == null
                ? CompletableFuture.completedFuture(null) : dispatcher.clearDelayedMessages();
        clearFuture
                .thenCompose(__ -> bucketDelayedDeliveryTrackerFactory
                        .cleanResidualSnapshots(persistentSubscription.getCursor()))
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        unsubscribeFuture.completeExceptionally(ex);
                    } else {
                        asyncDeleteCursorWithCleanCompactionLedger(persistentSubscription, unsubscribeFuture);
                    }
                });
    }

    private void asyncDeleteCursorWithCleanCompactionLedger(PersistentSubscription subscription,
                                                            CompletableFuture<Void> unsubscribeFuture) {
        final String subscriptionName = subscription.getName();
        if (!subscription.getCursor().isDurable()) {
            removeNonDurableSubscription(subscriptionName, subscription).whenComplete((__, ex) -> {
                if (ex != null) {
                    unsubscribeFuture.completeExceptionally(ex);
                } else {
                    lastActive = System.nanoTime();
                    unsubscribeFuture.complete(null);
                }
            });
            return;
        }
        if ((!isCompactionSubscription(subscriptionName)) || !(subscription instanceof PulsarCompactorSubscription)) {
            asyncDeleteCursor(subscriptionName, subscription, unsubscribeFuture);
            return;
        }

        // Avoid concurrently execute compaction and unsubscribing.
        synchronized (this) {
            if (!disablingCompaction.compareAndSet(false, true)) {
                unsubscribeFuture.completeExceptionally(
                        new SubscriptionBusyException("the subscription is deleting by another task"));
                return;
            }
        }
        // Unsubscribe compaction cursor and delete compacted ledger. Normally we wait for any in-flight compaction
        // to finish first, but a compaction that completed exceptionally must not block the cursor deletion: it
        // would otherwise fail on every retry until the topic instance is reloaded (issue #24148).
        //
        // Moreover, when the topic is being closed or deleted it is already fenced and any in-flight compaction is
        // being aborted. Waiting for that compaction to complete is both unnecessary and unsafe here: the
        // compactor's reader is expected to fail once the topic is fenced, but that depends on how the client
        // reconnect surfaces the failure (a retriable lookup-stage error keeps the reader reconnecting instead of
        // failing the in-flight read), so the compaction future may stay pending for far longer than the deletion
        // can wait. Proceed with the cursor deletion right away in that case so a forced topic/namespace deletion
        // cannot hang (issue #24148).
        CompletableFuture<Long> compactionToWait =
                isClosingOrDeleting ? CompletableFuture.<Long>completedFuture(null) : currentCompaction;
        compactionToWait.exceptionally(compactionEx -> {
            log.info()
                    .attr("subscription", subscriptionName)
                    .exceptionMessage(compactionEx)
                    .log("Last compaction task failed, proceeding to delete the compaction cursor");
            return null;
        }).thenCompose(__ -> {
            asyncDeleteCursor(subscriptionName, subscription, unsubscribeFuture);
            return unsubscribeFuture;
        }).thenAccept(__ -> {
            try {
                ((PulsarCompactorSubscription) subscription).cleanCompactedLedger();
            } catch (Exception ex) {
                Long compactedLedger = null;
                Optional<CompactedTopicContext> compactedTopicContext = getCompactedTopicContext();
                if (compactedTopicContext.isPresent() && compactedTopicContext.get().getLedger() != null) {
                    compactedLedger = compactedTopicContext.get().getLedger().getId();
                }
                log.error()
                        .attr("subscription", subscriptionName)
                        .attr("compactedLedger", compactedLedger)
                        .exception(ex)
                        .log("Error cleaning compacted ledger");
            } finally {
                // Reset the variable: disablingCompaction,
                disablingCompaction.compareAndSet(true, false);
            }
        }).exceptionally(ex -> {
            log.warn()
                    .attr("subscription", subscriptionName)
                    .exceptionMessage(ex)
                    .log("Failed to delete the compaction cursor");
            // Reset the variable: disablingCompaction,
            disablingCompaction.compareAndSet(true, false);
            unsubscribeFuture.completeExceptionally(ex);
            return null;
        });
    }

    private void asyncDeleteCursor(String subscriptionName, PersistentSubscription expectedSubscription,
                                   CompletableFuture<Void> unsubscribeFuture) {
        ledger.asyncDeleteCursor(Codec.encode(subscriptionName), new DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                log.debug()
                        .attr("subscription", subscriptionName)
                        .log("Cursor deleted successfully");
                removeSubscription(subscriptionName, expectedSubscription);
                unsubscribeFuture.complete(null);
                lastActive = System.nanoTime();
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                log.debug()
                        .attr("subscription", subscriptionName)
                        .exception(exception)
                        .log("Error deleting cursor for subscription");
                if (exception instanceof ManagedLedgerException.ManagedLedgerNotFoundException
                        || exception instanceof ManagedLedgerException.CursorNotFoundException) {
                    removeSubscription(subscriptionName, expectedSubscription);
                    unsubscribeFuture.complete(null);
                    lastActive = System.nanoTime();
                    return;
                }
                unsubscribeFuture.completeExceptionally(new PersistenceException(exception));
            }
        }, null);
    }

    CompletableFuture<Void> removeSubscription(String subscriptionName) {
        return removeSubscription(subscriptionName, null);
    }

    CompletableFuture<Void> removeSubscription(String subscriptionName, PersistentSubscription expected) {
        PersistentSubscription sub;
        if (expected == null) {
            sub = subscriptions.remove(subscriptionName);
        } else {
            sub = subscriptions.remove(subscriptionName, expected) ? expected : null;
        }
        if (sub != null) {
            // preserve accumulative stats form removed subscription
            return sub
                    .getStatsAsync(new GetStatsOptions(false, false, false, false, false))
                    .thenAccept(stats -> {
                        bytesOutFromRemovedSubscriptions.add(stats.bytesOutCounter);
                        msgOutFromRemovedSubscriptions.add(stats.msgOutCounter);

                        if (isSystemCursor(subscriptionName)
                                || subscriptionName.startsWith(SystemTopicNames.SYSTEM_READER_PREFIX)) {
                            bytesOutFromRemovedSystemSubscriptions.add(stats.bytesOutCounter);
                        }
                    });
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Deletes the non-durable cursor before removing its subscription entry. An unexpected cursor deletion failure
     * leaves the expected subscription mapped, preventing another subscription with the same name from being admitted
     * while the cursor may still exist. A missing ledger or cursor is treated as already deleted.
     */
    CompletableFuture<Void> removeNonDurableSubscription(String subscriptionName, PersistentSubscription expected) {
        return FutureUtil.supplySafely(() -> {
            CompletableFuture<Void> cursorDeleted = new CompletableFuture<>();
            // Match non-durable creation's lock; keep the old subscription reserved until deletion completes.
            synchronized (ledger) {
                if (subscriptions.get(subscriptionName) != expected) {
                    return CompletableFuture.completedFuture(null);
                }
                ledger.asyncDeleteCursor(expected.getCursor().getName(), new DeleteCursorCallback() {
                    @Override
                    public void deleteCursorComplete(Object ctx) {
                        cursorDeleted.complete(null);
                    }

                    @Override
                    public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                        if (exception instanceof ManagedLedgerNotFoundException
                                || exception instanceof CursorNotFoundException) {
                            cursorDeleted.complete(null);
                        } else {
                            cursorDeleted.completeExceptionally(exception);
                        }
                    }
                }, null);
            }
            // Deletion callbacks can run under the ledger lock; never collect subscription stats there.
            return cursorDeleted.thenComposeAsync(ignored -> removeSubscription(subscriptionName, expected),
                    brokerService.pulsar().getExecutor());
        });
    }

    /**
     * Delete the managed ledger associated with this topic. If the managed ledger is fenced, this only closes the topic
     * and fails with a {@link TopicFencedException}; use {@link BrokerService#deleteTopic(String, boolean)}, which then
     * deletes the topic if this broker still owns it.
     *
     * @return Completable future indicating completion of delete operation Completed exceptionally with:
     *         IllegalStateException if topic is still active ManagedLedgerException if ledger delete operation fails
     */
    @Override
    public CompletableFuture<Void> delete() {
        return delete(false, false, false);
    }

    /**
     * Forcefully close all producers/consumers/replicators and deletes the topic. this function is used when local
     * cluster is removed from global-namespace replication list. Because broker doesn't allow lookup if local cluster
     * is not part of replication cluster list.
     *
     * @return
     */
    @Override
    public CompletableFuture<Void> deleteForcefully() {
        return delete(false, false, true);
    }

    /**
     * Delete the managed ledger associated with this topic.
     *
     * @param failIfHasSubscriptions
     *            Flag indicating whether delete should succeed if topic still has unconnected subscriptions. Set to
     *            false when called from admin API (it will delete the subs too), and set to true when called from GC
     *            thread
     * @param failIfHasBacklogs
     *            Flag indicating whether delete should succeed if topic has backlogs. Set to false when called from
     *            admin API (it will delete the subs too), and set to true when called from GC thread
     * @param closeIfClientsConnected
     *            Flag indicate whether explicitly close connected
     *            producers/consumers/replicators before trying to delete topic.
     *            If any client is connected to a topic and if this flag is disable then this operation fails.
     *
     * @return Completable future indicating completion of delete operation Completed exceptionally with:
     *         IllegalStateException if topic is still active ManagedLedgerException if ledger delete operation fails
     */
    private CompletableFuture<Void> delete(boolean failIfHasSubscriptions,
                                           boolean failIfHasBacklogs,
                                           boolean closeIfClientsConnected) {
        CompletableFuture<Void> deletion = deleteUnlessManagedLedgerFenced(failIfHasSubscriptions, failIfHasBacklogs,
                closeIfClientsConnected);
        if (deletion != null) {
            return deletion;
        }
        // Another broker may own the topic by now, and use the cursors and ledgers that this deletion would remove by
        // name. Only close the topic here. BrokerService#deleteTopic then checks the ownership and deletes the data.
        log.warn("Managed ledger is fenced, closing the topic instead of deleting it");
        brokerService.requireFreshOwnershipBeforeTopicReadmission(this);
        close();
        return FutureUtil.failedFuture(new ClosedForDeletionException());
    }

    /**
     * @return the deletion, or null if the topic could be deleted, but its managed ledger is fenced
     */
    private CompletableFuture<Void> deleteUnlessManagedLedgerFenced(boolean failIfHasSubscriptions,
                                                                    boolean failIfHasBacklogs,
                                                                    boolean closeIfClientsConnected) {
        lock.writeLock().lock();
        try {
            if (managedLedgerDeleted) {
                return retryDeleteCleanup();
            }
            if (isClosingOrDeleting) {
                log.warn("Topic is already being closed or deleted");
                return FutureUtil.failedFuture(new TopicFencedException("Topic is already fenced"));
            }
            if (managedLedgerClosed) {
                // A close failed after the managed ledger was closed. Refuse before the schema and the topic policies
                // are deleted, since the subscriptions can't be deleted through this instance.
                return FutureUtil.failedFuture(new TopicFencedException("Topic is closed"));
            }
            // We can proceed with the deletion if either:
            //  1. No one is connected and no subscriptions
            //  2. The topic have subscriptions but no backlogs for all subscriptions
            //     if delete_when_no_subscriptions is applied
            //  3. We want to kick out everyone and forcefully delete the topic.
            //     In this case, we shouldn't care if the usageCount is 0 or not, just proceed
            if (!closeIfClientsConnected) {
                // A shadow policy may have been added since the inactivity check. Only GC sets these flags.
                if ((failIfHasSubscriptions || failIfHasBacklogs) && hasConfiguredShadowTopics()) {
                    return FutureUtil.failedFuture(new TopicBusyException("Topic has configured shadow topics"));
                }
                if (failIfHasSubscriptions && !subscriptions.isEmpty()) {
                    return FutureUtil.failedFuture(new TopicBusyException("Topic has subscriptions: "
                            + subscriptions.keySet().stream().toList()));
                } else if (failIfHasBacklogs) {
                    if (subscriptions.values().stream().anyMatch(this::hasBacklogForInactiveTopicDeletion)) {
                        List<String> backlogSubs =
                                subscriptions.values().stream()
                                        .filter(this::hasBacklogForInactiveTopicDeletion)
                                        .map(PersistentSubscription::getName).toList();
                        return FutureUtil.failedFuture(
                                new TopicBusyException("Topic has subscriptions did not catch up: " + backlogSubs));
                    } else if (!producers.isEmpty()) {
                        return FutureUtil.failedFuture(new TopicBusyException(
                                "Topic has " + producers.size() + " connected producers"));
                    }
                } else if (currentUsageCount() > 0) {
                    StringBuilder errorMsg = new StringBuilder("Topic has");
                    errorMsg.append(" ").append(currentUsageCount())
                        .append(currentUsageCount() == 1 ? " client" : " clients").append(" connected");
                    long consumerCount = subscriptions.values().stream().map(sub -> sub.getConsumers().size())
                            .reduce(0, Integer::sum);
                    long replicatorCount = 0;
                    long producerCount = 0;
                    if (!producers.isEmpty()) {
                        replicatorCount = producers.values().stream().filter(Producer::isRemote).count();
                        if (producers.size() > replicatorCount) {
                            producerCount = producers.size() - replicatorCount;
                        }
                    }
                    errorMsg.append(" Including").append(" ").append(consumerCount).append(" consumers,")
                        .append(" ").append(producerCount).append(" producers,").append(" and")
                        .append(" ").append(replicatorCount).append(" replicators.");
                    return FutureUtil.failedFuture(new TopicBusyException(errorMsg.toString()));
                }
            }

            // Not FencedForDeletion: a deletion that failed after setting that state can be repeated.
            if (ledger instanceof ManagedLedgerImpl ml && ml.getState() == ManagedLedgerImpl.State.Fenced) {
                return null;
            }

            fenceTopicToCloseOrDelete(); // Avoid clients reconnections while deleting
            // Mark the progress of close to prevent close calling concurrently.
            CompletableFuture<Void> result = new CompletableFuture<>();
            deletionFuture = result;
            this.closeFutures = new CloseFutures(result, result, result);

            AtomicBoolean alreadyUnFenced = new AtomicBoolean();
            // The outer whenComplete below sees the same failure the inner handlers already reported, so it only
            // logs the ones they did not.
            AtomicBoolean deleteFailureLogged = new AtomicBoolean();
            CompletableFuture<Void> res = getBrokerService().getPulsar().getPulsarResources().getNamespaceResources()
                        .getPartitionedTopicResources().runWithMarkDeleteAsync(TopicName.get(topic), () -> {
                CompletableFuture<Void> deleteFuture = new CompletableFuture<>();

                CompletableFuture<Void> closeClientFuture = new CompletableFuture<>();
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                subscriptions.forEach((s, sub) -> futures.add(sub.close(true, Optional.empty())));
                if (closeIfClientsConnected) {
                    replicators.forEach((cluster, replicator) -> futures.add(replicator.terminate()));
                    shadowReplicators.forEach((__, replicator) -> futures.add(replicator.terminate()));
                    producers.values().forEach(producer -> futures.add(producer.disconnect()));
                }
                FutureUtil.waitForAll(futures).thenRunAsync(() -> {
                    closeClientFuture.complete(null);
                }, command -> {
                    try {
                        getOrderedExecutor().execute(command);
                    } catch (RejectedExecutionException e) {
                        // executor has been shut down, execute in current thread
                        command.run();
                    }
                }).exceptionally(ex -> {
                    log.error().exception(ex).log("Error closing clients");
                    alreadyUnFenced.set(true);
                    unfenceTopicToResume();
                    closeClientFuture.completeExceptionally(ex);
                    return null;
                });

                closeClientFuture.thenAccept(__ -> {
                    CompletableFuture<Void> deleteTopicAuthenticationFuture = new CompletableFuture<>();
                    checkAllowedCluster(brokerService.getPulsar().getConfig().getClusterName()).thenAccept(allow -> {
                        if (!allow) {
                            deleteTopicAuthenticationFuture.complete(null);
                        } else {
                            brokerService.deleteTopicAuthenticationWithRetry(topic, deleteTopicAuthenticationFuture, 5);
                        }
                    }).exceptionally(ex -> {
                        deleteTopicAuthenticationFuture.completeExceptionally(ex);
                        return null;
                    });

                        deleteTopicAuthenticationFuture.thenCompose(ignore -> deleteSchema())
                                .thenCompose(ignore -> deleteTopicPolicies())
                                .thenCompose(ignore -> transactionBufferCleanupAndClose())
                                .whenComplete((v, ex) -> {
                                    if (ex != null) {
                                        deleteFailureLogged.set(true);
                                        log.error().exception(ex).log("Error deleting topic");
                                        alreadyUnFenced.set(true);
                                        unfenceTopicToResume();
                                        deleteFuture.completeExceptionally(ex);
                                    } else {
                                        List<CompletableFuture<Void>> subsDeleteFutures = new ArrayList<>();
                                        subscriptions.forEach((sub, p) -> subsDeleteFutures.add(unsubscribe(sub, p)));

                                    FutureUtil.waitForAll(subsDeleteFutures).whenComplete((f, e) -> {
                                        if (e != null) {
                                            deleteFailureLogged.set(true);
                                            log.error().exception(e).log("Error deleting topic");
                                            alreadyUnFenced.set(true);
                                            unfenceTopicToResume();
                                            deleteFuture.completeExceptionally(e);
                                        } else {
                                            ledger.asyncDelete(new AsyncCallbacks.DeleteLedgerCallback() {
                                                @Override
                                                public void deleteLedgerComplete(Object ctx) {
                                                    managedLedgerDeleted = true;
                                                    FutureUtil.completeAfter(deleteFuture,
                                                            cleanupAfterLedgerDeletion());
                                                }

                                                @Override
                                                public void
                                                deleteLedgerFailed(ManagedLedgerException exception,
                                                                   Object ctx) {
                                                    if (exception.getCause()
                                                            instanceof MetadataStoreException.NotFoundException) {
                                                        log.info()
                                                                .exceptionMessage(exception)
                                                                .log("Topic is already deleted");
                                                        deleteLedgerComplete(ctx);
                                                    } else {
                                                        deleteFailureLogged.set(true);
                                                        log.error()
                                                                .exception(exception)
                                                                .log("Error deleting topic");
                                                        alreadyUnFenced.set(true);
                                                        unfenceTopicToResume();
                                                        deleteFuture.completeExceptionally(
                                                                new PersistenceException(exception));
                                                    }
                                                }
                                            }, null);

                                        }
                                    });
                                }
                            });
                }).exceptionally(ex->{
                    alreadyUnFenced.set(true);
                    unfenceTopicToResume();
                    deleteFuture.completeExceptionally(
                            new TopicBusyException("Failed to close clients before deleting topic.",
                                    FutureUtil.unwrapCompletionException(ex)));
                    return null;
                });

                return deleteFuture;
                }).whenComplete((value, ex) -> {
                    if (ex != null) {
                        if (!deleteFailureLogged.get()) {
                            log.error().exception(ex).log("Error deleting topic");
                        }
                        if (!alreadyUnFenced.get() && !managedLedgerDeleted) {
                            unfenceTopicToResume();
                        }
                    }
                });

            FutureUtil.completeAfter(result, res);
            return result;
        } finally {
            lock.writeLock().unlock();
        }

    }

    // Called with the topic write lock held, after ledger deletion has committed.
    private CompletableFuture<Void> retryDeleteCleanup() {
        if (!deletionFuture.isCompletedExceptionally()) {
            return deletionFuture;
        }
        // Publish the new attempt before invoking cleanup, which may complete or reenter synchronously.
        CompletableFuture<Void> result = new CompletableFuture<>();
        deletionFuture = result;
        closeFutures = new CloseFutures(result, result, result);
        FutureUtil.completeAfter(result, FutureUtil.supplySafely(() -> brokerService.getPulsar().getPulsarResources()
                .getNamespaceResources().getPartitionedTopicResources()
                .runWithMarkDeleteAsync(TopicName.get(topic), this::cleanupAfterLedgerDeletion)));
        return result;
    }

    private CompletableFuture<Void> cleanupAfterLedgerDeletion() {
        return FutureUtil.supplySafely(() -> {
            if (!dispatchRateLimiterClosedOnDelete) {
                synchronized (dispatchRateLimiterLock) {
                    dispatchRateLimiter.ifPresent(DispatchRateLimiter::close);
                    dispatchRateLimiterClosedOnDelete = true;
                }
            }
            if (!subscribeRateLimiterClosedOnDelete) {
                synchronized (subscribeRateLimiterLock) {
                    subscribeRateLimiter.ifPresent(SubscribeRateLimiter::close);
                    subscribeRateLimiterClosedOnDelete = true;
                }
            }
            if (!topicPolicyListenerUnregisteredOnDelete) {
                unregisterTopicPolicyListener();
                topicPolicyListenerUnregisteredOnDelete = true;
            }
            // close() is idempotent, so a retried cleanup is safe.
            replicatedSubscriptionsController.ifPresent(ReplicatedSubscriptionsController::close);
            closeEntryFilters();
            // Retain the fenced instance until all cleanup succeeds so normal admin retries can still find it.
            return brokerService.removeTopicFromCache(PersistentTopic.this);
        }).thenRun(() -> log.info("Topic deleted"));
    }

    public CompletableFuture<Void> close() {
        return close(true, false);
    }

    @Override
    public CompletableFuture<Void> close(boolean closeWithoutWaitingClientDisconnect) {
        return close(true, closeWithoutWaitingClientDisconnect);
    }

    private enum CloseTypes {
        transferring,
        notWaitDisconnectClients,
        waitDisconnectClients;
    }

    /**
     * Close this topic - close all producers and subscriptions associated with this topic.
     *
     * @param disconnectClients disconnect clients
     * @param closeWithoutWaitingClientDisconnect don't wait for client disconnect and forcefully close managed-ledger
     * @return Completable future indicating completion of close operation
     */
    @Override
    public CompletableFuture<Void> close(
            boolean disconnectClients, boolean closeWithoutWaitingClientDisconnect) {
        lock.writeLock().lock();
        // Choose the close type.
        CloseTypes closeType;
        if (!disconnectClients) {
            closeType = CloseTypes.transferring;
        } else if (closeWithoutWaitingClientDisconnect) {
            closeType = CloseTypes.notWaitDisconnectClients;
        } else {
            // closing managed-ledger waits until all producers/consumers/replicators get closed. Sometimes, broker
            // forcefully wants to close managed-ledger without waiting all resources to be closed.
            closeType = CloseTypes.waitDisconnectClients;
        }
        /** Maybe there is a in-progress half closing task. see the section 2-b-1 of {@link CloseFutures}. **/
        CompletableFuture<Void> inProgressTransferCloseTask = null;
        try {
            if (managedLedgerDeleted) {
                return retryDeleteCleanup();
            }
            // Return in-progress future if exists.
            if (isClosingOrDeleting) {
                if (closeType == CloseTypes.transferring) {
                    return closeFutures.transferring;
                }
                if (closeType == CloseTypes.notWaitDisconnectClients && closeFutures.notWaitDisconnectClients != null) {
                    return closeFutures.notWaitDisconnectClients;
                }
                if (closeType == CloseTypes.waitDisconnectClients && closeFutures.waitDisconnectClients != null) {
                    return closeFutures.waitDisconnectClients;
                }
                if (transferring) {
                    inProgressTransferCloseTask = closeFutures.transferring;
                }
            }
            fenceTopicToCloseOrDelete();
            if (closeType == CloseTypes.transferring) {
                transferring = true;
                this.closeFutures = new CloseFutures(new CompletableFuture<>(), null, null);
            } else {
                this.closeFutures = new CloseFutures(
                        new CompletableFuture<>(), new CompletableFuture<>(), new CompletableFuture<>());
            }
        } finally {
            lock.writeLock().unlock();
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        if (inProgressTransferCloseTask != null) {
            futures.add(inProgressTransferCloseTask);
        }

        futures.add(transactionBuffer.closeAsync());
        replicators.forEach((cluster, replicator) -> futures.add(replicator.terminate()));
        shadowReplicators.forEach((__, replicator) -> futures.add(replicator.terminate()));
        if (closeType != CloseTypes.transferring) {
            futures.add(ExtensibleLoadManagerImpl.getAssignedBrokerLookupData(
                brokerService.getPulsar(), topic).thenAccept(lookupData -> {
                    producers.values().forEach(producer -> futures.add(producer.disconnect(lookupData)));
                    // Topics unloaded due to the ExtensibleLoadManager undergo closing twice: first with
                    // disconnectClients = false, second with disconnectClients = true. The check below identifies the
                    // cases when Topic.close is called outside the scope of the ExtensibleLoadManager. In these
                    // situations, we must pursue the regular Subscription.close, as Topic.close is invoked just once.
                    if (isTransferring()) {
                        subscriptions.forEach((s, sub) -> futures.add(sub.disconnect(lookupData)));
                    } else {
                        subscriptions.forEach((s, sub) -> futures.add(sub.close(true, lookupData)));
                    }
                }
            ));
        } else {
            subscriptions.forEach((s, sub) -> futures.add(sub.close(false, Optional.empty())));
        }

        closeEntryFilters();

        CompletableFuture<Void> disconnectClientsInCurrentCall = null;
        // Note: "disconnectClientsToCache" is a non-able value, it is null when close type is transferring.
        AtomicReference<CompletableFuture<Void>> disconnectClientsToCache = new AtomicReference<>();
        switch (closeType) {
            case transferring -> {
                disconnectClientsInCurrentCall = FutureUtil.waitForAll(futures);
                break;
            }
            case notWaitDisconnectClients -> {
                disconnectClientsInCurrentCall = CompletableFuture.completedFuture(null);
                disconnectClientsToCache.set(FutureUtil.waitForAll(futures));
                break;
            }
            case waitDisconnectClients -> {
                disconnectClientsInCurrentCall = FutureUtil.waitForAll(futures);
                disconnectClientsToCache.set(disconnectClientsInCurrentCall);
            }
        }

        CompletableFuture<Void> closeFuture = new CompletableFuture<>();
        Runnable closeLedgerAfterCloseClients = (() -> ledger.asyncClose(new CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                if (closeType != CloseTypes.transferring) {
                    // Everything is now closed, remove the topic from map
                    disposeTopic(closeFuture);
                } else {
                    closeFuture.complete(null);
                }
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                log.error()
                        .exception(exception)
                        .log("Failed to close managed ledger, proceeding anyway.");
                if (closeType != CloseTypes.transferring) {
                    disposeTopic(closeFuture);
                } else {
                    closeFuture.complete(null);
                }
            }
        }, null));

        // If disconnecting the clients fails, the topic resumes and still needs its compaction service.
        disconnectClientsInCurrentCall.thenRun(() -> {
            closeTopicCompactionService();
            managedLedgerClosed = true;
            closeLedgerAfterCloseClients.run();
        }).exceptionally(exception -> {
            log.error().exception(exception).log("Error closing topic");
            unfenceTopicToResume();
            closeFuture.completeExceptionally(exception);
            return null;
        });

        switch (closeType) {
            case transferring -> {
                FutureUtil.completeAfterAll(closeFutures.transferring, closeFuture);
                break;
            }
            case notWaitDisconnectClients -> {
                FutureUtil.completeAfterAll(closeFutures.transferring, closeFuture);
                FutureUtil.completeAfter(closeFutures.notWaitDisconnectClients, closeFuture);
                FutureUtil.completeAfterAll(closeFutures.waitDisconnectClients,
                        closeFuture.thenCompose(ignore -> disconnectClientsToCache.get().exceptionally(ex -> {
                            // Since the managed ledger has been closed, eat the error of clients disconnection.
                            log.error()
                                    .exception(ex)
                                    .log("Closed managed ledger, but disconnect clients failed,"
                                            + "this topic will be marked closed");
                            return null;
                        })));
                break;
            }
            case waitDisconnectClients -> {
                FutureUtil.completeAfterAll(closeFutures.transferring, closeFuture);
                FutureUtil.completeAfter(closeFutures.notWaitDisconnectClients, closeFuture);
                FutureUtil.completeAfterAll(closeFutures.waitDisconnectClients, closeFuture);
            }
        }

        return closeFuture;
    }

    /**
     * Returns a future that completes, successfully or not, once the close or deletion in progress, or else the last
     * one, has finished. A close that does not hand the topic over to another broker completes it after removing the
     * topic from the broker's cache.
     */
    public CompletableFuture<Void> getCloseFuture() {
        CloseFutures futures = closeFutures;
        // Every close and deletion sets the transferring future.
        return futures == null ? CompletableFuture.completedFuture(null) : futures.transferring;
    }

    boolean isManagedLedgerClosed() {
        return managedLedgerClosed;
    }

    @VisibleForTesting
    boolean isClosed() {
        if (closeFutures == null) {
            return false;
        }
        if (closeFutures.transferring != null
                && closeFutures.transferring.isDone()
                && !closeFutures.transferring.isCompletedExceptionally()) {
            return true;
        }
        if (closeFutures.notWaitDisconnectClients != null
                && closeFutures.notWaitDisconnectClients.isDone()
                && !closeFutures.notWaitDisconnectClients.isCompletedExceptionally()) {
            return true;
        }
        if (closeFutures.waitDisconnectClients != null
                && closeFutures.waitDisconnectClients.isDone()
                && !closeFutures.waitDisconnectClients.isCompletedExceptionally()) {
            return true;
        }
        return false;
    }

    private void closeTopicCompactionService() {
        if (topicCompactionService != null) {
            try {
                topicCompactionService.close();
            } catch (Exception e) {
                log.warn().exception(e).log("Error close topicCompactionService");
            }
        }
    }

    private void disposeTopic(CompletableFuture<?> closeFuture) {
        brokerService.removeTopicFromCache(PersistentTopic.this)
                .thenRun(() -> {
                    replicatedSubscriptionsController.ifPresent(ReplicatedSubscriptionsController::close);

                    dispatchRateLimiter.ifPresent(DispatchRateLimiter::close);

                    subscribeRateLimiter.ifPresent(SubscribeRateLimiter::close);

                    unregisterTopicPolicyListener();
                    log.info("Topic closed");
                    cancelFencedTopicMonitoringTask();
                    closeFuture.complete(null);
                })
                .exceptionally(ex -> {
                    closeFuture.completeExceptionally(ex);
                    return null;
                });
    }

    @VisibleForTesting
    CompletableFuture<Void> checkReplicationAndRetryOnFailure() {
        if (isClosed()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<Void>();
        checkReplication().thenAccept(res -> {
            result.complete(null);
        }).exceptionally(th -> {
            log.error()
                    .exceptionMessage(th)
                    .attr("POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS", getPolicyUpdateFailureRetryDelaySeconds())
                    .log("Policies update failed, scheduled retry in seconds");
            if (!(th.getCause() instanceof TopicFencedException)) {
                // retriable exception
                brokerService.executor().schedule(this::checkReplicationAndRetryOnFailure,
                        getPolicyUpdateFailureRetryDelaySeconds(), SECONDS);
            }
            result.completeExceptionally(th);
            return null;
        });
        return result;
    }

    @VisibleForTesting
    long getPolicyUpdateFailureRetryDelaySeconds() {
        return POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS;
    }

    public CompletableFuture<Void> checkDeduplicationStatus() {
        return messageDeduplication.checkStatus();
    }

    @VisibleForTesting
    CompletableFuture<Void> checkPersistencePolicies() {
        TopicName topicName = TopicName.get(topic);
        CompletableFuture<Void> future = new CompletableFuture<>();
        brokerService.getManagedLedgerConfig(topicName).thenAccept(config -> {
            // update managed-ledger config and managed-cursor.markDeleteRate
            this.ledger.setConfig(config);
            future.complete(null);
        }).exceptionally(ex -> {
            log.warn()
                    .exceptionMessage(ex)
                    .log("Failed to update persistence-policies");
            future.completeExceptionally(ex);
            return null;
        });
        return future;
    }

    /**
     * Starts the replication check used while loading a topic.
     *
     * <p>The initialization state is tracked separately from regular replication checks so that a concurrent
     * policy update does not start a second initial check. The check itself is still dispatched through
     * {@link #checkReplication()} to preserve overrides supplied by
     * {@link org.apache.pulsar.broker.service.TopicFactory}.
     */
    public final CompletableFuture<Void> initializeCheckReplication() {
        if (initialReplicationCheckInitialized.compareAndSet(false, true)) {
            try {
                checkReplication().whenComplete((__, ex) -> {
                    if (ex != null) {
                        initialReplicationCheck.completeExceptionally(ex);
                    } else {
                        initialReplicationCheck.complete(null);
                    }
                });
            } catch (Throwable t) {
                // checkReplication is overridable, so an implementation can fail before returning its future.
                initialReplicationCheck.completeExceptionally(t);
            }
        }
        // Do not expose the mutable internal future: callers can cancel or complete a CompletableFuture.
        return initialReplicationCheck.thenApply(__ -> null);
    }

    @Override
    public CompletableFuture<Void> checkReplication() {
        if (initialReplicationCheckInitialized.compareAndSet(false, true)) {
            internalCheckReplication().whenComplete((__, ex) -> {
                if (ex != null) {
                    initialReplicationCheck.completeExceptionally(ex);
                } else {
                    initialReplicationCheck.complete(null);
                }
            });
            return initialReplicationCheck.thenApply(__ -> null);
        }
        return internalCheckReplication();
    }

    protected boolean supportsGeoReplication() {
        return !NamespaceService.isHeartbeatNamespace(TopicName.get(topic))
                && !ExtensibleLoadManagerImpl.isInternalTopic(topic);
    }

    private boolean hasReplicationTargets(List<String> clusters) {
        return !clusters.isEmpty() && (clusters.size() > 1 || !replicators.isEmpty());
    }

    private CompletableFuture<Void> internalCheckReplication() {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final CompletableFuture<Void> previous;
        synchronized (replicationCheckLock) {
            previous = replicationCheckTail;
            replicationCheckTail = future;
        }
        previous.whenComplete((ignored, previousError) -> {
            final CompletableFuture<Void> checkFuture;
            try {
                checkFuture = doInternalCheckReplication();
            } catch (Throwable t) {
                future.completeExceptionally(t);
                return;
            }
            checkFuture.whenComplete((result, ex) -> {
                if (ex != null) {
                    future.completeExceptionally(ex);
                } else {
                    future.complete(null);
                }
            });
        });
        return future;
    }

    private CompletableFuture<Void> doInternalCheckReplication() {
        TopicName name = TopicName.get(topic);
        if (!supportsGeoReplication()) {
            return CompletableFuture.completedFuture(null);
        }

        log.debug().attr("name", name).log("Checking replication status");
        List<String> configuredClusters = topicPolicies.getReplicationClusters().get();
        if (CollectionUtils.isEmpty(configuredClusters)) {
            log.warn().attr("name", name).log("No replication clusters configured");
            return CompletableFuture.completedFuture(null);
        }

        final String localCluster = brokerService.pulsar().getConfiguration().getClusterName();

        return removeTopicIfLocalClusterNotAllowed().thenCompose(topicRemoved -> {
            if (topicRemoved) {
                return CompletableFuture.completedFuture(null);
            }

            final List<String> latestConfiguredClusters = topicPolicies.getReplicationClusters().get();
            if (CollectionUtils.isEmpty(latestConfiguredClusters)) {
                log.warn().attr("name", name).log("No replication clusters configured");
                return CompletableFuture.completedFuture(null);
            }

            int newMessageTTLInSeconds = topicPolicies.getMessageTTLInSeconds().get();

            removeTerminatedReplicators(replicators);
            List<CompletableFuture<Void>> futures = new ArrayList<>();

            // The replication clusters at namespace level will get local cluster when creating a namespace.
            // If there are only one cluster in the replication clusters, it means the replication is not enabled.
            // If the cluster 1 and cluster 2 use the same configuration store and the namespace is created in cluster1
            // without enabling geo-replication, then the replication clusters always has cluster1.
            //
            // When a topic under the namespace is load in the cluster2, the `cluster1` may be identified as
            // remote cluster and start geo-replication. This check is to avoid the above case.
            if (hasReplicationTargets(latestConfiguredClusters)) {
                // Check for missing replicators
                for (String cluster : latestConfiguredClusters) {
                    if (cluster.equals(localCluster)) {
                        continue;
                    }
                    if (!replicators.containsKey(cluster)) {
                        futures.add(startReplicator(cluster));
                    }
                }
                // Check for replicators to be stopped
                replicators.forEach((cluster, replicator) -> {
                    // Update message TTL
                    ((PersistentReplicator) replicator).updateMessageTTL(newMessageTTLInSeconds);
                    if (!cluster.equals(localCluster)) {
                        if (!latestConfiguredClusters.contains(cluster)) {
                            futures.add(removeReplicator(cluster));
                        }
                    }
                });
            }

            futures.add(checkShadowReplication());

            return FutureUtil.waitForAll(futures);
        });
    }

    /**
     * There are only one cases that will remove local clusters: using global metadata store, which means that
     * namespaces will share policies cross multi clusters, including "replicated clusters" and "partitioned topic
     * metadata", we can hardly delete partitioned topic from one cluster and keep it exists in another.
     * Users removes local cluster "replicated clusters" to delete topic from one of clusters.
     */
    CompletableFuture<Void> deleteSchemaAndPoliciesIfClusterRemoved() {
        final String localCluster = brokerService.pulsar().getConfiguration().getClusterName();
        TopicName tName = TopicName.get(topic);
        if (!tName.isPartitioned()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName partitionedName = TopicName.get(tName.getPartitionedTopicName());
        return brokerService.getPulsar().getPulsarResources().getNamespaceResources()
            .getPartitionedTopicResources()
            .getPartitionedTopicMetadataAsync(partitionedName)
            .thenApply(metadataOp -> {
                if (metadataOp.isEmpty()) {
                    return null;
                }
                AtomicInteger checkedCounter = new AtomicInteger(metadataOp.get().partitions);
                for (int i = 0; i < metadataOp.get().partitions; i++) {
                    brokerService.getPulsar().getPulsarResources().getTopicResources()
                        .persistentTopicExists(partitionedName.getPartition(i)).thenAccept(b -> {
                            if (!b) {
                                int leftPartitions = checkedCounter.decrementAndGet();
                                log.info()
                                        .attr("topic", tName)
                                        .attr("partitions", metadataOp.get().partitions)
                                        .attr("leftPartitions", leftPartitions)
                                        .log("partitions left");
                                if (leftPartitions == 0) {
                                    brokerService.getPulsar().getSchemaStorage()
                                        .delete(partitionedName.getSchemaName())
                                        .whenComplete((schemaVersion, ex) -> {
                                            if (ex == null) {
                                                log.info()
                                                        .attr("partitionedName", partitionedName)
                                                        .attr("arg1", metadataOp.get().partitions)
                                                        .log("Deleted schema after"
                                                                + " partitions removed"
                                                                + " from cluster");
                                            } else {
                                                log.error()
                                                        .attr("partitionedName", partitionedName)
                                                        .attr("arg1", metadataOp.get().partitions)
                                                        .exception(ex)
                                                        .log("Failed to delete schema"
                                                                + " after partitions removed"
                                                                + " from cluster");
                                            }

                                    });

                                    // Two cases that can run up to here：
                                    // 1. Namespace level removing local cluster: all topic policies will be removed
                                    // when the system topic "__change_events" is deleting.
                                    // 2. Global topic level removing local cluster: we need to remove local topic-level
                                    // policies here, but leave global topic-level policies there to avoid the namespace
                                    // level policies take effect, whose policies still contains local cluster.
                                    boolean changeEventsAlsoBeingDeleted = !topicPolicies.getReplicationClusters()
                                            .getNamespaceValue().contains(localCluster);
                                    if (changeEventsAlsoBeingDeleted) {
                                        log.info()
                                                .attr("partitionedName", partitionedName)
                                                .attr("arg1", metadataOp.get().partitions)
                                                .log("Skip deleting topic policies:"
                                                        + " __change_events will"
                                                        + " be removed");
                                        return;
                                    }
                                    brokerService.getPulsar().getTopicPoliciesService()
                                        .deleteTopicPoliciesAsync(partitionedName, true)
                                            .whenComplete((__, ex) -> {
                                            if (ex == null) {
                                                log.info()
                                                        .attr("partitionedName", partitionedName)
                                                        .attr("arg1", metadataOp.get().partitions)
                                                        .log("Deleted topic policies"
                                                                + " after partitions removed"
                                                                + " from cluster");
                                            } else {
                                                log.error()
                                                        .attr("partitionedName", partitionedName)
                                                        .attr("arg1", metadataOp.get().partitions)
                                                        .exception(ex)
                                                        .log("Failed to delete"
                                                                + " topic policies after"
                                                                + " partitions removed");
                                            }
                                    });
                                }
                            }
                        });
                }
                return null;
            });
    }

    /**
     * Remove the topic if local cluster is not allowed to serve the topic.
     * @return whether the topic was removed.
     */
    protected CompletableFuture<Boolean> removeTopicIfLocalClusterNotAllowed() {
        final String localCluster = brokerService.pulsar().getConfiguration().getClusterName();
        return checkAllowedCluster(localCluster).thenCompose(isAllowed -> {
            if (isAllowed) {
                return CompletableFuture.completedFuture(false);
            }
            // if local cluster is removed from global namespace cluster-list : then delete topic forcefully
            // because pulsar doesn't serve global topic without local repl-cluster configured.
            if (!clusterRemovalDeletionInProgress.compareAndSet(false, true)) {
                // A deletion is already in progress, or a failed one is waiting to be retried. Report the topic
                // as removed so the caller does not start replicators for a topic that is being deleted.
                return CompletableFuture.completedFuture(true);
            }
            return deleteForcefully()
                    .thenCompose(ignore -> deleteSchemaAndPoliciesIfClusterRemoved())
                    .thenApply(__ -> true)
                    .whenComplete((__, ex) -> {
                        if (ex != null) {
                            scheduleClusterRemovalDeletionRetry();
                            // Not part of the returned future, which the load of the topic waits for.
                            loadAgainIfClosedForDeletion(ex);
                        }
                    });
        });
    }

    /**
     * Schedules another attempt at the deletion triggered by the local cluster removal, so one that failed for a
     * transient reason is still retried, at a bounded rate instead of in a tight loop. Must only be called while
     * {@link #clusterRemovalDeletionInProgress} is set, which is what keeps a re-entrant check from starting a
     * deletion of its own before the delay elapses.
     */
    private void scheduleClusterRemovalDeletionRetry() {
        try {
            brokerService.executor().schedule(this::retryClusterRemovalDeletion,
                    getClusterRemovalDeletionRetryDelaySeconds(), SECONDS);
        } catch (RejectedExecutionException e) {
            // The broker is shutting down, so there is nothing left to retry.
            clusterRemovalDeletionInProgress.set(false);
        }
    }

    private void retryClusterRemovalDeletion() {
        clusterRemovalDeletionInProgress.set(false);
        if (isClosed()) {
            return;
        }
        try {
            checkReplication().exceptionally(ex -> {
                rescheduleClusterRemovalDeletionAfterFailedCheck();
                return null;
            });
        } catch (Throwable t) {
            // checkReplication is overridable, so an implementation can fail before returning its future.
            rescheduleClusterRemovalDeletionAfterFailedCheck();
        }
    }

    /**
     * Handles a replication check that failed before it could start a deletion, for instance because reading the
     * namespace policies failed: nothing downstream scheduled the next attempt, so it has to be scheduled here. A
     * failure of the deletion itself has already scheduled one and left {@link #clusterRemovalDeletionInProgress}
     * set, which is what the compareAndSet detects, so the two paths never schedule competing retries.
     */
    private void rescheduleClusterRemovalDeletionAfterFailedCheck() {
        if (clusterRemovalDeletionInProgress.compareAndSet(false, true)) {
            scheduleClusterRemovalDeletionRetry();
        }
    }

    @VisibleForTesting
    long getClusterRemovalDeletionRetryDelaySeconds() {
        return POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS;
    }

    protected CompletableFuture<Boolean> checkAllowedCluster(String localCluster) {
        List<String> topicRepls = topicPolicies.getReplicationClusters().get();
        return brokerService.pulsar().getPulsarResources().getNamespaceResources()
                .getPoliciesAsync(TopicName.get(topic).getNamespaceObject()).thenCompose(nsPolicies -> {
                    Set<String> allowedClusters = Set.of();
                    if (nsPolicies.isPresent()) {
                        allowedClusters = nsPolicies.get().allowed_clusters;
                    }
                    if (!topicRepls.contains(localCluster)
                            && !allowedClusters.contains(localCluster)) {
                        log.warn()
                                .attr("localCluster", localCluster)
                                .attr("topicRepls", topicRepls)
                                .attr("allowedClusters", allowedClusters)
                                .log("Local cluster is not part of global namespace repl list and allowed list");
                        return CompletableFuture.completedFuture(false);
                    } else {
                        return CompletableFuture.completedFuture(true);
                    }
                });
    }

    private CompletableFuture<Void> checkShadowReplication() {
        final var configuredShadowTopics = CollectionUtils.emptyIfNull(shadowTopics);
        if (!brokerService.pulsar().getConfiguration().isEnableShadowTopics()
                || (configuredShadowTopics.isEmpty() && shadowReplicators.isEmpty())) {
            return CompletableFuture.completedFuture(null);
        }
        int newMessageTTLInSeconds = topicPolicies.getMessageTTLInSeconds().get();

        log.debug()
                .attr("configuredShadowTopics", configuredShadowTopics)
                .log("Checking shadow replication status, shadowTopics");

        removeTerminatedReplicators(shadowReplicators);
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        // Check for missing replicators
        for (String shadowTopic : configuredShadowTopics) {
            if (!shadowReplicators.containsKey(shadowTopic)) {
                futures.add(startShadowReplicator(shadowTopic));
            }
        }

        // Check for replicators to be stopped
        shadowReplicators.forEach((shadowTopic, replicator) -> {
            // Update message TTL
            ((PersistentReplicator) replicator).updateMessageTTL(newMessageTTLInSeconds);
            if (!configuredShadowTopics.contains(shadowTopic)) {
                futures.add(removeShadowReplicator(shadowTopic));
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    @Override
    public void checkMessageExpiry() {
        int messageTtlInSeconds = topicPolicies.getMessageTTLInSeconds().get();
        if (messageTtlInSeconds <= 0) {
            return;
        }

        ManagedLedger managedLedger = getManagedLedger();
        if (managedLedger instanceof ManagedLedgerImpl ml) {
            checkMessageExpiryWithSharedPosition(ml, messageTtlInSeconds);
        } else {
            // Fallback to the slower solution if managed ledger is not an instance of ManagedLedgerImpl: each
            // subscription find position and handle expiring itself.
            checkMessageExpiryWithoutSharedPosition(messageTtlInSeconds);
        }
    }

    @VisibleForTesting
    void checkMessageExpiryWithoutSharedPosition(int messageTtlInSeconds) {
        subscriptions.forEach((subscriptionName, sub) -> {
            // TTL must not advance non-durable reader cursors past unread retained messages.
            if (sub.getCursor().isDurable() && !isCompactionSubscription(sub.getName())
                    && (additionalSystemCursorNames.isEmpty()
                    || !additionalSystemCursorNames.contains(sub.getName()))) {
                FutureUtil.supplySafely(() -> sub.expireMessagesAsync(messageTtlInSeconds))
                        .whenComplete((ignored, error) -> {
                            if (error != null) {
                                log.warn()
                                        .attr("subscription", subscriptionName)
                                        .attr("messageTTLInSeconds", messageTtlInSeconds)
                                        .exception(error)
                                        .log("Failed to start message expiry check");
                            }
                        });
            }
        });
        replicators.forEach((remoteCluster, replicator)
                -> FutureUtil.supplySafely(
                        () -> ((PersistentReplicator) replicator).expireMessagesAsync(messageTtlInSeconds))
                        .whenComplete((ignored, error) -> {
                            if (error != null) {
                                log.warn()
                                        .attr("remoteCluster", remoteCluster)
                                        .attr("messageTTLInSeconds", messageTtlInSeconds)
                                        .exception(error)
                                        .log("Failed to start message expiry check");
                            }
                        }));
        shadowReplicators.forEach((shadowTopic, replicator)
                -> FutureUtil.supplySafely(
                        () -> ((PersistentReplicator) replicator).expireMessagesAsync(messageTtlInSeconds))
                        .whenComplete((ignored, error) -> {
                            if (error != null) {
                                log.warn()
                                        .attr("shadowTopic", shadowTopic)
                                        .attr("messageTTLInSeconds", messageTtlInSeconds)
                                        .exception(error)
                                        .log("Failed to start message expiry check");
                            }
                        }));
    }

    private void checkMessageExpiryWithSharedPosition(ManagedLedgerImpl ml, int messageTtlInSeconds) {
        // Find the target position at one time, then expire all subscriptions and replicators.
        final var cursorWithOldestPosition = ml.getCursors().getCursorWithOldestPosition();
        if (cursorWithOldestPosition == null) {
            // Skip checking message expiry for topics without subscription
            return;
        }
        ManagedCursor cursor = cursorWithOldestPosition.getCursor();
        PersistentMessageFinder finder = new PersistentMessageFinder(topic, cursor, brokerService.getPulsar()
                .getConfig().getManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis(),
                brokerService.getPulsar().getOpenTelemetryMessageFinderStats(), FindReason.EXPIRY);
        // Find the target position.
        long expiredMessageTimestamp = clock.millis() - TimeUnit.SECONDS.toMillis(messageTtlInSeconds);
        CompletableFuture<Position> positionToMarkDelete = new CompletableFuture<>();
        // The expiry only moves mark-delete positions forward, so the find does not read the entries up to the
        // oldest mark-delete position of the cursors that it moves. The cursor container orders only the durable
        // cursors, and a shadow replicator has a non-durable cursor.
        Position searchAfter = cursorWithOldestPosition.getPosition();
        for (Replicator shadowReplicator : shadowReplicators.values()) {
            Position shadowMarkDelete =
                    ((PersistentReplicator) shadowReplicator).getCursor().getMarkDeletedPosition();
            if (shadowMarkDelete.compareTo(searchAfter) < 0) {
                searchAfter = shadowMarkDelete;
            }
        }
        finder.findMessages(expiredMessageTimestamp, searchAfter, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionToMarkDelete.complete(position);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                        Object ctx) {
                log.error()
                        .attr("arg1", failedReadPosition.orElse(null))
                        .exception(exception)
                        .log("Error finding expired position, failed reading position is");
                // Since we have logged the error, we can skip to print error log at next step.
                positionToMarkDelete.complete(null);
            }
        });
        positionToMarkDelete.thenAccept(position -> {
            if (position == null) {
                // Nothing need to be expired.
                return;
            }
            // Expire durable subscriptions by position. Non-durable readers must retain their read position.
            subscriptions.forEach((__, sub) -> {
                if (sub.getCursor().isDurable() && !isCompactionSubscription(sub.getName())
                        && (additionalSystemCursorNames.isEmpty()
                        || !additionalSystemCursorNames.contains(sub.getName()))) {
                    // The variable "position" is to mark delete position.
                    // Regarding the method "expireMessages(position)", it will mark delete the target position if the
                    // position is valid, otherwise, it mark deletes the previous valid position.
                    // So we give it the position to be mark deleted.
                    sub.expireMessages(position);
                }
            });
            replicators.forEach((__, replicator)
                    -> ((PersistentReplicator) replicator).expireMessages(position));
            shadowReplicators.forEach((__, replicator)
                    -> ((PersistentReplicator) replicator).expireMessages(position));
        }).exceptionally(ex -> {
            log.error().exception(ex).log("Failed to expire messages by position");
            return null;
        });
    }

    @Override
    public void checkMessageDeduplicationInfo() {
        messageDeduplication.purgeInactiveProducers();
    }

    public boolean isCompactionEnabled() {
        Long compactionThreshold = topicPolicies.getCompactionThreshold().get();
        return compactionThreshold != null && compactionThreshold > 0;
    }

    private boolean canStartAutomaticCompaction() {
        return isCompactionEnabled() && currentCompaction.isDone();
    }

    public void checkCompactionForBacklogQuota() {
        if (canStartAutomaticCompaction()) {
            triggerCompactionWithCheckHasMoreMessages();
        }
    }

    public void checkCompaction() {
        TopicName name = TopicName.get(topic);
        try {
            long compactionThreshold = topicPolicies.getCompactionThreshold().get();
            if (canStartAutomaticCompaction()) {

                long backlogEstimate = 0;

                PersistentSubscription compactionSub = subscriptions.get(COMPACTION_SUBSCRIPTION);
                if (compactionSub != null) {
                    backlogEstimate = compactionSub.estimateBacklogSize();
                } else {
                    // compaction has never run, so take full backlog size,
                    // or total size if we have no durable subs yet.
                    backlogEstimate = subscriptions.isEmpty() || subscriptions.values().stream()
                                .noneMatch(sub -> sub.getCursor().isDurable())
                            ? ledger.getTotalSize()
                            : ledger.getEstimatedBacklogSize();
                }

                if (backlogEstimate > compactionThreshold) {
                    log.debug()
                            .attr("backlogEstimate", backlogEstimate)
                            .attr("compactionThreshold", compactionThreshold)
                            .log("topic: backlogEstimate: is bigger than compactionThreshold:. Triggering "
                                    + "compaction");

                    triggerCompactionWithCheckHasMoreMessages();

                }
            }
        } catch (Exception e) {
            log.warn().exception(e).log("Error getting policies and skipping compaction check");
        }
    }

    public CompletableFuture<Void> preCreateSubscriptionForCompactionIfNeeded() {
        if (subscriptions.containsKey(COMPACTION_SUBSCRIPTION)) {
            // The compaction cursor is already there, nothing to do
            return CompletableFuture.completedFuture(null);
        }

        return isCompactionEnabled()
                // If a topic has a compaction policy setup, we must make sure that the compaction cursor
                // is pre-created, in order to ensure all the data will be seen by the compactor.
                ? createSubscription(COMPACTION_SUBSCRIPTION, CommandSubscribe.InitialPosition.Earliest, false, null)
                        .thenCompose(__ -> CompletableFuture.completedFuture(null))
                : CompletableFuture.completedFuture(null);
    }

    CompletableFuture<Void> startReplicator(String remoteCluster) {
        if (TopicName.get(topic).isSegment()) {
            // The segment DAG of a scalable topic is independent per cluster, so the remote cluster has no
            // same-named segment to replicate into. Geo-replication of scalable topics needs a mechanism of its
            // own; until it exists, a segment must neither start a classic replicator nor create its cursor.
            log.debug().attr("remoteCluster", remoteCluster)
                    .log("Skip starting replicator on a scalable topic segment");
            return CompletableFuture.completedFuture(null);
        }
        final CompletableFuture<Void> pendingRemoval = replicatorRemovals.get(remoteCluster);
        if (pendingRemoval != null && !pendingRemoval.isDone()) {
            return pendingRemoval.handle((__, ___) -> null).thenCompose(__ -> startReplicator(remoteCluster));
        }
        log.info().attr("remoteCluster", remoteCluster).log("Starting replicator to remote");
        final CompletableFuture<Void> future = new CompletableFuture<>();

        String name = PersistentReplicator.getReplicatorName(replicatorPrefix, remoteCluster);
        String replicationStartAt = getBrokerService().getPulsar().getConfiguration().getReplicationStartAt();
        final InitialPosition initialPosition;
        // "MessageId.earliest.toString()" is "-1:-1:-1", which is not suggested, just guarantee compatibility with the
        //  previous version.
        // "InitialPosition.Earliest.name()" is "Earliest", which is suggested.
        if (MessageId.earliest.toString().equalsIgnoreCase(replicationStartAt)
                || InitialPosition.Earliest.name().equalsIgnoreCase(replicationStartAt)) {
            initialPosition = InitialPosition.Earliest;
        } else {
            initialPosition = InitialPosition.Latest;
        }
        ledger.asyncOpenCursor(name, initialPosition, new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                String localCluster = brokerService.pulsar().getConfiguration().getClusterName();
                addReplicationCluster(remoteCluster, cursor, localCluster).whenComplete((__, ex) -> {
                    if (ex == null) {
                        future.complete(null);
                    } else {
                        future.completeExceptionally(ex);
                    }
                });
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                if (exception instanceof ManagedLedgerFencedException) {
                    // The load's error reports only the first failing replicator, which may hide this fence.
                    brokerService.requireFreshOwnershipBeforeTopicReadmission(PersistentTopic.this);
                }
                future.completeExceptionally(new PersistenceException(exception));
            }

        }, null);

        return future;
    }

    protected CompletableFuture<Void> addReplicationCluster(String remoteCluster, ManagedCursor cursor,
            String localCluster) {
        return AbstractReplicator.validatePartitionedTopicAsync(PersistentTopic.this.getName(), brokerService)
                .thenCompose(__ -> brokerService.pulsar().getPulsarResources().getClusterResources()
                        .getClusterAsync(remoteCluster))
                .thenAccept((clusterData) -> {
                    PulsarClient replicationClient = brokerService.getReplicationClient(remoteCluster, clusterData);
                    PulsarAdmin replicationAdmin = brokerService.getClusterPulsarAdmin(remoteCluster, clusterData);
                    if (replicationClient == null || replicationAdmin == null) {
                        log.error()
                                .attr("remoteCluster", remoteCluster)
                                .attr("transferring", transferring)
                                .log("Can not create replicator because the remote client can not be created."
                                        + "remote cluster:. State of transferring");
                        return;
                    }
                    lock.readLock().lock();
                    try {
                        if (isClosingOrDeleting) {
                            // Whether is "transferring" or not, do not create new replicator.
                            log.info()
                                    .attr("remoteCluster", remoteCluster)
                                    .attr("transferring", transferring)
                                    .log("Skip to create replicator because this topic is closing."
                                            + "remote cluster:. State of transferring");
                            return;
                        }
                        Replicator replicator = replicators.computeIfAbsent(remoteCluster, r -> {
                            try {
                                return new GeoPersistentReplicator(PersistentTopic.this, cursor, localCluster,
                                        remoteCluster, brokerService, (PulsarClientImpl) replicationClient,
                                        replicationAdmin);
                            } catch (PulsarServerException e) {
                                log.error()
                                        .attr("remoteCluster", remoteCluster)
                                        .exception(e)
                                        .log("Replicator startup failed");
                            }
                            return null;
                        });
                    } finally {
                        lock.readLock().unlock();
                    }
                });
    }

    CompletableFuture<Void> removeReplicator(String remoteCluster) {
        final CompletableFuture<Void> existingRemoval = replicatorRemovals.get(remoteCluster);
        if (existingRemoval != null) {
            return existingRemoval;
        }
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final CompletableFuture<Void> previousRemoval = replicatorRemovals.putIfAbsent(remoteCluster, future);
        if (previousRemoval != null) {
            return previousRemoval;
        }
        try {
            doRemoveReplicator(remoteCluster).whenComplete((__, ex) -> {
                replicatorRemovals.remove(remoteCluster, future);
                if (ex != null) {
                    future.completeExceptionally(ex);
                } else {
                    future.complete(null);
                }
            });
        } catch (Throwable t) {
            replicatorRemovals.remove(remoteCluster, future);
            future.completeExceptionally(t);
        }
        return future;
    }

    private CompletableFuture<Void> doRemoveReplicator(String remoteCluster) {
        log.info().attr("remoteCluster", remoteCluster).log("Removing replicator to");
        final CompletableFuture<Void> future = new CompletableFuture<>();

        String name = PersistentReplicator.getReplicatorName(replicatorPrefix, remoteCluster);
        final Replicator replicator = replicators.get(remoteCluster);

        Optional.ofNullable(replicator).map(Replicator::terminate)
                .orElse(CompletableFuture.completedFuture(null)).thenRun(() -> {
            List<String> configuredClusters = topicPolicies.getReplicationClusters().get();
            Replicator currentReplicator = replicators.get(remoteCluster);
            if ((configuredClusters != null && configuredClusters.contains(remoteCluster))
                    || (currentReplicator != null && currentReplicator != replicator)) {
                log.info()
                        .attr("remoteCluster", remoteCluster)
                        .log("Skip deleting replicator cursor because the cluster is configured again"
                                + " or a new replicator exists");
                if (replicator != null) {
                    replicators.remove(remoteCluster, replicator);
                }
                future.complete(null);
                return;
            }
            ledger.asyncDeleteCursor(name, new DeleteCursorCallback() {
                @Override
                public void deleteCursorComplete(Object ctx) {
                    if (replicator != null) {
                        replicators.remove(remoteCluster, replicator);
                    }
                    future.complete(null);
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    log.error()
                            .attr("name", name)

                            .exception(exception)
                            .log("Failed to delete cursor");
                    future.completeExceptionally(new PersistenceException(exception));
                }
            }, null);

        }).exceptionally(e -> {
            log.error()
                    .attr("name", name)

                    .exception(e)
                    .log("Failed to close replication producer");
            future.completeExceptionally(e);
            return null;
        });

        return future;
    }

    CompletableFuture<Void> startShadowReplicator(String shadowTopic) {
        log.info()
                .attr("shadowTopic", shadowTopic)
                .log("Starting shadow topic replicator to remote");

        String name = ShadowReplicator.getShadowReplicatorName(replicatorPrefix, shadowTopic);
        ManagedCursor cursor;
        try {
            cursor = ledger.newNonDurableCursor(PositionFactory.LATEST, name);
        } catch (ManagedLedgerException e) {
            log.error()
                    .attr("name", name)
                    .exception(e)
                    .log("Open non-durable cursor for shadow replicator failed, name");
            return FutureUtil.failedFuture(e);
        }
        CompletableFuture<Void> future = addShadowReplicationCluster(shadowTopic, cursor);
        future.exceptionally(ex -> {
            log.error()
                    .attr("shadowTopic", shadowTopic)
                    .exception(ex)
                    .log("Add shadow replication cluster failed, shadowTopic");
            return null;
        });
        return future;
    }

    protected CompletableFuture<Void> addShadowReplicationCluster(String shadowTopic, ManagedCursor cursor) {
        String localCluster = brokerService.pulsar().getConfiguration().getClusterName();
        return AbstractReplicator.validatePartitionedTopicAsync(PersistentTopic.this.getName(), brokerService)
                .thenCompose(__ -> brokerService.pulsar().getPulsarResources().getClusterResources()
                        .getClusterAsync(localCluster))
                .thenAccept((clusterData) -> {
                    PulsarClient replicationClient = brokerService.getReplicationClient(localCluster, clusterData);
                    PulsarAdmin replicationAdmin = brokerService.getClusterPulsarAdmin(localCluster, clusterData);
                    Replicator replicator = shadowReplicators.computeIfAbsent(shadowTopic, r -> {
                        try {
                            TopicName sourceTopicName = TopicName.get(getName());
                            String shadowPartitionTopic = shadowTopic;
                            if (sourceTopicName.isPartitioned()) {
                                shadowPartitionTopic += "-partition-" + sourceTopicName.getPartitionIndex();
                            }
                            return new ShadowReplicator(shadowPartitionTopic, PersistentTopic.this, cursor,
                                    brokerService, (PulsarClientImpl) replicationClient, replicationAdmin);
                        } catch (PulsarServerException e) {
                            log.error()
                                    .attr("shadowTopic", shadowTopic)
                                    .exception(e)
                                    .log("ShadowReplicator startup failed");
                        }
                        return null;
                    });
                });
    }

    CompletableFuture<Void> removeShadowReplicator(String shadowTopic) {
        log.info().attr("shadowTopic", shadowTopic).log("Removing shadow topic replicator to");
        final CompletableFuture<Void> future = new CompletableFuture<>();
        String name = ShadowReplicator.getShadowReplicatorName(replicatorPrefix, shadowTopic);
        shadowReplicators.get(shadowTopic).terminate().thenRun(() -> {

            ledger.asyncDeleteCursor(name, new DeleteCursorCallback() {
                @Override
                public void deleteCursorComplete(Object ctx) {
                    shadowReplicators.remove(shadowTopic);
                    future.complete(null);
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    log.error()
                            .attr("name", name)

                            .exception(exception)
                            .log("Failed to delete shadow topic replication cursor");
                    future.completeExceptionally(new PersistenceException(exception));
                }
            }, null);

        }).exceptionally(e -> {
            log.error()
                    .attr("name", name)

                    .exception(e)
                    .log("Failed to close shadow topic replication producer");
            future.completeExceptionally(e);
            return null;
        });

        return future;
    }

    @Override
    public int getNumberOfConsumers() {
        return getNumberOfConsumers(subscriptions.values());
    }

    @Override
    public int getNumberOfSameAddressConsumers(final String clientAddress) {
        return getNumberOfSameAddressConsumers(clientAddress, subscriptions.values());
    }

    @Override
    protected String getSchemaId() {
        if (shadowSourceTopic == null) {
            return super.getSchemaId();
        } else {
            //reuse schema from shadow source.
            String base = shadowSourceTopic.getPartitionedTopicName();
            return TopicName.get(base).getSchemaName();
        }
    }

    @Override
    public Map<String, PersistentSubscription> getSubscriptions() {
        return subscriptions;
    }

    @Override
    public PersistentSubscription getSubscription(String subscriptionName) {
        return subscriptions.get(subscriptionName);
    }

    @Override
    public Map<String, Replicator> getReplicators() {
        return replicators;
    }

    @Override
    public Map<String, Replicator> getShadowReplicators() {
        return shadowReplicators;
    }

    public Replicator getPersistentReplicator(String remoteCluster) {
        return replicators.get(remoteCluster);
    }

    public ManagedLedger getManagedLedger() {
        return ledger;
    }

    @Override
    public void updateRates(NamespaceStats nsStats, NamespaceBundleStats bundleStats,
                            StatsOutputStream topicStatsStream,
                            ClusterReplicationMetrics replStats, String namespace, boolean hydratePublishers) {
        this.publishRateLimitedTimes = 0;
        TopicStatsHelper topicStatsHelper = threadLocalTopicStats.get();
        topicStatsHelper.reset();

        replicators.forEach((region, replicator) -> replicator.updateRates());

        final MutableInt producerCount = new MutableInt();
        topicStatsStream.startObject(topic);

        // start publisher stats
        topicStatsStream.startList("publishers");
        producers.values().forEach(producer -> {
            producer.updateRates();
            PublisherStatsImpl publisherStats = producer.getStats();

            topicStatsHelper.aggMsgRateIn += publisherStats.msgRateIn;
            topicStatsHelper.aggMsgThroughputIn += publisherStats.msgThroughputIn;

            if (producer.isRemote()) {
                topicStatsHelper.remotePublishersStats.put(producer.getRemoteCluster(), publisherStats);
            } else {
                // Exclude producers for replication from "publishers" and "producerCount"
                producerCount.increment();
                if (hydratePublishers) {
                    StreamingStats.writePublisherStats(topicStatsStream, publisherStats);
                }
            }
        });
        topicStatsStream.endList();

        nsStats.producerCount += producerCount.intValue();
        bundleStats.producerCount += producerCount.intValue();

        // if publish-rate increases (eg: 0 to 1K) then pick max publish-rate and if publish-rate decreases then keep
        // average rate.
        lastUpdatedAvgPublishRateInMsg = topicStatsHelper.aggMsgRateIn > lastUpdatedAvgPublishRateInMsg
                ? topicStatsHelper.aggMsgRateIn
                : (topicStatsHelper.aggMsgRateIn + lastUpdatedAvgPublishRateInMsg) / 2;
        lastUpdatedAvgPublishRateInByte = topicStatsHelper.aggMsgThroughputIn > lastUpdatedAvgPublishRateInByte
                ? topicStatsHelper.aggMsgThroughputIn
                : (topicStatsHelper.aggMsgThroughputIn + lastUpdatedAvgPublishRateInByte) / 2;
        // Start replicator stats
        topicStatsStream.startObject("replication");
        nsStats.replicatorCount += topicStatsHelper.remotePublishersStats.size();
        replicators.forEach((cluster, replicator) -> {
            // Update replicator cursor state
            try {
                ((PersistentReplicator) replicator).updateCursorState();
            } catch (Exception e) {
                log.warn().exception(e).log("Failed to update cursor state");
            }

            // Update replicator stats
            ReplicatorStatsImpl rStat = replicator.computeStats();

            // Add incoming msg rates
            PublisherStatsImpl pubStats = topicStatsHelper.remotePublishersStats.get(replicator.getRemoteCluster());
            rStat.msgRateIn = pubStats != null ? pubStats.msgRateIn : 0;
            rStat.msgThroughputIn = pubStats != null ? pubStats.msgThroughputIn : 0;
            rStat.inboundConnection = pubStats != null ? pubStats.getAddress() : null;
            rStat.inboundConnectedSince = pubStats != null ? pubStats.getConnectedSince() : null;

            topicStatsHelper.aggMsgRateOut += rStat.msgRateOut;
            topicStatsHelper.aggMsgThroughputOut += rStat.msgThroughputOut;

            // Populate replicator specific stats here
            topicStatsStream.startObject(cluster);
            topicStatsStream.writePair("connected", rStat.connected);
            topicStatsStream.writePair("msgRateExpired", rStat.msgRateExpired);
            topicStatsStream.writePair("msgRateIn", rStat.msgRateIn);
            topicStatsStream.writePair("msgRateOut", rStat.msgRateOut);
            topicStatsStream.writePair("msgThroughputIn", rStat.msgThroughputIn);
            topicStatsStream.writePair("msgThroughputOut", rStat.msgThroughputOut);
            topicStatsStream.writePair("replicationBacklog", rStat.replicationBacklog);
            topicStatsStream.writePair("replicationDelayInSeconds", rStat.replicationDelayInSeconds);
            topicStatsStream.writePair("inboundConnection", rStat.inboundConnection);
            topicStatsStream.writePair("inboundConnectedSince", rStat.inboundConnectedSince);
            topicStatsStream.writePair("outboundConnection", rStat.outboundConnection);
            topicStatsStream.writePair("outboundConnectedSince", rStat.outboundConnectedSince);
            topicStatsStream.endObject();

            nsStats.msgReplBacklog += rStat.replicationBacklog;

            if (replStats.isMetricsEnabled()) {
                String namespaceClusterKey = replStats.getKeyName(namespace, cluster);
                ReplicationMetrics replicationMetrics = replStats.get(namespaceClusterKey);
                boolean update = false;
                if (replicationMetrics == null) {
                    replicationMetrics = ReplicationMetrics.get();
                    update = true;
                }
                replicationMetrics.connected += rStat.connected ? 1 : 0;
                replicationMetrics.msgRateOut += rStat.msgRateOut;
                replicationMetrics.msgThroughputOut += rStat.msgThroughputOut;
                replicationMetrics.msgReplBacklog += rStat.replicationBacklog;
                if (update) {
                    replStats.put(namespaceClusterKey, replicationMetrics);
                }
                // replication delay for a namespace is the max repl-delay among all the topics under this namespace
                if (rStat.replicationDelayInSeconds > replicationMetrics.maxMsgReplDelayInSeconds) {
                    replicationMetrics.maxMsgReplDelayInSeconds = rStat.replicationDelayInSeconds;
                }
            }
        });

        // Close replication
        topicStatsStream.endObject();

        // Start subscription stats
        topicStatsStream.startObject("subscriptions");
        nsStats.subsCount += subscriptions.size();

        subscriptions.forEach((subscriptionName, subscription) -> {
            double subMsgRateOut = 0;
            double subMsgThroughputOut = 0;
            double subMsgRateRedeliver = 0;
            double subMsgAckRate = 0;

            // Start subscription name & consumers
            try {
                topicStatsStream.startObject(subscriptionName);
                topicStatsStream.startList("consumers");

                for (Consumer consumer : subscription.getConsumers()) {
                    ++nsStats.consumerCount;
                    ++bundleStats.consumerCount;
                    consumer.updateRates();

                    ConsumerStatsImpl consumerStats = consumer.getStatsWithoutDrainingHashes();
                    subMsgRateOut += consumerStats.msgRateOut;
                    subMsgAckRate += consumerStats.messageAckRate;
                    subMsgThroughputOut += consumerStats.msgThroughputOut;
                    subMsgRateRedeliver += consumerStats.msgRateRedeliver;

                    StreamingStats.writeConsumerStats(topicStatsStream, subscription.getType(), consumerStats);
                }

                // Close Consumer stats
                topicStatsStream.endList();

                // Populate subscription specific stats here
                topicStatsStream.writePair("msgBacklog",
                        subscription.getNumberOfEntriesInBacklog(true));
                subscription.getExpiryMonitor().updateRates();
                topicStatsStream.writePair("msgRateExpired", subscription.getExpiredMessageRate());
                topicStatsStream.writePair("msgRateOut", subMsgRateOut);
                topicStatsStream.writePair("messageAckRate", subMsgAckRate);
                topicStatsStream.writePair("msgThroughputOut", subMsgThroughputOut);
                topicStatsStream.writePair("msgRateRedeliver", subMsgRateRedeliver);
                topicStatsStream.writePair("numberOfEntriesSinceFirstNotAckedMessage",
                        subscription.getNumberOfEntriesSinceFirstNotAckedMessage());
                topicStatsStream.writePair("totalNonContiguousDeletedMessagesRange",
                        subscription.getTotalNonContiguousDeletedMessagesRange());
                topicStatsStream.writePair("type", subscription.getTypeString());

                Dispatcher dispatcher0 = subscription.getDispatcher();
                if (null != dispatcher0) {
                    topicStatsStream.writePair("filterProcessedMsgCount",
                            dispatcher0.getFilterProcessedMsgCount());
                    topicStatsStream.writePair("filterAcceptedMsgCount",
                            dispatcher0.getFilterAcceptedMsgCount());
                    topicStatsStream.writePair("filterRejectedMsgCount",
                            dispatcher0.getFilterRejectedMsgCount());
                    topicStatsStream.writePair("filterRescheduledMsgCount",
                            dispatcher0.getFilterRescheduledMsgCount());
                }

                if (Subscription.isIndividualAckMode(subscription.getType())) {
                    if (subscription.getDispatcher() instanceof AbstractPersistentDispatcherMultipleConsumers) {
                        AbstractPersistentDispatcherMultipleConsumers dispatcher =
                                (AbstractPersistentDispatcherMultipleConsumers) subscription.getDispatcher();
                        topicStatsStream.writePair("blockedSubscriptionOnUnackedMsgs",
                                dispatcher.isBlockedDispatcherOnUnackedMsgs());
                        topicStatsStream.writePair("unackedMessages",
                                dispatcher.getTotalUnackedMessages());
                    }
                }

                // Close consumers
                topicStatsStream.endObject();

                topicStatsHelper.aggMsgRateOut += subMsgRateOut;
                topicStatsHelper.aggMsgThroughputOut += subMsgThroughputOut;
                nsStats.msgBacklog += subscription.getNumberOfEntriesInBacklog(false);
                // check stuck subscription
                if (brokerService.getPulsar().getConfig().isUnblockStuckSubscriptionEnabled()) {
                    subscription.checkAndUnblockIfStuck();
                }
            } catch (Exception e) {
                log.error()
                        .attr("subscription", subscriptionName)

                        .exception(e)
                        .log("Got exception when creating consumer stats for subscription");
            }
        });

        // Close subscription
        topicStatsStream.endObject();

        // Remaining dest stats.
        topicStatsHelper.averageMsgSize = topicStatsHelper.aggMsgRateIn == 0.0 ? 0.0
                : (topicStatsHelper.aggMsgThroughputIn / topicStatsHelper.aggMsgRateIn);
        topicStatsStream.writePair("producerCount", producerCount.intValue());
        topicStatsStream.writePair("averageMsgSize", topicStatsHelper.averageMsgSize);
        topicStatsStream.writePair("msgRateIn", topicStatsHelper.aggMsgRateIn);
        topicStatsStream.writePair("msgRateOut", topicStatsHelper.aggMsgRateOut);
        topicStatsStream.writePair("msgInCount", getMsgInCounter());
        topicStatsStream.writePair("bytesInCount", getBytesInCounter());
        topicStatsStream.writePair("msgOutCount", getMsgOutCounter());
        topicStatsStream.writePair("bytesOutCount", getBytesOutCounter());
        topicStatsStream.writePair("msgThroughputIn", topicStatsHelper.aggMsgThroughputIn);
        topicStatsStream.writePair("msgThroughputOut", topicStatsHelper.aggMsgThroughputOut);
        topicStatsStream.writePair("storageSize", ledger.getTotalSize());
        long backlogSize = ledger.getEstimatedBacklogSize();
        topicStatsStream.writePair("backlogSize", backlogSize);
        topicStatsStream.writePair("pendingAddEntriesCount", ledger.getPendingAddEntriesCount());
        topicStatsStream.writePair("filteredEntriesCount", getFilteredEntriesCount());

        nsStats.msgRateIn += topicStatsHelper.aggMsgRateIn;
        nsStats.msgRateOut += topicStatsHelper.aggMsgRateOut;
        nsStats.msgThroughputIn += topicStatsHelper.aggMsgThroughputIn;
        nsStats.msgThroughputOut += topicStatsHelper.aggMsgThroughputOut;
        nsStats.storageSize += backlogSize;

        bundleStats.msgRateIn += topicStatsHelper.aggMsgRateIn;
        bundleStats.msgRateOut += topicStatsHelper.aggMsgRateOut;
        bundleStats.msgThroughputIn += topicStatsHelper.aggMsgThroughputIn;
        bundleStats.msgThroughputOut += topicStatsHelper.aggMsgThroughputOut;
        bundleStats.cacheSize += ledger.getCacheSize();

        // Close topic object
        topicStatsStream.endObject();

        // add publish-latency metrics
        this.addEntryLatencyStatsUsec.refresh();
        NamespaceStats.add(this.addEntryLatencyStatsUsec.getBuckets(), nsStats.addLatencyBucket);
        this.addEntryLatencyStatsUsec.reset();
    }

    public double getLastUpdatedAvgPublishRateInMsg() {
        return lastUpdatedAvgPublishRateInMsg;
    }

    public double getLastUpdatedAvgPublishRateInByte() {
        return lastUpdatedAvgPublishRateInByte;
    }

    @Override
    public TopicStatsImpl getStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize,
                                   boolean getEarliestTimeInBacklog) {
        try {
            return asyncGetStats(getPreciseBacklog, subscriptionBacklogSize, getEarliestTimeInBacklog).get();
        } catch (InterruptedException | ExecutionException e) {
            log.error().exception(e).log("Fail to get stats");
            return null;
        }
    }

    @Override
    public TopicStatsImpl getStats(GetStatsOptions getStatsOptions) {
        try {
            return asyncGetStats(getStatsOptions).get();
        } catch (InterruptedException | ExecutionException e) {
            log.error().exception(e).log("Fail to get stats");
            return null;
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public CompletableFuture<TopicStatsImpl> asyncGetStats(boolean getPreciseBacklog, boolean subscriptionBacklogSize,
                                                           boolean getEarliestTimeInBacklog) {
        GetStatsOptions getStatsOptions = new GetStatsOptions(getPreciseBacklog, subscriptionBacklogSize,
                getEarliestTimeInBacklog, false, false);
        return (CompletableFuture<TopicStatsImpl>) asyncGetStats(getStatsOptions);
    }

    @Override
    public CompletableFuture<? extends TopicStatsImpl> asyncGetStats(GetStatsOptions getStatsOptions) {

        TopicStatsImpl stats = new TopicStatsImpl();

        ObjectObjectHashMap<String, PublisherStatsImpl> remotePublishersStats = new ObjectObjectHashMap<>();

        producers.values().forEach(producer -> {
            PublisherStatsImpl publisherStats = producer.getStats();
            stats.msgRateIn += publisherStats.msgRateIn;
            stats.msgThroughputIn += publisherStats.msgThroughputIn;

            if (producer.isRemote()) {
                remotePublishersStats.put(producer.getRemoteCluster(), publisherStats);
            } else if (!getStatsOptions.isExcludePublishers()) {
                // Exclude producers for replication from "publishers"
                stats.addPublisher(publisherStats);
            }
        });

        stats.averageMsgSize = stats.msgRateIn == 0.0 ? 0.0 : (stats.msgThroughputIn / stats.msgRateIn);
        stats.msgInCounter = getMsgInCounter();
        stats.bytesInCounter = getBytesInCounter();
        stats.systemTopicBytesInCounter = getSystemTopicBytesInCounter();
        stats.msgChunkPublished = this.msgChunkPublished;
        stats.waitingPublishers = getWaitingProducersCount();
        stats.bytesOutCounter = bytesOutFromRemovedSubscriptions.longValue();
        stats.msgOutCounter = msgOutFromRemovedSubscriptions.longValue();
        stats.bytesOutInternalCounter = bytesOutFromRemovedSystemSubscriptions.longValue();
        stats.publishRateLimitedTimes = publishRateLimitedTimes;
        TransactionBuffer txnBuffer = getTransactionBuffer();
        stats.ongoingTxnCount = txnBuffer.getOngoingTxnCount();
        stats.abortedTxnCount = txnBuffer.getAbortedTxnCount();
        stats.committedTxnCount = txnBuffer.getCommittedTxnCount();

        BiConsumer<ReplicatorStatsImpl, PublisherStatsImpl> replicationInboundSetter =
            (ReplicatorStatsImpl replicatorStats, PublisherStatsImpl pubStats) -> {
                if (replicatorStats == null ||  pubStats == null) {
                    return;
                }
                replicatorStats.msgRateIn = pubStats.msgRateIn;
                replicatorStats.msgThroughputIn = pubStats.msgThroughputIn;
                replicatorStats.inboundConnection = pubStats.getAddress();
                replicatorStats.inboundConnectedSince = pubStats.getConnectedSince();
            };

        replicators.forEach((cluster, replicator) -> {
            ReplicatorStatsImpl replicatorStats = replicator.computeStats();
            ((PersistentReplicator) replicator).updateReplicationDiagnostics(replicatorStats);

            // Add incoming msg rates
            PublisherStatsImpl pubStats = remotePublishersStats.remove(replicator.getRemoteCluster());
            replicationInboundSetter.accept(replicatorStats, pubStats);
            stats.msgRateOut += replicatorStats.msgRateOut;
            stats.msgThroughputOut += replicatorStats.msgThroughputOut;

            stats.replication.put(replicator.getRemoteCluster(), replicatorStats);
        });

        for (ObjectObjectCursor<String, PublisherStatsImpl> inboundReplication : remotePublishersStats) {
            PublisherStatsImpl pubStats = inboundReplication.value;
            ReplicatorStatsImpl replicatorStats = new ReplicatorStatsImpl();
            replicationInboundSetter.accept(replicatorStats, pubStats);
            stats.replication.put(inboundReplication.key, replicatorStats);
        }

        forEachConfiguredReplicationTarget(cluster -> stats.replication.computeIfAbsent(cluster,
                ignored -> new ReplicatorStatsImpl()));

        stats.storageSize = ledger.getTotalSize();
        stats.backlogSize = ledger.getEstimatedBacklogSize();
        stats.deduplicationStatus = messageDeduplication.getStatus().toString();
        stats.topicEpoch = topicEpoch.orElse(null);
        stats.ownerBroker = brokerService.pulsar().getBrokerId();
        stats.offloadedStorageSize = ledger.getOffloadedSize();
        stats.lastOffloadLedgerId = ledger.getLastOffloadedLedgerId();
        stats.lastOffloadSuccessTimeStamp = ledger.getLastOffloadedSuccessTimestamp();
        stats.lastOffloadFailureTimeStamp = ledger.getLastOffloadedFailureTimestamp();
        Optional<CompactorMXBean> mxBean = getCompactorMXBean();

        stats.backlogQuotaLimitSize = getBacklogQuota(BacklogQuotaType.destination_storage).getLimitSize();
        stats.backlogQuotaLimitTime = getBacklogQuota(BacklogQuotaType.message_age).getLimitTime();

        stats.oldestBacklogMessageAgeSeconds = getBestEffortOldestUnacknowledgedMessageAgeSeconds();
        stats.oldestBacklogMessageSubscriptionName = (oldestPositionInfo == null)
            ? null
            : oldestPositionInfo.getCursorName();

        CompletableFuture<Void> lastPublishTimeFuture = CompletableFuture.completedFuture(null);
        if (!getStatsOptions.isExcludeLastPublishTime()) {
            // A loaded topic has no ledger timestamp until its first write. Use the cached publish
            // time in that case, falling back to storage only if it has not been cached yet.
            long ledgerLastAddTime = ledger.getLastAddEntryTime();
            CompletableFuture<Long> timestampFuture;
            if (ledgerLastAddTime > 0) {
                cachedLastPublishTimestamp = 0;
                timestampFuture = CompletableFuture.completedFuture(ledgerLastAddTime);
            } else if (cachedLastPublishTimestamp > 0) {
                timestampFuture = CompletableFuture.completedFuture(cachedLastPublishTimestamp);
            } else {
                timestampFuture = getLastMessagePublishTime();
            }
            lastPublishTimeFuture = timestampFuture.thenAccept(time -> {
                if (ledgerLastAddTime <= 0) {
                    cachedLastPublishTimestamp = time;
                }
                stats.lastPublishTimeStamp = time;
            });
        }

        // Set the topic creation timestamp - get it directly since it's synchronous
        stats.topicCreationTimeStamp = getTopicCreationTimeStamp();

        stats.compaction.reset();
        mxBean.flatMap(bean -> bean.getCompactionRecordForTopic(topic)).ifPresent(compactionRecord -> {
            stats.compaction.lastCompactionRemovedEventCount = compactionRecord.getLastCompactionRemovedEventCount();
            stats.compaction.lastCompactionSucceedTimestamp = compactionRecord.getLastCompactionSucceedTimestamp();
            stats.compaction.lastCompactionFailedTimestamp = compactionRecord.getLastCompactionFailedTimestamp();
            stats.compaction.lastCompactionDurationTimeInMills =
                    compactionRecord.getLastCompactionDurationTimeInMills();
        });

        Map<String, CompletableFuture<SubscriptionStatsImpl>> subscriptionFutures =
                getSubscriptionStats(getStatsOptions);

        return lastPublishTimeFuture.thenCompose(ignore ->
            FutureUtil.waitForAll(subscriptionFutures.values()).thenCompose(ignore2 -> {
            for (Map.Entry<String, CompletableFuture<SubscriptionStatsImpl>> e : subscriptionFutures.entrySet()) {
                String name = e.getKey();
                SubscriptionStatsImpl subStats = e.getValue().join();
                stats.msgRateOut += subStats.msgRateOut;
                stats.msgThroughputOut += subStats.msgThroughputOut;
                stats.bytesOutCounter += subStats.bytesOutCounter;
                stats.msgOutCounter += subStats.msgOutCounter;
                stats.subscriptions.put(name, subStats);
                stats.nonContiguousDeletedMessagesRanges += subStats.nonContiguousDeletedMessagesRanges;
                stats.nonContiguousDeletedMessagesRangesSerializedSize +=
                        subStats.nonContiguousDeletedMessagesRangesSerializedSize;
                stats.delayedMessageIndexSizeInBytes += subStats.delayedMessageIndexSizeInBytes;

                subStats.bucketDelayedIndexStats.forEach((k, v) -> {
                    TopicMetricBean topicMetricBean =
                            stats.bucketDelayedIndexStats.computeIfAbsent(k, key -> new TopicMetricBean());
                    topicMetricBean.name = v.name;
                    topicMetricBean.labelsAndValues = v.labelsAndValues;
                    topicMetricBean.value += v.value;
                });

                if (isSystemCursor(name) || name.startsWith(SystemTopicNames.SYSTEM_READER_PREFIX)) {
                    stats.bytesOutInternalCounter += subStats.bytesOutCounter;
                }
            }
            if (getStatsOptions.isGetEarliestTimeInBacklog() && stats.backlogSize != 0) {
                return ledger.getEarliestMessagePublishTimeInBacklog()
                    .thenApply((earliestTime) -> {
                        stats.earliestMsgPublishTimeInBacklogs = earliestTime;
                        return stats;
                    }).exceptionally(ex -> {
                        // Leave only this field unset. The other stats are valid.
                        log.error()
                                .exception(ex)
                                .log("Failed to get earliest message publish time in backlog");
                        return stats;
                    });
            } else {
                return CompletableFuture.completedFuture(stats);
            }
        }));
    }

    private record SubscriptionBacklogPosition(String name, PersistentSubscription subscription, Position position) {
    }

    private Map<String, CompletableFuture<SubscriptionStatsImpl>> getSubscriptionStats(
            GetStatsOptions getStatsOptions) {
        Map<String, CompletableFuture<SubscriptionStatsImpl>> subscriptionFutures = new HashMap<>();
        ManagedLedger backlogLedger = getStatsOptions.isSubscriptionBacklogSize() && subscriptions.size() > 1
                ? getManagedLedger() : null;
        if (backlogLedger == null || backlogLedger.getClass() != ManagedLedgerImpl.class) {
            // Custom ledgers may return different estimates for equal positions.
            subscriptions.forEach((name, subscription) ->
                    subscriptionFutures.put(name, subscription.getStatsAsync(getStatsOptions)));
            return subscriptionFutures;
        }
        // Keep using the captured subscription instances if a name is removed or replaced during sampling.
        List<SubscriptionBacklogPosition> capturedSubscriptions = new ArrayList<>(subscriptions.size());
        List<Position> positions = new ArrayList<>(subscriptions.size());
        for (Map.Entry<String, PersistentSubscription> entry : subscriptions.entrySet()) {
            PersistentSubscription subscription = entry.getValue();
            // Preserve public overrides before capturing cursor positions for the batch.
            if (subscription.getClass() != PersistentSubscription.class) {
                subscriptionFutures.put(entry.getKey(), subscription.getStatsAsync(getStatsOptions));
                continue;
            }
            Position position = subscription.getCursor().getMarkDeletedPosition();
            if (position == null) {
                subscriptionFutures.put(entry.getKey(), subscription.getStatsAsync(getStatsOptions));
                continue;
            }
            capturedSubscriptions.add(new SubscriptionBacklogPosition(entry.getKey(), subscription, position));
            positions.add(position);
        }
        Map<Position, Long> backlogSizes = ManagedLedgerBacklogSizeEstimator.estimate(backlogLedger, positions);
        for (SubscriptionBacklogPosition captured : capturedSubscriptions) {
            subscriptionFutures.put(captured.name(), captured.subscription()
                    .getStatsAsync(getStatsOptions, backlogSizes.get(captured.position())));
        }
        return subscriptionFutures;
    }

    private Optional<CompactorMXBean> getCompactorMXBean() {
        Compactor compactor = brokerService.pulsar().getNullableCompactor();
        return Optional.ofNullable(compactor).map(c -> c.getStats());
    }

    @Override
    public CompletableFuture<SchemaVersion> deleteSchema() {
        if (TopicName.get(getName()).isPartitioned()) {
            // Only delete schema when partitioned metadata is deleting.
            return CompletableFuture.completedFuture(null);
        }
        return brokerService.deleteSchema(TopicName.get(getName()));
    }

    private void forEachConfiguredReplicationTarget(java.util.function.Consumer<String> consumer) {
        List<String> clusters = topicPolicies.getReplicationClusters().get();
        if (hasReplicationTargets(clusters) && supportsGeoReplication()) {
            String local = brokerService.pulsar().getConfiguration().getClusterName();
            for (String cluster : clusters) {
                if (!cluster.equals(local)) {
                    consumer.accept(cluster);
                }
            }
        }
    }

    @Override
    public CompletableFuture<PersistentTopicInternalStats> getInternalStats(boolean includeLedgerMetadata) {

        CompletableFuture<PersistentTopicInternalStats> statFuture = new CompletableFuture<>();

        ledger.getManagedLedgerInternalStats(includeLedgerMetadata)
            .thenCombine(getCompactedTopicContextAsync().exceptionally(ex -> {
                log.warn().exception(ex).log("Skipping unavailable compacted ledger in internal stats");
                return null;
            }), (ledgerInternalStats, compactedTopicContext) -> {
                PersistentTopicInternalStats stats = new PersistentTopicInternalStats();
                stats.replicators = new TreeMap<>();
                forEachConfiguredReplicationTarget(cluster -> stats.replicators.put(cluster, null));
                replicators.forEach((cluster, replicator) -> {
                    PersistentReplicator persistent = (PersistentReplicator) replicator;
                    if (persistent.getState() != AbstractReplicator.State.Terminated) {
                        stats.replicators.put(cluster, persistent.internalStats());
                    }
                });
                stats.entriesAddedCounter = ledgerInternalStats.getEntriesAddedCounter();
                stats.numberOfEntries = ledgerInternalStats.getNumberOfEntries();
                stats.totalSize = ledgerInternalStats.getTotalSize();
                stats.currentLedgerEntries = ledgerInternalStats.getCurrentLedgerEntries();
                stats.currentLedgerSize = ledgerInternalStats.getCurrentLedgerSize();
                stats.lastLedgerCreatedTimestamp = ledgerInternalStats.getLastLedgerCreatedTimestamp();
                stats.lastLedgerCreationFailureTimestamp = ledgerInternalStats.getLastLedgerCreationFailureTimestamp();
                stats.waitingCursorsCount = ledgerInternalStats.getWaitingCursorsCount();
                stats.pendingAddEntriesCount = ledgerInternalStats.getPendingAddEntriesCount();
                stats.lastConfirmedEntry = ledgerInternalStats.getLastConfirmedEntry();
                stats.state = ledgerInternalStats.getState();
                stats.ledgers = ledgerInternalStats.ledgers;
                stats.properties = ledgerInternalStats.getProperties();

                // Add ledger info for compacted topic ledger if exist.
                LedgerInfo info = new LedgerInfo();
                info.ledgerId = -1;
                info.entries = -1;
                info.size = -1;
                if (compactedTopicContext != null) {
                    info.ledgerId = compactedTopicContext.getLedger().getId();
                    info.entries = compactedTopicContext.getLedger().getLastAddConfirmed() + 1;
                    info.size = compactedTopicContext.getLedger().getLength();
                    if (includeLedgerMetadata) {
                        info.metadata = compactedTopicContext.getLedger().getLedgerMetadata().toSafeString();
                    }
                }

                stats.compactedLedger = info;

                stats.cursors = new HashMap<>();
                ledger.getCursors().forEach(c -> {
                    CursorStats cs = new CursorStats();

                    CursorStats cursorInternalStats = c.getCursorStats();
                    cs.markDeletePosition = cursorInternalStats.getMarkDeletePosition();
                    cs.readPosition = cursorInternalStats.getReadPosition();
                    cs.waitingReadOp = cursorInternalStats.isWaitingReadOp();
                    cs.pendingReadOps = cursorInternalStats.getPendingReadOps();
                    cs.messagesConsumedCounter = cursorInternalStats.getMessagesConsumedCounter();
                    cs.cursorLedger = cursorInternalStats.getCursorLedger();
                    cs.cursorLedgerLastEntry = cursorInternalStats.getCursorLedgerLastEntry();
                    cs.individuallyDeletedMessages = cursorInternalStats.getIndividuallyDeletedMessages();
                    cs.lastLedgerSwitchTimestamp = cursorInternalStats.getLastLedgerSwitchTimestamp();
                    cs.state = cursorInternalStats.getState();
                    cs.active = cursorInternalStats.isActive();
                    cs.numberOfEntriesSinceFirstNotAckedMessage =
                        cursorInternalStats.getNumberOfEntriesSinceFirstNotAckedMessage();
                    cs.totalNonContiguousDeletedMessagesRange =
                        cursorInternalStats.getTotalNonContiguousDeletedMessagesRange();
                    cs.properties = cursorInternalStats.getProperties();
                    // subscription metrics
                    PersistentSubscription sub = subscriptions.get(Codec.decode(c.getName()));
                    if (sub != null) {
                        if (sub.getDispatcher() instanceof AbstractPersistentDispatcherMultipleConsumers) {
                            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                                (AbstractPersistentDispatcherMultipleConsumers) sub.getDispatcher();
                            cs.subscriptionHavePendingRead = dispatcher.isHavePendingRead();
                            cs.subscriptionHavePendingReplayRead = dispatcher.isHavePendingReplayRead();
                        } else if (sub.getDispatcher() instanceof PersistentDispatcherSingleActiveConsumer) {
                            PersistentDispatcherSingleActiveConsumer dispatcher =
                                (PersistentDispatcherSingleActiveConsumer) sub.getDispatcher();
                            cs.subscriptionHavePendingRead = dispatcher.havePendingRead;
                        }
                    }
                    stats.cursors.put(c.getName(), cs);
                });

                //Schema store ledgers
                String schemaId;
                try {
                    schemaId = TopicName.get(topic).getSchemaName();
                } catch (Throwable t) {
                    statFuture.completeExceptionally(t);
                    return null;
                }


                CompletableFuture<Void> schemaStoreLedgersFuture = new CompletableFuture<>();
                stats.schemaLedgers = Collections.synchronizedList(new ArrayList<>());
                if (brokerService.getPulsar().getSchemaStorage() != null
                    && brokerService.getPulsar().getSchemaStorage() instanceof BookkeeperSchemaStorage) {
                    ((BookkeeperSchemaStorage) brokerService.getPulsar().getSchemaStorage())
                        .getStoreLedgerIdsBySchemaId(schemaId)
                        .thenAccept(ledgers -> {
                            List<CompletableFuture<Void>> getLedgerMetadataFutures = new ArrayList<>();
                            ledgers.forEach(ledgerId -> {
                                CompletableFuture<Void> completableFuture = new CompletableFuture<>();
                                getLedgerMetadataFutures.add(completableFuture);
                                CompletableFuture<LedgerMetadata> metadataFuture = null;
                                try {
                                    metadataFuture = brokerService.getPulsar().getBookKeeperClient()
                                        .getLedgerMetadata(ledgerId);
                                } catch (NullPointerException e) {
                                    // related to bookkeeper issue https://github.com/apache/bookkeeper/issues/2741
                                    log.debug()
                                            .attr("ledgerId", ledgerId)
                                            .exception(e)
                                            .log("Failed to get ledger metadata for the schema ledger");
                                }
                                if (metadataFuture != null) {
                                    metadataFuture.thenAccept(metadata -> {
                                        LedgerInfo schemaLedgerInfo = new LedgerInfo();
                                        schemaLedgerInfo.ledgerId = metadata.getLedgerId();
                                        schemaLedgerInfo.entries = metadata.getLastEntryId() + 1;
                                        schemaLedgerInfo.size = metadata.getLength();
                                        if (includeLedgerMetadata) {
                                            schemaLedgerInfo.metadata = metadata.toSafeString();
                                        }
                                        stats.schemaLedgers.add(schemaLedgerInfo);
                                        completableFuture.complete(null);
                                    }).exceptionally(e -> {
                                        log.error()
                                                .attr("ledgerId", ledgerId)
                                                .exception(e)
                                                .log("Failed to get ledger metadata for the schema ledger");
                                        if ((e.getCause() instanceof BKNoSuchLedgerExistsOnMetadataServerException)
                                            || (e.getCause() instanceof BKNoSuchLedgerExistsException)) {
                                            completableFuture.complete(null);
                                            return null;
                                        }
                                        completableFuture.completeExceptionally(e);
                                        return null;
                                    });
                                } else {
                                    completableFuture.complete(null);
                                }
                            });
                            FutureUtil.waitForAll(getLedgerMetadataFutures).thenRun(() -> {
                                schemaStoreLedgersFuture.complete(null);
                            }).exceptionally(e -> {
                                schemaStoreLedgersFuture.completeExceptionally(e);
                                return null;
                            });
                        }).exceptionally(e -> {
                            schemaStoreLedgersFuture.completeExceptionally(e);
                            return null;
                        });
                } else {
                    schemaStoreLedgersFuture.complete(null);
                }
                schemaStoreLedgersFuture.whenComplete((r, ex) -> {
                    if (ex != null) {
                        statFuture.completeExceptionally(ex);
                    } else {
                        statFuture.complete(stats);
                    }
                });
                return null;
            })
            .exceptionally(ex -> {
                statFuture.completeExceptionally(ex);
                return null;
            });
        return statFuture;
    }

    public Optional<CompactedTopicContext> getCompactedTopicContext() {
        try {
            if (topicCompactionService instanceof PulsarTopicCompactionService pulsarCompactedService) {
                return pulsarCompactedService.getCompactedTopic().getCompactedTopicContext();
            }
        } catch (ExecutionException | InterruptedException | TimeoutException e) {
            log.warn("Fail to get ledger information for compacted topic.");
        }
        return Optional.empty();
    }

    public CompletableFuture<CompactedTopicContext> getCompactedTopicContextAsync() {
        if (topicCompactionService instanceof PulsarTopicCompactionService pulsarCompactedService) {
            CompletableFuture<CompactedTopicContext> res =
                    pulsarCompactedService.getCompactedTopic().getCompactedTopicContextFuture();
            if (res == null) {
                return CompletableFuture.completedFuture(null);
            }
            return res;
        }
        return CompletableFuture.completedFuture(null);
    }

    public long getBacklogSize() {
        return ledger.getEstimatedBacklogSize();
    }

    public boolean isActive(InactiveTopicDeleteMode deleteMode) {
        // Shadows share the source ledgers. Closing keeps the ledgers but can interrupt replication.
        if (hasConfiguredShadowTopics() && (!isCloseWhileInactive() || hasShadowReplicatorBacklog())) {
            return true;
        }
        switch (deleteMode) {
            case delete_when_no_subscriptions:
                if (!subscriptions.isEmpty()) {
                    return true;
                }
                break;
            case delete_when_subscriptions_caught_up:
                if (subscriptions.values().stream().anyMatch(this::hasBacklogForInactiveTopicDeletion)) {
                    return true;
                }
                break;
        }
        // no local producers
        return hasProducersActive() || hasActiveReplicators();
    }

    private boolean hasConfiguredShadowTopics() {
        return CollectionUtils.isNotEmpty(shadowTopics);
    }

    private boolean hasShadowReplicatorBacklog() {
        for (Replicator replicator : shadowReplicators.values()) {
            if (replicator.hasBacklog()) {
                return true;
            }
        }
        return false;
    }

    private boolean hasBacklogForInactiveTopicDeletion(PersistentSubscription sub) {
        if (sub.hasBacklog(false)) {
            return true;
        }
        if (!(sub.getDispatcher() instanceof PersistentDispatcherSingleActiveConsumer dispatcher)) {
            return false;
        }
        Consumer consumer = dispatcher.getActiveConsumer();
        if (consumer == null || !consumer.readCompacted()) {
            return false;
        }
        var horizon = topicCompactionService.getLastCompactedPosition();
        if (!horizon.isDone() || horizon.isCompletedExceptionally()) {
            // Defer deletion without waiting for the compacted ledger to open.
            return true;
        }
        Position last = horizon.resultNow();
        if (last == null) {
            return false;
        }
        ManagedCursor cursor = sub.getCursor();
        // Trimming can move the cursor past the compacted ledger before the first read. A reader
        // already waiting for new entries on the original ledger has finished its compacted reads.
        return cursor.getReadPosition().compareTo(last) <= 0
                || (dispatcher.isFirstRead() && MessageId.earliest.equals(consumer.getStartMessageId())
                && !(cursor instanceof ManagedCursorImpl impl && impl.hasPendingReadRequest()));
    }

    private boolean hasBacklogs(boolean getPreciseBacklog) {
        return subscriptions.values().stream().anyMatch(sub -> sub.hasBacklog(getPreciseBacklog));
    }

    @Override
    public CompletableFuture<Void> checkClusterMigration() {
        TopicName topicName = TopicName.get(topic);
        if (ExtensibleLoadManagerImpl.isInternalTopic(topic)
                || isEventSystemTopic(topicName)
                || NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())) {
            return CompletableFuture.completedFuture(null);
        }

        return getMigratedClusterUrlAsync().thenCompose(clusterUrl -> {
            if (!clusterUrl.isPresent()) {
                return CompletableFuture.<Void>completedFuture(null);
            }

            if (isReplicated()) {
                if (isReplicationBacklogExist()) {
                    if (!ledger.isMigrated()) {
                        log.info("applying migration with replication backlog");
                        return ledger.asyncMigrate().thenApply(position -> null);
                    }
                    log.debug("has replication backlog and applied migration");
                    return CompletableFuture.<Void>completedFuture(null);
                }
            }

            return initMigration().thenCompose(subCreated -> {
                migrationSubsCreated = true;
                CompletableFuture<?> migrated = !isMigrated() ? ledger.asyncMigrate()
                        : CompletableFuture.completedFuture(null);
                return migrated.thenApply(__ -> {
                    subscriptions.forEach((name, sub) -> {
                        if (sub.isSubscriptionMigrated()) {
                            sub.getConsumers().forEach(consumer -> consumer.topicMigrated(clusterUrl));
                        }
                    });
                    return null;
                }).thenCompose(__ -> checkAndDisconnectReplicators())
                        .thenCompose(__ -> checkAndUnsubscribeSubscriptions())
                        .thenCompose(__ -> checkAndDisconnectProducers());
            });
        });
    }

    /**
     * Initialize migration for a topic by creating topic's resources at migration cluster.
     */
    private CompletableFuture<Void> initMigration() {
        if (migrationSubsCreated) {
            return CompletableFuture.completedFuture(null);
        }
        log.info("initializing subscription created at migration cluster");
        return getMigratedClusterUrlAsync(getBrokerService().getPulsar(), topic).thenCompose(clusterUrl -> {
            if (!brokerService.getPulsar().getConfig().isClusterMigrationAutoResourceCreation()) {
                return CompletableFuture.completedFuture(null);
            }
            if (!clusterUrl.isPresent()) {
                return FutureUtil
                        .failedFuture(new TopicMigratedException("cluster migration service-url is not configured"));
            }
            ClusterUrl url = clusterUrl.get();
            ClusterData clusterData = ClusterData.builder().serviceUrl(url.getServiceUrl())
                    .serviceUrlTls(url.getServiceUrlTls()).brokerServiceUrl(url.getBrokerServiceUrl())
                    .brokerServiceUrlTls(url.getBrokerServiceUrlTls()).build();
            PulsarAdmin admin = getBrokerService().getClusterPulsarAdmin(MIGRATION_CLUSTER_NAME,
                    Optional.of(clusterData));

            // namespace creation
            final String tenant = TopicName.get(topic).getTenant();
            final NamespaceName ns = TopicName.get(topic).getNamespaceObject();

            return brokerService.getPulsar().getPulsarResources().getTenantResources().getTenantAsync(tenant)
                    .thenCompose(tenantInfo -> {
                        if (!tenantInfo.isPresent()) {
                            return CompletableFuture.completedFuture(null);
                        }
                        return admin.tenants().createTenantAsync(tenant, tenantInfo.get()).handle((__, ex) -> {
                            Throwable cause = FutureUtil.unwrapCompletionException(ex);
                            if (ex == null || cause instanceof ConflictException) {
                                log.info()
                                        .attr("tenant", tenant)
                                        .log("successfully created tenant for migration");
                                return null;
                            }
                            log.warn()
                                    .attr("tenant", tenant)
                                    .exceptionMessage(cause)
                                    .log("Failed to create tenant on migration cluster");
                            throw FutureUtil.wrapToCompletionException(ex);
                        });
                    }).thenCompose(t -> brokerService.getPulsar().getPulsarResources().getNamespaceResources()
                            .getPoliciesAsync(ns).thenCompose(policies -> {
                                if (!policies.isPresent()) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                return admin.namespaces().createNamespaceAsync(ns.toString(), policies.get())
                                        .handle((__, ex) -> {
                                            Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                            if (ex == null || cause instanceof ConflictException) {
                                                log.info()
                                                        .attr("namespace", ns)
                                                        .log("successfully created namespace for migration");
                                                return null;
                                            }
                                            log.warn()
                                                    .attr("ns", ns)
                                                    .exceptionMessage(cause)
                                                    .log("Failed to create namespace on migration cluster");
                                            throw FutureUtil.wrapToCompletionException(ex);
                                        });
                            }).thenCompose(p -> {
                                List<CompletableFuture<Void>> subResults = new ArrayList<>();
                                subscriptions.forEach((subName, sub) -> {
                                    CompletableFuture<Void> subResult = admin.topics()
                                            .createSubscriptionAsync(topic, subName, MessageId.earliest)
                                            .handle((__, ex) -> {
                                                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                                if (ex == null || cause instanceof ConflictException) {
                                                    log.info()
                                                            .attr("subscription", subName)
                                                            .log("successfully created sub for migration");
                                                    return null;
                                                }
                                                log.warn()
                                                        .attr("subscription", subName)
                                                        .exceptionMessage(cause)
                                                        .log("Failed to create sub on migration cluster");
                                                throw FutureUtil.wrapToCompletionException(ex);
                                            });
                                    subResults.add(subResult);
                                });
                                return Futures.waitForAll(subResults);
                            }));
        });
    }

    private CompletableFuture<Void> checkAndUnsubscribeSubscriptions() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        subscriptions.forEach((s, subscription) -> {
            if (subscription.getConsumers().isEmpty() && !subscription.hasBacklog(true)) {
                futures.add(subscription.delete());
            }
        });

        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> checkAndDisconnectProducers() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        producers.forEach((name, producer) -> {
            futures.add(producer.disconnect());
        });

        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> checkAndDisconnectReplicators() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        replicators.forEach((r, replicator) -> {
            if (!replicator.hasBacklog()) {
                futures.add(replicator.terminate());
            }
        });
        return FutureUtil.waitForAll(futures);
    }

    public boolean shouldProducerMigrate() {
        return !isReplicationBacklogExist() && migrationSubsCreated;
    }

    @Override
    public boolean isReplicationBacklogExist() {
        for (Replicator replicator : replicators.values()) {
            if (replicator.hasBacklog()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void checkGC() {
        if (TopicName.get(topic).isSegment()) {
            // Segment-backing topics are owned by ScalableTopicController; its GC tick
            // decides when a sealed segment is drained + retention-expired and deletes
            // the topic. Letting v4 inactive-topic-GC race against that would risk the
            // broker quietly tearing down a segment the controller still considers live.
            return;
        }
        // Close-on-inactive is a broker-level switch and takes precedence over any namespace- or topic-level
        // `deleteWhileInactive` policy: an operator who enabled it asked for the topic data to be kept, so GC
        // must never fall back to the delete path while it is on.
        boolean closeEnabled = isCloseWhileInactive();
        boolean deleteEnabled = !closeEnabled && isDeleteWhileInactive();
        if (!deleteEnabled && !closeEnabled) {
            // This topic is not included in GC
            return;
        }
        InactiveTopicDeleteMode deleteMode =
                topicPolicies.getInactiveTopicPolicies().get().getInactiveTopicDeleteMode();
        if (closeEnabled && deleteMode != InactiveTopicDeleteMode.delete_when_no_subscriptions) {
            // Close mode only supports delete_when_no_subscriptions. Under delete_when_subscriptions_caught_up a
            // topic counts as inactive as soon as its subscriptions are caught up, even while consumers are still
            // connected; closing it would only disconnect those consumers, which immediately reload the topic,
            // turning GC into an unload/reload loop. The broker refuses to start on that combination, so reaching
            // here means a namespace- or topic-level policy overrode the mode at runtime.
            log.debug()
                    .attr("deleteMode", deleteMode.name())
                    .log("Skipping inactive-topic close, only delete_when_no_subscriptions is supported");
            return;
        }
        int maxInactiveDurationInSec = topicPolicies.getInactiveTopicPolicies().get().getMaxInactiveDurationSeconds();
        if (isActive(deleteMode)) {
            lastActive = System.nanoTime();
        } else if (System.nanoTime() - lastActive < SECONDS.toNanos(maxInactiveDurationInSec)) {
            // Gc interval did not expire yet
            return;
        } else if (deleteEnabled && shouldTopicBeRetained()) {
            // Topic activity is still within the retention period
            return;
        } else {
            if (closeEnabled) {
                close(true, false)
                        .thenRun(() -> log.info("Topic closed successfully due to inactivity"))
                        .exceptionally(e -> {
                            if (e.getCause() instanceof TopicBusyException) {
                                log.debug()
                                        .exceptionMessage(e.getCause())
                                        .log("Did not close busy topic");
                            } else {
                                log.warn().exception(e).log("Inactive topic close failed");
                            }
                            return null;
                        });
                return;
            }

            delete(deleteMode == InactiveTopicDeleteMode.delete_when_no_subscriptions,
                deleteMode == InactiveTopicDeleteMode.delete_when_subscriptions_caught_up, false)
                    .thenCompose((res) -> tryToDeletePartitionedMetadata())
                    .thenRun(() -> log.info("Topic deleted successfully due to inactivity"))
                    .exceptionally(e -> {
                        if (e.getCause() instanceof TopicBusyException) {
                            // topic became active again
                            log.debug()
                                    .exceptionMessage(e.getCause())
                                    .log("Did not delete busy topic");
                        } else if (e.getCause() instanceof UnsupportedOperationException) {
                            log.info()
                                    .exceptionMessage(e.getCause())
                                    .log("Skip to delete partitioned topic");
                        } else {
                            log.warn().exception(e).log("Inactive topic deletion failed");
                            loadAgainIfClosedForDeletion(e);
                        }
                        return null;
                    });
        }
    }

    private CompletableFuture<Void> deleteSchemaAndPoliciesIfAllPartitionsDeleted() {
        if (!TopicName.get(topic).isPartitioned()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName pTopicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        final BrokerService broker = getBrokerService();
        final PulsarResources pulsarResources = broker.pulsar().getPulsarResources();
        final TopicResources topicResources = pulsarResources.getTopicResources();
        final TopicPoliciesService topicPoliciesService = broker.getPulsar().getTopicPoliciesService();
        final SchemaStorage schemaStorage = broker.getPulsar().getSchemaStorage();
        return topicResources.listPersistentTopicsAsync(pTopicName.getNamespaceObject()).thenApply(list -> {
            for (String s : list) {
                TopicName item = TopicName.get(s);
                if (item.isPartitioned() && item.getPartitionedTopicName().equals(pTopicName.toString())) {
                    return true;
                }
            }
            return false;
        }).thenCompose(partitionExists -> {
            if (partitionExists) {
                return CompletableFuture.completedFuture(null);
            }
            return schemaStorage.delete(pTopicName.getSchemaName()).thenCompose(__ -> {
                return topicPoliciesService.deleteTopicPoliciesAsync(pTopicName, false);
            });
        });
    }

    /**
     * Loads the topic again if its deletion only closed it, for the deletions that only loaded topics get: the new
     * instance is deleted by its own checks. Nothing else might load the topic, and its data would stay.
     */
    private void loadAgainIfClosedForDeletion(Throwable deletionError) {
        if (!(FutureUtil.unwrapCompletionException(deletionError) instanceof ClosedForDeletionException)) {
            return;
        }
        // After a failed close, this instance goes on serving the topic.
        getCloseFuture().thenCompose(__ -> brokerService.getTopicIfExists(topic)
                // The modular load manager refuses the first load after a fence, to check the ownership again.
                .exceptionallyCompose(ex -> CompletableFuture.supplyAsync(() -> brokerService.getTopicIfExists(topic),
                        CompletableFuture.delayedExecutor(1, SECONDS, brokerService.executor()))
                        .thenCompose(Function.identity())))
                .exceptionally(ex -> {
                    log.warn().exception(ex).log("Failed to close the topic and load it again to delete it");
                    return null;
                });
    }

    private CompletableFuture<Void> tryToDeletePartitionedMetadata() {
        if (TopicName.get(topic).isPartitioned() && !deletePartitionedTopicMetadataWhileInactive()) {
            return CompletableFuture.completedFuture(null);
        }
        TopicName topicName = TopicName.get(TopicName.get(topic).getPartitionedTopicName());
        PartitionedTopicResources partitionedTopicResources = getBrokerService().pulsar().getPulsarResources()
                .getNamespaceResources()
                .getPartitionedTopicResources();
        return partitionedTopicResources.partitionedTopicExistsAsync(topicName)
                .thenCompose(partitionedTopicExist -> {
                    if (!partitionedTopicExist) {
                        return deleteSchemaAndPoliciesIfAllPartitionsDeleted();
                    } else {
                        return getBrokerService().pulsar().getPulsarResources().getNamespaceResources()
                                .getPartitionedTopicResources().runWithMarkDeleteAsync(topicName, () ->
                            getBrokerService()
                                .fetchPartitionedTopicMetadataAsync(topicName)
                                .thenCompose((metadata -> {
                                    List<CompletableFuture<Boolean>> persistentTopicExists =
                                            new ArrayList<>(metadata.partitions);
                                    for (int i = 0; i < metadata.partitions; i++) {
                                        persistentTopicExists.add(brokerService.getPulsar()
                                                .getPulsarResources().getTopicResources()
                                                .persistentTopicExists(topicName.getPartition(i)));
                                    }
                                    List<CompletableFuture<Boolean>> unmodifiablePersistentTopicExists =
                                            Collections.unmodifiableList(persistentTopicExists);
                                    return FutureUtil.waitForAll(unmodifiablePersistentTopicExists)
                                            .thenCompose(unused -> {
                                                // make sure all sub partitions were deleted after all future complete
                                                Optional<Boolean> anyExistPartition = unmodifiablePersistentTopicExists
                                                        .stream()
                                                        .map(CompletableFuture::join)
                                                        .filter(topicExist -> topicExist)
                                                        .findAny();
                                                if (anyExistPartition.isPresent()) {
                                                    log.info("Delete topic metadata failed because "
                                                            + "another partition exists");
                                                    throw new UnsupportedOperationException(
                                                            String.format("Another partition exists for [%s].",
                                                                    topicName));
                                                } else {
                                                    try {
                                                        return brokerService.getPulsar().getAdminClient().topics()
                                                                .deletePartitionedTopicAsync(topicName.toString());
                                                    } catch (PulsarServerException e) {
                                                        log.info()
                                                                .exception(e)
                                                                .log("Delete topic metadata failed due to failed to"
                                                                        + "get internal admin client.");
                                                        return CompletableFuture.failedFuture(e);
                                                    }
                                                }
                                            });
                                }))
                            ).exceptionallyCompose(ex -> {
                                if (FutureUtil.unwrapCompletionException(ex) instanceof NotFoundException) {
                                    // Another broker deleted the partitioned topic metadata first, e.g. the GC of
                                    // this partition on another cluster sharing the configuration store. That only
                                    // deleted the schema and policies of its own cluster, so delete this cluster's.
                                    log.debug("Partitioned topic metadata was deleted concurrently, deleting the"
                                            + " schema and topic policies of this cluster");
                                    return deleteSchemaAndPoliciesIfAllPartitionsDeleted();
                                }
                                return CompletableFuture.failedFuture(ex);
                            });
                    }
                });
    }

    @Override
    public void checkInactiveSubscriptions() {
        Integer expirationTime = topicPolicies.getSubscriptionExpirationTimeInMinutes().get();
        checkInactiveSubscriptions(TimeUnit.MINUTES.toMillis(expirationTime));
    }

    @VisibleForTesting
    public void checkInactiveSubscriptions(long expirationTimeMillis) {
        if (expirationTimeMillis > 0) {
            subscriptions.forEach((subName, sub) -> {
                if (sub.dispatcher != null && sub.dispatcher.isConsumerConnected()
                        || sub.isReplicated()
                        || isSystemCursor(subName)) {
                    return;
                }
                if (System.currentTimeMillis() - sub.cursor.getLastActive() > expirationTimeMillis) {
                    sub.delete().thenAccept(v -> log.info()
                            .attr("subscription", subName)
                            .attr("lastActive", sub.cursor.getLastActive())
                            .log("The subscription was deleted due to expiration " + "with last active"));
                }
            });
        }
    }

    @Override
    public void checkBackloggedCursors() {
        subscriptions.forEach((subName, subscription) -> {
            checkBackloggedCursor(subscription);
        });
    }

    private void checkBackloggedCursor(PersistentSubscription subscription) {
        // ignore cursor inactivating a cursor based on backlog size when eviction is based on expected read count
        if (getManagedLedger().getConfig().isCacheEvictionByExpectedReadCount()) {
            return;
        }
        // activate caught up cursor which include consumers
        if (!subscription.getConsumers().isEmpty()
                && (backloggedCursorThresholdEntries < 0
                || subscription.getCursor().getNumberOfEntries() <= backloggedCursorThresholdEntries)) {
            subscription.getCursor().setActive();
        } else {
            subscription.getCursor().setInactive();
        }
    }

    public void checkInactiveLedgers() {
        ledger.checkInactiveLedgerAndRollOver();
    }

    @Override
    public void checkCursorsToCacheEntries() {
        try {
            ledger.checkCursorsToCacheEntries();
        } catch (Exception e) {
            log.warn().exception(e).log("Failed to check cursors to cache entries");
        }
    }

    @Override
    public void checkDeduplicationSnapshot() {
        messageDeduplication.takeSnapshot();
    }

    /**
     * Check whether the topic should be retained (based on time), even tough there are no producers/consumers and it's
     * marked as inactive.
     */
    private boolean shouldTopicBeRetained() {
        // If the topic has no data, it can always be deleted regardless of retention policy
        if (getNumberOfEntries() == 0) {
            return false;
        }
        // If the InactiveTopicDelete mode is delete_when_subscriptions_caught_up, check retention policy is required
        RetentionPolicies retentionPolicies = topicPolicies.getRetentionPolicies().get();
        long retentionTime = TimeUnit.MINUTES.toNanos(retentionPolicies.getRetentionTimeInMinutes());
        // Negative retention time means the topic should be retained indefinitely,
        // because its own data has to be retained
        return retentionTime < 0 || (System.nanoTime() - lastActive) < retentionTime;
    }

    public CompletableFuture<Void> onLocalPoliciesUpdate() {
        return checkPersistencePolicies();
    }

    @Override
    public void updateDispatchRateLimiter() {
        synchronized (dispatchRateLimiterLock) {
            if (managedLedgerDeleted) {
                return;
            }
            initializeDispatchRateLimiterIfNeeded();
            dispatchRateLimiter.ifPresent(DispatchRateLimiter::updateDispatchRate);
        }
    }

    @Override
    public CompletableFuture<Void> onPoliciesUpdate(@NonNull Policies data) {
        requireNonNull(data);
        log.debug()
                .attr("isEncryptionRequired", isEncryptionRequired)
                .attr("encryption_required", data.encryption_required)
                .log("isEncryptionRequired changes: ->");
        if (data.deleted) {
            log.debug().attr("data", data).log("Ignore the update because it has been deleted");
            return CompletableFuture.completedFuture(null);
        }

        // Update props.
        // The component "EntryFilters" is update in the method "updateTopicPolicyByNamespacePolicy(data)".
        //   see more detail: https://github.com/apache/pulsar/pull/19364.
        updateTopicPolicyByNamespacePolicy(data);
        checkReplicatedSubscriptionControllerState();
        isEncryptionRequired = data.encryption_required;
        isAllowAutoUpdateSchema = data.is_allow_auto_update_schema;
        isAllowAutoUpdateSchemaWithReplicator = data.is_allow_auto_update_schema_with_replicator;

        // Apply policies for components.
        List<CompletableFuture<Void>> applyPolicyTasks = applyUpdatedTopicPolicies();
        applyPolicyTasks.add(applyUpdatedNamespacePolicies(data));
        return FutureUtil.waitForAll(applyPolicyTasks)
            .thenAccept(__ -> log.info("namespace-level policies updated successfully"))
            .exceptionally(ex -> {
                log.error()
                        .attr("name", this.getName())
                        .attr("data", data)
                        .exception(ex)
                        .log("update namespace polices : error");
                throw FutureUtil.wrapToCompletionException(ex);
            });
    }

    private CompletableFuture<Void> applyUpdatedNamespacePolicies(Policies namespaceLevelPolicies) {
        return FutureUtil.runWithCurrentThread(() -> updateResourceGroupLimiter(namespaceLevelPolicies));
    }

    private List<CompletableFuture<Void>> applyUpdatedTopicPolicies() {
        List<CompletableFuture<Void>> applyPoliciesFutureList = new ArrayList<>();

        // Client permission check.
        subscriptions.forEach((subName, sub) -> {
            sub.getConsumers().forEach(consumer -> {
                consumer.reconcileBlockedStateAfterPolicyUpdate();
                applyPoliciesFutureList.add(consumer.checkPermissionsAsync());
            });
        });
        producers.values().forEach(producer -> applyPoliciesFutureList.add(
                producer.checkPermissionsAsync().thenRun(producer::checkEncryption)));

        // Check message expiry in the background so that it doesn't block updating or loading topic policies.
        maybeCheckMessageExpiryOnPolicyUpdateInBackground();

        // Update rate limiters.
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateDispatchRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateSubscribeRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updatePublishRateLimiter()));

        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> updateSubscriptionsDispatcherRateLimiter()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(
                () -> replicators.forEach((name, replicator) -> replicator.updateRateLimiter())));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(
                () -> shadowReplicators.forEach((name, replicator) -> replicator.updateRateLimiter())));

        // Other components.
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkReplicationAndRetryOnFailure()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkDeduplicationStatus()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(() -> checkPersistencePolicies()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(
                () -> preCreateSubscriptionForCompactionIfNeeded()));
        applyPoliciesFutureList.add(FutureUtil.runWithCurrentThread(
                () -> updateBrokerDispatchPauseOnAckStatePersistentEnabled()));

        return applyPoliciesFutureList;
    }

    /**
     * Triggers a message-expiry check on a policy update, but only when the message TTL actually changed, and
     * runs it on the messageExpiryMonitor thread (the same thread the periodic expiry check uses) so it never
     * blocks updating or loading topic policies. Unlike before, the expiry check is no longer part of the
     * returned {@link #applyUpdatedTopicPolicies()} futures, so callers no longer wait for it; the periodic
     * monitor provides eventual coverage and the check is idempotent.
     */
    private void maybeCheckMessageExpiryOnPolicyUpdateInBackground() {
        int messageTtlInSeconds = topicPolicies.getMessageTTLInSeconds().get();
        // don't check if the message expiry hasn't changed
        if (messageTtlInSeconds > 0) {
            if (lastMessageTtlInSeconds != messageTtlInSeconds) {
                lastMessageTtlInSeconds = messageTtlInSeconds;
                brokerService.getMessageExpiryMonitor().execute(this::checkMessageExpiry);
            }
        } else {
            lastMessageTtlInSeconds = messageTtlInSeconds;
        }
    }

    /**
     *
     * @return Backlog quota for topic
     */
    @Override
    public BacklogQuota getBacklogQuota(BacklogQuotaType backlogQuotaType) {
        return this.topicPolicies.getBackLogQuotaMap().get(backlogQuotaType).get();
    }

    /**
     *
     * @return quota exceeded status for blocking producer creation
     */
    @Override
    public CompletableFuture<Void> checkBacklogQuotaExceeded(String producerName, BacklogQuotaType backlogQuotaType) {
        BacklogQuota backlogQuota = getBacklogQuota(backlogQuotaType);
        if (backlogQuota != null) {
            BacklogQuota.RetentionPolicy retentionPolicy = backlogQuota.getPolicy();
            if ((retentionPolicy == BacklogQuota.RetentionPolicy.producer_request_hold
                    || retentionPolicy == BacklogQuota.RetentionPolicy.producer_exception)) {
                if (backlogQuotaType == BacklogQuotaType.destination_storage && isSizeBacklogExceeded()) {
                    log.debug()
                            .attr("name", this.getName())
                            .attr("producerName", producerName)
                            .log("Size backlog quota exceeded. Cannot create producer");
                    return FutureUtil.failedFuture(new TopicBacklogQuotaExceededException(retentionPolicy));
                }
                if (backlogQuotaType == BacklogQuotaType.message_age) {
                    return checkTimeBacklogExceeded(true).thenCompose(isExceeded -> {
                        if (isExceeded) {
                            log.debug()
                                    .attr("name", this.getName())
                                    .attr("producerName", producerName)
                                    .log("Time backlog quota exceeded. Cannot create producer");
                            return FutureUtil.failedFuture(new TopicBacklogQuotaExceededException(retentionPolicy));
                        } else {
                            return CompletableFuture.completedFuture(null);
                        }
                    });
                }
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * @return determine if backlog quota enforcement needs to be done for topic based on size limit
     */
    public boolean isSizeBacklogExceeded() {
        long backlogQuotaLimitInBytes = getBacklogQuota(BacklogQuotaType.destination_storage).getLimitSize();
        if (backlogQuotaLimitInBytes < 0) {
            return false;
        }

        // check if backlog exceeded quota
        long storageSize = getBacklogSize();
        log.debug()
                .attr("storageSize", storageSize)
                .attr("backlogQuotaLimitInBytes", backlogQuotaLimitInBytes)
                .log("Checked storage size against backlog quota limit");

        return (storageSize >= backlogQuotaLimitInBytes);
    }

    @Override
    public long getBestEffortOldestUnacknowledgedMessageAgeSeconds() {
        if (oldestPositionInfo == null) {
            return -1;
        } else {
            return TimeUnit.MILLISECONDS.toSeconds(
                    Clock.systemUTC().millis() - oldestPositionInfo.getPositionPublishTimestampInMillis());
        }
    }

    long getBestEffortOldestUnacknowledgedMessageAgeSeconds(String subscriptionName) {
        if (!brokerService.pulsar().getConfiguration().isExposeSubscriptionBacklogAgeInPrometheus()) {
            return -1;
        }
        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        if (positionInfos == null) {
            return -1;
        }
        OldestPositionInfo positionInfo = positionInfos.get(subscriptionName);
        if (positionInfo == null) {
            return -1;
        } else {
            return TimeUnit.MILLISECONDS.toSeconds(
                    Clock.systemUTC().millis() - positionInfo.getPositionPublishTimestampInMillis());
        }
    }

    private Map<String, OldestPositionInfo> getSubscriptionOldestPositionInfos() {
        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        if (positionInfos == null) {
            synchronized (this) {
                positionInfos = subscriptionOldestPositionInfos;
                if (positionInfos == null) {
                    positionInfos = new ConcurrentHashMap<>();
                    subscriptionOldestPositionInfos = positionInfos;
                }
            }
        }
        return positionInfos;
    }

    private void clearSubscriptionOldestPositionInfos() {
        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        if (positionInfos != null) {
            positionInfos.clear();
        }
    }

    private void updateResultIfNewer(OldestPositionInfo updatedResult) {
        TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER.updateAndGet(this,
                existingResult -> {
                    if (existingResult == null
                            || ManagedCursorContainer.DataVersion.compareVersions(
                                    updatedResult.getDataVersion(), existingResult.getDataVersion()) > 0) {
                        return updatedResult;
                    } else {
                        return existingResult;
                    }
                });

    }

    private void updateSubscriptionResultIfNewer(String subscriptionName, OldestPositionInfo updatedResult) {
        getSubscriptionOldestPositionInfos().compute(subscriptionName,
                (__, existingResult) -> {
                    if (existingResult == null
                            || ManagedCursorContainer.DataVersion.compareVersions(
                                    updatedResult.getDataVersion(), existingResult.getDataVersion()) > 0) {
                        return updatedResult;
                    } else {
                        return existingResult;
                    }
                });
    }

    private void clearSubscriptionResultIfNewer(String subscriptionName, long dataVersion) {
        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        if (positionInfos == null) {
            return;
        }
        positionInfos.computeIfPresent(subscriptionName,
                (__, existingResult) ->
                        ManagedCursorContainer.DataVersion.compareVersions(
                                dataVersion, existingResult.getDataVersion()) >= 0 ? null : existingResult);
    }

    private boolean isSubscriptionOldPositionInfoReusable(String subscriptionName, Position markDeletePosition) {
        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        OldestPositionInfo positionInfo = positionInfos == null ? null : positionInfos.get(subscriptionName);
        return positionInfo != null
                && markDeletePosition.compareTo(positionInfo.getOldestCursorMarkDeletePosition()) == 0
                && markDeletePosition.compareTo(ledger.getFirstPosition()) >= 0;
    }

    private CompletableFuture<Void> updateSubscriptionOldPositionInfos(ManagedCursorContainer managedCursorContainer,
                                                                       boolean preciseTimeBasedBacklogQuotaCheck) {
        Set<String> activeSubscriptionNames = ConcurrentHashMap.newKeySet();
        Set<String> failedSubscriptionNames = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        CursorInfo oldestCursorInfo = managedCursorContainer.getCursorWithOldestPosition();
        long dataVersion = oldestCursorInfo == null ? 0 : oldestCursorInfo.getVersion();

        for (Map.Entry<String, PersistentSubscription> subscriptionEntry : subscriptions.entrySet()) {
            String subscriptionName = subscriptionEntry.getKey();
            PersistentSubscription subscription = subscriptionEntry.getValue();
            ManagedCursor cursor = subscription.getCursor();
            if (!cursor.isDurable()) {
                clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                continue;
            }
            activeSubscriptionNames.add(subscriptionName);
            Position markDeletePosition = cursor.getMarkDeletedPosition();
            if (markDeletePosition == null) {
                clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                continue;
            }
            if (isSubscriptionOldPositionInfoReusable(subscriptionName, markDeletePosition)) {
                continue;
            }
            if (!cursor.hasBacklog(preciseTimeBasedBacklogQuotaCheck)) {
                clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                continue;
            }

            if (preciseTimeBasedBacklogQuotaCheck) {
                futures.add(updateSubscriptionOldPositionInfoPrecise(
                        subscriptionName, subscription, cursor, markDeletePosition, dataVersion,
                        failedSubscriptionNames, preciseTimeBasedBacklogQuotaCheck));
            } else {
                try {
                    EstimateTimeBasedBacklogQuotaCheckResult checkResult =
                            estimatedTimeBasedBacklogQuotaCheck(markDeletePosition);
                    if (checkResult.getEstimatedOldestUnacknowledgedMessageTimestamp() != null) {
                        updateSubscriptionResultIfNewer(subscriptionName,
                                new OldestPositionInfo(
                                        markDeletePosition,
                                        cursor.getName(),
                                        checkResult.getEstimatedOldestUnacknowledgedMessageTimestamp(),
                                        dataVersion));
                    } else {
                        clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failedSubscriptionNames.add(subscriptionName);
                    clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                    break;
                } catch (ExecutionException e) {
                    failedSubscriptionNames.add(subscriptionName);
                    clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                }
            }
        }

        Map<String, OldestPositionInfo> positionInfos = subscriptionOldestPositionInfos;
        if (positionInfos != null) {
            positionInfos.keySet().removeIf(subscriptionName -> !activeSubscriptionNames.contains(subscriptionName));
        }
        if (futures.isEmpty()) {
            logSubscriptionOldPositionInfoUpdateFailures(failedSubscriptionNames);
            return CompletableFuture.completedFuture(null);
        }
        return FutureUtil.waitForAll(futures)
                .thenRun(() -> logSubscriptionOldPositionInfoUpdateFailures(failedSubscriptionNames));
    }

    private void logSubscriptionOldPositionInfoUpdateFailures(Set<String> failedSubscriptionNames) {
        if (!failedSubscriptionNames.isEmpty()) {
            log.warn()
                    .attr("failedSubscriptionCount", failedSubscriptionNames.size())
                    .log("Failed to update subscription old position info for some subscriptions");
        }
    }

    private CompletableFuture<Void> updateSubscriptionOldPositionInfoPrecise(String subscriptionName,
                                                                             PersistentSubscription subscription,
                                                                             ManagedCursor cursor,
                                                                             Position markDeletePosition,
                                                                             long dataVersion,
                                                                             Set<String> failedSubscriptionNames,
                                                                             boolean preciseBacklogQuotaCheck) {
        Position position = ledger.getNextValidPosition(markDeletePosition);
        if (position.compareTo(ledger.getLastConfirmedEntry()) > 0) {
            clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Void> future = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    if (isSubscriptionOldPositionInfoReadResultStillValid(
                            subscriptionName, subscription, cursor, markDeletePosition, dataVersion,
                            preciseBacklogQuotaCheck)) {
                        updateSubscriptionResultIfNewer(subscriptionName,
                                new OldestPositionInfo(
                                        markDeletePosition,
                                        cursor.getName(),
                                        entry.getEntryTimestamp(),
                                        dataVersion));
                    }
                    future.complete(null);
                } catch (Exception e) {
                    failedSubscriptionNames.add(subscriptionName);
                    clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                    future.complete(null);
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                failedSubscriptionNames.add(subscriptionName);
                clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
                future.complete(null);
            }
        }, null);
        return future;
    }

    private boolean isSubscriptionOldPositionInfoReadResultStillValid(String subscriptionName,
                                                                      PersistentSubscription subscription,
                                                                      ManagedCursor cursor,
                                                                      Position markDeletePosition,
                                                                      long dataVersion,
                                                                      boolean preciseTimeBasedBacklogQuotaCheck) {
        PersistentSubscription currentSubscription = subscriptions.get(subscriptionName);
        if (currentSubscription != subscription || currentSubscription.getCursor() != cursor) {
            clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
            return false;
        }
        Position currentMarkDeletePosition = cursor.getMarkDeletedPosition();
        if (currentMarkDeletePosition == null) {
            clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
            return false;
        }
        if (currentMarkDeletePosition.compareTo(markDeletePosition) != 0) {
            clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
            return false;
        }
        if (!cursor.hasBacklog(preciseTimeBasedBacklogQuotaCheck)) {
            clearSubscriptionResultIfNewer(subscriptionName, dataVersion);
            return false;
        }
        return true;
    }

    public CompletableFuture<Void> updateSubscriptionOldPositionInfo() {
        if (!brokerService.pulsar().getConfiguration().isExposeSubscriptionBacklogAgeInPrometheus()) {
            clearSubscriptionOldestPositionInfos();
            return CompletableFuture.completedFuture(null);
        }

        if (!(ledger.getCursors() instanceof ManagedCursorContainer managedCursorContainer)) {
            // TODO: support this method with a customized managed ledger implementation
            return CompletableFuture.completedFuture(null);
        }

        boolean preciseTimeBasedBacklogQuotaCheck =
                brokerService.pulsar().getConfiguration().isPreciseTimeBasedBacklogQuotaCheck();
        if (!hasBacklogs(preciseTimeBasedBacklogQuotaCheck)) {
            clearSubscriptionOldestPositionInfos();
            return CompletableFuture.completedFuture(null);
        }
        return updateSubscriptionOldPositionInfos(managedCursorContainer, preciseTimeBasedBacklogQuotaCheck);
    }

    public CompletableFuture<Void> updateOldPositionInfo() {
        TopicName topicName = TopicName.get(getName());

        if (!(ledger.getCursors() instanceof ManagedCursorContainer managedCursorContainer)) {
            // TODO: support this method with a customized managed ledger implementation
            return CompletableFuture.completedFuture(null);
        }

        boolean preciseTimeBasedBacklogQuotaCheck =
                brokerService.pulsar().getConfiguration().isPreciseTimeBasedBacklogQuotaCheck();
        if (!hasBacklogs(preciseTimeBasedBacklogQuotaCheck)) {
            log.debug("No backlog. Update old position info is null");
            TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER.set(this, null);
            return CompletableFuture.completedFuture(null);
        }

        // If the oldest-cursor heap has no durable cursor, there is no topic-level oldest backlog position.
        CursorInfo oldestMarkDeleteCursorInfo = managedCursorContainer.getCursorWithOldestPosition();
        if (oldestMarkDeleteCursorInfo == null || oldestMarkDeleteCursorInfo.getPosition() == null) {
            log.debug("No durable cursor found. Update old position info is null");
            TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER.set(this, null);
            return CompletableFuture.completedFuture(null);
        }

        Position oldestMarkDeletePosition = oldestMarkDeleteCursorInfo.getPosition();
        OldestPositionInfo lastOldestPositionInfo = oldestPositionInfo;
        if (lastOldestPositionInfo != null
            && oldestMarkDeletePosition.compareTo(lastOldestPositionInfo.getOldestCursorMarkDeletePosition()) == 0
            && oldestMarkDeletePosition.compareTo(ledger.getFirstPosition()) >= 0) {
            // Same position, but the cursor causing it has changed?
            if (!lastOldestPositionInfo.getCursorName().equals(oldestMarkDeleteCursorInfo.getCursor().getName())) {
                updateResultIfNewer(new OldestPositionInfo(
                        lastOldestPositionInfo.getOldestCursorMarkDeletePosition(),
                        oldestMarkDeleteCursorInfo.getCursor().getName(),
                        lastOldestPositionInfo.getPositionPublishTimestampInMillis(),
                        oldestMarkDeleteCursorInfo.getVersion()));
                log.debug()
                        .attr("oldestMarkDeletePosition", oldestMarkDeletePosition)
                        .attr("cursorName", lastOldestPositionInfo.getCursorName())
                        .attr("name", oldestMarkDeleteCursorInfo.getCursor().getName())
                        .log("Updating cached old position info, " + "since cursor causing it has changed from to");
            }
            return CompletableFuture.completedFuture(null);
        }
        if (preciseTimeBasedBacklogQuotaCheck) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            // Check if first unconsumed message(first message after mark delete position)
            // for slowest cursor's has expired.
            Position position = ledger.getNextValidPosition(oldestMarkDeletePosition);
            ledger.asyncReadEntry(position,
                    new AsyncCallbacks.ReadEntryCallback() {
                        @Override
                        public void readEntryComplete(Entry entry, Object ctx) {
                            try {
                                long entryTimestamp = entry.getEntryTimestamp();
                                updateResultIfNewer(
                                        new OldestPositionInfo(
                                                oldestMarkDeleteCursorInfo.getPosition(),
                                                oldestMarkDeleteCursorInfo.getCursor().getName(),
                                                entryTimestamp,
                                                oldestMarkDeleteCursorInfo.getVersion()));
                                log.debug()
                                        .attr("name", oldestMarkDeleteCursorInfo.getCursor().getName())
                                        .attr("position", position)
                                        .attr("oldestMarkDeletePosition", oldestMarkDeletePosition)
                                        .attr("entryTimestamp", entryTimestamp)
                                        .log("Precise based update oldest position info. "
                                                + "Oldest unacked entry read from BK. "
                                                + "Oldest entry in cursor's backlog:. "
                                                        + "Oldest mark-delete position:. "
                                                        + "EntryTimestamp");
                                future.complete(null);
                            } catch (Exception e) {
                                log.error()
                                        .exceptionMessage(e)
                                        .log("Error deserializing message for update old position");
                                future.completeExceptionally(e);
                            } finally {
                                entry.release();
                            }
                        }

                        @Override
                        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                            log.error()
                                    .exceptionMessage(exception)
                                    .log("Error reading entry for precise update old position");
                            future.completeExceptionally(exception);
                        }
                    }, null);
            return future;
        } else {
            try {
                EstimateTimeBasedBacklogQuotaCheckResult checkResult =
                        estimatedTimeBasedBacklogQuotaCheck(oldestMarkDeletePosition);
                if (checkResult.getEstimatedOldestUnacknowledgedMessageTimestamp() != null) {
                    updateResultIfNewer(
                            new OldestPositionInfo(
                                    oldestMarkDeleteCursorInfo.getPosition(),
                                    oldestMarkDeleteCursorInfo.getCursor().getName(),
                                    checkResult.getEstimatedOldestUnacknowledgedMessageTimestamp(),
                                    oldestMarkDeleteCursorInfo.getVersion()));
                } else {
                    TIME_BASED_BACKLOG_QUOTA_CHECK_RESULT_UPDATER.set(this, null);
                }

                return CompletableFuture.completedFuture(null);
            } catch (Exception e) {
                log.error().exceptionMessage(e)
                        .log("Error reading entry for update old position");
                return CompletableFuture.failedFuture(e);
            }
        }
    }

    /**
     * @return determine if backlog quota enforcement needs to be done for topic based on time limit
     */
    public CompletableFuture<Boolean> checkTimeBacklogExceeded(boolean shouldUpdateOldPositionInfo) {
        TopicName topicName = TopicName.get(getName());
        int backlogQuotaLimitInSecond = getBacklogQuota(BacklogQuotaType.message_age).getLimitTime();

        log.debug()
                .attr("backlogQuotaLimitInSecond", backlogQuotaLimitInSecond)
                .log("Time backlog quota =. Checking if exceeded.");
        CompletableFuture<Void> updateFuture = shouldUpdateOldPositionInfo ? updateOldPositionInfo()
                : CompletableFuture.completedFuture(null);
        return updateFuture.thenCompose(__ -> {
            if (backlogQuotaLimitInSecond <= 0) {
                return CompletableFuture.completedFuture(false);
            }
            if (oldestPositionInfo == null) {
                return CompletableFuture.completedFuture(false);
            }
            long entryTimestamp = oldestPositionInfo.getPositionPublishTimestampInMillis();
            boolean expired = MessageImpl.isEntryExpired(backlogQuotaLimitInSecond, entryTimestamp);
            return CompletableFuture.completedFuture(expired);
        }).exceptionally(e -> {
            log.error().exceptionMessage(e)
                    .log("Error checking time backlog exceeded");
            return false;
        });
    }

    @VisibleForTesting
    EstimateTimeBasedBacklogQuotaCheckResult estimatedTimeBasedBacklogQuotaCheck(
            Position markDeletePosition)
            throws ExecutionException, InterruptedException {
        int backlogQuotaLimitInSecond = getBacklogQuota(BacklogQuotaType.message_age).getLimitTime();

        // The ledger timestamp is only known when ledger is closed, hence when the mark-delete
        // is at active ledger (open) we can't estimate it.
        if (ledger.getLedgersInfo().lastKey().equals(markDeletePosition.getLedgerId())) {
            return new EstimateTimeBasedBacklogQuotaCheckResult(false, null);
        }

        ManagedLedgerInfo.LedgerInfo
                markDeletePositionLedgerInfo = ledger.getLedgerInfo(markDeletePosition.getLedgerId()).get();

        // If markDeletePositionLedgerInfo is null (ledger no longer exists due to retention/cleanup),
        // use the next valid position instead to get a meaningful timestamp
        if (markDeletePositionLedgerInfo == null) {
            Position nextValidPosition = ledger.getNextValidPosition(markDeletePosition);
            markDeletePositionLedgerInfo = ledger.getLedgerInfo(nextValidPosition.getLedgerId()).get();
            markDeletePosition = nextValidPosition;
        }

        ManagedLedgerInfo.LedgerInfo positionToCheckLedgerInfo =
                markDeletePositionLedgerInfo;

        // if the mark-delete position is the last entry it means all entries for
        // that ledger are acknowledged
        if (markDeletePositionLedgerInfo != null
                && (markDeletePosition.getEntryId() == markDeletePositionLedgerInfo.getEntries() - 1)) {
            Position positionToCheck = ledger.getNextValidPosition(markDeletePosition);
            positionToCheckLedgerInfo = ledger.getLedgerInfo(positionToCheck.getLedgerId()).get();
        }

        if (positionToCheckLedgerInfo != null
                && positionToCheckLedgerInfo.hasTimestamp()
                && positionToCheckLedgerInfo.getTimestamp() > 0) {
            long estimateMsgAgeMs = clock.millis() - positionToCheckLedgerInfo.getTimestamp();
            boolean shouldTruncateBacklog = estimateMsgAgeMs > SECONDS.toMillis(backlogQuotaLimitInSecond);
            log.debug()
                    .attr("arg0", backlogQuotaLimitInSecond * 1000)
                    .attr("estimateMsgAgeMs", estimateMsgAgeMs)
                    .log("Time based backlog quota exceeded, quota[ms], age of ledger "
                            + "slowest cursor currently on[ms]");

            return new EstimateTimeBasedBacklogQuotaCheckResult(
                    shouldTruncateBacklog,
                    positionToCheckLedgerInfo.getTimestamp());
        } else {
            return new EstimateTimeBasedBacklogQuotaCheckResult(false, null);
        }
    }

    @Override
    public boolean isReplicated() {
        return !replicators.isEmpty();
    }

    @Override
    public boolean isShadowReplicated() {
        return !shadowReplicators.isEmpty();
    }

    public CompletableFuture<MessageId> terminate() {
        CompletableFuture<MessageId> future = new CompletableFuture<>();
        ledger.asyncTerminate(new TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                producers.values().forEach(Producer::disconnect);
                subscriptions.forEach((name, sub) -> sub.topicTerminated());

                Position lastPosition = lastCommittedPosition;
                MessageId messageId = new MessageIdImpl(lastPosition.getLedgerId(), lastPosition.getEntryId(), -1);

                log.info().attr("messageId", messageId).log("Topic terminated at");
                brokerService.onTopicTerminated(PersistentTopic.this);
                future.complete(messageId);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);

        return future;
    }

    private boolean isPastExpiryThreshold(int messageTTLInSeconds, long entryTimestamp) {
        int thresholdSeconds = (int) (messageTTLInSeconds * MESSAGE_EXPIRY_THRESHOLD);
        return thresholdSeconds != 0 && entryTimestamp < clock.millis() - TimeUnit.SECONDS.toMillis(thresholdSeconds);
    }

    public boolean isOldestMessageExpired(ManagedCursor cursor, int messageTTLInSeconds) {
        Entry entry = null;
        boolean isOldestMessageExpired = false;
        try {
            entry = cursor.getNthEntry(1, IndividualDeletedEntries.Include);
            if (entry != null) {
                isOldestMessageExpired = isPastExpiryThreshold(messageTTLInSeconds, entry.getEntryTimestamp());
            }
        } catch (Exception e) {
            if (brokerService.pulsar().getConfiguration().isAutoSkipNonRecoverableData()
                    && e instanceof NonRecoverableLedgerException) {
                // NonRecoverableLedgerException means the ledger or entry can't be read anymore.
                // if AutoSkipNonRecoverableData is set to true, just return true here.
                return true;
            } else {
                log.warn()
                        .attr("value", cursor.toString())
                        .exception(e)
                        .log("Error while getting the oldest message");
            }
        } finally {
            if (entry != null) {
                entry.release();
            }
        }

        return isOldestMessageExpired;
    }

    public CompletableFuture<Boolean> isOldestMessageExpiredAsync(ManagedCursor cursor, int messageTTLInSeconds) {
        CompletableFuture<Boolean> res = new CompletableFuture<>();
        cursor.asyncGetNthEntry(1, IndividualDeletedEntries.Include, new AsyncCallbacks.ReadEntryCallback() {

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    res.complete(isPastExpiryThreshold(messageTTLInSeconds, entry.getEntryTimestamp()));
                } catch (Exception e) {
                    log.warn()
                            .attr("value", cursor.toString())
                            .exception(e)
                            .log("Error while getting the oldest message");
                    res.complete(false);
                } finally {
                    if (entry != null) {
                        entry.release();
                    }
                }

            }

            @Override
            public void readEntryFailed(ManagedLedgerException e, Object ctx) {
                if (brokerService.pulsar().getConfiguration().isAutoSkipNonRecoverableData()
                        && e instanceof NonRecoverableLedgerException) {
                    // NonRecoverableLedgerException means the ledger or entry can't be read anymore.
                    // if AutoSkipNonRecoverableData is set to true, just return true here.
                    res.complete(true);
                } else {
                    log.warn()
                            .attr("value", cursor.toString())
                            .exception(e)
                            .log("Error while getting the oldest message");
                    res.complete(false);
                }
            }
        }, null);
        return res;
    }

    /**
     * Clears backlog for all cursors in the topic.
     *
     * @return
     */
    public CompletableFuture<Void> clearBacklog() {
        log.info("Clearing backlog on all cursors in the topic.");
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        List<String> cursors = new ArrayList<>(getSubscriptions().keySet());
        cursors.remove(COMPACTION_SUBSCRIPTION);
        cursors.addAll(getReplicators().keySet());
        cursors.addAll(getShadowReplicators().keySet());
        for (String cursor : cursors) {
            futures.add(clearBacklog(cursor));
        }
        return FutureUtil.waitForAll(futures);
    }

    /**
     * Clears backlog for a given cursor in the topic.
     * <p>
     * Note: For a replication cursor, just provide the remote cluster name
     * </p>
     *
     * @param cursorName
     * @return
     */
    public CompletableFuture<Void> clearBacklog(String cursorName) {
        log.info().attr("cursorName", cursorName).log("Clearing backlog for cursor in the topic.");
        PersistentSubscription sub = getSubscription(cursorName);
        if (sub != null) {
            return sub.clearBacklog();
        }

        PersistentReplicator repl = (PersistentReplicator) getPersistentReplicator(cursorName);
        if (repl != null) {
            return repl.clearBacklog();
        }

        repl = (PersistentReplicator) shadowReplicators.get(cursorName);
        if (repl != null) {
            return repl.clearBacklog();
        }

        return FutureUtil.failedFuture(new BrokerServiceException("Cursor not found"));
    }

    @Override
    public Optional<DispatchRateLimiter> getDispatchRateLimiter() {
        return this.dispatchRateLimiter;
    }

    @Override
    public Optional<DispatchRateLimiter> getBrokerDispatchRateLimiter() {
        return Optional.ofNullable(this.brokerService.getBrokerDispatchRateLimiter());
    }

    public Optional<SubscribeRateLimiter> getSubscribeRateLimiter() {
        return this.subscribeRateLimiter;
    }

    public long getLastPublishedSequenceId(String producerName) {
        return messageDeduplication.getLastPublishedSequenceId(producerName);
    }

    @Override
    public Position getLastPosition() {
        return ledger.getLastConfirmedEntry();
    }

    @Override
    public CompletableFuture<Position> getLastDispatchablePosition() {
        Position cachedPosition = lastDispatchablePosition;
        if (cachedPosition != null) {
            return CompletableFuture.completedFuture(cachedPosition);
        }
        // Do not let a lookup started before an invalidation repopulate the cache with a stale value.
        long positionVersion = lastDispatchablePositionVersion.get();
        Position lastPosition;
        if (transactionBuffer instanceof TransactionBufferDisable) {
            lastPosition = getLastPosition();
        } else {
            lastPosition = getMaxReadPosition();
        }
        return ledger.getLastDispatchablePosition(entry -> {
            MessageMetadata md = entry.getMessageMetadata();
            if (md == null) {
                md = Commands.parseMessageMetadata(entry.getDataBuffer());
            }
            // If a messages has marker will filter by AbstractBaseDispatcher.filterEntriesForConsumer
            if (Markers.isServerOnlyMarker(md)) {
                return false;
            } else if (md.hasTxnidMostBits() && md.hasTxnidLeastBits()) {
                // Filter-out transaction aborted messages.
                TxnID txnID = new TxnID(md.getTxnidMostBits(), md.getTxnidLeastBits());
                return !isTxnAborted(txnID, entry.getPosition());
            }
            return true;
        }, lastPosition).thenApply(position -> {
            // Update lastDispatchablePosition to the given position if it was not invalidated meanwhile.
            updateLastDispatchablePosition(position, positionVersion);
            return position;
        });
    }

    /**
     * Update lastDispatchablePosition if the given position is greater than the lastDispatchablePosition.
     *
     * @param position
     */
    public synchronized void updateLastDispatchablePosition(Position position) {
        // Update lastDispatchablePosition to null if the position is null, fallback to
        // ManagedLedgerImplUtils#asyncGetLastValidPosition
        if (position == null) {
            lastDispatchablePositionVersion.incrementAndGet();
            lastDispatchablePosition = null;
            return;
        }
        updateLastDispatchablePositionLocked(position);
    }

    private synchronized void updateLastDispatchablePosition(Position position, long expectedVersion) {
        if (expectedVersion != lastDispatchablePositionVersion.get()) {
            return;
        }
        updateLastDispatchablePositionLocked(position);
    }

    private void updateLastDispatchablePositionLocked(Position position) {
        // If the position is greater than the maxReadPosition, ignore
        if (position.compareTo(getMaxReadPosition()) > 0) {
            return;
        }
        // If the lastDispatchablePosition is null, set it to the position
        if (lastDispatchablePosition == null) {
            lastDispatchablePosition = position;
            return;
        }
        // If the position is greater than the lastDispatchablePosition, update it
        if (position.compareTo(lastDispatchablePosition) > 0) {
            lastDispatchablePosition = position;
        }
    }

    @Override
    public CompletableFuture<MessageId> getLastMessageId() {
        CompletableFuture<MessageId> completableFuture = new CompletableFuture<>();
        Position position = ledger.getLastConfirmedEntry();
        String name = getName();
        int partitionIndex = TopicName.getPartitionIndex(name);
        log.debug()
                .attr("name", name)
                .attr("partitionIndex", partitionIndex)
                .attr("position", position)
                .log("getLastMessageId, partitionIndex, position");
        if (position.getEntryId() == -1) {
            completableFuture
                    .complete(new MessageIdImpl(position.getLedgerId(), position.getEntryId(), partitionIndex));
            return completableFuture;
        }

        if (!ledger.getLedgersInfo().containsKey(position.getLedgerId())) {
            completableFuture
                    .complete(MessageId.earliest);
            return completableFuture;
        }
        ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    MessageMetadata metadata = entry.getMessageMetadata();
                    if (metadata == null) {
                        metadata = Commands.parseMessageMetadata(entry.getDataBuffer());
                    }
                    if (metadata.hasNumMessagesInBatch()) {
                        completableFuture.complete(new BatchMessageIdImpl(position.getLedgerId(), position.getEntryId(),
                                partitionIndex, metadata.getNumMessagesInBatch() - 1));
                    } else {
                        completableFuture
                                .complete(new MessageIdImpl(position.getLedgerId(), position.getEntryId(),
                                        partitionIndex));
                    }
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                completableFuture.completeExceptionally(exception);
            }
        }, null);
        return completableFuture;
    }

    public synchronized CompletableFuture<Void> triggerCompactionWithCheckHasMoreMessages() {
        return getLastDispatchablePosition().thenCombine(topicCompactionService.getLastCompactedPosition(),
            (lastDispatchablePosition, lastCompactedPosition) -> {
                if (lastDispatchablePosition == null) {
                    lastDispatchablePosition = PositionFactory.EARLIEST;
                }
                return lastCompactedPosition == null || lastDispatchablePosition.compareTo(lastCompactedPosition) > 0;
            }).thenAccept(hasMoreMessagesToBeCompacted -> {
            if (!hasMoreMessagesToBeCompacted) {
                log.info("No more messages to compact, skip triggering compaction");
                return;
            }
            try {
                triggerCompaction();
            } catch (PulsarServerException | AlreadyRunningException e) {
                throw new CompletionException(e);
            }
        }).whenComplete((__, ex) -> {
            if (ex != null) {
                ex = FutureUtil.unwrapCompletionException(ex);
                log.error().exception(ex).log("Trigger Compaction failure.");
            }
        });
    }

    @SuppressWarnings("unchecked")
    public synchronized void triggerCompaction()
            throws PulsarServerException, AlreadyRunningException {
        if (currentCompaction.isDone()) {
            if (!lock.readLock().tryLock()) {
                log.info("Conflict topic-close, topic-delete, skip triggering compaction");
                return;
            }
            try {
                if (isClosingOrDeleting) {
                    log.info("Topic is closing or deleting, skip triggering compaction");
                    return;
                }
                if (disablingCompaction.get()) {
                    log.info("Compaction is disabling, skip triggering compaction");
                    return;
                }

                if (strategicCompactionMap.containsKey(topic)) {
                    currentCompaction = brokerService.pulsar().getStrategicCompactor()
                            .compact(topic, strategicCompactionMap.get(topic));
                } else {
                    currentCompaction = topicCompactionService.compact().thenApply(x -> null);
                }
            } finally {
                lock.readLock().unlock();
            }
            currentCompaction.whenComplete((ignore, ex) -> {
                if (ex != null) {
                    log.warn().exception(ex).log("Compaction failure.");
                }
            });
        } else {
            throw new AlreadyRunningException("Compaction already in progress");
        }
    }

    public synchronized LongRunningProcessStatus compactionStatus() {
        final CompletableFuture<Long> current;
        synchronized (this) {
            current = currentCompaction;
        }
        if (!current.isDone()) {
            return LongRunningProcessStatus.forStatus(LongRunningProcessStatus.Status.RUNNING);
        } else {
            try {
                if (Objects.equals(current.join(), COMPACTION_NEVER_RUN)) {
                    return LongRunningProcessStatus.forStatus(LongRunningProcessStatus.Status.NOT_RUN);
                } else {
                    return LongRunningProcessStatus.forStatus(LongRunningProcessStatus.Status.SUCCESS);
                }
            } catch (CancellationException | CompletionException e) {
                return LongRunningProcessStatus.forError(e.getMessage());
            }
        }
    }

    public synchronized void triggerOffload(MessageIdImpl messageId) throws AlreadyRunningException {
        if (currentOffload.isDone()) {
            CompletableFuture<MessageIdImpl> promise = currentOffload = new CompletableFuture<>();
            log.info().attr("messageId", messageId).log("Starting offload operation at messageId");
            getManagedLedger().asyncOffloadPrefix(
                    PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId()),
                    new OffloadCallback() {
                        @Override
                        public void offloadComplete(Position pos, Object ctx) {
                            Position impl = pos;
                            log.info()
                                    .attr("messageId", messageId)
                                    .log("Completed successfully offload operation at messageId");
                            promise.complete(new MessageIdImpl(impl.getLedgerId(), impl.getEntryId(), -1));
                        }

                        @Override
                        public void offloadFailed(ManagedLedgerException exception, Object ctx) {
                            log.warn()
                                    .attr("messageId", messageId)
                                    .exception(exception)
                                    .log("Failed offload operation at messageId");
                            promise.completeExceptionally(exception);
                        }
                    }, null);
        } else {
            throw new AlreadyRunningException("Offload already in progress");
        }
    }

    public synchronized OffloadProcessStatus offloadStatus() {
        if (!currentOffload.isDone()) {
            return OffloadProcessStatus.forStatus(LongRunningProcessStatus.Status.RUNNING);
        } else {
            try {
                if (currentOffload.join() == MessageId.earliest) {
                    return OffloadProcessStatus.forStatus(LongRunningProcessStatus.Status.NOT_RUN);
                } else {
                    return OffloadProcessStatus.forSuccess(currentOffload.join());
                }
            } catch (CancellationException | CompletionException e) {
                log.warn("Failed to offload");
                return OffloadProcessStatus.forError(e.getMessage());
            }
        }
    }
    @Override
    public CompletableFuture<Void> addSchemaIfIdleOrCheckCompatible(SchemaData schema) {
        return hasSchema().thenCompose((hasSchema) -> {
            int numActiveConsumersWithoutAutoSchema = subscriptions.values().stream()
                    .mapToInt(subscription -> subscription.getConsumers().stream()
                            .filter(consumer -> consumer.getSchemaType() != SchemaType.AUTO_CONSUME)
                            .toList().size())
                    .sum();
            if (hasSchema
                    || (userCreatedProducerCount > 0)
                    || (numActiveConsumersWithoutAutoSchema != 0)
                    || (ledger.getTotalSize() != 0)) {
                return checkSchemaCompatibleForConsumer(schema)
                        .exceptionally(ex -> {
                            Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                            if (realCause instanceof NotExistSchemaException) {
                                throw FutureUtil.wrapToCompletionException(
                                        new IncompatibleSchemaException("Failed to add schema to an active topic"
                                                + " with empty(BYTES) schema: new schema type " + schema.getType()));
                            }
                            throw FutureUtil.wrapToCompletionException(realCause);
                        });
            } else {
                return addSchema(schema).thenCompose(schemaVersion ->
                        CompletableFuture.completedFuture(null));
            }
        });
    }

    public synchronized void checkReplicatedSubscriptionControllerState() {
        AtomicBoolean shouldBeEnabled = new AtomicBoolean(false);
        subscriptions.forEach((name, subscription) -> {
            if (subscription.isReplicated()) {
                shouldBeEnabled.set(true);
            }
        });

        if (!shouldBeEnabled.get()) {
            log.debug("There are no replicated subscriptions on the topic");
        }

        checkReplicatedSubscriptionControllerState(shouldBeEnabled.get());
    }

    private synchronized void checkReplicatedSubscriptionControllerState(boolean shouldBeEnabled) {
        if (shadowSourceTopic != null) {
            // A shadow ledger only accepts entries with a source position. Local snapshot markers have none.
            return;
        }
        if (shouldBeEnabled && TopicName.get(topic).isSegment()) {
            // The segment DAG of a scalable topic is independent per cluster, so no remote cluster can answer a
            // snapshot request for a segment. Replicated subscriptions of scalable topics need a mechanism of their
            // own; until it exists, a segment must not enable the controller, which would keep writing snapshot
            // request markers into it. The replication clusters below come from the namespace, so they cannot tell.
            log.debug("Skip enabling replicated subscriptions controller on a scalable topic segment");
            return;
        }
        boolean isCurrentlyEnabled = replicatedSubscriptionsController.isPresent();
        boolean isEnableReplicatedSubscriptions =
                brokerService.pulsar().getConfiguration().isEnableReplicatedSubscriptions();
        boolean replicationEnabled = this.topicPolicies.getReplicationClusters().get().size() > 1;

        if (shouldBeEnabled && !isCurrentlyEnabled && isEnableReplicatedSubscriptions && replicationEnabled) {
            log.info("Enabling replicated subscriptions controller");
            // Force the new controller's first snapshot to cover messages published before it was enabled.
            // Seed before construction because the controller schedules its first snapshot from its constructor.
            seedMaxReadPositionMovedForwardTimestamp();
            replicatedSubscriptionsController = Optional.of(new ReplicatedSubscriptionsController(this,
                    brokerService.pulsar().getConfiguration().getClusterName()));
            // Cover a max-read-position advance racing with construction, before the controller became visible.
            seedMaxReadPositionMovedForwardTimestamp();
        } else if (isCurrentlyEnabled && (!shouldBeEnabled || !isEnableReplicatedSubscriptions
                || !replicationEnabled)) {
            log.info("Disabled replicated subscriptions controller");
            replicatedSubscriptionsController.ifPresent(ReplicatedSubscriptionsController::close);
            replicatedSubscriptionsController = Optional.empty();
        }
    }

    void receivedReplicatedSubscriptionMarker(Position position, int markerType, ByteBuf payload) {
        if (shadowSourceTopic != null) {
            // Markers read from the shared ledger belong to the source topic.
            return;
        }
        ReplicatedSubscriptionsController ctrl = replicatedSubscriptionsController.orElse(null);
        if (ctrl == null) {
            // Force to start the replication controller
            checkReplicatedSubscriptionControllerState(true /* shouldBeEnabled */);
            ctrl = replicatedSubscriptionsController.get();
        }

        ctrl.receivedReplicatedSubscriptionMarker(position, markerType, payload);
     }

    public Optional<ReplicatedSubscriptionsController> getReplicatedSubscriptionController() {
        return replicatedSubscriptionsController;
    }

    public TopicCompactionService getTopicCompactionService() {
        return this.topicCompactionService;
    }

    @Override
    public boolean isSystemTopic() {
        return false;
    }

    @Override
    public boolean isPersistent() {
        return true;
    }

    private synchronized void cancelFencedTopicMonitoringTask() {
        ScheduledFuture<?> monitoringTask = this.fencedTopicMonitoringTask;
        if (monitoringTask != null && !monitoringTask.isDone()) {
            monitoringTask.cancel(false);
        }
    }

    private synchronized void fence() {
        isFenced = true;
        ScheduledFuture<?> monitoringTask = this.fencedTopicMonitoringTask;
        if (monitoringTask == null || monitoringTask.isDone()) {
            final int timeout = brokerService.pulsar().getConfiguration().getTopicFencingTimeoutSeconds();
            if (timeout > 0) {
                this.fencedTopicMonitoringTask = brokerService.executor().schedule(this::closeFencedTopicForcefully,
                        timeout, SECONDS);
            }
        }
    }

    private synchronized void unfence() {
        isFenced = false;
        ledger.unfenceForInterceptorException();
        cancelFencedTopicMonitoringTask();
    }

    private void closeFencedTopicForcefully() {
        if (isFenced) {
            final int timeout = brokerService.pulsar().getConfiguration().getTopicFencingTimeoutSeconds();
            if (isClosingOrDeleting) {
                log.warn()
                        .attr("timeout", timeout)
                        .attr("get", pendingWriteOps.get())
                        .log("Topic remained fenced for seconds and is already closed (pendingWriteOps:)");
            } else {
                log.error()
                        .attr("timeout", timeout)
                        .attr("get", pendingWriteOps.get())
                        .log("Topic remained fenced for seconds, so close it (pendingWriteOps:)");
                close();
            }
        }
    }

    private void fenceTopicToCloseOrDelete() {
        isClosingOrDeleting = true;
        isFenced = true;
    }

    private void unfenceTopicToResume() {
        isFenced = false;
        isClosingOrDeleting = false;
        subscriptions.values().forEach(sub -> sub.resumeAfterFence());
        unfenceReplicatorsToResume();
    }

    private void unfenceReplicatorsToResume() {
        checkReplication();
        checkShadowReplication();
    }

    private void removeTerminatedReplicators(Map<String, Replicator> replicators) {
        Map<String, Replicator> terminatedReplicators = new HashMap<>();
        replicators.forEach((cluster, replicator) -> {
            if (replicator.isTerminated()) {
                terminatedReplicators.put(cluster, replicator);
            }
        });
        terminatedReplicators.entrySet().forEach(entry -> {
            replicators.remove(entry.getKey(), entry.getValue());
        });
    }

    public PublishTraceRule activePublishTraceRule() {
        while (true) {
            PublishTraceRule current = publishTraceRule;
            if (current == null) {
                return null;
            }
            PublishTraceRule active = current.active(System.currentTimeMillis());
            if (current == active) {
                return current;
            }
            if (TRACE_RULE.compareAndSet(this, current, active)) {
                refreshProducerTraceRules();
                return active;
            }
        }
    }

    public synchronized void applyBrokerTraceOnce(PublishTraceRule rule) {
        if (lastBrokerTraceCheck != rule && rule.active(System.currentTimeMillis()) != null) {
            lastBrokerTraceCheck = rule;
            startPublishTrace(rule);
        }
    }

    public Result startPublishTrace(PublishTraceRule requested) {
        if (getShadowSourceTopic().isPresent()) {
            return PublishTraceRule.unsupportedShadowTopic(topic);
        }
        while (true) {
            PublishTraceRule current = activePublishTraceRule();
            if (requested.expiresAt() <= System.currentTimeMillis()) {
                return Result.failed(topic, "The request deadline has passed", true);
            }
            if (current != null) {
                if (requested.scope() == Scope.BROKER || current.scope() == Scope.BROKER) {
                    return Result.failed(topic, "An active rule already covers this instance: " + current.scope(),
                            true);
                }
                if (requested.scope() == Scope.LOGICAL || current.matches(requested)) {
                    return current.result(topic, "retained");
                }
                if (current.scope() == Scope.EXACT) {
                    return Result.failed(topic, "An exact rule with different parameters is active", true);
                }
            }
            PublishTraceRule next = current == null ? requested : requested.overriding(current);
            if (TRACE_RULE.compareAndSet(this, current, next)) {
                refreshProducerTraceRules();
                if (next.scope() == Scope.BROKER) {
                    return next.result(topic, "started");
                }
                // A long-lived rule must not keep an unloaded topic alive.
                WeakReference<PersistentTopic> reference = new WeakReference<>(this);
                brokerService.pulsar().getExecutor().schedule(() -> {
                    PersistentTopic instance = reference.get();
                    if (instance != null && instance.publishTraceRule == next) {
                        instance.activePublishTraceRule();
                    }
                }, Math.max(0, next.expiresAt() - System.currentTimeMillis()), TimeUnit.MILLISECONDS);
                return next.result(topic, "started");
            }
        }
    }

    private void refreshProducerTraceRules() {
        for (Producer producer : getProducers().values()) {
            if (!(producer.getCnx() instanceof ServerCnx)) {
                continue;
            }
            try {
                producer.getCnx().execute(producer::refreshPublishTraceRule);
            } catch (RejectedExecutionException closed) {
                log.debug().exception(closed).log("Connection closed before publish trace rule refresh");
            }
        }
    }

    @Override
    public void publishTxnMessage(TxnID txnID, ByteBuf headersAndPayload, PublishContext publishContext) {
        // See publishMessage: capture the flag once, the (pooled) context may be recycled after completed() runs.
        boolean isMarkerMessage = publishContext.isMarkerMessage();
        pendingWriteOps.incrementAndGet();
        if (!isMarkerMessage) {
            pendingNonMarkerWriteOps.incrementAndGet();
        }

        if (isFenced) {
            publishContext.completed(new TopicFencedException("fenced"), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }
        if (isExceedMaximumMessageSize(headersAndPayload.readableBytes(), publishContext)) {
            publishContext.completed(new NotAllowedException("Exceed maximum message size"), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }
        if (isExceedMaximumDeliveryDelay(headersAndPayload)) {
            publishContext.completed(
                    new NotAllowedException(
                            String.format("Exceeds max allowed delivery delay of %s milliseconds",
                                    getDelayedDeliveryMaxDelayInMillis())), -1, -1);
            decrementPendingWriteOpsAndCheck(isMarkerMessage);
            return;
        }

        PublishTrace trace = publishContext.getPublishTrace();
        long dedupStart = PublishTrace.now(trace);
        MessageDeduplication.MessageDupStatus status =
                messageDeduplication.isDuplicate(publishContext, headersAndPayload);
        if (trace != null) {
            trace.dedup(dedupStart, status == MessageDeduplication.MessageDupStatus.Dup);
        }
        switch (status) {
            case NotDup:
                // Handle success and failure in a single stage so that an exception thrown while handling the
                // success can't complete the (recycled) publish context a second time as a failure.
                transactionBuffer.appendBufferToTxn(txnID, publishContext.getSequenceId(),
                                headersAndPayload, publishContext)
                        .handle((position, throwable) -> {
                            if (throwable != null) {
                                throwable = FutureUtil.unwrapCompletionException(throwable);
                                if (throwable instanceof NotAllowedException) {
                                    publishContext.completed((NotAllowedException) throwable, -1, -1);
                                    decrementPendingWriteOpsAndCheck(isMarkerMessage);
                                } else {
                                    addFailed(ManagedLedgerException.getManagedLedgerException(throwable),
                                            publishContext);
                                }
                                return null;
                            }
                            long topicStart = PublishTrace.now(trace);
                            // Message has been successfully persisted
                            observeReplicationBacklog(position);
                            try {
                                long persisted = PublishTrace.now(trace);
                                messageDeduplication.recordMessagePersisted(publishContext, position);
                                PublishTrace.finish(trace, Stage.RECORD_PERSISTED_DEDUPLICATION, persisted);
                                publishContext.setProperty("txn_id", txnID.toString());
                            } catch (Throwable t) {
                                // The publish context hasn't been completed yet, so it can still be failed once
                                addFailed(ManagedLedgerException.getManagedLedgerException(t), publishContext);
                                return null;
                            }
                            try {
                                PublishTrace.finish(trace, Stage.TOPIC_COMPLETE, topicStart);
                                publishContext.completed(null, position.getLedgerId(),
                                        position.getEntryId());
                            } finally {
                                decrementPendingWriteOpsAndCheck(isMarkerMessage);
                            }
                            return null;
                        })
                        .exceptionally(throwable -> {
                            // Only reached when the handler above throws; the publish context is not completed again.
                            log.warn().attr("txnId", txnID)
                                    .exception(throwable)
                                    .log("Failed to handle the result of appending a transactional message");
                            return null;
                        });
                break;
            case Dup:
                if (trace != null) {
                    trace.path(transactionBuffer.publishTracePath());
                }
                // Immediately acknowledge duplicated message
                publishContext.completed(null, -1, -1);
                decrementPendingWriteOpsAndCheck(isMarkerMessage);
                break;
            default:
                publishContext.completed(new MessageDeduplication.MessageDupUnknownException(
                        topic, publishContext.getProducerName()), -1, -1);
                decrementPendingWriteOpsAndCheck(isMarkerMessage);

        }

    }

    @Override
    public CompletableFuture<Void> endTxn(TxnID txnID, int txnAction, long lowWaterMark) {
        if (TxnAction.COMMIT_VALUE == txnAction) {
            return transactionBuffer.commitTxn(txnID, lowWaterMark);
        } else if (TxnAction.ABORT_VALUE == txnAction) {
            return transactionBuffer.abortTxn(txnID, lowWaterMark);
        } else {
            return FutureUtil.failedFuture(new NotAllowedException("Unsupported txnAction " + txnAction));
        }
    }

    @Override
    public CompletableFuture<Void> truncate() {
        return ledger.asyncTruncate();
    }

    public long getDelayedDeliveryTickTimeMillis() {
        return topicPolicies.getDelayedDeliveryTickTimeMillis().get();
    }

    public boolean isDelayedDeliveryEnabled() {
        return topicPolicies.getDelayedDeliveryEnabled().get();
    }

    public long getDelayedDeliveryMaxDelayInMillis() {
        return topicPolicies.getDelayedDeliveryMaxDelayInMillis().get();
    }

    public int getMaxUnackedMessagesOnSubscription() {
        return topicPolicies.getMaxUnackedMessagesOnSubscription().get();
    }

    public boolean isDispatcherPauseOnAckStatePersistentEnabled() {
        Boolean b = topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled().get();
        return b == null ? false : b.booleanValue();
    }

    @Override
    public void updateBrokerDispatchPauseOnAckStatePersistentEnabled() {
        super.updateBrokerDispatchPauseOnAckStatePersistentEnabled();
        // Trigger new read if subscriptions has been paused before.
        if (!topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled().get()) {
            getSubscriptions().forEach((sName, subscription) -> {
                if (subscription.getDispatcher() == null) {
                    return;
                }
                subscription.getDispatcher().checkAndResumeIfPaused();
            });
        }
    }

    @Override
    public void onUpdate(TopicPolicies policies) {
        log.debug().attr("policies", policies).log("Update topic policies");
        if (policies == null) {
            return;
        }
        // Update props.
        // The component "EntryFilters" is update in the method "updateTopicPolicy(data)".
        //   see more detail: https://github.com/apache/pulsar/pull/19364.
        updateTopicPolicy(policies);
        if (!policies.isGlobalPolicies()) {
            shadowTopics = policies.getShadowTopics();
        }
        checkReplicatedSubscriptionControllerState();

        // Apply policies for components(not contains the specified policies which only defined in namespace policies).
        FutureUtil.waitForAll(applyUpdatedTopicPolicies())
            .thenAccept(__ -> log.info("topic-level policies updated successfully"))
            .exceptionally(e -> {
                Throwable t = FutureUtil.unwrapCompletionException(e);
                log.error()

                        .exception(t)
                        .log("update topic-level policy error");
                return null;
            });
    }

    private void updateSubscriptionsDispatcherRateLimiter() {
        subscriptions.forEach((subName, sub) -> {
            Dispatcher dispatcher = sub.getDispatcher();
            if (dispatcher != null) {
                dispatcher.updateRateLimiter();
            }
        });
    }

    @VisibleForTesting
    public MessageDeduplication getMessageDeduplication() {
        return messageDeduplication;
    }

    private boolean checkMaxSubscriptionsPerTopicExceed(String subscriptionName) {
        if (isSystemTopic() || isCompactionSubscription(subscriptionName)) {
            return false;
        }
        //Existing subscriptions are not affected
        if (StringUtils.isNotEmpty(subscriptionName) && getSubscription(subscriptionName) != null) {
            return false;
        }

        Integer maxSubsPerTopic  = topicPolicies.getMaxSubscriptionsPerTopic().get();

        if (maxSubsPerTopic != null && maxSubsPerTopic > 0) {
            int compactionSubscriptionCount = subscriptions.containsKey(COMPACTION_SUBSCRIPTION) ? 1 : 0;
            return subscriptions.size() - compactionSubscriptionCount >= maxSubsPerTopic;
        }

        return false;
    }

    public boolean checkSubscriptionTypesEnable(SubType subType) {
        EnumSet<SubType> subTypesEnabled = topicPolicies.getSubscriptionTypesEnabled().get();
        return subTypesEnabled != null && subTypesEnabled.contains(subType);
    }

    public TransactionBufferStats getTransactionBufferStats(boolean lowWaterMarks) {
        return getTransactionBufferStats(lowWaterMarks, false);
    }

    public TransactionBufferStats getTransactionBufferStats(boolean lowWaterMarks, boolean segmentStats) {
        return this.transactionBuffer.getStats(lowWaterMarks, segmentStats);
    }

    public TransactionPendingAckStats getTransactionPendingAckStats(String subName, boolean lowWaterMarks) {
        return this.subscriptions.get(subName).getTransactionPendingAckStats(lowWaterMarks);
    }

    public Position getMaxReadPosition() {
        return this.transactionBuffer.getMaxReadPosition();
    }

    public boolean isTxnAborted(TxnID txnID, Position readPosition) {
        return this.transactionBuffer.isTxnAborted(txnID, readPosition);
    }

    public boolean isTxnOngoing(TxnID txnID) {
        return this.transactionBuffer.isTxnOngoing(txnID);
    }

    public TransactionInBufferStats getTransactionInBufferStats(TxnID txnID) {
        return this.transactionBuffer.getTransactionInBufferStats(txnID);
    }

    @Override
    protected boolean isTerminated() {
        return ledger.isTerminated();
    }

    @Override
    public boolean isMigrated() {
        return ledger.isMigrated();
    }

    public boolean isDeduplicationEnabled() {
        return getHierarchyTopicPolicies().getDeduplicationEnabled().get();
    }

    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID, String subName) {
        return this.subscriptions.get(subName).getTransactionInPendingAckStats(txnID);
    }

    public CompletableFuture<ManagedLedger> getPendingAckManagedLedger(String subName) {
        PersistentSubscription subscription = subscriptions.get(subName);
        if (subscription == null) {
            return FutureUtil.failedFuture(new SubscriptionNotFoundException((topic
                    + " not found subscription : " + subName)));
        }
        return subscription.getPendingAckManageLedger();
    }

    private CompletableFuture<Void> transactionBufferCleanupAndClose() {
        return transactionBuffer.clearSnapshotAndClose();
    }

    public Optional<TopicName> getShadowSourceTopic() {
        return Optional.ofNullable(shadowSourceTopic);
    }

    protected boolean isExceedMaximumDeliveryDelay(ByteBuf headersAndPayload) {
        if (isDelayedDeliveryEnabled()) {
            long maxDeliveryDelayInMs = getDelayedDeliveryMaxDelayInMillis();
            if (maxDeliveryDelayInMs > 0) {
                headersAndPayload.markReaderIndex();
                MessageMetadata msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
                headersAndPayload.resetReaderIndex();
                return msgMetadata.hasDeliverAtTime()
                        && msgMetadata.getDeliverAtTime() - msgMetadata.getPublishTime() > maxDeliveryDelayInMs;
            }
        }
        return false;
    }

    @Override
    public PersistentTopicAttributes getTopicAttributes() {
        if (persistentTopicAttributes != null) {
            return persistentTopicAttributes;
        }
        return PERSISTENT_TOPIC_ATTRIBUTES_FIELD_UPDATER.updateAndGet(this,
                old -> old != null ? old : new PersistentTopicAttributes(TopicName.get(topic), brokerService.pulsar()));
    }

    /**
     * Get the topic creation timestamp from the managed ledger metadata.
     * This method retrieves the creation timestamp directly.
     *
     * @return the topic creation timestamp in milliseconds, or 0 if not available
     */
    public long getTopicCreationTimeStamp() {
        // Get the creation timestamp from the managed ledger metadata
        return ledger.getMetadataCreationTimestamp();
    }

    /**
     * Get the publish time of the last message by reading the last entry.
     * This is used as a fallback when ledger.getLastAddEntryTime() is not available.
     *
     * @return a CompletableFuture that completes with the last message publish time
     */
    private CompletableFuture<Long> getLastMessagePublishTime() {
        CompletableFuture<Long> future = new CompletableFuture<>();

        try {
            Position lastPosition = ledger.getLastConfirmedEntry();
            if (lastPosition == null || lastPosition.getEntryId() < 0
                    || !ledger.getLedgersInfo().containsKey(lastPosition.getLedgerId())) {
                future.complete(0L);
                return future;
            }

            ledger.asyncReadEntry(lastPosition, new AsyncCallbacks.ReadEntryCallback() {
                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    try {
                        ByteBuf metadataAndPayload = entry.getDataBuffer();
                        MessageMetadata msgMetadata = entry.getMessageMetadata();
                        if (msgMetadata == null) {
                            msgMetadata = Commands.parseMessageMetadata(metadataAndPayload);
                        }
                        long publishTime = msgMetadata.getPublishTime();
                        future.complete(publishTime);
                    } catch (Exception e) {
                        log.warn()
                                .exception(e)
                                .log("Failed to parse message metadata for last publish time");
                        future.complete(0L);
                    } finally {
                        entry.release();
                    }
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    log.warn()
                            .exception(exception)
                            .log("Failed to read last entry for publish time");
                    future.complete(0L);
                }
            }, null);
        } catch (Exception e) {
            log.warn().exception(e).log("Failed to get last position for publish time");
            future.complete(0L);
        }

        return future;
    }

}
