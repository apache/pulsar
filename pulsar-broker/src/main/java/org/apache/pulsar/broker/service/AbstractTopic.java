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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerMBeanImpl.ENTRY_LATENCY_BUCKETS_USEC;
import static org.apache.pulsar.broker.service.ServerCnxThrottleTracker.ThrottleType;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import io.github.merlimat.slog.Logger;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.ToLongFunction;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.mledger.util.StatsBuckets;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup;
import org.apache.pulsar.broker.resourcegroup.ResourceGroupPublishLimiter;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.scalable.SegmentTopicPolicies;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.SchemaException;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionPolicies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.NonNull;

public abstract class AbstractTopic implements Topic, TopicPolicyListener {

    private static final Logger LOG = Logger.get(AbstractTopic.class);
    protected final Logger log;

    protected static final long POLICY_UPDATE_FAILURE_RETRY_TIME_SECONDS = 60;

    protected final String topic;
    protected final NamespaceName namespace;

    // Reference to the CompletableFuture returned when creating this topic in BrokerService.
    // Used to safely remove the topic from BrokerService's cache by ensuring we remove the exact
    // topic instance that was created.
    @Getter
    @Setter
    protected volatile CompletableFuture<Optional<Topic>> createFuture;

    // Producers currently connected to this topic
    protected final ConcurrentHashMap<String, Producer> producers;

    protected final BrokerService brokerService;

    // Wraps this topic as a TopicPolicyListener so topic-policy updates received while the initial policy is still
    // loading are buffered and applied in order once initTopicPolicy() completes initialization.
    protected final TopicPolicyListenerWrapper topicPolicyListener;

    // Prefix for replication cursors
    protected final String replicatorPrefix;

    protected final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    @VisibleForTesting
    @Getter
    protected volatile boolean isFenced;

    protected final HierarchyTopicPolicies topicPolicies;

    // Timestamp of when this topic was last seen active
    protected volatile long lastActive;

    // Flag to signal that producer of this topic has published batch-message so, broker should not allow consumer which
    // doesn't support batch-message
    protected volatile boolean hasBatchMessagePublished = false;

    protected StatsBuckets addEntryLatencyStatsUsec = new StatsBuckets(ENTRY_LATENCY_BUCKETS_USEC);

    // Whether messages published must be encrypted or not in this topic
    protected volatile boolean isEncryptionRequired = false;

    protected volatile Boolean isAllowAutoUpdateSchema;
    @Getter
    protected volatile Boolean isAllowAutoUpdateSchemaWithReplicator;

    protected volatile PublishRateLimiter topicPublishRateLimiter;
    protected volatile ResourceGroupPublishLimiter resourceGroupPublishLimiter;

    @Getter
    protected boolean resourceGroupRateLimitingEnabled;

    private LongAdder bytesInCounter = new LongAdder();
    private LongAdder msgInCounter = new LongAdder();
    private LongAdder systemTopicBytesInCounter = new LongAdder();
    private final LongAdder filteredEntriesCounter = new LongAdder();

    private static final AtomicLongFieldUpdater<AbstractTopic> RATE_LIMITED_UPDATER =
            AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "publishRateLimitedTimes");
    protected volatile long publishRateLimitedTimes = 0L;
    private static final AtomicLongFieldUpdater<AbstractTopic> TOTAL_RATE_LIMITED_UPDATER =
            AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "totalPublishRateLimitedCounter");
    protected volatile long totalPublishRateLimitedCounter = 0L;

    private static final AtomicIntegerFieldUpdater<AbstractTopic> USER_CREATED_PRODUCER_COUNTER_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(AbstractTopic.class, "userCreatedProducerCount");
    protected volatile int userCreatedProducerCount = 0;

    protected volatile Optional<Long> topicEpoch = Optional.empty();
    // Set while its increment of the topic epoch has no result yet; a producer that replaces it meanwhile
    // overwrites it. Guarded by the write lock.
    private Producer producerTakingOver;
    // the exclusive producer, or null if there is none; only written with the write lock held
    private volatile Producer exclusiveProducer;

    private final Queue<Pair<Producer, CompletableFuture<Optional<Long>>>> waitingExclusiveProducers =
            new ConcurrentLinkedQueue<>();

    private static final AtomicLongFieldUpdater<AbstractTopic> USAGE_COUNT_UPDATER =
            AtomicLongFieldUpdater.newUpdater(AbstractTopic.class, "usageCount");
    private volatile long usageCount = 0;

    // Effective per-subscription policies, merged from the local and global topic policies with local precedence.
    // Unlike the PolicyHierarchyValue-backed fields, subscriptionPolicies is a plain map. It is kept as the merge of
    // the two scopes below (rather than assigned directly) because the local-before-global initialization order
    // (see TopicPolicyListenerWrapper) would otherwise let the global map -- empty by default in TopicPolicies --
    // overwrite and clear the local per-subscription policies that were applied just before it.
    // subscriptionPolicies is volatile because it is read on dispatch threads (getSubscriptionDispatchRate) while it
    // is updated on the policy-update thread. localSubscriptionPolicies/globalSubscriptionPolicies are only ever read
    // and written on the (single) policy-update thread, so they don't need to be volatile.
    private volatile Map<String/*subscription*/, SubscriptionPolicies> subscriptionPolicies = Collections.emptyMap();
    private Map<String/*subscription*/, SubscriptionPolicies> localSubscriptionPolicies = Collections.emptyMap();
    private Map<String/*subscription*/, SubscriptionPolicies> globalSubscriptionPolicies = Collections.emptyMap();

    protected final LongAdder msgOutFromRemovedSubscriptions = new LongAdder();
    protected final LongAdder bytesOutFromRemovedSubscriptions = new LongAdder();
    protected final LongAdder bytesOutFromRemovedSystemSubscriptions = new LongAdder();
    protected volatile Pair<String, List<EntryFilter>> entryFilters;
    private final Object entryFiltersUpdateLock = new Object();
    // guarded by entryFiltersUpdateLock
    private List<EntryFilter> closedEntryFilters;
    protected volatile boolean transferring = false;
    private volatile List<PublishRateLimiter> activeRateLimiters;
    // Policy updates and group notifications run on the topic's policy thread. Close can run on another thread.
    private volatile CompletableFuture<Void> pendingResourceGroup;
    private volatile boolean policyListenerClosed;
    protected final Clock clock;

    protected Set<String> additionalSystemCursorNames = new TreeSet<>();
    private final ExecutorService topicPoliciesNotifyThread;
    // The topic whose policies this topic reads: the partitioned topic for a partition, the parent topic:// for
    // a scalable topic segment, otherwise the topic itself.
    private final TopicName topicPoliciesName;

    public AbstractTopic(String topic, BrokerService brokerService) {
        this.topic = topic;
        this.topicPolicyListener = new TopicPolicyListenerWrapper(this, topic);
        this.log = LOG.with().attr("topic", topic).build();
        this.namespace = TopicName.get(topic).getNamespaceObject();
        // Pin the per-topic policies-notify thread once. BrokerService#getTopicPoliciesNotifyThread centralizes
        // the topic-to-thread mapping so it stays consistent with SystemTopicBasedTopicPoliciesService. In unit
        // tests that construct topics with a mock BrokerService this returns null (the thread is unused there).
        this.topicPoliciesName = SegmentTopicPolicies.topicPoliciesName(TopicName.get(topic));
        this.topicPoliciesNotifyThread = brokerService.getTopicPoliciesNotifyThread(topicPoliciesName);
        this.clock = brokerService.getClock();
        this.brokerService = brokerService;
        this.producers = new ConcurrentHashMap<>();
        this.isFenced = false;
        ServiceConfiguration config = brokerService.pulsar().getConfiguration();
        this.replicatorPrefix = config.getReplicatorPrefix();

        topicPolicies = new HierarchyTopicPolicies();
        updateTopicPolicyByBrokerConfig();

        this.lastActive = System.nanoTime();
        topicPublishRateLimiter = new PublishRateLimiterImpl(brokerService.getPulsar().getMonotonicClock(),
            producer -> {
                producer.getCnx().getThrottleTracker().markThrottled(ThrottleType.TopicPublishRate);
            }, producer -> {
                producer.getCnx().getThrottleTracker().unmarkThrottled(ThrottleType.TopicPublishRate);
            });
        updateActiveRateLimiters();

        additionalSystemCursorNames = brokerService.pulsar().getConfiguration().getAdditionalSystemCursorNames();
    }

    public SubscribeRate getSubscribeRate() {
        return this.topicPolicies.getSubscribeRate().get();
    }

    public DispatchRateImpl getSubscriptionDispatchRate(String subscriptionName) {
        return Optional.ofNullable(subscriptionPolicies.get(subscriptionName))
                .map(SubscriptionPolicies::getDispatchRate)
                .map(DispatchRateImpl::normalize)
                .orElse(this.topicPolicies.getSubscriptionDispatchRate().get());
    }

    public SchemaCompatibilityStrategy getSchemaCompatibilityStrategy() {
        return this.topicPolicies.getSchemaCompatibilityStrategy().get();
    }

    public DispatchRateImpl getDispatchRate() {
        return this.topicPolicies.getDispatchRate().get();
    }

    public EntryFilters getEntryFiltersPolicy() {
        return this.topicPolicies.getEntryFilters().get();
    }

    public List<EntryFilter> getEntryFilters() {
        return this.entryFilters.getRight();
    }

    public DispatchRateImpl getReplicatorDispatchRate() {
        return this.topicPolicies.getReplicatorDispatchRate().get();
    }

    private SchemaCompatibilityStrategy formatSchemaCompatibilityStrategy(SchemaCompatibilityStrategy strategy) {
        return strategy == SchemaCompatibilityStrategy.UNDEFINED ? null : strategy;
    }

    protected void updateTopicPolicy(TopicPolicies data) {
        boolean isGlobalPolicies = data.isGlobalPolicies();
        if (!isSystemTopic()) {
            // Only use namespace level setting for system topic.
            topicPolicies.getReplicationClusters().updateTopicValue(data.getReplicationClusters(), isGlobalPolicies);
            topicPolicies.getSchemaCompatibilityStrategy()
                    .updateTopicValue(formatSchemaCompatibilityStrategy(data.getSchemaCompatibilityStrategy()),
                            isGlobalPolicies);
        }
        topicPolicies.getRetentionPolicies().updateTopicValue(data.getRetentionPolicies(), isGlobalPolicies);
        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled()
                .updateTopicValue(data.getDispatcherPauseOnAckStatePersistentEnabled(), isGlobalPolicies);
        topicPolicies.getMaxSubscriptionsPerTopic()
                .updateTopicValue(normalizeValue(data.getMaxSubscriptionsPerTopic()), isGlobalPolicies);
        topicPolicies.getMaxUnackedMessagesOnConsumer()
                .updateTopicValue(normalizeValue(data.getMaxUnackedMessagesOnConsumer()), isGlobalPolicies);
        topicPolicies.getMaxUnackedMessagesOnSubscription()
                .updateTopicValue(normalizeValue(data.getMaxUnackedMessagesOnSubscription()), isGlobalPolicies);
        topicPolicies.getMaxProducersPerTopic().updateTopicValue(normalizeValue(data.getMaxProducerPerTopic()),
                isGlobalPolicies);
        topicPolicies.getMaxConsumerPerTopic().updateTopicValue(normalizeValue(data.getMaxConsumerPerTopic()),
                isGlobalPolicies);
        topicPolicies.getMaxConsumersPerSubscription()
                .updateTopicValue(normalizeValue(data.getMaxConsumersPerSubscription()), isGlobalPolicies);
        topicPolicies.getInactiveTopicPolicies().updateTopicValue(data.getInactiveTopicPolicies(), isGlobalPolicies);
        topicPolicies.getDeduplicationEnabled().updateTopicValue(data.getDeduplicationEnabled(), isGlobalPolicies);
        topicPolicies.getDeduplicationSnapshotIntervalSeconds().updateTopicValue(
                data.getDeduplicationSnapshotIntervalSeconds(), isGlobalPolicies);
        topicPolicies.getSubscriptionTypesEnabled().updateTopicValue(
                CollectionUtils.isEmpty(data.getSubscriptionTypesEnabled()) ? null :
                        EnumSet.copyOf(data.getSubscriptionTypesEnabled()), isGlobalPolicies);
        Arrays.stream(BacklogQuota.BacklogQuotaType.values()).forEach(type ->
                this.topicPolicies.getBackLogQuotaMap().get(type).updateTopicValue(
                        data.getBackLogQuotaMap() == null ? null : data.getBackLogQuotaMap().get(type.toString()),
                        isGlobalPolicies));
        topicPolicies.getTopicMaxMessageSize().updateTopicValue(normalizeValue(data.getMaxMessageSize()),
                isGlobalPolicies);
        topicPolicies.getMessageTTLInSeconds().updateTopicValue(normalizeValue(data.getMessageTTLInSeconds()),
                isGlobalPolicies);
        topicPolicies.getSubscriptionExpirationTimeInMinutes()
                .updateTopicValue(normalizeValue(data.getSubscriptionExpirationTimeInMinutes()), isGlobalPolicies);
        topicPolicies.getPublishRate().updateTopicValue(PublishRate.normalize(data.getPublishRate()), isGlobalPolicies);
        topicPolicies.getDelayedDeliveryEnabled().updateTopicValue(data.getDelayedDeliveryEnabled(), isGlobalPolicies);
        topicPolicies.getReplicatorDispatchRate().updateTopicValue(
            DispatchRateImpl.normalize(data.getReplicatorDispatchRate()), isGlobalPolicies);
        topicPolicies.getDelayedDeliveryTickTimeMillis().updateTopicValue(data.getDelayedDeliveryTickTimeMillis(),
                isGlobalPolicies);
        topicPolicies.getDelayedDeliveryMaxDelayInMillis().updateTopicValue(data.getDelayedDeliveryMaxDelayInMillis(),
                isGlobalPolicies);
        topicPolicies.getSubscribeRate().updateTopicValue(
                SubscribeRate.normalize(data.getSubscribeRate()), isGlobalPolicies);
        topicPolicies.getSubscriptionDispatchRate().updateTopicValue(
            DispatchRateImpl.normalize(data.getSubscriptionDispatchRate()), isGlobalPolicies);
        topicPolicies.getCompactionThreshold().updateTopicValue(data.getCompactionThreshold(), isGlobalPolicies);
        topicPolicies.getDispatchRate().updateTopicValue(DispatchRateImpl.normalize(data.getDispatchRate()),
                isGlobalPolicies);
        topicPolicies.getSchemaValidationEnforced().updateTopicValue(data.getSchemaValidationEnforced(),
                isGlobalPolicies);
        topicPolicies.getEntryFilters().updateTopicValue(data.getEntryFilters(), isGlobalPolicies);
        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled()
                .updateTopicValue(data.getDispatcherPauseOnAckStatePersistentEnabled(), isGlobalPolicies);

        // Merge instead of assigning directly: keep the local and global per-subscription policies separately and
        // recompute the effective map with local precedence, so applying the (default-empty) global map does not
        // clear the local per-subscription policies during the local-before-global initialization.
        if (isGlobalPolicies) {
            globalSubscriptionPolicies = data.getSubscriptionPolicies();
        } else {
            localSubscriptionPolicies = data.getSubscriptionPolicies();
        }
        subscriptionPolicies = mergeSubscriptionPolicies(globalSubscriptionPolicies, localSubscriptionPolicies);

        updateEntryFilters();
    }

    // Merges the global and local per-subscription policies with local precedence: a subscription present in the
    // local policies keeps its local value; otherwise the global value (if any) is used.
    private static Map<String, SubscriptionPolicies> mergeSubscriptionPolicies(
            Map<String, SubscriptionPolicies> globalSubscriptionPolicies,
            Map<String, SubscriptionPolicies> localSubscriptionPolicies) {
        if (globalSubscriptionPolicies.isEmpty()) {
            return localSubscriptionPolicies;
        }
        if (localSubscriptionPolicies.isEmpty()) {
            return globalSubscriptionPolicies;
        }
        Map<String, SubscriptionPolicies> merged = new HashMap<>(globalSubscriptionPolicies);
        merged.putAll(localSubscriptionPolicies);
        return merged;
    }

    protected void updateTopicPolicyByNamespacePolicy(Policies namespacePolicies) {
        log.debug()
                .attr("namespacePolicies", namespacePolicies)
                .log("updateTopicPolicyByNamespacePolicy,data");
        if (!isSystemTopic()) {
            updateNamespacePublishRate(namespacePolicies, brokerService.getPulsar().getConfig().getClusterName());
            updateNamespaceDispatchRate(namespacePolicies, brokerService.getPulsar().getConfig().getClusterName());
        }
        topicPolicies.getRetentionPolicies().updateNamespaceValue(namespacePolicies.retention_policies);
        topicPolicies.getCompactionThreshold().updateNamespaceValue(namespacePolicies.compaction_threshold);
        topicPolicies.getReplicationClusters().updateNamespaceValue(
                new ArrayList<>(CollectionUtils.emptyIfNull(namespacePolicies.replication_clusters)));
        topicPolicies.getMaxUnackedMessagesOnConsumer()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_unacked_messages_per_consumer));
        topicPolicies.getMaxUnackedMessagesOnSubscription()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_unacked_messages_per_subscription));
        topicPolicies.getMessageTTLInSeconds()
                .updateNamespaceValue(normalizeValue(namespacePolicies.message_ttl_in_seconds));
        topicPolicies.getSubscriptionExpirationTimeInMinutes()
                .updateNamespaceValue(normalizeValue(namespacePolicies.subscription_expiration_time_minutes));
        topicPolicies.getMaxSubscriptionsPerTopic()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_subscriptions_per_topic));
        topicPolicies.getMaxProducersPerTopic()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_producers_per_topic));
        topicPolicies.getMaxConsumerPerTopic()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_consumers_per_topic));
        topicPolicies.getMaxConsumersPerSubscription()
                .updateNamespaceValue(normalizeValue(namespacePolicies.max_consumers_per_subscription));
        topicPolicies.getInactiveTopicPolicies().updateNamespaceValue(namespacePolicies.inactive_topic_policies);
        topicPolicies.getDeduplicationEnabled().updateNamespaceValue(namespacePolicies.deduplicationEnabled);
        topicPolicies.getDeduplicationSnapshotIntervalSeconds().updateNamespaceValue(
                namespacePolicies.deduplicationSnapshotIntervalSeconds);
        topicPolicies.getDelayedDeliveryEnabled().updateNamespaceValue(
                Optional.ofNullable(namespacePolicies.delayed_delivery_policies)
                        .map(DelayedDeliveryPolicies::isActive).orElse(null));
        topicPolicies.getDelayedDeliveryTickTimeMillis().updateNamespaceValue(
                Optional.ofNullable(namespacePolicies.delayed_delivery_policies)
                        .map(DelayedDeliveryPolicies::getTickTime).orElse(null));
        topicPolicies.getDelayedDeliveryMaxDelayInMillis().updateNamespaceValue(
                Optional.ofNullable(namespacePolicies.delayed_delivery_policies)
                        .map(DelayedDeliveryPolicies::getMaxDeliveryDelayInMillis).orElse(null));
        topicPolicies.getSubscriptionTypesEnabled().updateNamespaceValue(
                subTypeStringsToEnumSet(namespacePolicies.subscription_types_enabled));
        updateNamespaceReplicatorDispatchRate(namespacePolicies,
            brokerService.getPulsar().getConfig().getClusterName());
        Arrays.stream(BacklogQuota.BacklogQuotaType.values()).forEach(
                type -> this.topicPolicies.getBackLogQuotaMap().get(type)
                        .updateNamespaceValue(MapUtils.getObject(namespacePolicies.backlog_quota_map, type)));
        updateNamespaceSubscribeRate(namespacePolicies, brokerService.getPulsar().getConfig().getClusterName());
        updateNamespaceSubscriptionDispatchRate(namespacePolicies,
            brokerService.getPulsar().getConfig().getClusterName());
        updateSchemaCompatibilityStrategyNamespaceValue(namespacePolicies);
        topicPolicies.getSchemaValidationEnforced().updateNamespaceValue(namespacePolicies.schema_validation_enforced);
        topicPolicies.getEntryFilters().updateNamespaceValue(namespacePolicies.entryFilters);

        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled().updateNamespaceValue(
                namespacePolicies.dispatcherPauseOnAckStatePersistentEnabled);

        // Non-persistent topics only bind the group on load. Invalidate a pending load on reassignment or removal.
        if (pendingResourceGroup != null && !isPersistent()) {
            updateResourceGroupLimiter(namespacePolicies);
        }
        updateEntryFilters();
    }

    private Integer normalizeValue(Integer policyValue) {
        return policyValue != null && policyValue < 0 ? null : policyValue;
    }

    @SuppressWarnings("deprecation")
    private void updateNamespaceDispatchRate(Policies namespacePolicies, String cluster) {
        DispatchRateImpl dispatchRate = namespacePolicies.topicDispatchRate.get(cluster);
        if (dispatchRate == null) {
            dispatchRate = namespacePolicies.clusterDispatchRate.get(cluster);
        }
        topicPolicies.getDispatchRate().updateNamespaceValue(DispatchRateImpl.normalize(dispatchRate));
    }

    private void updateNamespaceSubscribeRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getSubscribeRate()
            .updateNamespaceValue(SubscribeRate.normalize(namespacePolicies.clusterSubscribeRate.get(cluster)));
    }

    private void updateNamespaceSubscriptionDispatchRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getSubscriptionDispatchRate()
            .updateNamespaceValue(DispatchRateImpl.normalize(namespacePolicies.subscriptionDispatchRate.get(cluster)));
    }

    private void updateNamespaceReplicatorDispatchRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getReplicatorDispatchRate()
            .updateNamespaceValue(DispatchRateImpl.normalize(namespacePolicies.replicatorDispatchRate.get(cluster)));
    }

    @SuppressWarnings("deprecation")
    private void updateSchemaCompatibilityStrategyNamespaceValue(Policies namespacePolicies){
        if (isSystemTopic()) {
            return;
        }

        SchemaCompatibilityStrategy strategy = namespacePolicies.schema_compatibility_strategy;
        if (SchemaCompatibilityStrategy.isUndefined(namespacePolicies.schema_compatibility_strategy)) {
            strategy = SchemaCompatibilityStrategy.fromAutoUpdatePolicy(
                    namespacePolicies.schema_auto_update_compatibility_strategy);
        }
        topicPolicies.getSchemaCompatibilityStrategy()
                .updateNamespaceValue(formatSchemaCompatibilityStrategy(strategy));
    }

    private void updateNamespacePublishRate(Policies namespacePolicies, String cluster) {
        topicPolicies.getPublishRate().updateNamespaceValue(
            PublishRate.normalize(
                namespacePolicies.publishMaxMessageRate != null
                    ? namespacePolicies.publishMaxMessageRate.get(cluster)
                    : null));
    }

    private void updateTopicPolicyByBrokerConfig() {
        ServiceConfiguration config = brokerService.pulsar().getConfiguration();
        updateBrokerInactiveTopicPolicies();
        updateBrokerSubscriptionTypesEnabled();
        topicPolicies.getMaxSubscriptionsPerTopic().updateBrokerValue(config.getMaxSubscriptionsPerTopic());
        topicPolicies.getMaxProducersPerTopic().updateBrokerValue(config.getMaxProducersPerTopic());
        topicPolicies.getMaxConsumerPerTopic().updateBrokerValue(config.getMaxConsumersPerTopic());
        topicPolicies.getMaxConsumersPerSubscription().updateBrokerValue(config.getMaxConsumersPerSubscription());
        topicPolicies.getDeduplicationEnabled().updateBrokerValue(config.isBrokerDeduplicationEnabled());
        topicPolicies.getRetentionPolicies().updateBrokerValue(
                new RetentionPolicies(config.getDefaultRetentionTimeInMinutes(), config.getDefaultRetentionSizeInMB()));
        topicPolicies.getDeduplicationSnapshotIntervalSeconds()
                .updateBrokerValue(config.getBrokerDeduplicationSnapshotIntervalSeconds());
        topicPolicies.getMaxUnackedMessagesOnConsumer().updateBrokerValue(config.getMaxUnackedMessagesPerConsumer());
        topicPolicies.getMaxUnackedMessagesOnSubscription()
                .updateBrokerValue(config.getMaxUnackedMessagesPerSubscription());
        //init backlogQuota
        topicPolicies.getBackLogQuotaMap()
                .get(BacklogQuota.BacklogQuotaType.destination_storage)
                .updateBrokerValue(brokerService.getBacklogQuotaManager().getDefaultQuota());
        topicPolicies.getBackLogQuotaMap()
                .get(BacklogQuota.BacklogQuotaType.message_age)
                .updateBrokerValue(brokerService.getBacklogQuotaManager().getDefaultQuota());

        topicPolicies.getTopicMaxMessageSize().updateBrokerValue(config.getMaxMessageSize());
        topicPolicies.getMessageTTLInSeconds().updateBrokerValue(config.getTtlDurationDefaultInSeconds());
        topicPolicies.getSubscriptionExpirationTimeInMinutes()
                .updateBrokerValue(config.getSubscriptionExpirationTimeMinutes());
        topicPolicies.getPublishRate().updateBrokerValue(publishRateInBroker(config));
        topicPolicies.getDelayedDeliveryEnabled().updateBrokerValue(config.isDelayedDeliveryEnabled());
        topicPolicies.getDelayedDeliveryTickTimeMillis().updateBrokerValue(config.getDelayedDeliveryTickTimeMillis());
        topicPolicies.getDelayedDeliveryMaxDelayInMillis()
                .updateBrokerValue(config.getDelayedDeliveryMaxDelayInMillis());
        topicPolicies.getCompactionThreshold().updateBrokerValue(config.getBrokerServiceCompactionThresholdInBytes());
        topicPolicies.getReplicationClusters().updateBrokerValue(Collections.emptyList());
        SchemaCompatibilityStrategy schemaCompatibilityStrategy = config.getSchemaCompatibilityStrategy();
        topicPolicies.getReplicatorDispatchRate().updateBrokerValue(replicatorDispatchRateInBroker(config));
        if (isSystemTopic()) {
            schemaCompatibilityStrategy = config.getSystemTopicSchemaCompatibilityStrategy();
        }
        topicPolicies.getSubscribeRate().updateBrokerValue(subscribeRateInBroker(config));
        topicPolicies.getSubscriptionDispatchRate().updateBrokerValue(subscriptionDispatchRateInBroker(config));
        topicPolicies.getSchemaCompatibilityStrategy()
                .updateBrokerValue(formatSchemaCompatibilityStrategy(schemaCompatibilityStrategy));
        topicPolicies.getDispatchRate().updateBrokerValue(dispatchRateInBroker(config));
        topicPolicies.getSchemaValidationEnforced().updateBrokerValue(config.isSchemaValidationEnforced());
        updateBrokerEntryFilterNames();
        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled()
                .updateBrokerValue(config.isDispatcherPauseOnAckStatePersistentEnabled());
        updateEntryFilters();
    }

    private DispatchRateImpl dispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder()
                .dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerTopicInMsg())
                .dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerTopicInByte())
                .ratePeriodInSecond(1)
                .relativeToPublishRate(config.isDispatchThrottlingRateRelativeToPublishRate())
                .build();
    }

    private SubscribeRate subscribeRateInBroker(ServiceConfiguration config) {
        return new SubscribeRate(
            config.getSubscribeThrottlingRatePerConsumer(),
            config.getSubscribeRatePeriodPerConsumerInSecond()
        );
    }

    private DispatchRateImpl subscriptionDispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder()
            .dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerSubscriptionInMsg())
            .dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerSubscriptionInByte())
            .ratePeriodInSecond(1)
            .relativeToPublishRate(config.isDispatchThrottlingRateRelativeToPublishRate())
            .build();
    }

    private DispatchRateImpl replicatorDispatchRateInBroker(ServiceConfiguration config) {
        return DispatchRateImpl.builder()
            .dispatchThrottlingRateInMsg(config.getDispatchThrottlingRatePerReplicatorInMsg())
            .dispatchThrottlingRateInByte(config.getDispatchThrottlingRatePerReplicatorInByte())
            .ratePeriodInSecond(1)
            .relativeToPublishRate(config.isDispatchThrottlingRateRelativeToPublishRate())
            .build();
    }

    private EnumSet<SubType> subTypeStringsToEnumSet(Set<String> getSubscriptionTypesEnabled) {
        EnumSet<SubType> subTypes = EnumSet.noneOf(SubType.class);
        for (String subTypeStr : CollectionUtils.emptyIfNull(getSubscriptionTypesEnabled)) {
            try {
                SubType subType = SubType.valueOf(subTypeStr);
                subTypes.add(subType);
            } catch (Throwable t) {
                //ignore invalid SubType strings.
            }
        }
        if (subTypes.isEmpty()) {
            return null;
        } else {
            return subTypes;
        }
    }

    private PublishRate publishRateInBroker(ServiceConfiguration config) {
        return new PublishRate(config.getMaxPublishRatePerTopicInMessages(), config.getMaxPublishRatePerTopicInBytes());
    }

    public boolean isProducersExceeded(String producerName) {
        String replicatorPrefix = brokerService.getPulsar().getConfig().getReplicatorPrefix() + ".";
        boolean isRemote = producerName.startsWith(replicatorPrefix);
        return isProducersExceeded(isRemote);
    }

    protected boolean isProducersExceeded(Producer producer) {
        return isProducersExceeded(producer.isRemote());
    }

    protected boolean isProducersExceeded(boolean isRemote) {
        if (isSystemTopic() || isRemote) {
            return false;
        }
        Integer maxProducers = topicPolicies.getMaxProducersPerTopic().get();
        return maxProducers != null && maxProducers > 0
                && maxProducers <= USER_CREATED_PRODUCER_COUNTER_UPDATER.get(this);
    }

    @VisibleForTesting
    public TopicName getTopicPoliciesName() {
        return topicPoliciesName;
    }

    protected TopicPolicyListener getTopicPolicyListener() {
        return topicPolicyListener;
    }

    protected void unregisterTopicPolicyListener() {
        policyListenerClosed = true;
        cancelPendingResourceGroup();
        brokerService.getPulsar().getTopicPoliciesService()
                .unregisterListener(topicPoliciesName, getTopicPolicyListener());
    }

    /**
     * Registers the topic-policy listener and applies the topic's initial policies (global and local) to this topic.
     * Shared by {@link org.apache.pulsar.broker.service.persistent.PersistentTopic} and
     * {@link org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic} so both load their own policies on
     * topic load, which removes the need to broadcast every topic's policy when a namespace's policy cache finishes
     * loading (see {@code topicPolicyListenerReplayEnabled}).
     *
     * <p>This method is invoked once during topic initialization; the listener wrapper is one-shot for a topic
     * instance. Whatever the outcome, the wrapper's initialization is always completed afterwards, so it never stays
     * in the buffering phase (dropping updates) even if policy loading fails.
     */
    protected CompletableFuture<Void> initTopicPolicy() {
        final var topicPoliciesService = brokerService.getPulsar().getTopicPoliciesService();

        CompletableFuture<Void> initTopicPolicyFuture =
                topicPoliciesService.registerListenerAsync(topicPoliciesName, topicPolicyListener)
                        .thenCompose(registered -> {
                            if (!registered) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (ExtensibleLoadManagerImpl.isInternalTopic(topic)) {
                                // Internal topics don't load topic-level policies
                                return CompletableFuture.completedFuture(null);
                            }
                            // future for fetching global topic policies
                            CompletableFuture<Optional<TopicPolicies>> globalPoliciesFuture =
                                    topicPoliciesService.getTopicPoliciesAsync(topicPoliciesName,
                                            TopicPoliciesService.GetType.GLOBAL_ONLY);
                            // future for fetching local topic policies
                            CompletableFuture<Optional<TopicPolicies>> localPoliciesFuture =
                                    topicPoliciesService.getTopicPoliciesAsync(topicPoliciesName,
                                            TopicPoliciesService.GetType.LOCAL_ONLY);
                            return globalPoliciesFuture.thenCombine(localPoliciesFuture, (global, local) -> {
                                // finally update the topic policies with the latest value or loaded value
                                return CompletableFuture.runAsync(() ->
                                                topicPolicyListener.completeInitialization(global.orElse(null),
                                                        local.orElse(null)),
                                        getPoliciesNotifyThread());
                            }).thenCompose(Function.identity());
                        });
        // Whatever the outcome -- success, failure, or the listener not being registered -- make sure the wrapper
        // leaves the initialization (buffering) phase, so it forwards any buffered value plus all future live updates
        // instead of dropping them. This is a no-op when the loaded policies were already applied above. Return the
        // whenComplete stage (not initTopicPolicyFuture) so the returned future completes only after this has run, and
        // whenComplete's pass-through semantics carry the original success or failure to the caller's initialize().
        return initTopicPolicyFuture.whenCompleteAsync((v, ex) -> {
            topicPolicyListener.completeInitializationUnlessAlreadyCompleted();
        }, getPoliciesNotifyThread());
    }

    protected boolean isSameAddressProducersExceeded(Producer producer) {
        if (isSystemTopic() || producer.isRemote()) {
            return false;
        }
        final int maxSameAddressProducers = brokerService.pulsar().getConfiguration()
                .getMaxSameAddressProducersPerTopic();

        if (maxSameAddressProducers > 0
                && getNumberOfSameAddressProducers(producer.getClientAddress()) >= maxSameAddressProducers) {
            return true;
        }

        return false;
    }

    public int getNumberOfSameAddressProducers(final String clientAddress) {
        int count = 0;
        if (clientAddress != null) {
            for (Producer producer : producers.values()) {
                if (clientAddress.equals(producer.getClientAddress())) {
                    count++;
                }
            }
        }
        return count;
    }

    public boolean isConsumersExceededOnTopic() {
        if (isSystemTopic()) {
            return false;
        }
        Integer maxConsumersPerTopic = topicPolicies.getMaxConsumerPerTopic().get();
        if (maxConsumersPerTopic != null && maxConsumersPerTopic > 0
                && maxConsumersPerTopic <= getNumberOfConsumers()) {
            return true;
        }
        return false;
    }

    protected boolean isSameAddressConsumersExceededOnTopic(Consumer consumer) {
        if (isSystemTopic()) {
            return false;
        }
        final int maxSameAddressConsumers = brokerService.pulsar().getConfiguration()
                .getMaxSameAddressConsumersPerTopic();

        if (maxSameAddressConsumers > 0
                && getNumberOfSameAddressConsumers(consumer.getClientAddress()) >= maxSameAddressConsumers) {
            return true;
        }

        return false;
    }

    public abstract int getNumberOfConsumers();
    public abstract int getNumberOfSameAddressConsumers(String clientAddress);

    protected int getNumberOfSameAddressConsumers(final String clientAddress,
            final Collection<? extends Subscription> subscriptions) {
        int count = 0;
        if (clientAddress != null) {
            for (Subscription subscription : subscriptions) {
                count += subscription.getNumberOfSameAddressConsumers(clientAddress);
            }
        }
        return count;
    }

    protected int getNumberOfConsumers(final Collection<? extends Subscription> subscriptions) {
        int count = 0;
        for (Subscription subscription : subscriptions) {
            count += subscription.getConsumers().size();
        }
        return count;
    }

    protected CompletableFuture<Void> addConsumerToSubscription(Subscription subscription, Consumer consumer) {
        if (isConsumersExceededOnTopic()) {
            log.warn("Attempting to add consumer to topic which reached max consumers limit");
            return FutureUtil.failedFuture(new ConsumerBusyException("Topic reached max consumers limit"));
        }

        if (isSameAddressConsumersExceededOnTopic(consumer)) {
            log.warn("Attempting to add consumer to topic which reached max same address consumers limit");
            return FutureUtil.failedFuture(new ConsumerBusyException("Topic reached max same address consumers limit"));
        }

        return subscription.addConsumer(consumer);
    }

    protected Consumer getActiveConsumer(Subscription subscription) {
        Dispatcher dispatcher = subscription.getDispatcher();
        if (dispatcher instanceof AbstractDispatcherSingleActiveConsumer) {
            return ((AbstractDispatcherSingleActiveConsumer) dispatcher).getActiveConsumer();
        }
        return null;
    }

    protected boolean hasProducersActive() {
        return !producers.isEmpty();
    }

    protected boolean hasActiveReplicators() {
        for (Replicator replicator : getReplicators().values()) {
            if (replicator.isConnected()) {
                return true;
            }
        }
        return false;
    }

    protected boolean hasLocalProducers() {
        if (producers.isEmpty()) {
            return false;
        }
        for (Producer producer : producers.values()) {
            if (!producer.isRemote()) {
                return true;
            }
        }
        return false;
    }

    public void disconnectReplicatorsIfNoTrafficAndBacklog() {
        for (Replicator replicator : getReplicators().values()) {
            if (replicator instanceof PersistentReplicator persistentReplicator) {
                persistentReplicator.disconnectIfNoTrafficAndBacklog();
            }
        }
        for (Replicator replicator : getShadowReplicators().values()) {
            if (replicator instanceof PersistentReplicator persistentReplicator) {
                persistentReplicator.disconnectIfNoTrafficAndBacklog();
            }
        }
    }

    @Override
    public String toString() {
        return MoreObjects.toStringHelper(this).add("topic", topic).toString();
    }

    @Override
    public Map<String, Producer> getProducers() {
        return producers;
    }


    @Override
    public BrokerService getBrokerService() {
        return brokerService;
    }

    @Override
    public String getName() {
        return topic;
    }

    @Override
    public boolean isEncryptionRequired() {
        return isEncryptionRequired;
    }

    @Override
    public boolean getSchemaValidationEnforced() {
        return topicPolicies.getSchemaValidationEnforced().get();
    }

    public void markBatchMessagePublished() {
        this.hasBatchMessagePublished = true;
    }

    public String getReplicatorPrefix() {
        return replicatorPrefix;
    }

    protected String getSchemaId() {
        String base = TopicName.get(getName()).getPartitionedTopicName();
        return TopicName.get(base).getSchemaName();
    }
    @Override
    public CompletableFuture<Boolean> hasSchema() {
        return brokerService.pulsar().getSchemaRegistryService().getSchema(getSchemaId()).thenApply(Objects::nonNull)
                .exceptionally(e -> {
                    Throwable ex = e.getCause();
                    if (brokerService.pulsar().getConfig().isSchemaLedgerForceRecovery()
                            && (ex instanceof SchemaException && !((SchemaException) ex).isRecoverable())) {
                        return false;
                    }
                    throw ex instanceof CompletionException ? (CompletionException) ex : new CompletionException(ex);
                });
    }

    @Override
    public CompletableFuture<SchemaVersion> addSchema(SchemaData schema) {
        return addSchema(schema, false);
    }

    @Override
    public CompletableFuture<SchemaVersion> addSchema(SchemaData schema, boolean isReplicatorProducer) {
        if (schema == null) {
            return CompletableFuture.completedFuture(SchemaVersion.Empty);
        }

        String id = getSchemaId();
        SchemaRegistryService schemaRegistryService = brokerService.pulsar().getSchemaRegistryService();

        if (allowAutoUpdateSchema(isReplicatorProducer)) {
            return schemaRegistryService.putSchemaIfAbsent(id, schema, getSchemaCompatibilityStrategy());
        } else {
            return schemaRegistryService.trimDeletedSchemaAndGetList(id).thenCompose(schemaAndMetadataList ->
                    schemaRegistryService.getSchemaVersionBySchemaData(schemaAndMetadataList, schema)
                            .thenCompose(schemaVersion -> {
                                if (schemaVersion == null) {
                                    return FutureUtil.failedFuture(new IncompatibleSchemaException(
                                            "Schema not found and schema auto updating is disabled."));
                                } else {
                                    return CompletableFuture.completedFuture(schemaVersion);
                                }
                            }));
        }
    }

    private boolean allowAutoUpdateSchema(boolean isReplicatorProducer) {
        if (brokerService.isSystemTopic(topic)) {
            return true;
        }
        // Allowed auto updating.
        boolean allowSchemaAutoUpdate = isAllowAutoUpdateSchema == null
                ? brokerService.pulsar().getConfig().isAllowAutoUpdateSchemaEnabled()
                : isAllowAutoUpdateSchema;
        if (allowSchemaAutoUpdate) {
            return true;
        }
        // Allowed replicator to update schemas.
        return isReplicatorProducer && isAllowAutoUpdateSchemaWithReplicator;
    }

    @Override
    public CompletableFuture<SchemaVersion> deleteSchema() {
        return brokerService.deleteSchema(TopicName.get(getName()));
    }

    @Override
    public CompletableFuture<Void> checkSchemaCompatibleForConsumer(SchemaData schema) {
        String id = getSchemaId();
        return brokerService.pulsar()
                .getSchemaRegistryService()
                .checkConsumerCompatibility(id, schema, getSchemaCompatibilityStrategy());
    }

    @Override
    public CompletableFuture<Optional<Long>> addProducer(Producer producer,
                                                         CompletableFuture<Void> producerQueuedFuture) {
        checkArgument(producer.getTopic() == this);

        return brokerService.checkTopicNsOwnership(getName())
                .thenCompose(__ ->
                        incrementTopicEpochIfNeeded(producer, producerQueuedFuture))
                .thenCompose(producerEpoch ->
                        internalAddProducer(producer).whenComplete((ignore, ex) -> {
                            if (ex != null) {
                                handleExclusiveProducerAddFailed(producer);
                            }
                        }).thenApply(ignore -> {
                            USAGE_COUNT_UPDATER.incrementAndGet(this);
                            log.debug()
                                    .attr("producerName", producer.getProducerName())
                                    .attr("usageCount", USAGE_COUNT_UPDATER.get(this))
                                    .log("Added producer");
                            return producerEpoch;
                        }));
    }

    protected CompletableFuture<Optional<Long>> incrementTopicEpochIfNeeded(Producer producer,
            CompletableFuture<Void> producerQueuedFuture) {
        lock.writeLock().lock();
        try {
            switch (producer.getAccessMode()) {
            case Shared:
                if (hasExclusiveProducerOrWaiters()) {
                    return FutureUtil.failedFuture(exclusiveAccessConflictException());
                } else {
                    // Normal producer getting added, we don't need a new epoch
                    return CompletableFuture.completedFuture(topicEpoch);
                }

            case Exclusive:
                if (hasExclusiveProducer() || !waitingExclusiveProducers.isEmpty()) {
                    return FutureUtil.failedFuture(
                            new ProducerFencedException(
                                    "Topic has an existing exclusive producer: " + getExclusiveProducerName()));
                } else if (!producers.isEmpty()) {
                    return FutureUtil.failedFuture(new ProducerFencedException("Topic has existing shared producers"));
                }
                return handleTopicEpochForExclusiveProducer(producer);
            case ExclusiveWithFencing:
                if (hasStaleTopicEpoch(producer)) {
                    // A fenced producer that reconnects must not fence out the producer that replaced it
                    return FutureUtil.failedFuture(staleTopicEpochException(producer));
                }
                if (hasExclusiveProducer() || !producers.isEmpty()) {
                    // clear all waiting producers
                    // otherwise closing any producer will trigger the promotion
                    // of the next pending producer
                    List<Pair<Producer, CompletableFuture<Optional<Long>>>> waitingExclusiveProducersCopy =
                            new ArrayList<>(waitingExclusiveProducers);
                    waitingExclusiveProducers.clear();
                    waitingExclusiveProducersCopy.forEach((Pair<Producer,
                                                           CompletableFuture<Optional<Long>>> handle) -> {
                        log.info().attr("key", handle.getKey()).log("Failing waiting producer");
                        handle.getValue().completeExceptionally(new ProducerFencedException("Fenced out"));
                        handle.getKey().close(true);
                    });
                    producers.forEach((k, currentProducer) -> {
                        log.info()
                                .attr("currentProducer", currentProducer)
                                .log("Fencing out producer");
                        currentProducer.fence();
                    });
                }
                return handleTopicEpochForExclusiveProducer(producer);
            case WaitForExclusive: {
                if (hasExclusiveProducer() || !producers.isEmpty()) {
                    CompletableFuture<Optional<Long>> future = new CompletableFuture<>();
                    log.info()
                            .attr("producer", producer)
                            .log("Queuing producer since there's already a producer");
                    waitingExclusiveProducers.add(Pair.of(producer, future));
                    producerQueuedFuture.complete(null);
                    // The last shared producer may have left after the check above and seen an empty queue.
                    promoteNextWaitingProducerIfIdle();
                    return future;
                }
                return handleTopicEpochForExclusiveProducer(producer);
            }

            default:
                return FutureUtil.failedFuture(
                        new BrokerServiceException("Invalid producer access mode: " + producer.getAccessMode()));
            }

        } catch (Exception e) {
            log.error()
                    .exception(e)
                    .log("Encountered unexpected error during exclusive producer creation");
            return FutureUtil.failedFuture(new BrokerServiceException(e));
        } finally {
            lock.writeLock().unlock();
        }
    }

    // must be called with the write lock held
    private boolean hasStaleTopicEpoch(Producer producer) {
        if (producer.getTopicEpoch().isEmpty()) {
            return false;
        }
        long producerEpoch = producer.getTopicEpoch().get();
        long currentEpoch = topicEpoch.orElse(-1L);
        // While a new producer takes the topic over, the topic epoch is about to move past the current epoch
        return producerEpoch < currentEpoch || (producerTakingOver != null && producerEpoch == currentEpoch);
    }

    private ProducerFencedException staleTopicEpochException(Producer producer) {
        return new ProducerFencedException(
                String.format("Topic epoch has already moved. Current epoch: %d, Producer epoch: %d%s",
                        topicEpoch.get(), producer.getTopicEpoch().get(),
                        producerTakingOver != null ? ", and a new producer is taking the topic over" : ""));
    }

    // must be called with the write lock held
    private CompletableFuture<Long> incrementTopicEpochFor(Producer producer) {
        producerTakingOver = producer;
        return FutureUtil.supplySafely(() -> incrementTopicEpoch(topicEpoch)).whenComplete((epoch, ex) -> {
            lock.writeLock().lock();
            try {
                if (ex == null) {
                    topicEpoch = Optional.of(epoch);
                }
                if (producerTakingOver == producer) {
                    producerTakingOver = null;
                }
            } finally {
                lock.writeLock().unlock();
            }
        });
    }

    private CompletableFuture<Optional<Long>> handleTopicEpochForExclusiveProducer(Producer producer) {
        if (hasStaleTopicEpoch(producer)) {
            // If a producer reconnects, but all the topic epoch has already moved forward, this producer needs
            // to be fenced, because a new producer had been present in between.
            return FutureUtil.failedFuture(staleTopicEpochException(producer));
        }
        // There are currently no existing producers
        exclusiveProducer = producer;

        CompletableFuture<Long> future;
        if (producer.getTopicEpoch().isPresent()) {
            future = setTopicEpoch(producer.getTopicEpoch().get());
        } else {
            future = incrementTopicEpochFor(producer);
        }
        future.exceptionally(ex -> {
            releaseExclusiveProducer(producer);
            return null;
        });

        return future.thenApply(epoch -> {
            topicEpoch = Optional.of(epoch);
            return topicEpoch;
        });
    }

    protected abstract CompletableFuture<Long> setTopicEpoch(long newEpoch);

    protected abstract CompletableFuture<Long> incrementTopicEpoch(Optional<Long> currentEpoch);

    @Override
    public void recordAddLatency(long latency, TimeUnit unit) {
        addEntryLatencyStatsUsec.addValue(unit.toMicros(latency));

        brokerService.getPulsarStats().recordPublishLatency(latency, unit);
    }

    @Override
    public long increasePublishLimitedTimes() {
        TOTAL_RATE_LIMITED_UPDATER.incrementAndGet(this);
        return RATE_LIMITED_UPDATER.incrementAndGet(this);
    }


    @Override
    public void incrementPublishCount(Producer producer, int numOfMessages, long msgSizeInBytes) {
        handlePublishThrottling(producer, numOfMessages, msgSizeInBytes);

        // increase counters
        bytesInCounter.add(msgSizeInBytes);
        msgInCounter.add(numOfMessages);

        if (isSystemTopic()) {
            systemTopicBytesInCounter.add(msgSizeInBytes);
        }

        if (producer.isRemote()) {
            var remoteClusterName = producer.getRemoteCluster();
            var replicator = getReplicators().get(remoteClusterName);
            if (replicator != null) {
                replicator.getStats().incrementPublishCount(numOfMessages, msgSizeInBytes);
            }
        }
    }

    private void handlePublishThrottling(Producer producer, int numOfMessages, long msgSizeInBytes) {
        // consume tokens from rate limiters and possibly throttle the connection that published the message
        // if it's publishing too fast. Each connection will be throttled lazily when they publish messages.
        for (PublishRateLimiter rateLimiter : activeRateLimiters) {
            rateLimiter.handlePublishThrottling(producer, numOfMessages, msgSizeInBytes);
        }
    }

    private void updateActiveRateLimiters() {
        List<PublishRateLimiter> updatedRateLimiters = new ArrayList<>();
        updatedRateLimiters.add(this.topicPublishRateLimiter);
        updatedRateLimiters.add(getBrokerPublishRateLimiter());
        if (isResourceGroupRateLimitingEnabled()) {
            updatedRateLimiters.add(resourceGroupPublishLimiter);
        }
        activeRateLimiters = updatedRateLimiters.stream().filter(Objects::nonNull).toList();
    }

    public void updateDispatchRateLimiter() {
    }


    protected void checkTopicFenced() throws BrokerServiceException {
        if (isFenced) {
            log.warn("Attempting to add producer to a fenced topic");
            throw new BrokerServiceException.TopicFencedException("Topic is temporarily unavailable");
        }
    }

    protected CompletableFuture<Void> internalAddProducer(Producer producer) {
        // Check the topic state under the lock on every attempt, including the retry after the old producer's
        // connection liveness check, since the topic may have been closed while that check was in progress.
        lock.writeLock().lock();
        try {
            checkTopicFenced();
            if (isMigrated()) {
                log.warn("Attempting to add producer to a migrated topic");
                throw new TopicMigratedException("Topic was already migrated");
            } else if (isTerminated()) {
                log.warn("Attempting to add producer to a terminated topic");
                throw new TopicTerminatedException("Topic was already terminated");
            }

            if (producer.getAccessMode() == ProducerAccessMode.Shared) {
                if (hasExclusiveProducerOrWaiters()) {
                    return FutureUtil.failedFuture(exclusiveAccessConflictException());
                }
            } else if (exclusiveProducer != producer) {
                return FutureUtil.failedFuture(new ProducerFencedException("Fenced out"));
            }

            if (isSameAddressProducersExceeded(producer)) {
                log.warn("Attempting to add producer to topic which reached max same address producers limit");
                return CompletableFuture.failedFuture(new BrokerServiceException.ProducerBusyException(
                        "Topic '" + topic + "' reached max same address producers limit"));
            }

            log.debug()
                    .attr("producerName", producer.getProducerName())
                    .log("Got request to create producer");

            Producer existProducer = producers.putIfAbsent(producer.getProducerName(), producer);
            if (existProducer != null) {
                return tryOverwriteOldProducer(existProducer, producer);
            } else if (!producer.isRemote()) {
                USER_CREATED_PRODUCER_COUNTER_UPDATER.incrementAndGet(this);
            }
            return CompletableFuture.completedFuture(null);
        } catch (BrokerServiceException e) {
            return FutureUtil.failedFuture(e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    private CompletableFuture<Void> tryOverwriteOldProducer(Producer oldProducer, Producer newProducer) {
        if (newProducer.isSuccessorTo(oldProducer)) {
            oldProducer.close(false);
            if (!producers.replace(newProducer.getProducerName(), oldProducer, newProducer)) {
                // Met concurrent update, throw exception here so that client can try reconnect later.
                return CompletableFuture.failedFuture(new BrokerServiceException.NamingException("Producer with name '"
                        + newProducer.getProducerName() + "' replace concurrency error"));
            } else {
                handleProducerRemoved(oldProducer);
                return CompletableFuture.completedFuture(null);
            }
        } else {
            // If a producer with the same name tries to use a new connection, async check the old connection is
            // available. The producers related the connection that not available are automatically cleaned up.
            if (!Objects.equals(oldProducer.getCnx(), newProducer.getCnx())) {
                return oldProducer.getCnx().checkConnectionLiveness().thenCompose(previousIsActive -> {
                    if (previousIsActive.isEmpty() || previousIsActive.get()) {
                        return CompletableFuture.failedFuture(new BrokerServiceException.NamingException(
                                "Producer with name '" + newProducer.getProducerName()
                                        + "' is already connected to topic '" + topic + "'"));
                    } else {
                        // If the connection of the previous producer is not active, the method
                        // "cnx().checkConnectionLiveness()" will trigger the close for it and kick off the previous
                        // producer. So try to add current producer again.
                        // The recursive call will be stopped by these two case(This prevents infinite call):
                        //   1. add current producer success.
                        //   2. once another same name producer registered.
                        return internalAddProducer(newProducer);
                    }
                });
            }
            return CompletableFuture.failedFuture(new BrokerServiceException.NamingException(
                    "Producer with name '" + newProducer.getProducerName() + "' is already connected to topic '"
                            + topic + "'"));
        }
    }

    private boolean isUserProvidedProducerName(Producer producer){
        //considered replicator producer as generated name producer
        return producer.isUserProvidedProducerName() && !producer.getProducerName().startsWith(replicatorPrefix);
    }


    @Override
    public void removeProducer(Producer producer) {
        checkArgument(producer.getTopic() == this);

        if (producers.remove(producer.getProducerName(), producer)) {
            if (!producer.isRemote()) {
                USER_CREATED_PRODUCER_COUNTER_UPDATER.decrementAndGet(this);
            }
            handleProducerRemoved(producer);
        }
    }

    /**
     * Removes the producer from the {@code WaitForExclusive} queue and fails its pending admission, but only if it is
     * still queued. Holds the same lock as promotion, so a producer that was already promoted (its epoch write in
     * flight) is left alone: the admission completion path cleans it up.
     *
     * @return true if the producer was still queued and has been removed
     */
    public boolean removeWaitingExclusiveProducer(Producer producer, Throwable cause) {
        // Fast path: most disconnects (e.g. mass disconnects on unload) involve no waiting producers
        if (waitingExclusiveProducers.isEmpty()) {
            return false;
        }
        CompletableFuture<Optional<Long>> waitingFuture = null;
        lock.writeLock().lock();
        try {
            Iterator<Pair<Producer, CompletableFuture<Optional<Long>>>> it = waitingExclusiveProducers.iterator();
            while (it.hasNext()) {
                Pair<Producer, CompletableFuture<Optional<Long>>> pair = it.next();
                if (pair.getKey() == producer) {
                    it.remove();
                    waitingFuture = pair.getValue();
                    break;
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
        if (waitingFuture == null) {
            return false;
        }
        waitingFuture.completeExceptionally(cause);
        return true;
    }

    protected void handleProducerRemoved(Producer producer) {
        // decrement usage only if this was a valid producer close
        USAGE_COUNT_UPDATER.decrementAndGet(this);
        // this conditional check is an optimization so we only need to acquire the write lock
        // and execute following routine when:
        // 1. If there was an exclusive producer before.
        // 2. If this was the last producer closed and there are waiting exclusive producers
        if (hasExclusiveProducer() || (producers.isEmpty() && !waitingExclusiveProducers.isEmpty())) {
            releaseExclusiveProducer(producer);
        }
        log.debug()
                .attr("producerName", producer.getProducerName())
                .attr("usageCount", USAGE_COUNT_UPDATER.get(this))
                .log("Removed producer");
        lastActive = System.nanoTime();
    }

    private boolean hasExclusiveProducer() {
        return exclusiveProducer != null;
    }

    // Must be called with the write lock held.
    private boolean hasExclusiveProducerOrWaiters() {
        return hasExclusiveProducer() || !waitingExclusiveProducers.isEmpty();
    }

    private ProducerBusyException exclusiveAccessConflictException() {
        return new ProducerBusyException(hasExclusiveProducer()
                ? "Topic has an existing exclusive producer: " + getExclusiveProducerName()
                : "Topic has a producer waiting for exclusive access");
    }

    private String getExclusiveProducerName() {
        Producer producer = exclusiveProducer;
        return producer != null ? producer.getProducerName() : null;
    }

    private void releaseExclusiveProducer(Producer producer) {
        lock.writeLock().lock();
        try {
            if (exclusiveProducer == producer) {
                exclusiveProducer = null;
            }
            promoteNextWaitingProducerIfIdle();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void handleExclusiveProducerAddFailed(Producer producer) {
        lock.writeLock().lock();
        try {
            if (exclusiveProducer == producer && producers.get(producer.getProducerName()) != producer) {
                // This producer will never be removed, so hand over to one that will be, if any
                exclusiveProducer = producers.values().stream().findFirst().orElse(null);
                promoteNextWaitingProducerIfIdle();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    // must be called with the write lock held
    private void promoteNextWaitingProducerIfIdle() {
        if (exclusiveProducer != null || !producers.isEmpty()) {
            return;
        }
        Pair<Producer, CompletableFuture<Optional<Long>>> nextWaitingProducer = waitingExclusiveProducers.poll();
        if (nextWaitingProducer != null) {
            Producer nextProducer = nextWaitingProducer.getKey();
            CompletableFuture<Optional<Long>> producerFuture = nextWaitingProducer.getValue();
            exclusiveProducer = nextProducer;

            CompletableFuture<Long> future;
            if (nextProducer.getTopicEpoch().isPresent()) {
                future = setTopicEpoch(nextProducer.getTopicEpoch().get());
            } else {
                future = incrementTopicEpochFor(nextProducer);
            }

            future.thenAccept(epoch -> {
                topicEpoch = Optional.of(epoch);
                producerFuture.complete(topicEpoch);
            }).exceptionally(ex -> {
                producerFuture.completeExceptionally(ex);
                releaseExclusiveProducer(nextProducer);
                return null;
            });
        }
    }

    public void handleConsumerAdded(String subscriptionName, String consumerName) {
        USAGE_COUNT_UPDATER.incrementAndGet(this);
        log.debug()
                .attr("subscriptionName", subscriptionName)
                .attr("consumerName", consumerName)
                .attr("usageCount", USAGE_COUNT_UPDATER.get(this))
                .log("Added consumer");
    }

    public void decrementUsageCount() {
        USAGE_COUNT_UPDATER.decrementAndGet(this);
    }

    public long currentUsageCount() {
        return usageCount;
    }


    public PublishRateLimiter getTopicPublishRateLimiter() {
        return topicPublishRateLimiter;
    }

    public PublishRateLimiter getBrokerPublishRateLimiter() {
        return brokerService.getBrokerPublishRateLimiter();
    }

    /**
     * @deprecated Avoid using the deprecated method
     * #{@link org.apache.pulsar.broker.resources.NamespaceResources#getPoliciesIfCached(NamespaceName)} and we can use
     * #{@link AbstractTopic#updateResourceGroupLimiter(Policies)} to instead of it.
     */
    @Deprecated
    public void updateResourceGroupLimiter(Optional<Policies> optPolicies) {
        Policies policies;
        try {
            policies = optPolicies.orElseGet(() ->
                brokerService.pulsar()
                    .getPulsarResources()
                    .getNamespaceResources()
                    .getPoliciesIfCached(TopicName.get(topic).getNamespaceObject())
                    .orElseGet(Policies::new));
        } catch (Exception e) {
            log.warn()
                    .exceptionMessage(e)
                    .log("Error getting policies and publish throttling will be disabled");
            policies = new Policies();
        }
        updateResourceGroupLimiter(policies);
    }

    public void updateResourceGroupLimiter(@NonNull Policies namespacePolicies) {
        requireNonNull(namespacePolicies);
        applyResourceGroupLimiter(namespacePolicies.resource_group_name);
    }

    private void applyResourceGroupLimiter(String rgName) {
        cancelPendingResourceGroup();
        if (rgName != null) {
            var service = brokerService.getPulsar().getResourceGroupServiceManager();
            ResourceGroup resourceGroup = service.resourceGroupGet(rgName);
            if (resourceGroup != null) {
                this.resourceGroupRateLimitingEnabled = true;
                this.resourceGroupPublishLimiter = resourceGroup.getResourceGroupPublishLimiter();
                log.info()
                        .attr("resourceGroup", rgName)
                        .log("Using resource group rate limiter for topic");
            } else {
                waitForResourceGroup(rgName, service.whenResourceGroupAvailable(rgName));
            }
        } else {
            if (this.resourceGroupRateLimitingEnabled) {
                this.resourceGroupPublishLimiter = null;
                this.resourceGroupRateLimitingEnabled = false;
            }
        }
        updateActiveRateLimiters();
    }

    private void waitForResourceGroup(String name, CompletableFuture<Void> ready) {
        pendingResourceGroup = ready;
        // Close may have raced with registration.
        if (policyListenerClosed) {
            cancelPendingResourceGroup();
            return;
        }
        ready.thenRunAsync(() -> {
            // A notification may already be queued when the policy changes. Look up the group
            // again since it may have been deleted or recreated in the meantime.
            if (pendingResourceGroup == ready) {
                applyResourceGroupLimiter(name);
            }
        }, getPoliciesNotifyThread());
    }

    private void cancelPendingResourceGroup() {
        var pending = pendingResourceGroup;
        if (pending != null) {
            pendingResourceGroup = null;
            pending.cancel(false);
        }
    }

    private void updateBrokerEntryFilterNames() {
        topicPolicies.getEntryFilters().updateBrokerValue(new EntryFilters(String.join(",",
                brokerService.pulsar().getConfiguration().getEntryFilterNames())));
    }

    // entryFilterNames is dynamic and can be updated online.
    public void updateBrokerEntryFilters() {
        updateBrokerEntryFilterNames();
        updateEntryFilters();
    }

    public void updateEntryFilters() {
        final List<EntryFilter> replaced = reloadEntryFilters();
        // The existing dispatchers cache the filters, so they have to switch to the new ones before the replaced
        // filters are closed.
        refreshSubscriptionEntryFilters();
        // A dispatcher may be filtering a batch with the replaced filters, so they are closed after a delay.
        brokerService.closeReplacedEntryFilters(replaced);
    }

    /**
     * Makes the dispatchers of the existing subscriptions resolve their entry filters again. The dispatchers resolve
     * them when they are created, so they have to be told when the entry filters of the topic or the dynamic
     * {@code allowOverrideEntryFilters} configuration change.
     */
    public void refreshSubscriptionEntryFilters() {
        // Called from the constructor before the subclass has initialized its subscriptions.
        final Map<String, ? extends Subscription> subscriptions = getSubscriptions();
        if (subscriptions == null) {
            return;
        }
        subscriptions.values().forEach(subscription -> {
            // A failure of one subscription must not stop the others or the policy update that triggered this.
            try {
                if (subscription.getDispatcher() instanceof EntryFilterSupport entryFilterSupport) {
                    entryFilterSupport.refreshEntryFilters();
                }
            } catch (Throwable e) {
                log.warn()
                        .exception(e)
                        .attr("subscription", subscription.getName())
                        .log("Failed to refresh the entry filters of the subscription");
            }
        });
    }

    /**
     * Loads the entry filters of the current policy.
     *
     * @return the filters that were replaced and have to be closed once no dispatcher uses them any more
     */
    private List<EntryFilter> reloadEntryFilters() {
        synchronized (entryFiltersUpdateLock) {
            if (closedEntryFilters != null) {
                // The topic is closed, so a list loaded now would never be closed.
                return Collections.emptyList();
            }
            final Pair<String, List<EntryFilter>> previous = entryFilters;
            final List<EntryFilter> replaced = previous == null ? Collections.emptyList() : previous.getRight();
            final EntryFilters entryFiltersPolicy = isSystemTopic() ? null : getEntryFiltersPolicy();
            if (entryFiltersPolicy == null || StringUtils.isBlank(entryFiltersPolicy.getEntryFilterNames())) {
                entryFilters = Pair.of(null, Collections.emptyList());
                return replaced;
            }
            final String entryFilterNames = entryFiltersPolicy.getEntryFilterNames();
            if (previous != null && entryFilterNames.equals(previous.getLeft())) {
                return Collections.emptyList();
            }
            try {
                final List<EntryFilter> filters =
                        brokerService.getEntryFilterProvider().loadEntryFiltersForPolicy(entryFiltersPolicy);
                entryFilters = Pair.of(entryFilterNames, filters);
            } catch (Throwable e) {
                log.error()
                        .exceptionMessage(e)
                        .log("Failed to load entry filters on topic");
                throw new RuntimeException(e);
            }
            return replaced;
        }
    }

    /**
     * Close the entry filters of the topic and stop loading new ones. It is synchronized with
     * {@link #updateEntryFilters()}, so that a filter list is closed either here or as a replaced list, never both.
     */
    protected void closeEntryFilters() {
        final List<EntryFilter> filters;
        synchronized (entryFiltersUpdateLock) {
            filters = entryFilters == null ? Collections.emptyList() : entryFilters.getRight();
            // Close and delete can both reach this method. A transferring topic can have a different list later.
            if (closedEntryFilters == filters) {
                return;
            }
            closedEntryFilters = filters;
        }
        EntryFilterProvider.closeEntryFilters(filters);
    }

    public long getMsgInCounter() {
        return this.msgInCounter.longValue();
    }

    public long getBytesInCounter() {
        return this.bytesInCounter.longValue();
    }

    public long getMsgOutCounter() {
        return msgOutFromRemovedSubscriptions.longValue()
                + sumSubscriptions(AbstractSubscription::getMsgOutCounter);
    }

    public long getSystemTopicBytesInCounter() {
        return systemTopicBytesInCounter.longValue();
    }

    public long getBytesOutCounter() {
        return bytesOutFromRemovedSubscriptions.longValue()
                + sumSubscriptions(AbstractSubscription::getBytesOutCounter);
    }

    public long getTotalPublishRateLimitCounter() {
        return TOTAL_RATE_LIMITED_UPDATER.get(this);
    }

    private long sumSubscriptions(ToLongFunction<AbstractSubscription> toCounter) {
        return getSubscriptions().values().stream()
                .map(AbstractSubscription.class::cast)
                .mapToLong(toCounter)
                .sum();
    }

    public boolean isDeleteWhileInactive() {
        return topicPolicies.getInactiveTopicPolicies().get().isDeleteWhileInactive();
    }

    public boolean isCloseWhileInactive() {
        return brokerService.pulsar().getConfiguration().isBrokerCloseInactiveTopicsEnabled();
    }

    public boolean deletePartitionedTopicMetadataWhileInactive() {
        return brokerService.pulsar().getConfiguration().isBrokerDeleteInactivePartitionedTopicMetadataEnabled();
    }

    protected abstract boolean isTerminated();

    protected abstract boolean isMigrated();

    public boolean isTransferring() {
        return transferring;
    }
    public InactiveTopicPolicies getInactiveTopicPolicies() {
        return topicPolicies.getInactiveTopicPolicies().get();
    }

    public CompletableFuture<Void> deleteTopicPolicies() {
        if (TopicName.get(getName()).isPartitioned()) {
            return CompletableFuture.completedFuture(null);
        }
        if (TopicName.get(getName()).isSegment()) {
            // a segment owns no policies; they belong to its parent topic://
            return CompletableFuture.completedFuture(null);
        }
        return brokerService.pulsar().getTopicPoliciesService().deleteTopicPoliciesAsync(TopicName.get(topic));
    }

    protected int getWaitingProducersCount() {
        return waitingExclusiveProducers.size();
    }

    protected boolean isExceedMaximumMessageSize(int size, PublishContext publishContext) {
        if (publishContext.isChunked()) {
            //skip topic level max message check if it's chunk message.
            return false;
        }
        int topicMaxMessageSize = topicPolicies.getTopicMaxMessageSize().get();
        if (topicMaxMessageSize <= 0) {
            //invalid setting means this check is disabled.
            return false;
        }
        if (topicMaxMessageSize >= brokerService.pulsar().getConfiguration().getMaxMessageSize()) {
            //broker setting does not contain message header and already handled in client and frameDecoder.
            return false;
        }
        return size > topicMaxMessageSize;
    }

    /**
     * update topic publish dispatcher for this topic.
     */
    public void updatePublishRateLimiter() {
        PublishRate publishRate = topicPolicies.getPublishRate().get();
        if (publishRate.publishThrottlingRateInByte > 0 || publishRate.publishThrottlingRateInMsg > 0) {
            log.info()
                    .attr("publishRate", publishRate)
                    .log("Enabling publish rate limiting on topic");
        } else {
            log.debug("Disabling publish throttling");
        }
        this.topicPublishRateLimiter.update(publishRate);
    }

    // brokerDeleteInactiveTopicsEnabled is dynamic and can be updated online.
    public void updateBrokerInactiveTopicPolicies() {
        ServiceConfiguration config = brokerService.pulsar().getConfiguration();
        topicPolicies.getInactiveTopicPolicies().updateBrokerValue(new InactiveTopicPolicies(
                config.getBrokerDeleteInactiveTopicsMode(),
                config.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(),
                config.isBrokerDeleteInactiveTopicsEnabled()));
    }

    // subscriptionTypesEnabled is dynamic and can be updated online.
    public void updateBrokerSubscriptionTypesEnabled() {
        topicPolicies.getSubscriptionTypesEnabled().updateBrokerValue(
            subTypeStringsToEnumSet(brokerService.pulsar().getConfiguration().getSubscriptionTypesEnabled()));
    }

    @Override
    public HierarchyTopicPolicies getHierarchyTopicPolicies() {
        return topicPolicies;
    }

    public void updateBrokerSubscriptionDispatchRate() {
                topicPolicies.getSubscriptionDispatchRate().updateBrokerValue(
                    subscriptionDispatchRateInBroker(brokerService.pulsar().getConfiguration()));
    }

    public void updateBrokerReplicatorDispatchRate() {
        topicPolicies.getReplicatorDispatchRate().updateBrokerValue(
            replicatorDispatchRateInBroker(brokerService.pulsar().getConfiguration()));
    }

    public void updateBrokerDispatchRate() {
        topicPolicies.getDispatchRate().updateBrokerValue(
            dispatchRateInBroker(brokerService.pulsar().getConfiguration()));
    }

    public void updateBrokerDispatchPauseOnAckStatePersistentEnabled() {
        topicPolicies.getDispatcherPauseOnAckStatePersistentEnabled().updateBrokerValue(
                brokerService.pulsar().getConfiguration().isDispatcherPauseOnAckStatePersistentEnabled());
    }

    public void addFilteredEntriesCount(int filtered) {
        this.filteredEntriesCounter.add(filtered);
    }

    public long getFilteredEntriesCount() {
        return this.filteredEntriesCounter.longValue();
    }

    public void updateBrokerPublishRate() {
        topicPolicies.getPublishRate().updateBrokerValue(
            publishRateInBroker(brokerService.pulsar().getConfiguration()));
    }

    public void updateBrokerSubscribeRate() {
        topicPolicies.getSubscribeRate().updateBrokerValue(
            subscribeRateInBroker(brokerService.pulsar().getConfiguration()));
    }

    public CompletableFuture<Optional<ClusterUrl>> getMigratedClusterUrlAsync() {
        return getMigratedClusterUrlAsync(brokerService.getPulsar(), topic);
    }

    public static CompletableFuture<Boolean> isClusterMigrationEnabled(PulsarService pulsar,
            String topic) {
        return getMigratedClusterUrlAsync(pulsar, topic).thenApply(url -> url.isPresent());
    }

    public static CompletableFuture<Optional<ClusterUrl>> getMigratedClusterUrlAsync(PulsarService pulsar,
            String topic) {
        CompletableFuture<Optional<ClusterUrl>> result = new CompletableFuture<>();
        pulsar.getPulsarResources().getClusterResources().getClusterPoliciesResources()
                .getClusterPoliciesAsync(pulsar.getConfig().getClusterName())
                .thenCombine(isNamespaceMigrationEnabledAsync(pulsar, topic),
                        ((clusterData, isNamespaceMigrationEnabled) -> {
                            Optional<ClusterUrl> url = (clusterData.isPresent() && (clusterData.get().isMigrated()
                                    || isNamespaceMigrationEnabled))
                                            ? Optional.ofNullable(clusterData.get().getMigratedClusterUrl())
                                            : Optional.empty();
                            return url;
                        }))
                .thenAccept(res -> {
                    // cluster policies future is completed by metadata-store thread and continuing further
                    // processing in the same metadata store can cause deadlock while creating topic as
                    // create topic path may have blocking call on metadata-store. so, complete future on a
                    // separate thread to avoid deadlock.
                    completeOnPulsarExecutor(pulsar, () -> result.complete(res));
                }).exceptionally(ex -> {
                    completeOnPulsarExecutor(pulsar, () -> result.completeExceptionally(ex.getCause()));
                    return null;
                });
        return result;
    }

    private static void completeOnPulsarExecutor(PulsarService pulsar, Runnable completion) {
        try {
            pulsar.getExecutor().execute(completion);
        } catch (RejectedExecutionException e) {
            // The executor has been shut down (the broker is closing). Complete inline so that the caller's
            // future is not left pending forever.
            completion.run();
        }
    }

    private static CompletableFuture<Boolean> isNamespaceMigrationEnabledAsync(PulsarService pulsar, String topic) {
        return pulsar.getPulsarResources().getLocalPolicies()
                .getLocalPoliciesAsync(TopicName.get(topic).getNamespaceObject())
                .thenApply(policies -> policies.isPresent() && policies.get().migrated);
    }

    public boolean isSystemCursor(String sub) {
        return COMPACTION_SUBSCRIPTION.equals(sub)
                || (additionalSystemCursorNames != null && additionalSystemCursorNames.contains(sub));
    }

    public static Map<String, String> getCustomMetricLabelsMap(PulsarService pulsar, TopicName topicName) {
        Map<String, String> properties = fetchTopicPropertiesFromCache(pulsar, topicName);
        if (MapUtils.isEmpty(properties)) {
            return Collections.emptyMap();
        }
        Map<String, String> customMetricLabels = new HashMap<>();
        Set<String> allowedCustomLabelKeys = getAllowedTopicPropertyKeysForMetrics(pulsar, topicName);
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (allowedCustomLabelKeys.contains(entry.getKey())) {
                customMetricLabels.put(entry.getKey(), entry.getValue());
            }
        }
        return customMetricLabels;
    }

    private static Set<String> getAllowedTopicPropertyKeysForMetrics(PulsarService pulsar, TopicName topicName) {
        Set<String> allowedKeys = pulsar.getConfiguration().getAllowedTopicPropertyKeysForMetrics();

        NamespaceResources namespaceResources = pulsar.getPulsarResources().getNamespaceResources();
        NamespaceName namespaceName = topicName.getNamespaceObject();
        Optional<Policies> policies = namespaceResources.getPoliciesIfCachedAndAsyncLoad(namespaceName);
        if (policies.isPresent() && policies.get().allowed_topic_property_keys_for_metrics != null) {
            allowedKeys = policies.get().allowed_topic_property_keys_for_metrics;
        }

        return allowedKeys;
    }

    private static Map<String, String> fetchTopicPropertiesFromCache(PulsarService pulsarService, TopicName topicName) {
        // Only persistent topics have properties
        if (!topicName.isPersistent()) {
            return Collections.emptyMap();
        }

        if (!topicName.isPartitioned()) {
            return getNonPartitionedPropertiesAsync(pulsarService, topicName);
        }
        TopicName partitionedTopicName = TopicName.getPartitionedTopicName(topicName.toString());
        PartitionedTopicMetadata metadata = pulsarService.getBrokerService()
            .fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(partitionedTopicName);
        if (metadata.partitions == 0) {
            return getNonPartitionedPropertiesAsync(pulsarService, topicName);
        } else {
            return metadata.properties;
        }
    }

    private static Map<String, String> getNonPartitionedPropertiesAsync(PulsarService pulsarService,
                                                                        TopicName topicName) {
        Optional<Topic> topicOptional = pulsarService.getBrokerService().getTopicIfExists(topicName.toString())
            .getNow(Optional.empty());
        if (topicOptional.isPresent()) {
            return ((PersistentTopic) topicOptional.get()).getManagedLedger().getProperties();
        } else {
            return Collections.emptyMap();
        }
    }

    protected ExecutorService getPoliciesNotifyThread() {
        return topicPoliciesNotifyThread;
    }
}
