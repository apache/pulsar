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

import static org.apache.pulsar.broker.service.AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration;
import static org.apache.pulsar.common.naming.SystemTopicNames.isEventSystemTopic;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentFindCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.AbstractDispatcherSingleActiveConsumer;
import org.apache.pulsar.broker.service.AbstractSubscription;
import org.apache.pulsar.broker.service.AnalyzeBacklogResult;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServerMetadataException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionInvalidCursorPosition;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.EntryFilterSupport;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.FindReason;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleDisabled;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshot;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.FutureUtil;

public class PersistentSubscription extends AbstractSubscription {

    private static final Logger LOG = Logger.get(PersistentSubscription.class);
    protected final Logger log;

    protected final PersistentTopic topic;
    protected final ManagedCursor cursor;
    protected volatile Dispatcher dispatcher;
    protected final String topicName;
    protected final String subName;
    protected final String fullName;

    private static final int FALSE = 0;
    private static final int TRUE = 1;
    private static final long NO_CONSUMER_GENERATION = -1;
    private static final AtomicIntegerFieldUpdater<PersistentSubscription> IS_FENCED_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(PersistentSubscription.class, "isFenced");
    private volatile int isFenced = FALSE;
    private PersistentMessageExpiryMonitor expiryMonitor;

    private volatile long lastExpireTimestamp = 0L;
    private volatile long lastConsumedFlowTimestamp = 0L;
    private volatile long lastMarkDeleteAdvancedTimestamp = 0L;

    // for connected subscriptions, message expiry will be checked if the backlog is greater than this threshold
    private static final int MINIMUM_BACKLOG_FOR_EXPIRY_CHECK = 1000;

    protected static final String REPLICATED_SUBSCRIPTION_PROPERTY = "pulsar.replicated.subscription";

    // Map of properties that is used to mark this subscription as "replicated".
    // Since this is the only field at this point, we can just keep a static
    // instance of the map.
    private static final Map<String, Long> REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES =
            Map.of(REPLICATED_SUBSCRIPTION_PROPERTY, 1L);
    private static final Map<String, Long> NON_REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES = Map.of();

    private volatile ReplicatedSubscriptionSnapshotCache replicatedSubscriptionSnapshotCache;
    @Getter
    private final PendingAckHandle pendingAckHandle;
    private volatile CompletableFuture<Void> fenceFuture;
    private volatile CompletableFuture<Void> inProgressResetCursorFuture;
    // Writes are guarded by this. The Failover dispatcher also reads this without taking the subscription lock.
    // During timestamp lookup consumers are still connected and may acknowledge deliveries.
    private volatile CompletionStage<Void> consumerAckResetCompletion;
    private volatile CompletableFuture<Void> inProgressBacklogClearFuture;
    // Dispatchers armed by the in-flight backlog clear. Any dispatcher that starts buffering for
    // it registers here and is released when the clear settles, whenever it attached.
    private volatile List<PersistentDispatcherMultipleConsumers> inProgressBacklogClearBufferingDispatchers;
    // Keep the last admitted reset identity after completion, including failed resets. A local seek
    // supersedes a previously received remote target even when the mark-delete position is unchanged.
    private volatile CompletableFuture<Void> lastCursorResetFuture;
    // Guarded by this; unlike the reset fence, retirement must never reopen this subscription.
    private boolean nonDurableCursorCleanupStarted;
    private volatile Boolean replicatedControlled;
    private final ServiceConfiguration config;
    /** Held by tests between the cursor delete and the delete of the txn ack records, see {@link #unsubscribe}. */
    private volatile CompletableFuture<Void> txnAckRecordsDeleteGate = CompletableFuture.completedFuture(null);

    static Map<String, Long> getBaseCursorProperties(Boolean isReplicated) {
        return isReplicated != null && isReplicated ? REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES :
                NON_REPLICATED_SUBSCRIPTION_CURSOR_PROPERTIES;
    }

    static Optional<Boolean> getReplicatedSubscriptionConfiguration(ManagedCursor cursor) {
        Long v = cursor.getProperties().get(REPLICATED_SUBSCRIPTION_PROPERTY);
        if (v == null || (v < 0L || v > 1L)) {
            return Optional.empty();
        }
        return Optional.of(v == 1L);
    }

    public PersistentSubscription(PersistentTopic topic, String subscriptionName, ManagedCursor cursor,
                                  Boolean replicated) {
        this(topic, subscriptionName, cursor, replicated, Collections.emptyMap());
    }

    /**
     * Creates a persistent subscription.
     *
     * @deprecated use {@link #PersistentSubscription(PersistentTopic, String, ManagedCursor, Boolean)}
     *             instead. The {@code subscriptionProperties} parameter is no longer read; the
     *             cursor already carries all subscription properties.
     */
    @Deprecated
    public PersistentSubscription(PersistentTopic topic, String subscriptionName, ManagedCursor cursor,
                                  Boolean replicated, Map<String, String> subscriptionProperties) {
        this.topic = topic;
        this.config = topic.getBrokerService().getPulsar().getConfig();
        this.cursor = cursor;
        this.topicName = topic.getName();
        this.subName = subscriptionName;
        this.fullName = MoreObjects.toStringHelper(this).add("topic", topicName).add("name", subName).toString();
        this.log = LOG.with()
                .attr("topic", topicName)
                .attr("subscription", subName)
                .build();
        this.expiryMonitor = new PersistentMessageExpiryMonitor(topic, subscriptionName, cursor, this);
        if (replicated != null) {
            this.setReplicated(replicated);
        }
        if (config.isTransactionCoordinatorEnabled()
                && !isEventSystemTopic(TopicName.get(topicName))
                && !ExtensibleLoadManagerImpl.isInternalTopic(topicName)) {
            this.pendingAckHandle = new PendingAckHandleImpl(this);
        } else {
            this.pendingAckHandle = new PendingAckHandleDisabled();
        }
        IS_FENCED_UPDATER.set(this, FALSE);
    }

    public void updateLastMarkDeleteAdvancedTimestamp() {
        this.lastMarkDeleteAdvancedTimestamp =
                Math.max(this.lastMarkDeleteAdvancedTimestamp, System.currentTimeMillis());
    }

    @Override
    public BrokerInterceptor interceptor() {
        return topic.getBrokerService().getInterceptor();
    }

    @Override
    public String getName() {
        return this.subName;
    }

    @Override
    public Topic getTopic() {
        return topic;
    }

    @Override
    public boolean isReplicated() {
        return replicatedSubscriptionSnapshotCache != null;
    }

    /**
     * A non-durable subscription cannot be replicated: the remote cluster would create a durable subscription for it,
     * which stays after this one is gone.
     *
     * @return true if the replicated property of the cursor was updated
     */
    public boolean setReplicated(boolean replicated) {
        if (replicated && cursor != null && !cursor.isDurable()) {
            return false;
        }
        replicatedControlled = replicated;

        if (!replicated || !config.isEnableReplicatedSubscriptions()) {
            this.replicatedSubscriptionSnapshotCache = null;
        } else if (this.replicatedSubscriptionSnapshotCache == null) {
            this.replicatedSubscriptionSnapshotCache = new ReplicatedSubscriptionSnapshotCache(subName,
                    config.getReplicatedSubscriptionsSnapshotMaxCachedPerSubscription(),
                    getCursor().getManagedLedger()::getNumberOfEntries);
        }

        if (this.cursor != null) {
            if (replicated) {
                if (!config.isEnableReplicatedSubscriptions()) {
                    log.warn()
                            .attr("replicated", replicated)
                            .log("Failed set replicated subscription status to, please enable the "
                                    + "configuration enableReplicatedSubscriptions");
                } else {
                    return this.cursor.putProperty(REPLICATED_SUBSCRIPTION_PROPERTY, 1L);
                }
            } else {
                return this.cursor.removeProperty(REPLICATED_SUBSCRIPTION_PROPERTY);
            }
        }

        return false;
    }

    @Override
    public CompletableFuture<Void> addConsumer(Consumer consumer) {
        CompletableFuture<Void> inProgressResetCursorFuture = this.inProgressResetCursorFuture;
        if (inProgressResetCursorFuture != null) {
            return inProgressResetCursorFuture.handle((ignore, ignoreEx) -> null)
                    .thenCompose(ignore -> addConsumerInternal(consumer));
        } else {
            return addConsumerInternal(consumer);
        }
    }

    private CompletableFuture<Void> addConsumerInternal(Consumer consumer) {
        return pendingAckHandle.pendingAckHandleFuture().thenCompose(future -> {
            synchronized (PersistentSubscription.this) {
                if (nonDurableCursorCleanupStarted) {
                    return FutureUtil.failedFuture(new SubscriptionFencedException("Subscription is fenced"));
                }
                cursor.updateLastActive();
                if (!cursor.isActive()
                        && (topic.getManagedLedger().getConfig().isCacheEvictionByExpectedReadCount()
                        // set the cursor active when it connects, if the backlog size is less than the threshold.
                        // this is configured with the managedLedgerCursorBackloggedThreshold setting
                        || topic.getBackloggedCursorThresholdEntries() < 0
                        || cursor.getNumberOfEntries() <= topic.getBackloggedCursorThresholdEntries())) {
                    // If the cursor is not active, we need to set it active
                    cursor.setActive();
                }

                if (IS_FENCED_UPDATER.get(this) == TRUE) {
                    log.warn().attr("consumer", consumer).log("Attempting to add consumer on a fenced subscription");
                    return FutureUtil.failedFuture(new SubscriptionFencedException("Subscription is fenced"));
                }

                if (dispatcher == null || !dispatcher.isConsumerConnected()) {
                    if (consumer.subType() == null) {
                        return FutureUtil.failedFuture(new ServerMetadataException("Unsupported subscription type"));
                    }
                    dispatcher = reuseOrCreateDispatcher(dispatcher, consumer);
                    List<PersistentDispatcherMultipleConsumers> bufferingDispatchers =
                            inProgressBacklogClearBufferingDispatchers;
                    if (bufferingDispatchers != null
                            && dispatcher instanceof PersistentDispatcherMultipleConsumers created) {
                        // A dispatcher created while a backlog clear is running buffers from the
                        // start, so a delayed entry it reads before the clear settles is not
                        // erased by that cleanup. Register it so the settle releases it even if
                        // it attached after the cleanup already started.
                        created.startBufferingDelayedMessagesForBacklogClear();
                        if (!bufferingDispatchers.contains(created)) {
                            bufferingDispatchers.add(created);
                        }
                    }
                } else {
                    Optional<CompletableFuture<Void>> compatibilityError =
                            checkForConsumerCompatibilityErrorWithDispatcher(dispatcher, consumer);
                    if (compatibilityError.isPresent()) {
                        return compatibilityError.get();
                    }
                }

                consumer.setOrdinaryAckGeneration(pendingAckHandle.getOrdinaryAckGeneration());
                CompletableFuture<Void> added = dispatcher.addConsumer(consumer);
                if (consumer.subType() != SubType.Exclusive || added.isDone()) {
                    return added;
                }
                // An Exclusive replacement can wait for the previous connection's liveness check across
                // a seek. Bind it to the generation at attachment before returning the subscribe response.
                return added.thenCompose(ignored -> {
                    // During timestamp lookup this consumer can still receive and ACK before disconnection.
                    CompletionStage<Void> reset = consumerAckResetCompletion;
                    return reset == null ? CompletableFuture.completedFuture(null) : reset;
                }).thenRun(() -> consumer.setOrdinaryAckGeneration(pendingAckHandle.getOrdinaryAckGeneration()));
            }
        });
    }

    /**
     * Create a new dispatcher or reuse the existing one when it's compatible with the new consumer.
     * This protected method can be overridded for testing purpose for injecting test dispatcher instances with
     * special behaviors.
     * @param dispatcher the existing dispatcher
     * @param consumer the new consumer
     * @return the dispatcher to use, either the existing one or a new one
     */
    protected Dispatcher reuseOrCreateDispatcher(Dispatcher dispatcher, Consumer consumer) {
        Dispatcher previousDispatcher = null;
        switch (consumer.subType()) {
            case Exclusive:
                if (dispatcher == null || dispatcher.getType() != SubType.Exclusive) {
                    previousDispatcher = dispatcher;
                    dispatcher = new PersistentDispatcherSingleActiveConsumer(
                            cursor, SubType.Exclusive, 0, topic, this);
                }
                break;
            case Shared:
                if (dispatcher == null || dispatcher.getType() != SubType.Shared) {
                    previousDispatcher = dispatcher;
                    dispatcher = new PersistentDispatcherMultipleConsumers(topic, cursor, this);
                }
                break;
            case Failover:
                int partitionIndex = TopicName.getPartitionIndex(topicName);
                if (dispatcher == null || dispatcher.getType() != SubType.Failover) {
                    previousDispatcher = dispatcher;
                    dispatcher = new PersistentDispatcherSingleActiveConsumer(cursor, SubType.Failover,
                            partitionIndex, topic, this);
                }
                break;
            case Key_Shared:
                KeySharedMeta ksm = consumer.getKeySharedMeta();
                if (dispatcher == null || dispatcher.getType() != SubType.Key_Shared
                        || !((StickyKeyDispatcher) dispatcher)
                        .hasSameKeySharedPolicy(ksm)) {
                    previousDispatcher = dispatcher;
                    if (ksm.isEntryBucketDispatch()) {
                        // PIP-486 scalable-topic segment shared by entry-bucket. Always uses the
                        // modern implementation; the classic dispatcher has no bucket support.
                        dispatcher = new PersistentEntryBucketDispatcherMultipleConsumers(topic, cursor,
                                this, config, ksm);
                    } else {
                        dispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(topic, cursor, this,
                                config, ksm);
                    }
                }
                break;
        }

        if (previousDispatcher != null) {
            previousDispatcher.close().thenRun(() -> {
                log.info()
                        .log("Successfully closed previous dispatcher");
            }).exceptionally(ex -> {
                log.error()
                        .exception(ex)
                        .log("Failed to close previous dispatcher");
                return null;
            });
        }

        return dispatcher;
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer, boolean isResetCursor) throws BrokerServiceException {
        cursor.updateLastActive();
        if (dispatcher != null) {
            dispatcher.removeConsumer(consumer);
        }

        // preserve accumulative stats form removed consumer
        ConsumerStatsImpl stats = consumer.getStats();
        bytesOutFromRemovedConsumers.add(stats.bytesOutCounter);
        msgOutFromRemovedConsumer.add(stats.msgOutCounter);

        if (dispatcher != null && dispatcher.getConsumers().isEmpty()) {
            // The consumers that a fenced subscription disconnects, when it is closed or reset, are expected back
            if (IS_FENCED_UPDATER.get(this) == FALSE) {
                cursor.markIdle();
            }
            deactivateCursor();
            // Remove the cursor from the waiting cursors list.
            // For durable cursors, we should *not* cancel the pending read with cursor.cancelPendingReadRequest.
            // This is because internally, in the dispatcher implementations, there is a "havePendingRead" flag
            // that is not reset. If the pending read is cancelled, the dispatcher will not continue reading from
            // the managed ledger when a new consumer is added to the dispatcher since based on the "havePendingRead"
            // state, it will continue to expect that a read is pending and will not submit a new read.
            // For non-durable cursors, there's no difference since the cursor is not expected to be used again.

            // remove waiting cursor from the managed ledger, this applies to both durable and non-durable cursors.
            topic.getManagedLedger().removeWaitingCursor(cursor);

            if (!cursor.isDurable() && !nonDurableCursorCleanupStarted) {
                // A reset also retires this subscription; consumers must look up its replacement.
                nonDurableCursorCleanupStarted = true;
                CompletableFuture<Void> resetFuture = inProgressResetCursorFuture;
                CompletableFuture<Void> resetComplete = resetFuture == null
                        ? CompletableFuture.completedFuture(null)
                        : resetFuture.handle((ignored, error) -> null);
                // Finish an admitted reset before retiring its cursor. Never wait while holding this monitor.
                resetComplete.thenRunAsync(() -> {
                    this.closeCursor(false).thenRun(() -> {
                        synchronized (this) {
                            if (dispatcher != null) {
                                dispatcher.close().thenRun(() -> {
                                    log.info()
                                            .log("Successfully closed dispatcher for reader");
                                }).exceptionally(ex -> {
                                    log.error()
                                            .exception(ex)
                                            .log("Failed to close dispatcher for reader");
                                    return null;
                                });
                            }
                        }
                    }).exceptionally(exception -> {
                        log.error()
                                .exception(exception)
                                .log("Failed to close subscription for reader");
                        return null;
                    });

                    // Topic close can be iterating the map; retire the subscription on the existing executor.
                    CompletableFuture<Void> cleanup = isResetCursor
                            ? topic.removeSubscription(subName, this)
                            : topic.removeNonDurableSubscription(subName, this);
                    cleanup.exceptionally(error -> {
                        log.warn().exception(error).log("Failed to retire non-durable subscription");
                        return null;
                    });
                }, topic.getBrokerService().pulsar().getExecutor());
            }
        }

        // invalid consumer remove will throw an exception
        // decrement usage is triggered only for valid consumer close
        topic.decrementUsageCount();
        log.debug()
                .attr("consumerName", consumer.consumerName())
                .attr("currentUsageCount", topic.currentUsageCount())
                .log("Removed consumer -- count");
    }

    public void deactivateCursor() {
        this.cursor.setInactive();
    }

    @Override
    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        this.lastConsumedFlowTimestamp = System.currentTimeMillis();
        dispatcher.consumerFlow(consumer, additionalNumberOfMessages);
    }

    @Override
    public void notifyChannelWritable(Consumer consumer) {
        // Read the volatile reference directly: the Netty event loop must not wait for the subscription monitor.
        Dispatcher currentDispatcher = dispatcher;
        if (currentDispatcher != null) {
            currentDispatcher.notifyChannelWritable(consumer);
        }
    }

    /**
     * Atomically admit a received remote ACK against local seek admission. The controller calls this
     * outside its lifecycle lock; getters used while holding that lock must remain non-blocking.
     */
    CompletableFuture<Void> acknowledgeReplicatedSubscriptionMessage(Position position, Position admittedMarkDelete,
            CompletableFuture<Void> admittedReset, boolean admittedDuringReset) {
        return FutureUtil.supplySafely(() -> {
            CompletableFuture<Void> ackFuture;
            Position markDeleteBeforeAck;
            synchronized (this) {
                if (admittedDuringReset || lastCursorResetFuture != admittedReset
                        || admittedReset != null && !admittedReset.isDone()
                        || cursor.getMarkDeletedPosition().compareTo(admittedMarkDelete) < 0) {
                    return CompletableFuture.completedFuture(null);
                }
                markDeleteBeforeAck = cursor.getMarkDeletedPosition();
                // resetCursor uses the same monitor for admission. Start the ACK before a later
                // reset can be admitted, without waiting for asynchronous persistence to complete.
                ackFuture = acknowledgeMessageAsync(Collections.singletonList(position), AckType.Cumulative,
                        Collections.emptyMap());
            }
            // The remote cluster's ACK moves the mark-delete position past entries that local consumers may still
            // hold, and they might never ACK them. The ACK can complete synchronously, so attach this outside the
            // monitor to avoid running the dispatcher's cleanup, which takes the dispatcher's lock, while holding it.
            // A failed ACK can still have moved the in-memory mark-delete position, since the cursor updates it
            // before persisting it, and the controller doesn't retry an update the position already covers. Clean up
            // whenever the position moved, and keep the ACK's own outcome.
            return ackFuture.whenComplete((__, ackFailure) -> {
                Dispatcher currentDispatcher = dispatcher;
                if (currentDispatcher != null && (ackFailure == null
                        || cursor.getMarkDeletedPosition().compareTo(markDeleteBeforeAck) > 0)) {
                    currentDispatcher.markDeletePositionMoveForward();
                }
            });
        });
    }

    public CompletableFuture<Void> acknowledgeMessageAsync(List<Position> positions, AckType ackType,
                                                           Map<String, Long> properties) {
        return acknowledgeMessageAsync(positions, ackType, properties, false, NO_CONSUMER_GENERATION);
    }

    public CompletableFuture<Void> acknowledgeIndividualMessagesFromConsumer(List<Position> positions,
            Map<String, Long> properties, long ordinaryAckGeneration, boolean syncBatchState) {
        return acknowledgeMessageAsync(positions, AckType.Individual, properties, syncBatchState,
                ordinaryAckGeneration);
    }

    private CompletableFuture<Void> acknowledgeMessageAsync(List<Position> positions, AckType ackType,
            Map<String, Long> properties, boolean syncBatchState, long ordinaryAckGeneration) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.updateLastActive();
        Position previousMarkDeletePosition = cursor.getMarkDeletedPosition();

        if (ackType == AckType.Cumulative) {

            if (positions.size() != 1) {
                log.warn()
                        .log("Invalid cumulative ack received with multiple message ids.");
                future.completeExceptionally(
                        new IllegalArgumentException("Invalid cumulative ack received with multiple message ids."));
                return future;
            }

            Position position = positions.get(0);
            log.debug()
                    .attr("position", position)
                    .log("Cumulative ack on");
            AckCallback callback = new AckCallback(previousMarkDeletePosition, future, false);
            if (dispatcher instanceof AbstractDispatcherSingleActiveConsumer singleConsumerDispatcher) {
                // For compacted consumer, we should ignore the position that does not exist in the managed ledger,
                // otherwise, the `asyncMarkDelete` call could jump the read position to the active ledger, which will
                // skip all entries present in the compacted ledger but not present in the managed ledger.
                final var consumer = singleConsumerDispatcher.getActiveConsumer();
                final var ml = cursor.getManagedLedger();
                if (consumer != null
                        && consumer.readCompacted()
                        && !cursor.isDurable()
                        && ml.getOptionalLedgerInfo(position.getLedgerId()).isEmpty()) {
                    if (ml.getFirstPosition() == null || position.getLedgerId() > ml.getFirstPosition().getLedgerId()) {
                        log.warn("Received an ACK whose position is " + position + ", valid ledgers: "
                                + ml.getLedgersInfo().keySet());
                    }
                    return CompletableFuture.completedFuture(null);
                }
            }
            cursor.asyncMarkDelete(position, mergeCursorProperties(properties),
                    callback, callback);

        } else {
            log.debug()
                    .attr("positions", positions)
                    .log("Individual acks on");
            boolean fromConsumer = ordinaryAckGeneration != NO_CONSUMER_GENERATION;
            AckCallback callback = new AckCallback(previousMarkDeletePosition, future, fromConsumer);
            if (fromConsumer) {
                // Seek takes this monitor before submitting its reset. Keep the whole command on one side
                // of the seek, including when the old connection had already routed it to its Consumer.
                synchronized (this) {
                    if (consumerAckResetCompletion != null) {
                        return CompletableFuture.failedFuture(new CursorResetInProgressException(
                                consumerAckResetCompletion));
                    }
                    if (ordinaryAckGeneration != pendingAckHandle.getOrdinaryAckGeneration()) {
                        return CompletableFuture.failedFuture(new SubscriptionFencedException(
                                "A cursor reset superseded this consumer's acknowledgment"));
                    }
                    cursor.asyncDelete(positions, callback, callback);
                }
            } else {
                cursor.asyncDelete(positions, callback, callback);
            }
            // Reset rejection is reported inline, before the cursor applies any part of the ACK.
            if (callback.rejectedBeforeApplying) {
                return future;
            }
            if (fromConsumer) {
                // The cursor can complete inline. Attach dispatcher notification outside the admission
                // monitor and after publishing the batch mask, before exposing the receipt to the consumer.
                try {
                    if (syncBatchState && !cursor.isClosed()) {
                        pendingAckHandle.recordOrdinaryBatchAcks(ordinaryAckGeneration, positions);
                    }
                } catch (RuntimeException error) {
                    return CompletableFuture.failedFuture(error);
                }
                future = future.whenComplete((ignored, error) -> callback.notifyDispatcher(error));
            }
            if (config.isTransactionCoordinatorEnabled()) {
                positions.forEach(position -> {
                    if (cursor.isMessageDeleted(position)) {
                        pendingAckHandle.clearIndividualPosition(position);
                    }
                });
            }

            if (dispatcher != null) {
                dispatcher.getRedeliveryTracker().removeBatch(positions);
            }
        }

        if (topic.getManagedLedger().isTerminated() && !cursor.hasBacklog(false)) {
            // Notify all consumer that the end of topic was reached
            if (dispatcher != null) {
                checkAndApplyReachedEndOfTopicOrTopicMigration(topic, dispatcher.getConsumers());
            }
        }

        return future;
    }

    public CompletableFuture<Void> transactionIndividualAcknowledge(
            TxnID txnId,
            List<MutablePair<Position, Integer>> positions) {
        return pendingAckHandle.individualAcknowledgeMessage(txnId, positions);
    }

    public CompletableFuture<Void> transactionCumulativeAcknowledge(TxnID txnId, List<Position> positions) {
        return pendingAckHandle.cumulativeAcknowledgeMessage(txnId, positions);
    }

    private final class AckCallback implements MarkDeleteCallback, DeleteCallback {
        private final Position previousMarkDeletePosition;
        private final CompletableFuture<Void> completionFuture;
        private final boolean deferNotification;
        private boolean rejectedBeforeApplying;

        private AckCallback(Position previousMarkDeletePosition, CompletableFuture<Void> completionFuture,
                boolean deferNotification) {
            this.previousMarkDeletePosition = previousMarkDeletePosition;
            this.completionFuture = completionFuture;
            this.deferNotification = deferNotification;
        }

        @Override
        public void markDeleteComplete(Object ctx) {
            Position newMD = cursor.getMarkDeletedPosition();
            log.debug()
                    .attr("newMD", newMD)
                    .attr("oldMD", previousMarkDeletePosition)
                    .log("Mark deleted messages to position from position");
            completeAck(null);
        }

        @Override
        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
            // TODO: cut consumer connection on markDeleteFailed
            log.debug()
                    .attr("oldMD", previousMarkDeletePosition)
                    .exceptionMessage(exception)
                    .log("Failed to mark delete for position");
            completeAck(exception);
        }

        @Override
        public void deleteComplete(Object context) {
            log.debug()
                    .attr("oldMD", previousMarkDeletePosition)
                    .log("Deleted message");
            completeAck(null);
        }

        @Override
        public void deleteFailed(ManagedLedgerException exception, Object ctx) {
            if (exception instanceof CursorResetInProgressException) {
                rejectedBeforeApplying = true;
                completionFuture.completeExceptionally(exception);
                return;
            }
            log.warn()
                    .attr("odMD", previousMarkDeletePosition)
                    .exceptionMessage(exception)
                    .log("Failed to delete message");
            completeAck(exception);
        }

        private void completeAck(ManagedLedgerException error) {
            if (!deferNotification) {
                notifyDispatcher(error);
            }
            if (error == null) {
                completionFuture.complete(null);
            } else {
                completionFuture.completeExceptionally(error);
            }
        }

        private void notifyDispatcher(Throwable error) {
            Dispatcher currentDispatcher = dispatcher;
            if (currentDispatcher != null) {
                currentDispatcher.afterAckMessages(error, this);
            }
            if (error == null) {
                notifyTheMarkDeletePositionChanged(previousMarkDeletePosition);
            }
        }
    }

    /**
     * This method is called after acknowledgements (such as individual acks) have been processed and the mark-delete
     * position has possibly been updated and advanced after "ack holes" have been filled up by the latest individual
     * acknowledgements.
     * @param oldPosition previous mark-delete position before the update
     */
    private void notifyTheMarkDeletePositionChanged(Position oldPosition) {
        Position newMD = cursor.getMarkDeletedPosition();

        // check if the mark delete position has changed since the last call
        if (newMD.compareTo(oldPosition) != 0) {
            updateLastMarkDeleteAdvancedTimestamp();
            handleReplicatedSubscriptionsUpdate(newMD);
        }
    }

    /**
     * Checks the snapshot cache for a snapshot that corresponds to the given mark-delete position.
     * If a snapshot is found, it will notify the replicated subscription controller that the local subscription
     * has been updated.
     * This method is called when the mark-delete position is advanced or when a new snapshot is added to the cache.
     * When the new snapshot is added, it might be suitable for the current mark-delete position.
     * @param markDeletePosition the mark delete position to check for a snapshot
     */
    private void handleReplicatedSubscriptionsUpdate(Position markDeletePosition) {
        ReplicatedSubscriptionSnapshotCache snapshotCache = this.replicatedSubscriptionSnapshotCache;
        if (snapshotCache != null) {
            ReplicatedSubscriptionSnapshotCache.SnapshotResult snapshot = snapshotCache
                    .advancedMarkDeletePosition(markDeletePosition);
            if (snapshot != null) {
                topic.getReplicatedSubscriptionController()
                        .ifPresent(c -> c.localSubscriptionUpdated(subName, snapshot));
            }
        }
    }

    @Override
    public String toString() {
        return fullName;
    }

    @Override
    public String getTopicName() {
        return this.topicName;
    }

    @Override
    public SubType getType() {
        return dispatcher != null ? dispatcher.getType() : null;
    }

    @Override
    public String getTypeString() {
        SubType type = getType();
        if (type == null) {
            return "None";
        }

        switch (type) {
            case Exclusive:
                return "Exclusive";
            case Failover:
                return "Failover";
            case Shared:
                return "Shared";
            case Key_Shared:
                return "Key_Shared";
        }

        return "Null";
    }

    public CompletableFuture<AnalyzeBacklogResult> analyzeBacklog(Optional<Position> position) {
        final ManagedLedger managedLedger = topic.getManagedLedger();
        final String newNonDurableCursorName = "analyze-backlog-" + UUID.randomUUID();
        ManagedCursor newNonDurableCursor;
        try {
            newNonDurableCursor = cursor.duplicateNonDurableCursor(newNonDurableCursorName);
        } catch (ManagedLedgerException e) {
            return CompletableFuture.failedFuture(e);
        }
        long start = System.currentTimeMillis();
        log.debug().log("Starting to analyze backlog");

        AtomicLong entries = new AtomicLong();
        AtomicLong accepted = new AtomicLong();
        AtomicLong rejected = new AtomicLong();
        AtomicLong rescheduled = new AtomicLong();
        AtomicLong messages = new AtomicLong();
        AtomicLong markerMessages = new AtomicLong();
        AtomicLong acceptedMessages = new AtomicLong();
        AtomicLong rejectedMessages = new AtomicLong();
        AtomicLong rescheduledMessages = new AtomicLong();

        Position currentPosition = newNonDurableCursor.getMarkDeletedPosition();

        log.debug()
                .attr("currentPosition", currentPosition)
                .log("currentPosition");
        final EntryFilterSupport entryFilterSupport = dispatcher != null
                ? (EntryFilterSupport) dispatcher : new EntryFilterSupport(this);
        // The dispatcher keeps reusing its own FilterContext on the dispatch thread: the scan needs its own
        final FilterContext filterContext = new FilterContext();
        // we put some hard limits on the scan, in order to prevent denial of services
        long maxEntries = config.getSubscriptionBacklogScanMaxEntries();
        long timeOutMs = config.getSubscriptionBacklogScanMaxTimeMs();
        int batchSize = config.getDispatcherMaxReadBatchSize();
        AtomicReference<Position> firstPosition = new AtomicReference<>();
        AtomicReference<Position> lastPosition = new AtomicReference<>();
        final Predicate<Entry> condition = entry -> {
            log.debug().attr("entry", entry).log("found");
            Position entryPosition = entry.getPosition();
            firstPosition.compareAndSet(null, entryPosition);
            lastPosition.set(entryPosition);
            ByteBuf metadataAndPayload = entry.getDataBuffer();
            MessageMetadata messageMetadata;
            if (entry.getMessageMetadata() != null) {
                messageMetadata = entry.getMessageMetadata();
            } else {
                messageMetadata = Commands.peekMessageMetadata(metadataAndPayload, "", -1);
            }
            if (messageMetadata.hasMarkerType()) {
                markerMessages.incrementAndGet();
                return true;
            }
            int numMessages = 1;
            if (messageMetadata.hasNumMessagesInBatch()) {
                numMessages = messageMetadata.getNumMessagesInBatch();
            }
            EntryFilter.FilterResult filterResult = entryFilterSupport
                    .runFiltersForEntry(filterContext, entry, messageMetadata, null);

            if (filterResult == null) {
                filterResult = EntryFilter.FilterResult.ACCEPT;
            }
            switch (filterResult) {
                case REJECT:
                    rejected.incrementAndGet();
                    rejectedMessages.addAndGet(numMessages);
                    break;
                case RESCHEDULE:
                    rescheduled.incrementAndGet();
                    rescheduledMessages.addAndGet(numMessages);
                    break;
                default:
                    accepted.incrementAndGet();
                    acceptedMessages.addAndGet(numMessages);
                    break;
            }
            long num = entries.incrementAndGet();
            messages.addAndGet(numMessages);

            if (num % 1000 == 0) {
                long end = System.currentTimeMillis();
                log.info()
                        .attr("latencyMs", end - start)
                        .attr("num", num)
                        .log("Scan running");
            }

            return true;
        };
        CompletableFuture<AnalyzeBacklogResult> res = newNonDurableCursor.scan(
                position,
                condition,
                batchSize,
                maxEntries,
                timeOutMs
        ).thenApply((ScanOutcome outcome) -> {
            long end = System.currentTimeMillis();
            AnalyzeBacklogResult result = new AnalyzeBacklogResult();
            result.setFirstPosition(firstPosition.get());
            result.setLastPosition(lastPosition.get());
            result.setEntries(entries.get());
            result.setMessages(messages.get());
            result.setMarkerMessages(markerMessages.get());
            result.setFilterAcceptedEntries(accepted.get());
            result.setFilterAcceptedMessages(acceptedMessages.get());
            result.setFilterRejectedEntries(rejected.get());
            result.setFilterRejectedMessages(rejectedMessages.get());
            result.setFilterRescheduledEntries(rescheduled.get());
            result.setFilterRescheduledMessages(rescheduledMessages.get());
            // sometimes we abort the execution due to a timeout or
            // when we reach a maximum number of entries
            result.setScanOutcome(outcome);
            log.info()
                    .attr("latencyMs", end - start)
                    .attr("result", result)
                    .log("Scan complete");
            return result;
        });
        res.whenComplete((__, ex) -> {
            managedLedger.asyncDeleteCursor(newNonDurableCursorName,
                new AsyncCallbacks.DeleteCursorCallback(){
                    @Override
                    public void deleteCursorComplete(Object ctx) {
                        // Nothing to do.
                    }

                    @Override
                    public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                        log.warn()
                                .attr("name", newNonDurableCursor.getName())
                                .log("Delete non-durable cursor failed when analyze backlog.");
                    }
                }, null);
        });
        return res;
    }

    @Override
    public CompletableFuture<Void> clearBacklog() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        synchronized (this) {
            if (inProgressBacklogClearFuture != null) {
                // The cursor samples the backlog tail per invocation, so the in-flight clear can
                // miss entries published after it started. Queue a fresh clear behind it that
                // runs whether the predecessor succeeds or fails: only the queued caller's own
                // invocation clears its backlog.
                return inProgressBacklogClearFuture.handle((ignore, ignoreEx) -> null)
                        .thenCompose(ignore -> clearBacklog());
            }
            inProgressBacklogClearFuture = future;
            inProgressBacklogClearBufferingDispatchers = new ArrayList<>();
            if (dispatcher instanceof PersistentDispatcherMultipleConsumers persistentDispatcher) {
                persistentDispatcher.startBufferingDelayedMessagesForBacklogClear();
                inProgressBacklogClearBufferingDispatchers.add(persistentDispatcher);
            }
        }

        log.debug()
                .attr("entriesInBacklog", cursor.getNumberOfEntriesInBacklog(false))
                .log("Backlog size before clearing");
        try {
            cursor.asyncClearBacklog(new ClearBacklogCallback() {
                @Override
                public void clearBacklogComplete(Object ctx) {
                    // Run off the cursor's mark-delete thread: the finalization takes the
                    // dispatcher and subscription monitors, and the cursor invokes callbacks while
                    // holding pendingMarkDeleteOps.
                    topic.getOrderedExecutor().execute(() -> {
                        log.debug()
                                .attr("entriesInBacklog", cursor.getNumberOfEntriesInBacklog(false))
                                .log("Backlog size after clearing");
                        Dispatcher currentDispatcher = dispatcher;
                        if (currentDispatcher != null) {
                            CompletableFuture<Void> cleanup;
                            try {
                                // The cleanup runs on the dispatcher enrolled at completion time.
                                // A replacement enrolled during the cursor clear was armed from
                                // its creation, so its tracker holds no positions it read, while
                                // the cleanup removes the replaced dispatcher's snapshots, which
                                // its close does not. clearDelayedMessagesAfterBacklogClear()
                                // releases the buffered entries when the delayed-state cleanup
                                // settles, including on cleanup failure.
                                cleanup = currentDispatcher.clearDelayedMessagesAfterBacklogClear();
                            } catch (RuntimeException e) {
                                cleanup = FutureUtil.failedFuture(e);
                            }
                            cleanup.whenComplete((__, ex) -> {
                                settleInProgressBacklogClear();
                                if (ex != null) {
                                    future.completeExceptionally(ex);
                                } else {
                                    future.complete(null);
                                }
                            });
                            currentDispatcher.markDeletePositionMoveForward();
                            currentDispatcher.afterAckMessages(null, ctx);
                        } else {
                            settleInProgressBacklogClear();
                            future.complete(null);
                        }
                    });
                }

                @Override
                public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                    topic.getOrderedExecutor().execute(() -> {
                        log.error()
                                .exception(exception)
                                .log("Failed to clear backlog");
                        if (dispatcher != null) {
                            dispatcher.afterAckMessages(exception, ctx);
                        }
                        settleInProgressBacklogClear();
                        future.completeExceptionally(exception);
                    });
                }
            }, null);
        } catch (RuntimeException e) {
            // A synchronous throw must not leave the fence and the buffering gate armed.
            handleClearBacklogStartupFailure(future, e);
        }

        return future;
    }

    /**
     * Settle the in-flight backlog clear: release every dispatcher armed for it and clear the
     * fence. A dispatcher can attach and arm after the cleanup already started, so the release
     * cannot rely on the dispatcher observed at completion time; it goes through the armed
     * registration instead. The releases finish before the fence drops: a clear that starts in
     * a gap after the fence drop would have its gate reset by the previous clear's release. A
     * release failure must not keep the clear's future open: the backlog itself was already
     * cleared, so the failure is logged and the other releases proceed.
     */
    private void settleInProgressBacklogClear() {
        while (true) {
            List<PersistentDispatcherMultipleConsumers> bufferingDispatchers;
            synchronized (this) {
                bufferingDispatchers = inProgressBacklogClearBufferingDispatchers;
                if (bufferingDispatchers == null || bufferingDispatchers.isEmpty()) {
                    // No dispatcher armed meanwhile: the releases are done and the fence can drop.
                    inProgressBacklogClearBufferingDispatchers = null;
                    inProgressBacklogClearFuture = null;
                    return;
                }
                inProgressBacklogClearBufferingDispatchers = new ArrayList<>();
            }
            // Release outside the monitor: the install takes the dispatcher monitor. Dispatchers
            // that arm while these releases run land in the fresh registration above.
            for (PersistentDispatcherMultipleConsumers dispatcher : bufferingDispatchers) {
                try {
                    dispatcher.releaseBufferedDelayedMessagesAfterBacklogClear();
                } catch (RuntimeException e) {
                    log.warn()
                            .exception(e)
                            .log("Failed to release the buffering gate of a dispatcher after the backlog clear");
                }
            }
        }
    }

    private void handleClearBacklogStartupFailure(CompletableFuture<Void> future, RuntimeException e) {
        log.error()
                .exception(e)
                .log("Failed to start clearing backlog");
        if (dispatcher != null) {
            dispatcher.afterAckMessages(new ManagedLedgerException(e.getMessage()), null);
        }
        settleInProgressBacklogClear();
        future.completeExceptionally(e);
    }

    @Override
    public CompletableFuture<Void> skipMessages(int numMessagesToSkip) {
        CompletableFuture<Void> future = new CompletableFuture<>();

        log.debug()
                .attr("numMessagesToSkip", numMessagesToSkip)
                .attr("entriesInBacklog", cursor.getNumberOfEntriesInBacklog(false))
                .log("Skipping messages");
        cursor.asyncSkipEntries(numMessagesToSkip, IndividualDeletedEntries.Exclude,
                new AsyncCallbacks.SkipEntriesCallback() {
                    @Override
                    public void skipEntriesComplete(Object ctx) {
                        log.debug()
                                .attr("numMessagesToSkip", numMessagesToSkip)
                                .attr("entriesInBacklog", cursor.getNumberOfEntriesInBacklog(false))
                                .log("Skipped messages");
                        future.complete(null);
                        if (dispatcher != null) {
                            dispatcher.markDeletePositionMoveForward();
                            dispatcher.afterAckMessages(null, ctx);
                        }
                    }

                    @Override
                    public void skipEntriesFailed(ManagedLedgerException exception, Object ctx) {
                        log.error()
                                .attr("numMessagesToSkip", numMessagesToSkip)
                                .exception(exception)
                                .log("Failed to skip messages");
                        future.completeExceptionally(exception);
                        if (dispatcher != null) {
                            dispatcher.afterAckMessages(exception, ctx);
                        }
                    }
                }, null);

        return future;
    }

    CompletableFuture<Void> getLastCursorResetFuture() {
        return lastCursorResetFuture;
    }

    @Override
    public CompletableFuture<Void> resetCursor(long timestamp) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        synchronized (this) {
            if (nonDurableCursorCleanupStarted
                    || !IS_FENCED_UPDATER.compareAndSet(PersistentSubscription.this, FALSE, TRUE)) {
                return CompletableFuture.failedFuture(new SubscriptionBusyException("Failed to fence subscription"));
            }
            inProgressResetCursorFuture = future;
            lastCursorResetFuture = future;
        }
        log.debug()
                .attr("timestamp", timestamp)
                .log("Resetting subscription to timestamp");
        AsyncCallbacks.FindEntryCallback findCallback = new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                final Position finalPosition;
                if (position == null) {
                    // this should not happen ideally unless a reset is requested for a time
                    // that spans beyond the retention limits (time/size)
                    finalPosition = cursor.getFirstPosition();
                    if (finalPosition == null) {
                        log.warn()
                                .attr("timestamp", timestamp)
                                .log("Unable to find position for timestamp."
                                        + "Unable to reset cursor to first position");
                        releaseCursorResetFence();
                        future.completeExceptionally(
                                new SubscriptionInvalidCursorPosition(
                                        "Unable to find position for specified timestamp"));
                        return;
                    }
                    log.info()
                            .attr("timestamp", timestamp)
                            .attr("finalPosition", finalPosition)
                            .log("Unable to find position for timestamp."
                                    + "Resetting cursor to first position in ledger");
                } else {
                    finalPosition = position.getNext();
                }
                CompletableFuture<Void> resetCursorFuture = resetCursorInternal(finalPosition, future, true);
                FutureUtil.completeAfter(future, resetCursorFuture);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                // todo - what can go wrong here that needs to be retried?
                releaseCursorResetFence();
                if (exception instanceof ConcurrentFindCursorPositionException) {
                    future.completeExceptionally(new SubscriptionBusyException(exception.getMessage()));
                } else {
                    future.completeExceptionally(new BrokerServiceException(exception));
                }
            }
        };
        try {
            PersistentMessageFinder finder = new PersistentMessageFinder(topicName, cursor,
                    config.getManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis(),
                    topic.getBrokerService().getPulsar().getOpenTelemetryMessageFinderStats(), FindReason.SEEK);
            finder.findMessages(timestamp, findCallback);
        } catch (RuntimeException e) {
            findCallback.findEntryFailed(ManagedLedgerException.getManagedLedgerException(e), Optional.empty(), null);
        }

        return future;
    }

    @Override
    public CompletableFuture<Void> resetCursor(Position finalPosition) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        return resetCursorInternal(finalPosition, future, false);
    }

    boolean isConsumerAckResetInProgress() {
        return consumerAckResetCompletion != null;
    }

    private synchronized void releaseCursorResetFence() {
        if (isConsumerAckResetInProgress() && dispatcher instanceof PersistentDispatcherSingleActiveConsumer failover
                && failover.getType() == SubType.Failover) {
            // Keep FLOW and read completions out until the dispatcher can resume from the cursor checkpoint.
            // Use the same subscription-then-dispatcher lock order as reset admission and consumer attachment.
            synchronized (failover) {
                clearCursorResetFence();
                if (fenceFuture == null) {
                    try {
                        failover.resumeAfterCursorReset();
                    } catch (RejectedExecutionException e) {
                        log.debug().exception(e).log("Could not resume Failover dispatcher after cursor reset");
                    }
                }
            }
        } else {
            clearCursorResetFence();
        }
    }

    private void clearCursorResetFence() {
        consumerAckResetCompletion = null;
        inProgressResetCursorFuture = null;
        // A close that started during the reset still owns the subscription fence.
        if (fenceFuture == null) {
            IS_FENCED_UPDATER.set(this, FALSE);
        }
    }

    private CompletableFuture<Void> resetCursorInternal(Position finalPosition, CompletableFuture<Void> future,
                                                        boolean alreadyFenced) {
        final CompletableFuture<Void> disconnectFuture;

        // Lock the Subscription object before locking the Dispatcher object to avoid deadlocks.
        // Publish reset admission atomically with the terminal non-durable cleanup check.
        synchronized (this) {
            if (!alreadyFenced && (nonDurableCursorCleanupStarted
                    || !IS_FENCED_UPDATER.compareAndSet(PersistentSubscription.this, FALSE, TRUE))) {
                return CompletableFuture.failedFuture(new SubscriptionBusyException("Failed to fence subscription"));
            }
            inProgressResetCursorFuture = future;
            lastCursorResetFuture = future;
            consumerAckResetCompletion = future.exceptionally(error -> null).minimalCompletionStage();
            disconnectFuture = FutureUtil.supplySafely(() -> dispatcher != null && dispatcher.isConsumerConnected()
                    ? dispatcher.disconnectActiveConsumers(true) : CompletableFuture.completedFuture(null));
        }

        disconnectFuture
                .handle((ignore, throwable) -> {
                    if (dispatcher != null) {
                        dispatcher.resetCloseFuture();
                    }

                    if (throwable != null) {
                        log.error()
                                .exception(throwable)
                                .log("Failed to disconnect consumer from subscription");

                        throw new CompletionException(
                                new SubscriptionBusyException(
                                        "Failed to disconnect consumers from subscription"));
                    }

                    log.info()
                            .log("Successfully disconnected consumers from subscription, proceeding with cursor reset");
                    return null;
                })
                .thenCompose(__ -> clearDelayedStateForReset())
                .thenCompose(__ -> {
                    CompletableFuture<Boolean> forceReset = new CompletableFuture<>();
                    if (topic.getTopicCompactionService() == null) {
                        forceReset.complete(false);
                    } else {
                        topic.getTopicCompactionService().getLastCompactedPosition()
                                .thenAccept(lastCompactedPosition -> {
                                    Position resetTo = finalPosition;
                                    if (lastCompactedPosition != null
                                            && resetTo.compareTo(lastCompactedPosition.getLedgerId(),
                                            lastCompactedPosition.getEntryId()) <= 0) {
                                        forceReset.complete(true);
                                    } else {
                                        forceReset.complete(false);
                                    }
                                }).exceptionally(ex -> {
                                    // Without readable compacted data, let the managed ledger validate the reset
                                    // against the original entries. Ordinary readers must still be able to seek;
                                    // compacted reads continue to surface the compaction failure independently.
                                    forceReset.complete(false);
                                    return null;
                                });
                    }
                    return forceReset;
                })
                .thenAccept(forceResetValue -> {
                    cursor.asyncResetCursor(finalPosition, forceResetValue, new AsyncCallbacks.ResetCursorCallback() {
                        @Override
                        public void resetComplete(Object ctx) {
                            log.debug()
                                    .attr("finalPosition", finalPosition)
                                    .log("Successfully reset subscription to position");
                            pendingAckHandle.discardOrdinaryBatchAcks();
                            Dispatcher current = dispatcher;
                            refreshFailoverConsumersAfterReset(current).thenRun(() -> {
                                if (current != null) {
                                    current.cursorIsReset();
                                    current.afterAckMessages(null, finalPosition);
                                }
                            }).whenComplete((ignored, error) -> {
                                releaseCursorResetFence();
                                if (error == null) {
                                    future.complete(null);
                                } else {
                                    future.completeExceptionally(error);
                                }
                            });
                        }

                        @Override
                        public void resetFailed(ManagedLedgerException exception, Object ctx) {
                            log.error()
                                    .attr("finalPosition", finalPosition)
                                    .exception(exception)
                                    .log("Failed to reset subscription to position");
                            releaseCursorResetFence();
                            // todo - retry on InvalidCursorPositionException
                            // or should we just ask user to retry one more time?
                            if (exception instanceof InvalidCursorPositionException) {
                                future.completeExceptionally(
                                        new SubscriptionInvalidCursorPosition(exception.getMessage()));
                            } else if (exception instanceof ConcurrentFindCursorPositionException) {
                                future.completeExceptionally(new SubscriptionBusyException(exception.getMessage()));
                            } else {
                                future.completeExceptionally(new BrokerServiceException(exception));
                            }
                        }
                    });
                }).exceptionally((e) -> {
                    log.error()
                            .exception(e)
                            .log("Error while resetting cursor");
                    releaseCursorResetFence();
                    Throwable cause = FutureUtil.unwrapCompletionException(e);
                    future.completeExceptionally(cause instanceof BrokerServiceException exception
                            ? exception : new BrokerServiceException(cause));
                    return null;
                });
        return future;
    }

    /**
     * Clears the delayed-delivery state before the cursor is reset, and always completes normally:
     * the delayed state is a derived cache of the backlog, so a failed clear must not make the reset
     * unusable. The clear futures only settle once every cursor-property write has completed, so
     * continuing cannot race the reset persistence. A disconnect failure never reaches this method;
     * it propagates to the caller as {@link SubscriptionBusyException}.
     */
    private CompletableFuture<Void> clearDelayedStateForReset() {
        CompletableFuture<Void> clearFuture;
        if (dispatcher != null) {
            try {
                clearFuture = dispatcher.clearDelayedMessagesAfterCursorReset();
            } catch (RuntimeException e) {
                // The cleanup failure policy below must not depend on the dispatcher not throwing
                // synchronously; normalize it into the failed future that handler observes.
                clearFuture = FutureUtil.failedFuture(e);
            }
        } else {
            clearFuture = CompletableFuture.completedFuture(null);
        }
        return clearFuture
                .handle((ignore, throwable) -> {
                    if (throwable != null) {
                        log.warn()
                                .exception(throwable)
                                .log("Failed to clear delayed delivery state before cursor reset, continuing");
                    }
                    return null;
                })
                .thenCompose(__ -> {
                    // A dispatcher without a bucket tracker (subscription type switched to
                    // Exclusive/Failover, or a tracker that fell back to the in-memory
                    // implementation) leaves the bucket cursor properties behind even on a
                    // successful clear, and a bucket tracker that already removed them makes this
                    // a no-op. This is gated only on the factory type: the properties can predate a
                    // delayed-delivery policy change, so a reset must clean them either way.
                    if (topic.getBrokerService().getDelayedDeliveryTrackerFactory()
                            instanceof BucketDelayedDeliveryTrackerFactory bucketDelayedDeliveryTrackerFactory) {
                        return bucketDelayedDeliveryTrackerFactory.cleanResidualSnapshots(cursor)
                                .handle((ignore, throwable) -> {
                                    if (throwable != null) {
                                        log.warn().exception(throwable).log(
                                                "Failed to clean residual bucket snapshots before cursor reset,"
                                                        + " continuing");
                                    }
                                    return null;
                                });
                    }
                    return CompletableFuture.completedFuture(null);
                });
    }

    private CompletableFuture<Void> refreshFailoverConsumersAfterReset(Dispatcher current) {
        if (current == null || current.getType() != SubType.Failover) {
            return CompletableFuture.completedFuture(null);
        }
        // Failover disconnects only the active consumer. Let each remaining connection finish any ACK
        // it had already routed before accepting ACKs from that consumer in the new generation.
        long generation = pendingAckHandle.getOrdinaryAckGeneration();
        List<CompletableFuture<Void>> updates = new ArrayList<>();
        for (Consumer consumer : current.getConsumers()) {
            try {
                updates.add(CompletableFuture.runAsync(() -> consumer.setOrdinaryAckGeneration(generation),
                        consumer.cnx()::execute));
            } catch (RejectedExecutionException ignored) {
                // A connection whose event loop has shut down cannot receive further ACK commands.
            }
        }
        return FutureUtil.waitForAll(updates);
    }

    @Override
    public CompletableFuture<Entry> peekNthMessage(int messagePosition) {
        CompletableFuture<Entry> future = new CompletableFuture<>();

        log.debug()
                .attr("messagePosition", messagePosition)
                .log("Getting message at position");

        cursor.asyncGetNthEntry(messagePosition, IndividualDeletedEntries.Exclude, new ReadEntryCallback() {

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }

            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                future.complete(entry);
            }

            @Override
            public String toString() {
                return String.format("Subscription [%s-%s] async replay entries", PersistentSubscription.this.topicName,
                        PersistentSubscription.this.subName);
            }
        }, null);

        return future;
    }

    @Override
    public long getNumberOfEntriesInBacklog(boolean getPreciseBacklog) {
        return cursor.getNumberOfEntriesInBacklog(getPreciseBacklog);
    }

    @Override
    public boolean hasBacklog(boolean getPreciseBacklog) {
        return cursor.hasBacklog(getPreciseBacklog);
    }

    @Override
    public synchronized Dispatcher getDispatcher() {
        return this.dispatcher;
    }

    public long getNumberOfEntriesSinceFirstNotAckedMessage() {
        return cursor.getNumberOfEntriesSinceFirstNotAckedMessage();
    }

    public int getTotalNonContiguousDeletedMessagesRange() {
        return cursor.getTotalNonContiguousDeletedMessagesRange();
    }

    /**
     * Close the cursor ledger for this subscription. Optionally verifies that there are no active consumers on the
     * dispatcher.
     *
     * @return CompletableFuture indicating the completion of close operation
     */
    private synchronized CompletableFuture<Void> closeCursor(boolean checkActiveConsumers) {
        if (checkActiveConsumers && dispatcher != null && dispatcher.isConsumerConnected()) {
            return FutureUtil.failedFuture(new SubscriptionBusyException("Subscription has active consumers"));
        }
        return this.pendingAckHandle.closeAsync().thenAccept(v -> {
            IS_FENCED_UPDATER.set(this, TRUE);
            log.info()
                    .attr("cursor", cursor)
                    .log("Successfully closed subscription");
        });
    }


    /**
     * Disconnect all consumers from this subscription.
     *
     * @return CompletableFuture indicating the completion of the operation.
     */
    @Override
    public synchronized CompletableFuture<Void> disconnect(Optional<BrokerLookupData> assignedBrokerLookupData) {
        CompletableFuture<Void> disconnectFuture = new CompletableFuture<>();

        (dispatcher != null
                ? dispatcher.disconnectAllConsumers(false, assignedBrokerLookupData)
                : CompletableFuture.completedFuture(null))
                .thenRun(() -> {
                    log.info()
                            .log("Successfully disconnected subscription consumers");
                    disconnectFuture.complete(null);
                }).exceptionally(exception -> {
                    log.error()
                            .exception(exception)
                            .log("Error disconnecting subscription consumers");
                    disconnectFuture.completeExceptionally(exception);
                    return null;
                });

        return disconnectFuture;
    }

    /**
     * Fence this subscription and optionally disconnect all consumers.
     *
     * @return CompletableFuture indicating the completion of the operation.
     */
    @Override
    public synchronized CompletableFuture<Void> close(boolean disconnectConsumers,
                                                      Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (fenceFuture != null) {
            return fenceFuture;
        }

        fenceFuture = new CompletableFuture<>();

        // block any further consumers on this subscription
        IS_FENCED_UPDATER.set(this, TRUE);

        (dispatcher != null
                ? dispatcher.close(disconnectConsumers, assignedBrokerLookupData)
                : CompletableFuture.completedFuture(null))
                // checkActiveConsumers is false since we just closed all of them if we wanted.
                .thenCompose(__ -> closeCursor(false)).thenRun(() -> {
                    log.info()
                            .log("Successfully closed the subscription");
                    fenceFuture.complete(null);
                }).exceptionally(exception -> {
                    log.error()
                            .exception(exception)
                            .log("Error closing the subscription");
                    fenceFuture.completeExceptionally(exception);
                    resumeAfterFence();
                    return null;
                });

        return fenceFuture;
    }

    /**
     * Resume subscription after topic deletion or close failure.
     */
    public synchronized void resumeAfterFence() {
        // If "fenceFuture" is null, it means that "close" has never been called.
        if (fenceFuture != null) {
            fenceFuture.whenComplete((ignore, ignoreEx) -> {
                synchronized (PersistentSubscription.this) {
                    try {
                        if (IS_FENCED_UPDATER.compareAndSet(this, TRUE, FALSE)) {
                            if (dispatcher != null) {
                                dispatcher.reset();
                            }
                        }
                        fenceFuture = null;
                    } catch (Exception ex) {
                        log.error()
                                .exception(ex)
                                .log("Resume subscription failure");
                    }
                }
            });
        }
    }

    /**
     * Delete the subscription by closing and deleting its managed cursor if no consumers are connected to it. Handle
     * unsubscribe call from admin layer.
     *
     * @return CompletableFuture indicating the completion of delete operation
     */
    @Override
    public CompletableFuture<Void> delete() {
        return delete(false);
    }

    /**
     * Forcefully close all consumers and deletes the subscription.
     *
     * @return
     */
    @Override
    public CompletableFuture<Void> deleteForcefully() {
        return delete(true);
    }

    /**
     * Delete the subscription by closing and deleting its managed cursor. Handle unsubscribe call from admin layer.
     *
     * @param closeIfConsumersConnected Flag indicate whether explicitly close connected consumers before trying to
     *                                  delete subscription. If
     *                                  any consumer is connected to it and if this flag is disable then this operation
     *                                  fails.
     * @return CompletableFuture indicating the completion of delete operation
     */
    private CompletableFuture<Void> delete(boolean closeIfConsumersConnected) {
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();

        log.info().log("Unsubscribing");

        CompletableFuture<Void> closeSubscriptionFuture = new CompletableFuture<>();

        if (closeIfConsumersConnected) {
            this.close(true, Optional.empty()).thenRun(() -> {
                closeSubscriptionFuture.complete(null);
            }).exceptionally(ex -> {
                logDeleteFailure("Error disconnecting and closing subscription", ex, true);
                closeSubscriptionFuture.completeExceptionally(ex);
                return null;
            });
        } else {
            this.closeCursor(true).thenRun(() -> {
                closeSubscriptionFuture.complete(null);
            }).exceptionally(exception -> {
                logDeleteFailure("Error closing subscription", exception, true);
                closeSubscriptionFuture.completeExceptionally(exception);
                return null;
            });
        }

        // cursor close handles pending delete (ack) operations
        closeSubscriptionFuture.thenCompose(v -> unsubscribe()).thenAccept(v -> {
            synchronized (this) {
                (dispatcher != null ? dispatcher.close() : CompletableFuture.completedFuture(null)).thenRun(() -> {
                    log.info()
                            .log("Successfully deleted subscription");
                    deleteFuture.complete(null);
                }).exceptionally(ex -> {
                    IS_FENCED_UPDATER.set(this, FALSE);
                    if (dispatcher != null) {
                        dispatcher.reset();
                    }
                    log.error()
                            .exception(ex)
                            .log("Error deleting subscription");
                    deleteFuture.completeExceptionally(ex);
                    return null;
                });
            }
        }).exceptionally(exception -> {
            IS_FENCED_UPDATER.set(this, FALSE);
            logDeleteFailure("Error deleting subscription", exception, false);
            deleteFuture.completeExceptionally(exception);
            return null;
        });

        return deleteFuture;
    }

    /**
     * Log a failure of one of the stages of the subscription delete.
     *
     * <p>Deleting a subscription that still has connected consumers is an expected precondition failure: the
     * request is rejected with {@code 412 Precondition Failed} and the caller either closes the consumers first
     * or repeats the delete with {@code force}. It says nothing about the health of the broker, so it is logged
     * as a warning without a stack trace rather than as an error, which would page on a client-side mistake.
     *
     * <p>{@code logSubscriptionBusy} is set by the stage where the {@link SubscriptionBusyException} originates,
     * so that it is reported once; the terminal stage logs it at debug level only, since it merely forwards the
     * same failure to the caller.
     */
    private void logDeleteFailure(String message, Throwable exception, boolean logSubscriptionBusy) {
        Throwable cause = FutureUtil.unwrapCompletionException(exception);
        if (cause instanceof SubscriptionBusyException) {
            if (logSubscriptionBusy) {
                log.warn().exceptionMessage(cause).log(message);
            } else {
                log.debug().exceptionMessage(cause).log(message);
            }
        } else {
            log.error().exception(cause).log(message);
        }
    }

    /**
     * Delete the cursor of the subscription, once closed, and with it the ack records that the pending-ack store of
     * a segment's subscription keeps in the metadata store for the transactions still open: the store deletes a
     * transaction's records as it applies its outcome, which it never does once the subscription is gone. The records
     * are collected first, while the subscription is fenced and its store closed: a subscription re-created with the
     * same name once the cursor is deleted writes records of its own. They are deleted once the cursor is, so that a
     * subscription whose delete fails keeps them. Best effort: a failure is logged, not returned.
     */
    private CompletableFuture<Void> unsubscribe() {
        if (!config.isTransactionCoordinatorEnabled() || !TopicName.get(topicName).isSegment()) {
            return topic.unsubscribe(subName);
        }
        TxnMetadataStore txnStore = new TxnMetadataStore(topic.getBrokerService().getPulsar().getLocalMetadataStore());
        return txnStore.collectAckOpsForSegmentSubscription(topicName, subName)
                .exceptionally(ex -> {
                    log.warn().exceptionMessage(ex)
                            .log("Failed to collect the transaction ack records of the subscription to delete");
                    return List.of();
                })
                .thenCompose(ackOps -> topic.unsubscribe(subName)
                        .thenCompose(__ -> txnAckRecordsDeleteGate)
                        .thenCompose(__ -> txnStore.deleteOps(ackOps)
                                .exceptionally(ex -> {
                                    log.warn().exceptionMessage(ex)
                                            .log("Failed to delete the transaction ack records of the subscription");
                                    return null;
                                })));
    }

    @VisibleForTesting
    void setTxnAckRecordsDeleteGate(CompletableFuture<Void> gate) {
        this.txnAckRecordsDeleteGate = gate;
    }

    /**
     * Handle unsubscribe command from the client API Check with the dispatcher is this consumer can proceed with
     * unsubscribe.
     *
     * @param consumer consumer object that is initiating the unsubscribe operation
     * @return CompletableFuture indicating the completion of unsubscribe operation
     */
    @Override
    public CompletableFuture<Void> doUnsubscribe(Consumer consumer) {
        return doUnsubscribe(consumer, false);
    }

    /**
     * Handle unsubscribe command from the client API Check with the dispatcher is this consumer can proceed with
     * unsubscribe.
     *
     * @param consumer consumer object that is initiating the unsubscribe operation
     * @param force unsubscribe forcefully by disconnecting consumers and closing subscription
     * @return CompletableFuture indicating the completion of unsubscribe operation
     */
    @Override
    public CompletableFuture<Void> doUnsubscribe(Consumer consumer, boolean force) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        try {
            if (force || dispatcher.canUnsubscribe(consumer)) {
                log.debug()
                        .attr("consumerName", consumer.consumerName())
                        .log("unsubscribing forcefully");
                consumer.close();
                return delete(force);
            }
            future.completeExceptionally(
                    new ServerMetadataException("Unconnected or shared consumer attempting to unsubscribe"));
        } catch (BrokerServiceException e) {
            log.warn().attr("consumer", consumer).log("Error removing consumer");
            future.completeExceptionally(e);
        }
        return future;
    }

    @Override
    public List<Consumer> getConsumers() {
        Dispatcher dispatcher = this.dispatcher;
        if (dispatcher != null) {
            return dispatcher.getConsumers();
        } else {
            return Collections.emptyList();
        }
    }

    @Override
    public boolean expireMessages(int messageTTLInSeconds) {
        long backlog = getNumberOfEntriesInBacklog(false);
        if (backlog == 0 || (dispatcher != null && dispatcher.isConsumerConnected()
                && backlog < MINIMUM_BACKLOG_FOR_EXPIRY_CHECK
                && !topic.isOldestMessageExpired(cursor, messageTTLInSeconds))) {
            // don't do anything for almost caught-up connected subscriptions
            return false;
        }
        this.lastExpireTimestamp = System.currentTimeMillis();
        return expiryMonitor.expireMessages(messageTTLInSeconds);
    }

    @Override
    public CompletableFuture<Boolean> expireMessagesAsync(int messageTTLInSeconds) {
        long backlog = getNumberOfEntriesInBacklog(false);
        if (backlog == 0) {
            return CompletableFuture.completedFuture(false);
        }
        if (dispatcher != null && dispatcher.isConsumerConnected() && backlog < MINIMUM_BACKLOG_FOR_EXPIRY_CHECK) {
            return topic.isOldestMessageExpiredAsync(cursor, messageTTLInSeconds)
                .thenCompose(oldestMsgExpired -> {
                    if (oldestMsgExpired) {
                        this.lastExpireTimestamp = System.currentTimeMillis();
                        return expiryMonitor.expireMessagesAsync(messageTTLInSeconds);
                    } else {
                        return CompletableFuture.completedFuture(false);
                    }
            });
        }
        return expiryMonitor.expireMessagesAsync(messageTTLInSeconds);
    }

    @Override
    public boolean expireMessages(Position position) {
        this.lastExpireTimestamp = System.currentTimeMillis();
        return expiryMonitor.expireMessages(position);
    }

    public double getExpiredMessageRate() {
        return expiryMonitor.getMessageExpiryRate();
    }

    public PersistentMessageExpiryMonitor getExpiryMonitor() {
        return expiryMonitor;
    }

    public long estimateBacklogSize() {
        return cursor.getEstimatedSizeSinceMarkDeletePosition();
    }

    public CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions getStatsOptions) {
        long backlogSize = getStatsOptions.isSubscriptionBacklogSize()
                ? topic.getManagedLedger().getEstimatedBacklogSize(cursor.getMarkDeletedPosition()) : -1;
        return getStatsAsync(getStatsOptions, backlogSize);
    }

    @SuppressWarnings("deprecation")
    CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions getStatsOptions,
                                                           long backlogSize) {
        SubscriptionStatsImpl subStats = new SubscriptionStatsImpl();
        subStats.lastExpireTimestamp = lastExpireTimestamp;
        subStats.lastConsumedFlowTimestamp = lastConsumedFlowTimestamp;
        subStats.lastMarkDeleteAdvancedTimestamp = lastMarkDeleteAdvancedTimestamp;
        subStats.bytesOutCounter = bytesOutFromRemovedConsumers.longValue();
        subStats.msgOutCounter = msgOutFromRemovedConsumer.longValue();

        Dispatcher dispatcher = this.dispatcher;
        if (dispatcher != null) {
            // Only the consumers' stats show the key hash ranges, which take a pass over the selector's hash ring
            Map<Consumer, List<Range>> consumerKeyHashRanges =
                    getType() == SubType.Key_Shared && !getStatsOptions.isExcludeConsumers()
                    ? ((StickyKeyDispatcher) dispatcher).getConsumerKeyHashRanges() : null;
            dispatcher.getConsumers().forEach(consumer -> {
                ConsumerStatsImpl consumerStats = collectConsumerStats(consumer, dispatcher, getStatsOptions, subStats);
                if (!getStatsOptions.isExcludeConsumers()) {
                    subStats.consumers.add(consumerStats);
                }
                subStats.msgRateOut += consumerStats.msgRateOut;
                subStats.msgThroughputOut += consumerStats.msgThroughputOut;
                subStats.bytesOutCounter += consumerStats.bytesOutCounter;
                subStats.msgOutCounter += consumerStats.msgOutCounter;
                subStats.msgRateRedeliver += consumerStats.msgRateRedeliver;
                subStats.messageAckRate += consumerStats.messageAckRate;
                subStats.chunkedMessageRate += consumerStats.chunkedMessageRate;
                subStats.unackedMessages += consumerStats.unackedMessages;
                subStats.lastConsumedTimestamp =
                        Math.max(subStats.lastConsumedTimestamp, consumerStats.lastConsumedTimestamp);
                subStats.lastAckedTimestamp = Math.max(subStats.lastAckedTimestamp, consumerStats.lastAckedTimestamp);
                List<Range> keyRanges = consumerKeyHashRanges != null ? consumerKeyHashRanges.get(consumer) : null;
                if (keyRanges != null) {
                    consumerStats.keyHashRangeArrays = keyRanges.stream()
                            .map(range -> new int[]{range.getStart(), range.getEnd()})
                            .collect(Collectors.toList());
                }
            });

            subStats.filterProcessedMsgCount = dispatcher.getFilterProcessedMsgCount();
            subStats.filterAcceptedMsgCount = dispatcher.getFilterAcceptedMsgCount();
            subStats.filterRejectedMsgCount = dispatcher.getFilterRejectedMsgCount();
            subStats.filterRescheduledMsgCount = dispatcher.getFilterRescheduledMsgCount();
            subStats.dispatchThrottledMsgEventsBySubscriptionLimit =
                    dispatcher.getDispatchThrottledMsgEventsBySubscriptionLimit();
            subStats.dispatchThrottledBytesEventsBySubscriptionLimit =
                    dispatcher.getDispatchThrottledBytesBySubscriptionLimit();
            subStats.dispatchThrottledMsgEventsByBrokerLimit =
                    dispatcher.getDispatchThrottledMsgEventsByBrokerLimit();
            subStats.dispatchThrottledBytesEventsByBrokerLimit =
                    dispatcher.getDispatchThrottledBytesEventsByBrokerLimit();
            subStats.dispatchThrottledMsgEventsByTopicLimit =
                    dispatcher.getDispatchThrottledMsgEventsByTopicLimit();
            subStats.dispatchThrottledBytesEventsByTopicLimit =
                    dispatcher.getDispatchThrottledBytesEventsByTopicLimit();
        }

        SubType subType = getType();
        subStats.type = getTypeString();
        if (dispatcher instanceof PersistentDispatcherSingleActiveConsumer) {
            Consumer activeConsumer = ((PersistentDispatcherSingleActiveConsumer) dispatcher).getActiveConsumer();
            if (activeConsumer != null) {
                subStats.activeConsumerName = activeConsumer.consumerName();
            }
        }

        if (dispatcher instanceof AbstractPersistentDispatcherMultipleConsumers) {
            subStats.delayedMessageIndexSizeInBytes =
                    ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getDelayedTrackerMemoryUsage();

            subStats.bucketDelayedIndexStats =
                    ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getBucketDelayedIndexStats();
        }

        if (Subscription.isIndividualAckMode(subType)) {
            if (dispatcher instanceof AbstractPersistentDispatcherMultipleConsumers) {
                AbstractPersistentDispatcherMultipleConsumers d =
                        (AbstractPersistentDispatcherMultipleConsumers) dispatcher;
                subStats.unackedMessages = d.getTotalUnackedMessages();
                subStats.blockedSubscriptionOnUnackedMsgs = d.isBlockedDispatcherOnUnackedMsgs();
                subStats.msgDelayed = d.getNumberOfDelayedMessages();
                subStats.msgInReplay = d.getNumberOfMessagesInReplay();
            }
        }
        subStats.msgBacklog = getNumberOfEntriesInBacklog(getStatsOptions.isGetPreciseBacklog());
        subStats.oldestBacklogMessageAgeSeconds =
                topic.getBestEffortOldestUnacknowledgedMessageAgeSeconds(subName);
        subStats.backlogSize = backlogSize;
        subStats.msgBacklogNoDelayed = subStats.msgBacklog - subStats.msgDelayed;
        if (Subscription.isIndividualAckMode(subType)
                && dispatcher instanceof AbstractPersistentDispatcherMultipleConsumers d
                && d.isReadPausedByDelayTracker()) {
            // The tracker only holds the delayed messages read so far: the entries not read yet are delayed too
            subStats.msgBacklogNoDelayed = Math.max(0, subStats.msgBacklogNoDelayed - cursor.getNumberOfEntries());
        }
        subStats.msgRateExpired = expiryMonitor.getMessageExpiryRate();
        subStats.msgExpired = expiryMonitor.getMessageExpiryCount();
        subStats.totalMsgExpired = expiryMonitor.getTotalMessageExpired();
        subStats.isReplicated = isReplicated();
        subStats.subscriptionProperties = getSubscriptionProperties();
        subStats.isDurable = cursor.isDurable();
        if (getType() == SubType.Key_Shared && dispatcher instanceof StickyKeyDispatcher) {
            StickyKeyDispatcher keySharedDispatcher = (StickyKeyDispatcher) dispatcher;
            subStats.allowOutOfOrderDelivery = keySharedDispatcher.isAllowOutOfOrderDelivery();
            subStats.keySharedMode = keySharedDispatcher.getKeySharedMode().toString();
        }
        subStats.nonContiguousDeletedMessagesRanges = cursor.getTotalNonContiguousDeletedMessagesRange();
        subStats.nonContiguousDeletedMessagesRangesSerializedSize =
                cursor.getNonContiguousDeletedMessagesRangeSerializedSize();
        if (!getStatsOptions.isGetEarliestTimeInBacklog()) {
            return CompletableFuture.completedFuture(subStats);
        }
        if (subStats.msgBacklog > 0) {
            ManagedLedger managedLedger = cursor.getManagedLedger();
            Position markDeletedPosition = cursor.getMarkDeletedPosition();
            return getEarliestMessagePublishTimeOfPos(managedLedger, markDeletedPosition).thenApply(v -> {
                subStats.earliestMsgPublishTimeInBacklog = v;
                return subStats;
            });
        } else {
            subStats.earliestMsgPublishTimeInBacklog = -1;
            return CompletableFuture.completedFuture(subStats);
        }
    }

    private static ConsumerStatsImpl collectConsumerStats(Consumer consumer, Dispatcher dispatcher,
                                                         GetStatsOptions options, SubscriptionStatsImpl subStats) {
        if (options.isSkipDrainingHashStats()) {
            return consumer.getStatsWithoutDrainingHashes();
        }
        if (options.isExcludeConsumers()) {
            if (dispatcher instanceof PersistentStickyKeyDispatcherMultipleConsumers stickyKeyDispatcher
                    && stickyKeyDispatcher.getDrainingHashesTracker() != null) {
                stickyKeyDispatcher.getDrainingHashesTracker().addToSubscriptionStats(consumer, subStats);
            }
            return consumer.getStatsWithoutDrainingHashes();
        }
        ConsumerStatsImpl stats = consumer.getStats();
        subStats.drainingHashesCount += stats.drainingHashesCount;
        subStats.drainingHashesClearedTotal += stats.drainingHashesClearedTotal;
        subStats.drainingHashesUnackedMessages += stats.drainingHashesUnackedMessages;
        return stats;
    }

    private CompletableFuture<Long> getEarliestMessagePublishTimeOfPos(ManagedLedger ml, Position pos) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        if (pos == null) {
            future.complete(0L);
            return future;
        }
        Position nextPos = ml.getNextValidPosition(pos);

        if (nextPos.compareTo(ml.getLastConfirmedEntry()) > 0) {
            return CompletableFuture.completedFuture(-1L);
        }

        ml.asyncReadEntry(nextPos, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    long entryTimestamp = entry.getEntryTimestamp();
                    future.complete(entryTimestamp);
                } catch (Exception e) {
                    log.error()
                            .attr("nextPos", nextPos)
                            .exception(e)
                            .log("Error deserializing message for message position");
                    future.completeExceptionally(e);
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                log.error().attr("nextPos", nextPos).exception(exception).log("Error read entry for position");
                future.completeExceptionally(exception);
            }

            @Override
            public String toString() {
                return String.format("ML [%s] get earliest message publish time of pos",
                        ml.getName());
            }
        }, null);

        return future;
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        Dispatcher dispatcher = getDispatcher();
        if (dispatcher != null) {
            dispatcher.redeliverUnacknowledgedMessages(consumer, consumerEpoch);
        }
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
        Dispatcher dispatcher = getDispatcher();
        if (dispatcher != null) {
            dispatcher.redeliverUnacknowledgedMessages(consumer, positions);
        }
    }

    private void trimByMarkDeletePosition(List<Position> positions) {
        positions.removeIf(position -> cursor.getMarkDeletedPosition() != null
                && position.compareTo(cursor.getMarkDeletedPosition()) <= 0);
    }

    @Override
    public void addUnAckedMessages(int unAckMessages) {
        dispatcher.addUnAckedMessages(unAckMessages);
    }

    @Override
    public synchronized long getNumberOfEntriesDelayed() {
        if (dispatcher != null) {
            return dispatcher.getNumberOfDelayedMessages();
        } else {
            return 0;
        }
    }

    @Override
    public void markTopicWithBatchMessagePublished() {
        topic.markBatchMessagePublished();
    }

    void topicTerminated() {
        if (!cursor.hasBacklog(false)) {
            // notify the consumers if there are consumers connected to this topic.
            if (null != dispatcher) {
                // Immediately notify the consumer that there are no more available messages
                checkAndApplyReachedEndOfTopicOrTopicMigration(topic, dispatcher.getConsumers());
            }
        }
    }

    @Override
    public boolean isSubscriptionMigrated() {
        if (!topic.isMigrated()) {
            return false;
        }
        boolean hasBacklog = cursor.hasBacklog();
        log.info().attr("hasBacklog", hasBacklog).log("Checked subscription backlog for topic migration");
        return !hasBacklog;
    }

    @Override
    public Map<String, String> getSubscriptionProperties() {
        return cursor.getCursorProperties();
    }

    public Position getPositionInPendingAck(Position position) {
        return pendingAckHandle.getPositionInPendingAck(position);
    }
    @Override
    public CompletableFuture<Void> updateSubscriptionProperties(Map<String, String> subscriptionProperties) {
        Map<String, String> newSubscriptionProperties;
        if (subscriptionProperties == null || subscriptionProperties.isEmpty()) {
            newSubscriptionProperties = Collections.emptyMap();
        } else {
            newSubscriptionProperties = Collections.unmodifiableMap(subscriptionProperties);
        }
        return cursor.setCursorProperties(newSubscriptionProperties);
    }
    /**
     * Return a merged map that contains the cursor properties specified by used
     * (eg. when using compaction subscription) and the subscription properties.
     */
    protected Map<String, Long> mergeCursorProperties(Map<String, Long> userProperties) {
        Map<String, Long> baseProperties = getBaseCursorProperties(isReplicated());

        if (userProperties.isEmpty()) {
            // Use only the static instance in the common case
            return baseProperties;
        } else {
            Map<String, Long> merged = new TreeMap<>();
            merged.putAll(userProperties);
            merged.putAll(baseProperties);
            return merged;
        }

    }

    @Override
    public void processReplicatedSubscriptionSnapshot(ReplicatedSubscriptionsSnapshot snapshot) {
        ReplicatedSubscriptionSnapshotCache snapshotCache = this.replicatedSubscriptionSnapshotCache;
        if (snapshotCache != null) {
            snapshotCache.addNewSnapshot(new ReplicatedSubscriptionsSnapshot().copyFrom(snapshot));
            // check if the newly added snapshot can be used with the current mark delete position
            handleReplicatedSubscriptionsUpdate(cursor.getMarkDeletedPosition());
        }
    }

    @Override
    public CompletableFuture<Void> endTxn(long txnidMostBits, long txnidLeastBits, int txnAction, long lowWaterMark) {
        TxnID txnID = new TxnID(txnidMostBits, txnidLeastBits);
        if (TxnAction.COMMIT.getValue() == txnAction) {
            return pendingAckHandle.commitTxn(txnID, Collections.emptyMap(), lowWaterMark);
        } else if (TxnAction.ABORT.getValue() == txnAction) {
            Consumer redeliverConsumer = null;
            if (getDispatcher() instanceof PersistentDispatcherSingleActiveConsumer) {
                redeliverConsumer = ((PersistentDispatcherSingleActiveConsumer)
                        getDispatcher()).getActiveConsumer();
            }
            return pendingAckHandle.abortTxn(txnID, redeliverConsumer, lowWaterMark);
        } else {
            return FutureUtil.failedFuture(new NotAllowedException("Unsupported txnAction " + txnAction));
        }
    }

    @VisibleForTesting
    public ManagedCursor getCursor() {
        return cursor;
    }

    public boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        return this.pendingAckHandle.checkIsCanDeleteConsumerPendingAck(position);
    }

    public TransactionPendingAckStats getTransactionPendingAckStats(boolean lowWaterMarks) {
        return this.pendingAckHandle.getStats(lowWaterMarks);
    }

    public boolean checkAndUnblockIfStuck() {
        return dispatcher != null ? dispatcher.checkAndUnblockIfStuck() : false;
    }

    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID) {
        return this.pendingAckHandle.getTransactionInPendingAckStats(txnID);
    }

    public CompletableFuture<ManagedLedger> getPendingAckManageLedger() {
        if (this.pendingAckHandle instanceof PendingAckHandleImpl) {
            return ((PendingAckHandleImpl) this.pendingAckHandle).getStoreManageLedger();
        } else {
            return FutureUtil.failedFuture(new NotAllowedException("Pending ack handle don't use managedLedger!"));
        }
    }

    public boolean checkIfPendingAckStoreInit() {
        return this.pendingAckHandle.checkIfPendingAckStoreInit();
    }

    public PositionInPendingAckStats checkPositionInPendingAckState(Position position, Integer batchIndex) {
        return pendingAckHandle.checkPositionInPendingAckState(position, batchIndex);
    }
    @VisibleForTesting
    public Boolean getReplicatedControlled() {
        return replicatedControlled;
    }
}
