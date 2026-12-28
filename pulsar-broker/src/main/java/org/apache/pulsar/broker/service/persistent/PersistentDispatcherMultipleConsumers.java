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

import static org.apache.pulsar.broker.service.StickyKeyConsumerSelector.STICKY_KEY_HASH_NOT_SET;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import io.github.merlimat.slog.Logger;
import io.netty.channel.EventLoopGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.AbstractDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.InMemoryRedeliveryTracker;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.SharedConsumerAssignor;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.SwitchableRedeliveryTracker;
import org.apache.pulsar.broker.transaction.exception.buffer.TransactionBufferException;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongPairSet;

/**
 *
 */
public class PersistentDispatcherMultipleConsumers extends AbstractPersistentDispatcherMultipleConsumers {

    private static final Logger LOG = Logger.get(PersistentDispatcherMultipleConsumers.class);
    private static final long DELAYED_DELIVERY_TRACKER_CREATE_LOG_INTERVAL_MILLIS = TimeUnit.SECONDS.toMillis(30);
    protected final Logger log;

    protected final PersistentTopic topic;
    protected final ManagedCursor cursor;
    protected volatile Range<Position> lastIndividualDeletedRangeFromCursorRecovery;

    private CompletableFuture<Void> closeFuture = null;
    protected final MessageRedeliveryController redeliveryMessages;
    protected final RedeliveryTracker redeliveryTracker;

    private volatile Optional<DelayedDeliveryTracker> delayedDeliveryTracker = Optional.empty();
    // Set from the first delayed message until the asynchronously created tracker is installed. Dispatch is paused
    // meanwhile, and the delayed messages already read wait in messagesPendingDelayedDeliveryTracker.
    private volatile CompletableFuture<Void> delayedDeliveryTrackerCreateFuture = null;
    // Both futures below are guarded by this and belong to the current creation and its retries.
    private CompletableFuture<Void> delayedDeliveryTrackerRecoverySkipFuture;
    private CompletableFuture<Void> delayedDeliveryTrackerCreateFailureFuture;
    // Guarded by this. A concurrent map only so that stats can read its size without taking the dispatcher lock.
    private final Map<Position, Long> messagesPendingDelayedDeliveryTracker = new ConcurrentHashMap<>();
    // Guarded by this. True while a backlog clear is running, so positions arriving during the clear
    // stay pending until the old tracker state has been cleared.
    private boolean delayedDeliveryTrackerClearPending = false;
    // Whether the last read pass was skipped because the tracker paused all deliveries, i.e. it detected fixed delays
    // and the entries not read yet are delayed too. Volatile so that stats can read it without the dispatcher lock.
    private volatile boolean readPausedByDelayTracker = false;
    private final Backoff delayedDeliveryTrackerCreateBackoff = Backoff.builder()
            .initialDelay(Duration.ofSeconds(1))
            .maxBackoff(Duration.ofMinutes(1))
            .build();

    protected volatile boolean havePendingRead = false;
    protected volatile boolean havePendingReplayRead = false;
    // A normal read and a replay can overlap. Cache one immutable context per type and generation,
    // under this monitor, so the cursor callback and its queued dispatch retain the same identity.
    private static final ReadContext NORMAL_READ = new ReadContext(ReadType.Normal, null);
    private static final ReadContext REPLAY_READ = new ReadContext(ReadType.Replay, null);
    private ReadContext normalRead = NORMAL_READ;
    private ReadContext replayRead = REPLAY_READ;
    // Positions removed from the replay queue while a yielded normal read is in flight, recorded so
    // that the read's skip predicate still excludes a position that a concurrent replay dispatch
    // drained after the read started. Null unless a yielded read is pending. Volatile so a replay
    // dispatch thread observes the tracker even when it does not hold the dispatcher monitor.
    private volatile ConcurrentLongPairSet replayRemovedDuringYieldedRead;
    // The bound on how long replay priority may postpone the normal read, 0 when disabled.
    private volatile long maxReplayPriorityDurationNanos;
    // Whether the normal read is currently being postponed by replays, and since when (System.nanoTime
    // scale). Written on the dispatch thread.
    private volatile boolean normalReadStarved = false;
    private volatile long normalReadStarvedSinceNanos;
    protected volatile Position minReplayedPosition = null;
    protected boolean shouldRewindBeforeReadingOrReplaying = false;
    protected final String name;
    private boolean sendInProgress = false;
    // Normal and replay reads can both complete while the subscription thread is busy. Guarded by this.
    private int pendingDispatches;
    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers>
            TOTAL_AVAILABLE_PERMITS_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class,
                    "totalAvailablePermits");
    protected volatile int totalAvailablePermits = 0;
    protected volatile int readBatchSize;
    protected final DispatcherReadFailureBackoff readFailureBackoff;
    private static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers>
            TOTAL_UNACKED_MESSAGES_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class,
                    "totalUnackedMessages");
    protected volatile int totalUnackedMessages = 0;
    /**
     * A signature that relate to the check of "Dispatching has paused on cursor data can fully persist".
     * Note:  It is a tool that helps determine whether it should trigger a new reading after acknowledgments to avoid
     *   too many CPU circles, see {@link #afterAckMessages(Throwable, Object)} for more details. Do not use this
     *   to confirm whether the delivery should be paused, please call {@link #shouldPauseOnAckStatePersist}.
     */
    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers>
            BLOCKED_DISPATCHER_ON_CURSOR_DATA_CAN_NOT_FULLY_PERSIST_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class,
                    "blockedDispatcherOnCursorDataCanNotFullyPersist");
    private volatile int blockedDispatcherOnCursorDataCanNotFullyPersist = FALSE;
    private volatile int blockedDispatcherOnUnackedMsgs = FALSE;
    protected static final AtomicIntegerFieldUpdater<PersistentDispatcherMultipleConsumers>
            BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(PersistentDispatcherMultipleConsumers.class,
                    "blockedDispatcherOnUnackedMsgs");
    protected Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();
    private AtomicBoolean isRescheduleReadInProgress = new AtomicBoolean(false);
    private final AtomicBoolean readMoreEntriesAsyncRequested = new AtomicBoolean(false);
    protected final ExecutorService dispatchMessagesThread;
    private final SharedConsumerAssignor assignor;
    // tracks how many entries were processed by consumers in the last trySendMessagesToConsumers call
    // the number includes also delayed messages, marker messages, aborted txn messages and filtered messages
    // When no messages were processed, the value is 0. This is also an indication that the dispatcher didn't
    // make progress in the last trySendMessagesToConsumers call.
    protected int lastNumberOfEntriesProcessed;
    protected boolean skipNextBackoff;
    private final Backoff retryBackoff;
    protected enum ReadType {
        Normal, Replay
    }

    private record ReadContext(ReadType type, Object generation) {
        ReadContext capture(ManagedCursor cursor) {
            Object current = CursorReadGuard.capture(cursor);
            return generation == current ? this : new ReadContext(type, current);
        }

        Object callbackContext() {
            return generation == null ? type : this;
        }
    }

    private volatile long readMoreEntriesCallCount;

    public PersistentDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor,
            Subscription subscription) {
        this(topic, cursor, subscription, true);
    }

    public PersistentDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor, Subscription subscription,
            boolean allowOutOfOrderDelivery) {
        super(subscription, topic.getBrokerService().pulsar().getConfiguration());
        this.cursor = cursor;
        this.lastIndividualDeletedRangeFromCursorRecovery = cursor.getLastIndividualDeletedRange();
        this.name = topic.getName() + " / " + Codec.decode(cursor.getName());
        this.topic = topic;
        this.log = LOG.with()
                .attr("topic", topic.getName())
                .attr("subscription", Codec.decode(cursor.getName()))
                .build();
        this.dispatchMessagesThread = topic.getBrokerService().getTopicOrderedExecutor().chooseThread();
        this.redeliveryMessages = new MessageRedeliveryController(allowOutOfOrderDelivery);
        // subscriptionRedeliveryTrackerEnabled is dynamic, so it is checked on every use instead of once here.
        this.redeliveryTracker = new SwitchableRedeliveryTracker(new InMemoryRedeliveryTracker(),
                serviceConfig::isSubscriptionRedeliveryTrackerEnabled);
        this.readBatchSize = serviceConfig.getDispatcherMaxReadBatchSize();
        this.maxReplayPriorityDurationNanos =
                TimeUnit.MILLISECONDS.toNanos(serviceConfig.getDispatcherMaxReplayPriorityDurationInMillis());
        this.initializeDispatchRateLimiterIfNeeded();
        this.assignor = new SharedConsumerAssignor(this::getNextConsumer, this::addEntryToReplay, subscription);
        ServiceConfiguration serviceConfiguration = topic.getBrokerService().pulsar().getConfiguration();
        this.readFailureBackoff = new DispatcherReadFailureBackoff(serviceConfiguration);
        retryBackoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(serviceConfiguration.getDispatcherRetryBackoffInitialTimeInMs()))
                .maxBackoff(Duration.ofMillis(serviceConfiguration.getDispatcherRetryBackoffMaxTimeInMs()))
                .build();
    }

    @Override
    public synchronized CompletableFuture<Void> addConsumer(Consumer consumer) {
        if (IS_CLOSED_UPDATER.get(this) == TRUE) {
            log.warn()
                    .attr("consumer", consumer)
                    .log("Dispatcher is already closed. Closing consumer");
            consumer.disconnect();
            return CompletableFuture.completedFuture(null);
        }
        if (consumerList.isEmpty()) {
            if (havePendingRead || havePendingReplayRead || isSendInProgress()) {
                // Wait for reads and queued dispatches from the previous run to be discarded before rewinding.
                shouldRewindBeforeReadingOrReplaying = true;
            } else {
                cursor.rewind();
                shouldRewindBeforeReadingOrReplaying = false;
            }
            redeliveryMessages.clear();
            delayedDeliveryTracker.ifPresent(tracker -> {
                // Don't clean up BucketDelayedDeliveryTracker, otherwise we will lose the bucket snapshot
                if (tracker instanceof InMemoryDelayedDeliveryTracker) {
                    tracker.clear();
                }
            });
        }

        if (isConsumersExceededOnSubscription()) {
            log.warn()
                    .attr("consumer", consumer)
                    .log("Attempting to add consumer to subscription which reached max consumers limit");
            return FutureUtil.failedFuture(new ConsumerBusyException("Subscription reached max consumers limit"));
        }
        // This is not an expected scenario, it will never happen in expected. Just print a warn log if the unexpected
        // scenario happens. See more detail: https://github.com/apache/pulsar/pull/22283.
        if (consumerSet.contains(consumer)) {
            log.warn()
                    .attr("consumer", consumer)
                    .log("Attempting to add a consumer that already registered");
        }

        addConsumerToList(consumer);
        if (consumerList.size() > 1
                && consumer.getPriorityLevel() < consumerList.get(consumerList.size() - 2).getPriorityLevel()) {
            consumerList.sort(Comparator.comparingInt(Consumer::getPriorityLevel));
        }
        consumerSet.add(consumer);

        return CompletableFuture.completedFuture(null);
    }

    @Override
    protected boolean isConsumersExceededOnSubscription() {
        return isConsumersExceededOnSubscription(topic, consumerList.size());
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer) throws BrokerServiceException {
        // Drop this consumer's chunk uuid mappings, otherwise its pending chunks stay unassignable forever.
        assignor.removeConsumer(consumer);
        if (removeConsumerInstance(consumer)) {
            removeConsumerInstanceFromList(consumer);
            log.info()
                    .attr("consumer", consumer)
                    .attr("pendingAcks", consumer.getPendingAcks().size())
                    .log("Removed consumer with pending acks");
            // Drain under the PendingAcksMap lock and debit exactly what was drained. A later ack finds nothing
            // (the map is closed) and skips its debit; an ack that won the lock was debited by the ack path.
            // Only the removal that actually unregisters the consumer may debit, otherwise a repeated removal
            // debits the same messages again and drives the subscription counter negative.
            boolean consumersLeft = !consumerList.isEmpty();
            MutableInt drainedUnacked = new MutableInt(0);
            MutableBoolean notifyAddedToReplay = new MutableBoolean(false);
            consumer.getPendingAcks().forEachAndClose((ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
                drainedUnacked.add(remainingUnacked);
                if (consumersLeft && addMessageToReplay(ledgerId, entryId, stickyKeyHash)) {
                    notifyAddedToReplay.setTrue();
                }
            });
            addUnAckedMessages(-drainedUnacked.intValue());
            if (!consumersLeft) {
                clearComponentsAfterRemovedAllConsumers();
            } else {
                log.debug("Consumers are left, reading more entries");
                // Restore the invariant that the dispatcher total equals the sum of the removal balances of the
                // remaining consumers. Exclude Flow permits that have not updated the dispatcher total yet.
                int availablePermits = consumer.getAvailablePermitsForDispatcherRemoval();
                totalAvailablePermits -= availablePermits;
                log.debug()
                        .attr("availablePermits", availablePermits)
                        .attr("totalAvailablePermits", totalAvailablePermits)
                        .log("Decreased totalAvailablePermits");
                if (notifyAddedToReplay.booleanValue()) {
                    notifyRedeliveryMessageAdded();
                }
            }
        } else {
            /**
             * This is not an expected scenario, it will never happen in expected.
             * Just add a defensive code to avoid the topic can not be unloaded anymore: remove the consumers which
             * are not mismatch with {@link #consumerSet}. See more detail: https://github.com/apache/pulsar/pull/22270.
             */
            log.error().attr("consumer", consumer).log("Trying to remove a non-connected consumer");
            // The debit belongs to the removal that unregisters the consumer; do not repeat it here.
            // The add-consumer failure path can also unregister via internalRemoveConsumer, but that
            // consumer has not received any messages and therefore has nothing to debit.
            removeConsumersFromList(c -> c == consumer);
            if (consumerList.isEmpty()) {
                clearComponentsAfterRemovedAllConsumers();
            }
        }
    }

    protected synchronized void internalRemoveConsumer(Consumer consumer) {
        removeConsumerInstance(consumer);
        removeConsumerInstanceFromList(consumer);
    }

    protected synchronized void clearComponentsAfterRemovedAllConsumers() {
        cancelPendingRead();

        redeliveryMessages.clear();
        redeliveryTracker.clear();
        assignor.clear();
        if (closeFuture != null) {
            log.info("All consumers removed. Subscription is disconnected");
            closeFuture.complete(null);
        }
        totalAvailablePermits = 0;
    }

    @Override
    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        EventLoopGroup flowExecutor = topic.getBrokerService().executor();
        try {
            flowExecutor.execute(() -> internalConsumerFlow(consumer, additionalNumberOfMessages));
        } catch (RejectedExecutionException e) {
            // Leave the permits pending so removal excludes this unapplied Flow during broker shutdown.
            log.debug()
                    .attr("consumer", consumer)
                    .attr("executorShutdown", flowExecutor.isShuttingDown())
                    .exception(e)
                    .log("Unable to schedule flow control update");
        }
    }

    private synchronized void internalConsumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        // The queued Flow task is no longer pending, even if the consumer was removed while the task was waiting.
        consumer.completePendingDispatcherFlow(additionalNumberOfMessages);
        if (!containsConsumerInstance(consumer)) {
            log.debug()
                    .attr("consumer", consumer)
                    .log("Ignoring flow control from disconnected consumer");
            return;
        }

        totalAvailablePermits += additionalNumberOfMessages;

        log.debug()
                .attr("consumer", consumer)
                .attr("totalAvailablePermits", totalAvailablePermits)
                .attr("additionalNumberOfMessages", additionalNumberOfMessages)
                .log("Trigger new read after receiving flow control message");
        readMoreEntriesAsync();
    }

    @Override
    public void notifyChannelWritable(Consumer consumer) {
        // Do not acquire the dispatcher monitor or write from Netty's writability notification stack.
        // A fresh pass rechecks the current consumers and limits, without waiting for a pending retry timer.
        readMoreEntriesAsync();
    }

    /**
     * We should not call readMoreEntries() recursively in the same thread as there is a risk of StackOverflowError.
     *
     */
    @Override
    public void readMoreEntriesAsync() {
        // deduplication for readMoreEntriesAsync calls
        if (readMoreEntriesAsyncRequested.compareAndSet(false, true)) {
            topic.getBrokerService().executor().execute(() -> {
                readMoreEntriesAsyncRequested.set(false);
                readMoreEntries();
            });
        }
    }

    @Override
    protected synchronized void internalReadMoreEntries() {
        if (cursor.isClosed()) {
            log.debug("Cursor is already closed, skipping read more entries");
            return;
        }
        if (isSendInProgress()) {
            // we cannot read more entries while sending the previous batch
            // otherwise we could re-read the same entries and send duplicates
            log.debug("Skipping read due to sending in-progress");
            return;
        }
        if (shouldRewindBeforeReadingOrReplaying) {
            if (havePendingRead || havePendingReplayRead) {
                // All consumers disconnected while this read was pending: its entries are discarded when it ends,
                // and the cursor is rewound only then, so that it can't dispatch what the rewind reads again
                log.debug("Skipping read until the read pending before all consumers disconnected ends");
                return;
            }
            cursor.rewind();
            shouldRewindBeforeReadingOrReplaying = false;
        }
        if (shouldPauseDeliveryForDelayTracker()) {
            readPausedByDelayTracker = delayedDeliveryTrackerCreateFuture == null;
            log.debug("Skipping read due to pause delivery for delay tracker");
            return;
        }
        readPausedByDelayTracker = false;
        if (topic.isTransferring()) {
            // Do not deliver messages for topics that are undergoing transfer, as the acknowledgments would be ignored.
            return;
        }

        // Count executed passes, not conflated requests, for pending-read rescheduling.
        readMoreEntriesCallCount++;

        if (normalReadStarved && redeliveryMessages.isEmpty()
                && !delayedDeliveryTracker.map(DelayedDeliveryTracker::hasMessageAvailable).orElse(false)) {
            // Nothing left to replay, before the permit check below can skip the round: the
            // postponement by replays has ended, and the next storm gets the full bound.
            normalReadStarved = false;
        }

        // totalAvailablePermits may be updated by other threads
        int firstAvailableConsumerPermits = getFirstAvailableConsumerPermits();
        int currentTotalAvailablePermits = Math.max(totalAvailablePermits, firstAvailableConsumerPermits);
        if (currentTotalAvailablePermits > 0 && firstAvailableConsumerPermits > 0) {
            Pair<Integer, Long> calculateResult = calculateToRead(currentTotalAvailablePermits);
            int messagesToRead = calculateResult.getLeft();
            long bytesToRead = calculateResult.getRight();

            if (messagesToRead == -1 || bytesToRead == -1) {
                // Skip read as topic/dispatcher has exceed the dispatch rate or previous pending read hasn't complete.
                return;
            }

            Set<Position> messagesToReplayNow =
                    canReplayMessages() ? getMessagesToReplayNow(messagesToRead, bytesToRead) : Collections.emptySet();
            // The replays a yield gives up, to run instead when a normal-read guard then refuses.
            Set<Position> yieldedReplays = Collections.emptySet();
            if (!messagesToReplayNow.isEmpty() && shouldYieldToNormalRead()) {
                // Replays have postponed the normal read for longer than the configured bound while
                // entries are waiting: this round reads from the cursor instead (the branch below), and
                // the replays that are due now stay queued for the next rounds.
                log.debug()
                        .attr("messagesToReplay", messagesToReplayNow.size())
                        .log("Yield to the normal read postponed by replays");
                // Keep the capped selection for the fallback that runs when a normal-read guard
                // refuses after the yield decision. Running all replay positions there would bypass
                // the read batch/size caps and the Key_Shared replay filter.
                yieldedReplays = messagesToReplayNow;
                messagesToReplayNow = Collections.emptySet();
            } else if (messagesToReplayNow.isEmpty()) {
                // A round without replays ends the postponement by replays, whether or not the
                // normal read can be scheduled now: the next storm gets the full bound again.
                normalReadStarved = false;
            }
            if (!messagesToReplayNow.isEmpty()) {
                scheduleReplayRead(messagesToReplayNow);
            } else if (BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.get(this) == TRUE) {
                if (!scheduleYieldedReplays(yieldedReplays)) {
                    log.debug()
                            .attr("totalUnackedMessages", totalUnackedMessages)
                            .attr("maxUnackedMessagesOnSubscription", topic.getMaxUnackedMessagesOnSubscription())
                            .log("Dispatcher read is blocked due to unackMessages reached to max");
                }
            } else if (doesntHavePendingRead()) {
                if (!isNormalReadAllowed()) {
                    if (!scheduleYieldedReplays(yieldedReplays)) {
                        handleNormalReadNotAllowed();
                    }
                    return;
                }
                if (shouldPauseOnAckStatePersist(ReadType.Normal)) {
                    if (!scheduleYieldedReplays(yieldedReplays)) {
                        log.debug("Skipping read due to blocked on ack state persistent");
                    }
                    return;
                }
                log.debug()
                        .attr("messagesToRead", messagesToRead)
                        .attr("consumersCount", consumerList.size())
                        .log("Schedule read of messages");
                havePendingRead = true;
                normalReadStarved = false;
                boolean readStarted = false;
                try {
                    // Building and composing the skip predicate runs inside the guarded block:
                    // it can throw (a subclass's predicate construction, for example), and a
                    // failure after havePendingRead was set would otherwise leave the flag set
                    // forever with no read submitted and no callback to clear it.
                    Predicate<Position> skipCondition = createReadEntriesSkipConditionForNormalRead();
                    if (!yieldedReplays.isEmpty()) {
                        // The replays this round gave up keep ownership of their positions for this
                        // read. A due delayed entry drained from the tracker into the replay queue is
                        // no longer in the tracker, and a concurrent replay dispatch can remove it
                        // from the queue before the read's skip predicate sees it: checking the live
                        // queue and the positions removed since the read started covers both, while
                        // avoiding a snapshot of the whole replay queue at yield time.
                        ConcurrentLongPairSet replayRemoved = ConcurrentLongPairSet.newBuilder()
                                .expectedItems(Math.max(yieldedReplays.size(), 16))
                                .concurrencyLevel(2)
                                .build();
                        replayRemovedDuringYieldedRead = replayRemoved;
                        Predicate<Position> replayOwned = position ->
                                redeliveryMessages.contains(position.getLedgerId(), position.getEntryId())
                                || replayRemoved.contains(position.getLedgerId(), position.getEntryId());
                        skipCondition = skipCondition == null ? replayOwned : skipCondition.or(replayOwned);
                    }
                    normalRead = normalRead.capture(cursor);
                    updateMinReplayedPosition();
                    onReadStarted(ReadType.Normal);
                    readStarted = true;

                    messagesToRead = Math.min(messagesToRead, getMaxEntriesReadLimit());
                    CursorReadGuard.readWithSkipOrWait(cursor, normalRead.generation, messagesToRead, bytesToRead,
                            this, normalRead.callbackContext(), topic.getMaxReadPosition(), skipCondition);
                } catch (Throwable failure) {
                    // Nothing else would ever clear the flag after this failure (issue #26454).
                    handleReadSchedulingFailure(failure, ReadType.Normal, readStarted);
                }
            } else if (!scheduleYieldedReplays(yieldedReplays)) {
                log.debug("Cannot schedule next read until previous one is done");
            }
        } else {
            log.debug("Consumer buffer is full, pause reading");
        }
    }

    private void scheduleReplayRead(Set<Position> messagesToReplayNow) {
        log.debug()
                .attr("messagesToReplay", messagesToReplayNow.size())
                .attr("consumerCount", consumerList.size())
                .log("Schedule replay of messages for consumers");
        markNormalReadStarved();
        ReadContext read = replayRead.capture(cursor);
        replayRead = read;
        havePendingReplayRead = true;
        Set<? extends Position> deletedMessages;
        boolean readStarted = false;
        try {
            updateMinReplayedPosition();
            onReadStarted(ReadType.Replay);
            readStarted = true;
            deletedMessages = topic.isDelayedDeliveryEnabled()
                    ? asyncReplayEntriesInOrder(messagesToReplayNow)
                    : asyncReplayEntries(messagesToReplayNow);
        } catch (Throwable failure) {
            // Nothing else would ever clear the flag after this failure (issue #26454).
            handleReadSchedulingFailure(failure, ReadType.Replay, readStarted);
            return;
        }
        // An inline callback or a concurrent reset may have moved the cursor to a different generation.
        if (!CursorReadGuard.isCurrent(cursor, read.generation)) {
            return;
        }
        // clear already acked positions from replay bucket
        deletedMessages.forEach(position -> removeFromReplayQueue(position.getLedgerId(), position.getEntryId()));
        if ((messagesToReplayNow.size() - deletedMessages.size()) == 0) {
            // The completion of an empty replay goes through the backoff path, because no entry
            // was processed; the next read is scheduled here instead, without a delay
            readMoreEntriesAsync();
        }
    }

    /**
     * Runs the replays a yield gave up when a normal-read guard refused after the yield decision,
     * so the round still reads; false when there were none.
     */
    private boolean scheduleYieldedReplays(Set<Position> yieldedReplays) {
        if (yieldedReplays.isEmpty()) {
            return false;
        }
        scheduleReplayRead(yieldedReplays);
        return true;
    }

    /**
     * Handles a failure that happens between setting the pending read flag and the submission of the
     * read returning, including errors such as {@link OutOfMemoryError} which are not handled
     * anywhere else on this path. Without this recovery no completion would ever clear the flag and
     * the dispatcher would stop reading until the topic is unloaded (issue #26454).
     *
     * <p>The recovery is best-effort: the failure may also come from inside the managed cursor after
     * it already took over the read, in which case cursor-side state, such as the pending read
     * operations counter, can still be left behind. {@code onReadEnded} is only notified when
     * {@code onReadStarted} was reached, to keep the read-started/read-ended notifications paired.
     */
    private void handleReadSchedulingFailure(Throwable failure, ReadType readType, boolean readStarted) {
        if (readType == ReadType.Normal) {
            havePendingRead = false;
            replayRemovedDuringYieldedRead = null;
            // The failure may have happened after the read was already registered inside the
            // managed cursor to wait for new entries: cancel it so the cleared flag cannot leave
            // the cursor waiting.
            normalRead = NORMAL_READ;
            cursor.cancelPendingReadRequest();
        } else {
            havePendingReplayRead = false;
            replayRead = REPLAY_READ;
        }
        if (readStarted) {
            onReadEnded(readType);
        }
        log.error()
                .attr("readType", readType)
                .exception(failure)
                .log("Failed to schedule read of messages");
        scheduleReadEntriesWithDelay(new ManagedLedgerException(failure), readType,
                readFailureBackoff.next().toMillis());
    }

    protected synchronized Predicate<Position> createReadEntriesSkipConditionForNormalRead() {
        Predicate<Position> skipCondition = null;
        // Filter out and skip read delayed messages exist in DelayedDeliveryTracker
        if (delayedDeliveryTracker.isPresent()) {
            final DelayedDeliveryTracker deliveryTracker = delayedDeliveryTracker.get();
            if (deliveryTracker instanceof BucketDelayedDeliveryTracker) {
                skipCondition = position -> ((BucketDelayedDeliveryTracker) deliveryTracker)
                        .containsMessage(position.getLedgerId(), position.getEntryId());
            }
        }
        return skipCondition;
    }

    /**
     * Sets a hard limit on the number of entries to read from the Managed Ledger.
     * Subclasses can override this method to set a different limit.
     * By default, this method does not impose an additional limit.
     *
     * @return the maximum number of entries to read from the Managed Ledger
     */
    protected int getMaxEntriesReadLimit() {
        return Integer.MAX_VALUE;
    }

    /**
     * Checks if there's a pending read operation that hasn't completed yet.
     * This allows to avoid scheduling a new read operation while the previous one is still in progress.
     * @return true if there's a pending read operation
     */
    protected boolean doesntHavePendingRead() {
        return !havePendingRead;
    }

    protected void handleNormalReadNotAllowed() {
        // do nothing
    }

    protected long getReadMoreEntriesCallCount() {
        return readMoreEntriesCallCount;
    }

    /**
     * Controls whether replaying entries is currently enabled.
     * Subclasses can override this method to temporarily disable replaying entries.
     * @return true if replaying entries is currently enabled
     */
    protected boolean canReplayMessages() {
        return true;
    }

    /** The current time of the postponement bound; overridable so tests control it. */
    protected long currentTimeNanos() {
        return System.nanoTime();
    }

    /** Overrides the bound for tests that enable it on a dispatcher created from the default config. */
    @VisibleForTesting
    void setMaxReplayPriorityDurationInMillisForTesting(int maxReplayPriorityDurationInMillis) {
        this.maxReplayPriorityDurationNanos = TimeUnit.MILLISECONDS.toNanos(maxReplayPriorityDurationInMillis);
    }

    /**
     * Whether replays have postponed the normal read for longer than
     * {@code dispatcherMaxReplayPriorityDurationInMillis} while readable entries are waiting. The
     * postponement is only counted while a normal read would deliver entries: a read issued
     * without any would only park a waiting read.
     */
    private boolean shouldYieldToNormalRead() {
        if (maxReplayPriorityDurationNanos == 0 || !normalReadStarved) {
            return false;
        }
        if (!hasReadableEntries()) {
            // The postponement ended at the tail: the next entry starts a fresh clock.
            normalReadStarved = false;
            return false;
        }
        // Yield only to a normal read that will really be scheduled. Otherwise the replays must
        // keep running: for Key_Shared they are what brings the look-ahead queue back under its
        // limit, and a pending normal read lets replays run alongside it.
        if (!canScheduleNormalReadNow()) {
            return false;
        }
        return currentTimeNanos() - normalReadStarvedSinceNanos >= maxReplayPriorityDurationNanos;
    }

    private boolean canScheduleNormalReadNow() {
        return BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.get(this) != TRUE
                && doesntHavePendingRead()
                && isNormalReadAllowed()
                && !shouldPauseOnAckStatePersist(ReadType.Normal);
    }

    private boolean hasReadableEntries() {
        // hasMoreEntries() ignores the transaction max read position, which can hold the entries
        // behind the cursor back from a normal read.
        return cursor.hasMoreEntries() && cursor.getReadPosition().compareTo(topic.getMaxReadPosition()) <= 0;
    }

    /** Starts the clock of the normal read's postponement, on the first replay round that postpones it. */
    private void markNormalReadStarved() {
        if (maxReplayPriorityDurationNanos == 0 || normalReadStarved || !hasReadableEntries()) {
            return;
        }
        normalReadStarved = true;
        normalReadStarvedSinceNanos = currentTimeNanos();
    }

    private void updateMinReplayedPosition() {
        minReplayedPosition = getFirstPositionInReplay().orElse(null);
    }

    /**
     * Called under the dispatcher's monitor when a normal or a replay read starts. A normal read and a replay read
     * can be in flight at the same time. With the default direct dispatch, a read of a type doesn't start before the
     * previous read of the same type was dispatched; with {@code dispatcherDispatchMessagesInSubscriptionThread}, it
     * can start while the previous one's dispatch is still queued, see {@link #onDispatchQueued(ReadType)}. A read
     * ends with the dispatch of its entries, in {@link #trySendMessagesToConsumers(ReadType, List)}, or with
     * {@link #onReadEnded(ReadType)}.
     */
    protected void onReadStarted(ReadType readType) {
    }

    /**
     * Called under the dispatcher's monitor when a completed read's dispatch is queued on the subscription's thread,
     * with {@code dispatcherDispatchMessagesInSubscriptionThread}.
     */
    protected void onDispatchQueued(ReadType readType) {
    }

    /** Called under the dispatcher monitor when a queued dispatch is discarded before it starts. */
    protected void onDispatchDiscarded(ReadType readType) {
        onReadEnded(readType);
    }

    /**
     * Called under the dispatcher's monitor when a read ends without its entries being dispatched: it failed, was
     * cancelled, read only deleted entries, or completed after every consumer disconnected.
     */
    protected void onReadEnded(ReadType readType) {
    }

    private boolean shouldPauseOnAckStatePersist(ReadType readType) {
        // Allows new consumers to consume redelivered messages caused by the just-closed consumer.
        if (readType != ReadType.Normal) {
            return false;
        }
        if (!((PersistentTopic) subscription.getTopic()).isDispatcherPauseOnAckStatePersistentEnabled()) {
            return false;
        }
        if (cursor == null) {
            return true;
        }
        return blockedDispatcherOnCursorDataCanNotFullyPersist == TRUE;
    }

    @Override
    protected void reScheduleRead() {
        reScheduleReadInMs(MESSAGE_RATE_BACKOFF_MS);
    }

    protected synchronized void reScheduleReadWithBackoff() {
        reScheduleReadInMs(retryBackoff.next().toMillis());
    }

    protected void reScheduleReadInMs(long readAfterMs) {
        if (isRescheduleReadInProgress.compareAndSet(false, true)) {
            log.debug()
                    .attr("readAfterMs", readAfterMs)
                    .log("Reschedule message read");
            Runnable runnable = () -> {
                isRescheduleReadInProgress.set(false);
                readMoreEntries();
            };
            if (readAfterMs > 0) {
                topic.getBrokerService().executor().schedule(runnable, readAfterMs, TimeUnit.MILLISECONDS);
            } else {
                topic.getBrokerService().executor().execute(runnable);
            }
        }
    }

    // left pair is messagesToRead, right pair is bytesToRead
    protected Pair<Integer, Long> calculateToRead(int currentTotalAvailablePermits) {
        int maxReadBatchSize = Math.min(readBatchSize, serviceConfig.getDispatcherMaxReadBatchSize());
        int messagesToRead = Math.min(currentTotalAvailablePermits, maxReadBatchSize);
        long bytesToRead = serviceConfig.getDispatcherMaxReadSizeBytes();

        Consumer c = getRandomConsumer();
        // if turn on precise dispatcher flow control, adjust the record to read
        if (c != null && c.isPreciseDispatcherFlowControl()) {
            int avgMessagesPerEntry = Math.max(1, c.getAvgMessagesPerEntry());
            messagesToRead = Math.min(
                    (int) Math.ceil(currentTotalAvailablePermits * 1.0 / avgMessagesPerEntry),
                    maxReadBatchSize);
        }

        // throttle only if: (1) cursor is not active (or flag for throttle-nonBacklogConsumer is enabled) bcz
        // active-cursor reads message from cache rather from bookkeeper (2) if topic has reached message-rate
        // threshold: then schedule the read after MESSAGE_RATE_BACKOFF_MS
        if (serviceConfig.isDispatchThrottlingOnNonBacklogConsumerEnabled() || !cursor.isActive()) {
            if (hasAnyDispatchRateLimiter()) {
                Pair<Integer, Long> calculateToRead =
                        applyRateLimitsToMessagesAndBytesToRead(messagesToRead, bytesToRead);
                if (calculateToRead.getLeft() == -1 && calculateToRead.getRight() == -1) {
                    return calculateToRead;
                } else {
                    messagesToRead = calculateToRead.getLeft();
                    bytesToRead = calculateToRead.getRight();
                }
            }
        }

        if (havePendingReplayRead) {
            log.debug("Skipping replay while awaiting previous read to complete");
            return Pair.of(-1, -1L);
        }

        // If messagesToRead is 0 or less, correct it to 1 to prevent IllegalArgumentException
        messagesToRead = Math.max(messagesToRead, 1);
        bytesToRead = Math.max(bytesToRead, 1);
        return Pair.of(messagesToRead, bytesToRead);
    }

    protected Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions) {
        return CursorReadGuard.replay(cursor, replayRead.generation, positions, this,
                replayRead.callbackContext(), false);
    }

    protected Set<? extends Position> asyncReplayEntriesInOrder(Set<? extends Position> positions) {
        return CursorReadGuard.replay(cursor, replayRead.generation, positions, this,
                replayRead.callbackContext(), true);
    }

    @Override
    public boolean isConsumerConnected() {
        return !consumerList.isEmpty();
    }

    @Override
    public CopyOnWriteArrayList<Consumer> getConsumers() {
        return consumerList;
    }

    @Override
    public void markDeletePositionMoveForward() {
        markDeletePositionMoveForward(true);
    }

    protected void markDeletePositionMoveForward(boolean removePendingAcks) {
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        if (markDeletePosition != null) {
            synchronized (this) {
                // Replay positions and sticky-key hash counts must be updated under the dispatcher lock.
                redeliveryMessages.removeAllUpTo(markDeletePosition.getLedgerId(), markDeletePosition.getEntryId());
                if (!removePendingAcks) {
                    return;
                }
                // removeConsumer debits a removed consumer's unacked messages under the same lock. Holding it here
                // keeps a consumer that removeConsumer has already debited from being debited again for the same
                // pending acks: consumerList only holds consumers that are still registered.
                for (Consumer consumer : consumerList) {
                    consumer.removePendingAcksUpToPositionAndDecrementUnacked(
                            markDeletePosition.getLedgerId(), markDeletePosition.getEntryId());
                }
            }
        }
    }

    @Override
    public synchronized boolean canUnsubscribe(Consumer consumer) {
        return consumerList.size() == 1 && consumerSet.contains(consumer);
    }

    @Override
    public CompletableFuture<Void> close(boolean disconnectConsumers,
                                         Optional<BrokerLookupData> assignedBrokerLookupData) {
        IS_CLOSED_UPDATER.set(this, TRUE);

        Optional<DelayedDeliveryTracker> delayedDeliveryTracker;
        CompletableFuture<Void> createFuture;
        synchronized (this) {
            delayedDeliveryTracker = this.delayedDeliveryTracker;
            this.delayedDeliveryTracker = Optional.empty();
            createFuture = this.delayedDeliveryTrackerCreateFuture;
            this.delayedDeliveryTrackerCreateFuture = null;
            delayedDeliveryTrackerRecoverySkipFuture = null;
            delayedDeliveryTrackerCreateFailureFuture = null;
            delayedDeliveryTrackerClearPending = false;
            messagesPendingDelayedDeliveryTracker.clear();
        }

        if (createFuture != null) {
            // Releases a waiting clearDelayedMessages(). A tracker whose creation completes later is closed.
            createFuture.complete(null);
        }
        CompletableFuture<Void> closeTrackerFuture = delayedDeliveryTracker
                .map(DelayedDeliveryTracker::closeAsync)
                .orElseGet(() -> CompletableFuture.completedFuture(null));
        dispatchRateLimiter.ifPresent(DispatchRateLimiter::close);

        return closeTrackerFuture.thenCompose(__ -> {
            if (!disconnectConsumers) {
                return CompletableFuture.completedFuture(null);
            }
            // A pending tracker close can resume on another thread. Use the same lock order as consumer removal.
            synchronized (subscription) {
                return disconnectAllConsumers(false, assignedBrokerLookupData);
            }
        });
    }

    @Override
    public synchronized CompletableFuture<Void> disconnectAllConsumers(
            boolean isResetCursor, Optional<BrokerLookupData> assignedBrokerLookupData) {
        closeFuture = new CompletableFuture<>();
        if (consumerList.isEmpty()) {
            closeFuture.complete(null);
        } else {
            // Iterator of CopyOnWriteArrayList uses the internal array to do the for-each, and CopyOnWriteArrayList
            // will create a new internal array when adding/removing a new item. So remove items in the for-each
            // block is safety when the for-each and add/remove are using a same lock.
            consumerList.forEach(consumer -> consumer.disconnect(isResetCursor, assignedBrokerLookupData));
            cancelPendingRead();
        }
        return closeFuture;
    }

    @Override
    protected synchronized void cancelPendingRead() {
        if (havePendingRead && cursor.cancelPendingReadRequest()) {
            normalRead = NORMAL_READ;
            havePendingRead = false;
            replayRemovedDuringYieldedRead = null;
            onReadEnded(ReadType.Normal);
        }
    }

    @Override
    public CompletableFuture<Void> disconnectActiveConsumers(boolean isResetCursor) {
        return disconnectAllConsumers(isResetCursor);
    }

    @Override
    public synchronized void resetCloseFuture() {
        closeFuture = null;
    }

    @Override
    public void reset() {
        resetCloseFuture();
        // close() has closed the rate limiter. Restore it before the dispatcher accepts consumers again.
        updateRateLimiter();
        IS_CLOSED_UPDATER.set(this, FALSE);
    }

    @Override
    public SubType getType() {
        return SubType.Shared;
    }

    @Override
    protected void onEntryRescheduled(MessageMetadata msgMetadata, Consumer consumer) {
        // The assignor dropped the uuid of a last chunk when it assigned the chunk. The chunk is replayed, and the
        // replay must go to the consumer that holds the earlier chunks. Key_Shared does not use the assignor.
        if (msgMetadata != null && getType() == SubType.Shared) {
            assignor.pinLastChunk(msgMetadata, consumer);
        }
    }

    private ReadContext finishPendingRead(Object ctx) {
        if (ctx == ReadType.Normal || (ctx == normalRead && havePendingRead)) {
            havePendingRead = false;
            replayRemovedDuringYieldedRead = null;
            return normalRead;
        }
        if (ctx == ReadType.Replay || (ctx == replayRead && havePendingReplayRead)) {
            havePendingReplayRead = false;
            return replayRead;
        }
        // The read was disowned (e.g. a scheduling failure). Never clear a newer pending slot.
        return null;
    }

    @Override
    public final synchronized void readEntriesComplete(List<Entry> entries, Object ctx) {
        ReadContext read = finishPendingRead(ctx);
        if (read == null) {
            EntryImpl.releaseDiscarded(entries);
            return;
        }
        ReadType readType = read.type;
        if (shouldRewindBeforeReadingOrReplaying || !CursorReadGuard.isCurrent(cursor, read.generation)) {
            // The next pass owns the new position. Pair onReadStarted even for a discarded Key_Shared replay.
            EntryImpl.releaseDiscarded(entries);
            onReadEnded(readType);
            if (!cursor.isClosed()) {
                readMoreEntriesAsync();
            }
            return;
        }

        if (readBatchSize < serviceConfig.getDispatcherMaxReadBatchSize()) {
            int newReadBatchSize = Math.min(readBatchSize * 2, serviceConfig.getDispatcherMaxReadBatchSize());
            log.debug()
                    .attr("readBatchSize", readBatchSize)
                    .attr("newReadBatchSize", newReadBatchSize)
                    .log("Increasing read batch size from to");

            readBatchSize = newReadBatchSize;
        }

        readFailureBackoff.reduceToHalf();

        log.debug()
                .attr("entryCount", entries.size())
                .attr("consumerCount", consumerList.size())
                .log("Distributing messages to consumers");

        long totalBytesSize = getTotalBytesSize(entries);
        updatePendingBytesToDispatch(totalBytesSize);

        // dispatch messages to a separate thread, but still in order for this subscription
        // sendMessagesToConsumers is responsible for running broker-side filters
        // that may be quite expensive
        if (serviceConfig.isDispatcherDispatchMessagesInSubscriptionThread()) {
            // setting sendInProgress here, because sendMessagesToConsumers will be executed
            // in a separate thread, and we want to prevent more reads
            acquireSendInProgress();
            onDispatchQueued(readType);
            pendingDispatches++;
            dispatchMessagesThread.execute(() ->
                    handleSendingMessagesAndReadingMore(read, entries, false, totalBytesSize));
        } else {
            handleSendingMessagesAndReadingMore(read, entries, true, totalBytesSize);
        }
    }

    private synchronized void handleSendingMessagesAndReadingMore(ReadContext read, List<Entry> entries,
                                                                  boolean needAcquireSendInProgress,
                                                                  long totalBytesSize) {
        ReadType readType = read.type;
        boolean triggerReadingMore;
        try {
            if (!needAcquireSendInProgress
                    && (shouldRewindBeforeReadingOrReplaying || !CursorReadGuard.isCurrent(cursor, read.generation))) {
                // A rewind can occur while this dispatch is queued on the subscription thread.
                EntryImpl.releaseDiscarded(entries);
                onDispatchDiscarded(readType);
                releaseSendInProgress();
                if (!cursor.isClosed()) {
                    readMoreEntriesAsync();
                }
                return;
            }
            triggerReadingMore = sendMessagesToConsumers(readType, entries, needAcquireSendInProgress);
        } finally {
            if (!needAcquireSendInProgress) {
                pendingDispatches--;
            }
            updatePendingBytesToDispatch(-totalBytesSize);
        }
        int entriesProcessed = lastNumberOfEntriesProcessed;
        boolean canReadMoreImmediately = false;
        if (entriesProcessed > 0 || skipNextBackoff) {
            // Reset the backoff when messages were processed or nothing was read: an empty read is
            // not a failure to retry with a delay - for example the replay of positions that were
            // all acknowledged meanwhile completes with no entries
            retryBackoff.reset();
            // Reset the possible flag to skip the backoff delay
            skipNextBackoff = false;
            canReadMoreImmediately = true;
        }
        if (triggerReadingMore) {
            if (entriesProcessed == 0 && !isConsumerWritable()) {
                // An in-flight read can finish after the channel becomes unwritable. Wait for the
                // writable notification instead of polling the same backpressured consumers.
                return;
            }
            if (canReadMoreImmediately) {
                // Call readMoreEntries in the same thread to trigger the next read
                readMoreEntries();
            } else {
                // reschedule a new read with an increasing backoff delay
                reScheduleReadWithBackoff();
            }
        }
    }

    protected synchronized void acquireSendInProgress() {
        sendInProgress = true;
    }

    protected synchronized void releaseSendInProgress() {
        sendInProgress = false;
    }

    protected synchronized boolean isSendInProgress() {
        return sendInProgress || pendingDispatches > 0;
    }

    protected final synchronized boolean sendMessagesToConsumers(ReadType readType, List<Entry> entries,
                                                                 boolean needAcquireSendInProgress) {
        if (needAcquireSendInProgress) {
            acquireSendInProgress();
        }
        try {
            return trySendMessagesToConsumers(readType, entries);
        } finally {
            releaseSendInProgress();
        }
    }

    /**
     * Dispatch the messages to the Consumers.
     * @return true if you want to trigger a new read.
     * This method is overridden by other classes, please take a look to other implementations
     * if you need to change it.
     */
    protected synchronized boolean trySendMessagesToConsumers(ReadType readType, List<Entry> entries) {
        if (needTrimAckedMessages()) {
            cursor.trimDeletedEntries(entries);
        }
        lastNumberOfEntriesProcessed = 0;

        int entriesToDispatch = entries.size();
        // Trigger read more messages
        if (entriesToDispatch == 0) {
            return true;
        }
        final MessageMetadata[] metadataArray = new MessageMetadata[entries.size()];
        int remainingMessages = 0;
        boolean hasChunk = false;
        for (int i = 0; i < metadataArray.length; i++) {
            Entry entry = entries.get(i);
            MessageMetadata metadata;
            if (entry instanceof EntryAndMetadata) {
                metadata = ((EntryAndMetadata) entry).getMetadata();
            } else {
                // cache the metadata in the entry with EntryAndMetadata for later use to avoid re-parsing the metadata
                // and to carry the metadata and calculated stickyKeyHash with the entry
                EntryAndMetadata entryAndMetadata = EntryAndMetadata.create(entry);
                metadata = entryAndMetadata.getMetadata();
                entries.set(i, entryAndMetadata);
            }
            if (metadata != null) {
                remainingMessages += getNumMessagesInBatch(metadata, entry.getDataBuffer());
                if (!hasChunk && metadata.hasUuid()) {
                    hasChunk = true;
                }
            }
            metadataArray[i] = metadata;
        }
        if (hasChunk) {
            return sendChunkedMessagesToConsumers(readType, entries, metadataArray);
        }

        int start = 0;
        long totalMessagesSent = 0;
        long totalBytesSent = 0;
        long totalEntries = 0;
        long totalEntriesProcessed = 0;
        int avgBatchSizePerMsg = remainingMessages > 0 ? Math.max(remainingMessages / entries.size(), 1) : 1;

        // If the dispatcher is closed, firstAvailableConsumerPermits will be 0, which skips dispatching the
        // messages.
        while (entriesToDispatch > 0 && isAtleastOneConsumerAvailable()) {
            Consumer c = getNextConsumer();
            if (c == null) {
                // Writability can change after the availability check. Preserve the remaining positions
                // for replay instead of rewinding entries already sent to other consumers.
                break;
            }
            // round-robin dispatch batch size for this consumer
            // Once selected, queue this bounded batch even if a write changes channel writability.
            int availablePermits = c.getAvailablePermits();

            int maxEntriesInThisBatch = getMaxEntriesInThisBatch(
                    remainingMessages, c.getMaxUnackedMessages(), c.getUnackedMessages(), avgBatchSizePerMsg,
                    availablePermits, serviceConfig.getDispatcherMaxRoundRobinBatchSize()
            );
            int end = Math.min(start + maxEntriesInThisBatch, entries.size());
            List<Entry> entriesForThisConsumer = entries.subList(start, end);

            // remove positions first from replay list first : sendMessages recycles entries
            if (readType == ReadType.Replay) {
                entriesForThisConsumer.forEach(entry -> {
                    removeFromReplayQueue(entry.getLedgerId(), entry.getEntryId());
                });
            }

            SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();

            EntryBatchSizes batchSizes = EntryBatchSizes.get(entriesForThisConsumer.size());
            EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(entriesForThisConsumer.size());

            int batchEnd = start + entriesForThisConsumer.size();
            try {
                totalEntries += filterEntriesForConsumer(metadataArray, start,
                        entriesForThisConsumer, batchSizes, sendMessageInfo, batchIndexesAcks, cursor,
                        readType == ReadType.Replay, c);
            } catch (Throwable t) {
                log.error()
                        .attr("subscription", subscription.getName())
                        .exception(t)
                        .log("Filtering entries for consumer failed, replaying the undispatched entries of the read");
                // The read completion only logs this failure: without handling it here, no new read would be
                // scheduled and the undispatched entries of this read would never reach a consumer. The entries
                // the filter loop already settled (they are null in the list) were acknowledged or scheduled for
                // redelivery by the filter handling itself; replay the entries that still hold memory.
                // The batches already handed off to consumers in the previous iterations still count against the
                // dispatch rate: charge their quota like the normal exit does. The replayed entries are not
                // counted as delivered. The consumer handoff that recycles the pooled batch metadata never
                // happened, so return both objects to their recyclers here.
                acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);
                batchSizes.recyle();
                batchIndexesAcks.recycle();
                replayUndispatchedEntries(entriesForThisConsumer);
                replayUndispatchedEntries(entries.subList(batchEnd, entries.size()));
                return true;
            }
            totalEntriesProcessed += entriesForThisConsumer.size();
            // read before sendMessages: it hands batchIndexesAcks to the consumer's event loop, which recycles it
            int totalAckedIndexCount = batchIndexesAcks.getTotalAckedIndexCount();

            c.sendMessages(entriesForThisConsumer, batchSizes, batchIndexesAcks, sendMessageInfo.getTotalMessages(),
                    sendMessageInfo.getTotalBytes(), sendMessageInfo.getTotalChunkedMessages(), redeliveryTracker);

            int msgSent = sendMessageInfo.getTotalMessages();
            remainingMessages -= msgSent;
            start += maxEntriesInThisBatch;
            entriesToDispatch -= maxEntriesInThisBatch;
            TOTAL_AVAILABLE_PERMITS_UPDATER.addAndGet(this, -(msgSent - totalAckedIndexCount));
            log.debug()
                    .attr("msgSent", msgSent)
                    .attr("totalAckedIndexCount", totalAckedIndexCount)
                    .log("Added permits to TOTAL_AVAILABLE_PERMITS_UPDATER");
            totalMessagesSent += sendMessageInfo.getTotalMessages();
            totalBytesSent += sendMessageInfo.getTotalBytes();
        }

        lastNumberOfEntriesProcessed = (int) totalEntriesProcessed;
        acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);

        if (entriesToDispatch > 0) {
            log.debug()
                    .attr("pending", entries.size() - start)
                    .log("No consumers found with available permits, storing positions for later replay");
            entries.subList(start, entries.size()).forEach(this::addEntryToReplay);
        }

        return true;
    }


    @VisibleForTesting
    static int getMaxEntriesInThisBatch(int remainingMessages,
                                        int maxUnackedMessages,
                                        int unackedMessages,
                                        int avgBatchSizePerMsg,
                                        int availablePermits,
                                        int dispatcherMaxRoundRobinBatchSize) {
        int maxMessagesInThisBatch = Math.min(remainingMessages, availablePermits);
        if (maxUnackedMessages > 0) {
            // Calculate the maximum number of additional unacked messages allowed
            int maxAdditionalUnackedMessages = Math.max(maxUnackedMessages - unackedMessages, 0);
            maxMessagesInThisBatch = Math.min(maxMessagesInThisBatch, maxAdditionalUnackedMessages);
        }
        int maxEntriesInThisBatch = Math.min(dispatcherMaxRoundRobinBatchSize,
                // use the average batch size per message to calculate the number of entries to
                // dispatch. round up to the next integer without using floating point arithmetic.
                (maxMessagesInThisBatch + avgBatchSizePerMsg - 1) / avgBatchSizePerMsg);
        // pick at least one entry to dispatch
        maxEntriesInThisBatch = Math.max(maxEntriesInThisBatch, 1);
        return maxEntriesInThisBatch;
    }

    protected boolean addEntryToReplay(Entry entry) {
        long stickyKeyHash = getStickyKeyHash(entry);
        boolean addedToReplay = addMessageToReplay(entry.getLedgerId(), entry.getEntryId(), stickyKeyHash);
        entry.release();
        return addedToReplay;
    }

    /**
     * Put the entries that were not dispatched back to the replay list, so that a following replay read delivers
     * them. Null entries were already settled by the entry filter handling: they were released and their outcome
     * (acknowledge or redelivery) was recorded, so only their settlement must survive, not a replay.
     */
    protected void replayUndispatchedEntries(List<? extends Entry> entries) {
        for (Entry entry : entries) {
            if (entry != null) {
                addEntryToReplay(entry);
            }
        }
    }

    private boolean sendChunkedMessagesToConsumers(ReadType readType,
                                                   List<Entry> entries,
                                                   MessageMetadata[] metadataArray) {
        final List<EntryAndMetadata> originalEntryAndMetadataList = new ArrayList<>(metadataArray.length);
        for (int i = 0; i < metadataArray.length; i++) {
            originalEntryAndMetadataList.add(EntryAndMetadata.create(entries.get(i), metadataArray[i]));
        }

        // On a normal read, an orphan chunk after the first replay position goes back to replay: its first chunk
        // may be waiting there, see SharedConsumerAssignor#assign
        final Position firstReplayPosition = readType == ReadType.Normal
                ? redeliveryMessages.getFirstPositionInReplay().orElse(null) : null;
        final Map<Consumer, List<EntryAndMetadata>> assignResult =
                assignor.assign(originalEntryAndMetadataList, consumerList.size(), firstReplayPosition);
        long totalMessagesSent = 0;
        long totalBytesSent = 0;
        long totalEntries = 0;
        long totalEntriesProcessed = 0;
        final AtomicInteger numConsumers = new AtomicInteger(assignResult.size());
        boolean notifyAddedToReplay = false;
        final Iterator<Map.Entry<Consumer, List<EntryAndMetadata>>> assignIterator =
                assignResult.entrySet().iterator();
        while (assignIterator.hasNext()) {
            final Map.Entry<Consumer, List<EntryAndMetadata>> current = assignIterator.next();
            final Consumer consumer = current.getKey();
            final List<EntryAndMetadata> entryAndMetadataList = current.getValue();
            final int messagesForC = Math.min(consumer.getAvailablePermits(), entryAndMetadataList.size());
            log.debug()
                    .attr("consumerName", consumer.consumerName())
                    .attr("messagesForC", messagesForC)
                    .attr("readType", readType)
                    .log("select consumer with messages num, read type is");
            if (messagesForC < entryAndMetadataList.size()) {
                for (int i = messagesForC; i < entryAndMetadataList.size(); i++) {
                    final EntryAndMetadata entry = entryAndMetadataList.get(i);
                    notifyAddedToReplay |= addEntryToReplay(entry);
                    entryAndMetadataList.set(i, null);
                }
            }
            if (messagesForC == 0) {
                numConsumers.decrementAndGet();
                continue;
            }
            if (readType == ReadType.Replay) {
                entryAndMetadataList.stream().limit(messagesForC)
                        .forEach(e -> removeFromReplayQueue(e.getLedgerId(), e.getEntryId()));
            }
            final SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
            final EntryBatchSizes batchSizes = EntryBatchSizes.get(messagesForC);
            final EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(messagesForC);

            try {
                totalEntries += filterEntriesForConsumer(entryAndMetadataList, batchSizes, sendMessageInfo,
                        batchIndexesAcks, cursor, readType == ReadType.Replay, consumer);
            } catch (Throwable t) {
                log.error()
                        .attr("subscription", subscription.getName())
                        .exception(t)
                        .log("Filtering entries for consumer failed, replaying the undispatched entries of the read");
                // The read completion only logs this failure: without handling it here, no new read would be
                // scheduled and the undispatched entries of this read would never reach a consumer. The entries
                // the filter loop already settled (they are null in the list) were acknowledged or scheduled for
                // redelivery by the filter handling itself; replay the entries that still hold memory, including
                // those assigned to the consumers that were not reached yet.
                // The batches already handed off to consumers keep counting against the dispatch rate, as on the
                // normal exit. The consumer handoff that recycles the pooled batch metadata never happened for
                // this consumer, so return both objects to their recyclers here.
                acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);
                batchSizes.recyle();
                batchIndexesAcks.recycle();
                // The assignor dropped the uuid of a chunked message when it assigned its last chunk: pin the
                // replayed chunks to their consumer again, so that they are not dispatched as orphan chunks
                assignor.restoreUuidMapping(consumer, entryAndMetadataList);
                replayUndispatchedEntries(entryAndMetadataList);
                while (assignIterator.hasNext()) {
                    final Map.Entry<Consumer, List<EntryAndMetadata>> notReached = assignIterator.next();
                    assignor.restoreUuidMapping(notReached.getKey(), notReached.getValue());
                    replayUndispatchedEntries(notReached.getValue());
                }
                return true;
            }
            totalEntriesProcessed += entryAndMetadataList.size();
            // read before sendMessages: it hands batchIndexesAcks to the consumer's event loop, which recycles it
            final int totalAckedIndexCount = batchIndexesAcks.getTotalAckedIndexCount();
            consumer.sendMessages(entryAndMetadataList, batchSizes, batchIndexesAcks,
                    sendMessageInfo.getTotalMessages(), sendMessageInfo.getTotalBytes(),
                    sendMessageInfo.getTotalChunkedMessages(), getRedeliveryTracker()
            ).addListener(future -> {
                if (future.isDone() && numConsumers.decrementAndGet() == 0) {
                    readMoreEntriesAsync();
                }
            });

            TOTAL_AVAILABLE_PERMITS_UPDATER.getAndAdd(this,
                    -(sendMessageInfo.getTotalMessages() - totalAckedIndexCount));
            totalMessagesSent += sendMessageInfo.getTotalMessages();
            totalBytesSent += sendMessageInfo.getTotalBytes();
        }

        lastNumberOfEntriesProcessed = (int) totalEntriesProcessed;
        acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);

        // trigger a new readMoreEntries() call
        return numConsumers.get() == 0 || notifyAddedToReplay;
    }

    @Override
    public synchronized void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        // Clear the pending read flag before anything that might throw, as readEntriesComplete does:
        // if this callback dies midway, nothing would ever clear the flag again and the dispatcher
        // would stall until the topic is unloaded (issue #26454).
        ReadContext read = finishPendingRead(ctx);
        if (read == null) {
            return;
        }
        ReadType readType = read.type;
        onReadEnded(readType);
        if (shouldRewindBeforeReadingOrReplaying || !CursorReadGuard.isCurrent(cursor, read.generation)) {
            if (!cursor.isClosed()) {
                readMoreEntriesAsync();
            }
            return;
        }

        long waitTimeMillis = readFailureBackoff.next().toMillis();

        // Do not keep reading more entries if the cursor is already closed.
        if (exception instanceof ManagedLedgerException.CursorAlreadyClosedException) {
            log.debug("Cursor is already closed, skipping read more entries");
            // Set the wait time to -1 to avoid rescheduling the read.
            waitTimeMillis = -1;
        } else if (exception instanceof NoMoreEntriesToReadException) {
            if (!cursor.hasBacklog(false)) {
                // Topic has been terminated and there are no more entries to read
                // Notify the consumer only if all the messages were already acknowledged
                checkAndApplyReachedEndOfTopicOrTopicMigration(consumerList);
            }
        } else if (exception.getCause() instanceof TransactionBufferException.TransactionNotSealedException
                || exception instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
            waitTimeMillis = 1;
            log.debug()
                    .exceptionMessage(exception)
                    .attr("readType", readType)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Error reading entries - Retrying to read");
        } else if (!(exception instanceof TooManyRequestsException)) {
            log.error()
                    .attr("readPosition", cursor.getReadPosition())
                    .exceptionMessage(exception)
                    .attr("readType", readType)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Error reading entries - Retrying to read");
        } else {
            log.debug()
                    .attr("readPosition", cursor.getReadPosition())
                    .exceptionMessage(exception)
                    .attr("readType", readType)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Error reading entries - Retrying to read");
        }

        if (readType == ReadType.Replay
                && exception instanceof ManagedLedgerException.InvalidReplayPositionException) {
            Position markDeletePosition = cursor.getMarkDeletedPosition();
            redeliveryMessages.removeAllUpTo(markDeletePosition.getLedgerId(), markDeletePosition.getEntryId());
        }

        readBatchSize = serviceConfig.getDispatcherMinReadBatchSize();
        // Skip read if the waitTimeMillis is a nagetive value.
        if (waitTimeMillis >= 0) {
            scheduleReadEntriesWithDelay(exception, readType, waitTimeMillis);
        }
    }

    @VisibleForTesting
    void scheduleReadEntriesWithDelay(Exception e, ReadType readType, long waitTimeMillis) {
        topic.getBrokerService().executor().schedule(() -> {
            synchronized (PersistentDispatcherMultipleConsumers.this) {
                // If it's a replay read we need to retry even if there's already
                // another scheduled read, otherwise we'd be stuck until
                // more messages are published.
                if (!havePendingRead || readType == ReadType.Replay) {
                    log.info("Retrying read operation");
                    readMoreEntries();
                } else {
                    log.info()
                            .attr("havePendingRead", havePendingRead)
                            .exception(e)
                            .log("Skipping read retry: havePendingRead");
                }
            }
        }, waitTimeMillis, TimeUnit.MILLISECONDS);
    }

    private boolean needTrimAckedMessages() {
        if (lastIndividualDeletedRangeFromCursorRecovery == null) {
            return false;
        } else {
            return lastIndividualDeletedRangeFromCursorRecovery.upperEndpoint()
                    .compareTo(cursor.getReadPosition()) > 0;
        }
    }

    /**
     * returns true only if {@link AbstractDispatcherMultipleConsumers#consumerList}
     * has atleast one unblocked consumer and have available permits.
     *
     * @return
     */
    protected boolean isAtleastOneConsumerAvailable() {
        return getFirstAvailableConsumerPermits() > 0;
    }

    protected int getFirstAvailableConsumerPermits() {
        if (consumerList.isEmpty() || IS_CLOSED_UPDATER.get(this) == TRUE) {
            // abort read if no consumers are connected or if disconnect is initiated
            return 0;
        }
        for (Consumer consumer : consumerList) {
            if (consumer != null && !consumer.isBlocked() && consumer.cnx().isActive() && consumer.isWritable()) {
                int availablePermits = consumer.getAvailablePermits();
                if (availablePermits > 0) {
                    return availablePermits;
                }
            }
        }
        return 0;
    }

    private boolean isConsumerWritable() {
        for (Consumer consumer : consumerList) {
            if (consumer.isWritable()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean isConsumerAvailable(Consumer consumer) {
        return consumer != null && !consumer.isBlocked() && consumer.cnx().isActive()
                && consumer.isWritable() && consumer.getAvailablePermits() > 0;
    }

    @Override
    public synchronized void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        log.debug()
                .attr("consumer", consumer)
                .attr("redeliveryMessages", redeliveryMessages)
                .log("- Redelivering unacknowledged messages for consumer");
        MutableBoolean addedToReplay = new MutableBoolean(false);
        consumer.getPendingAcks().forEach((ledgerId, entryId, batchSize, stickyKeyHash) -> {
            if (addMessageToReplay(ledgerId, entryId, stickyKeyHash)) {
                redeliveryTracker.incrementAndGetRedeliveryCount((PositionFactory.create(ledgerId, entryId)));
                addedToReplay.setTrue();
            }
        });
        if (addedToReplay.booleanValue()) {
            notifyRedeliveryMessageAdded();
        }
    }

    @Override
    public synchronized void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
        log.debug()
                .attr("consumer", consumer)
                .attr("positions", positions)
                .log("- Redelivering unacknowledged messages for consumer");
        MutableBoolean addedToReplay = new MutableBoolean(false);
        positions.forEach(position -> {
            // TODO: We want to pass a sticky key hash as a third argument to guarantee the order of the messages
            // on Key_Shared subscription, but it's difficult to get the sticky key here
            if (addMessageToReplay(position.getLedgerId(), position.getEntryId())) {
                redeliveryTracker.incrementAndGetRedeliveryCount(position);
                addedToReplay.setTrue();
            }
        });
        if (addedToReplay.booleanValue()) {
            notifyRedeliveryMessageAdded();
        }
    }

    @Override
    public void addUnAckedMessages(int numberOfMessages) {
        int maxUnackedMessages = topic.getMaxUnackedMessagesOnSubscription();
        // don't block dispatching if maxUnackedMessages = 0
        if (maxUnackedMessages <= 0 && blockedDispatcherOnUnackedMsgs == TRUE
                && BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.compareAndSet(this, TRUE, FALSE)) {
            log.info("Dispatcher is unblocked, since maxUnackedMessagesPerSubscription=0");
            readMoreEntriesAsync();
        }

        int unAckedMessages = TOTAL_UNACKED_MESSAGES_UPDATER.addAndGet(this, numberOfMessages);
        if (unAckedMessages >= maxUnackedMessages && maxUnackedMessages > 0
                && BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.compareAndSet(this, FALSE, TRUE)) {
            // block dispatcher if it reaches maxUnAckMsg limit
            log.debug()
                    .attr("unAckedMessages", unAckedMessages)
                    .attr("maxUnackedMessages", maxUnackedMessages)
                    .log("Dispatcher is blocked due to unackMessages reached to max");
        } else if (topic.getBrokerService().isBrokerDispatchingBlocked()
                && blockedDispatcherOnUnackedMsgs == TRUE) {
            // unblock dispatcher: if dispatcher is blocked due to broker-unackMsg limit and if it ack back enough
            // messages
            if (totalUnackedMessages < (topic.getBrokerService().maxUnackedMsgsPerDispatcher / 2)) {
                if (BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.compareAndSet(this, TRUE, FALSE)) {
                    // it removes dispatcher from blocked list and unblocks dispatcher by scheduling read
                    topic.getBrokerService().unblockDispatchersOnUnAckMessages(Lists.newArrayList(this));
                }
            }
        } else if (blockedDispatcherOnUnackedMsgs == TRUE
                && (unAckedMessages < maxUnackedMessages / 2 || (maxUnackedMessages == 1 && unAckedMessages == 0))) {
            // For a limit of one, half the limit rounds down to zero, so resume once drained.
            if (BLOCKED_DISPATCHER_ON_UNACKMSG_UPDATER.compareAndSet(this, TRUE, FALSE)) {
                log.debug("Dispatcher is unblocked");
                readMoreEntriesAsync();
            }
        }
        // increment broker-level count
        topic.getBrokerService().addUnAckedMessages(this, numberOfMessages);
    }

    @Override
    public void afterAckMessages(Throwable exOfDeletion, Object ctxOfDeletion) {
        boolean unPaused = blockedDispatcherOnCursorDataCanNotFullyPersist == FALSE;
        // Trigger a new read if needed.
        boolean shouldPauseNow = !checkAndResumeIfPaused();
        // Switch stat to "paused" if needed.
        if (unPaused && shouldPauseNow) {
            if (!BLOCKED_DISPATCHER_ON_CURSOR_DATA_CAN_NOT_FULLY_PERSIST_UPDATER
                    .compareAndSet(this, FALSE, TRUE)) {
                // Retry due to conflict update.
                afterAckMessages(exOfDeletion, ctxOfDeletion);
            }
        }
    }

    @Override
    public boolean checkAndResumeIfPaused() {
        boolean paused = blockedDispatcherOnCursorDataCanNotFullyPersist == TRUE;
        // Calling "cursor.isCursorDataFullyPersistable()" will loop the collection "individualDeletedMessages". It is
        // not a light method.
        // If never enabled "dispatcherPauseOnAckStatePersistentEnabled", skip the following checks to improve
        // performance.
        if (!paused && !topic.isDispatcherPauseOnAckStatePersistentEnabled()){
            // "true" means no need to pause.
            return true;
        }
        // Enabled "dispatcherPauseOnAckStatePersistentEnabled" before.
        boolean shouldPauseNow = !cursor.isCursorDataFullyPersistable()
                && topic.isDispatcherPauseOnAckStatePersistentEnabled();
        // No need to change.
        if (paused == shouldPauseNow) {
            return !shouldPauseNow;
        }
        // Should change to "un-pause".
        if (paused && !shouldPauseNow) {
            // If there was no previous pause due to cursor data is too large to persist, we don't need to manually
            // trigger a new read. This can avoid too many CPU circles.
            if (BLOCKED_DISPATCHER_ON_CURSOR_DATA_CAN_NOT_FULLY_PERSIST_UPDATER.compareAndSet(this, TRUE, FALSE)) {
                readMoreEntriesAsync();
            } else {
                // Retry due to conflict update.
                checkAndResumeIfPaused();
            }
        }
        return !shouldPauseNow;
    }

    public boolean isBlockedDispatcherOnUnackedMsgs() {
        return blockedDispatcherOnUnackedMsgs == TRUE;
    }

    public void blockDispatcherOnUnackedMsgs() {
        blockedDispatcherOnUnackedMsgs = TRUE;
    }

    @Override
    public void unBlockDispatcherOnUnackedMsgs() {
        blockedDispatcherOnUnackedMsgs = FALSE;
    }

    public int getTotalUnackedMessages() {
        return totalUnackedMessages;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public RedeliveryTracker getRedeliveryTracker() {
        return redeliveryTracker;
    }

    @Override
    public Optional<DispatchRateLimiter> getRateLimiter() {
        return dispatchRateLimiter;
    }

    @Override
    public boolean initializeDispatchRateLimiterIfNeeded() {
        if (!dispatchRateLimiter.isPresent() && DispatchRateLimiter.isDispatchRateEnabled(
                topic.getSubscriptionDispatchRate(getSubscriptionName()))) {
            this.dispatchRateLimiter =
                    Optional.of(topic.getBrokerService().getDispatchRateLimiterFactory()
                            .createSubscriptionDispatchRateLimiter(topic, getSubscriptionName()));
            return true;
        }
        return false;
    }

    @Override
    public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
        if (!topic.isDelayedDeliveryEnabled()) {
            // If broker has the feature disabled, always deliver messages immediately
            return false;
        }

        CompletableFuture<Void> createFuture;
        CompletableFuture<Void> skipRecovery;
        synchronized (this) {
            if (delayedDeliveryTrackerClearPending) {
                if (isClosed()) {
                    // A closed dispatcher does not buffer; the message stays unacknowledged.
                    return true;
                }
                if (!msgMetadata.hasDeliverAtTime()) {
                    return false;
                }
                messagesPendingDelayedDeliveryTracker.put(PositionFactory.create(ledgerId, entryId),
                        msgMetadata.getDeliverAtTime());
                return true;
            }
            if (delayedDeliveryTracker.isPresent()) {
                delayedDeliveryTracker.get().resetTickTime(topic.getDelayedDeliveryTickTimeMillis());
                long deliverAtTime = msgMetadata.hasDeliverAtTime() ? msgMetadata.getDeliverAtTime() : -1L;
                return delayedDeliveryTracker.get().addMessage(ledgerId, entryId, deliverAtTime);
            }
            if (!msgMetadata.hasDeliverAtTime()) {
                // No need to initialize the tracker here
                return false;
            }
            if (isClosed()) {
                // Don't start a tracker for a closed dispatcher. The message stays unacknowledged.
                return true;
            }

            // Creating the tracker can recover bucket snapshots from storage, so it is done asynchronously.
            // The message waits until the tracker is installed.
            messagesPendingDelayedDeliveryTracker.put(PositionFactory.create(ledgerId, entryId),
                    msgMetadata.getDeliverAtTime());
            if (delayedDeliveryTrackerCreateFuture != null) {
                return true;
            }
            createFuture = new CompletableFuture<>();
            delayedDeliveryTrackerCreateFuture = createFuture;
            skipRecovery = new CompletableFuture<>();
            delayedDeliveryTrackerRecoverySkipFuture = skipRecovery;
            delayedDeliveryTrackerCreateFailureFuture = new CompletableFuture<>();
        }
        createDelayedDeliveryTracker(createFuture, skipRecovery, false);
        return true;
    }

    private void createDelayedDeliveryTracker(CompletableFuture<Void> createFuture,
                                              CompletableFuture<Void> skipRecovery, boolean retry) {
        long startNanos = System.nanoTime();
        log.debug()
                .attr("pendingDelayedMessages", messagesPendingDelayedDeliveryTracker.size())
                .log("Creating delayed delivery tracker");
        CompletableFuture<DelayedDeliveryTracker> trackerFuture;
        try {
            DelayedDeliveryTrackerFactory factory = topic.getBrokerService().getDelayedDeliveryTrackerFactory();
            // Preserve async creation overrides in custom factory subclasses.
            trackerFuture = factory.getClass() == BucketDelayedDeliveryTrackerFactory.class
                    ? ((BucketDelayedDeliveryTrackerFactory) factory).newTrackerAsync(this, skipRecovery)
                    : factory.newTrackerAsync(this);
        } catch (Throwable t) {
            trackerFuture = FutureUtil.failedFuture(t);
        }
        // A first attempt that completes inline, as with the in-memory factory, never paused the dispatch: the read
        // that found the delayed message is still in progress
        boolean resumeDispatch = retry || !trackerFuture.isDone();
        if (!trackerFuture.isDone()) {
            scheduleDelayedDeliveryTrackerCreatePendingLog(createFuture, startNanos);
        }
        trackerFuture
                .handle((tracker, ex) -> {
                    delayedDeliveryTrackerCreated(createFuture, skipRecovery, tracker, ex, startNanos, resumeDispatch);
                    return null;
                })
                .exceptionally(ex -> {
                    log.error()
                            .exception(ex)
                            .log("Failed to install the delayed delivery tracker");
                    return null;
                });
    }

    private void delayedDeliveryTrackerCreated(CompletableFuture<Void> createFuture,
                                               CompletableFuture<Void> skipRecovery, DelayedDeliveryTracker tracker,
                                               Throwable ex, long startNanos, boolean resumeDispatch) {
        if (ex == null && tracker == null) {
            ex = new IllegalStateException("The delayed delivery tracker factory returned no tracker");
        }
        long durationMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        boolean installed = false;
        boolean stale = false;
        CompletableFuture<Void> failedCreation = null;
        long retryDelayMillis = -1;
        int pendingDelayedMessages;
        try {
            synchronized (this) {
                pendingDelayedMessages = messagesPendingDelayedDeliveryTracker.size();
                if (delayedDeliveryTrackerCreateFuture != createFuture) {
                    // The dispatcher was closed or a cursor reset invalidated this creation
                    stale = true;
                } else if (ex != null) {
                    // Keep the messages pending and dispatch paused: delivering them now would ignore their delay
                    retryDelayMillis = delayedDeliveryTrackerCreateBackoff.next().toMillis();
                    failedCreation = delayedDeliveryTrackerCreateFailureFuture;
                } else {
                    delayedDeliveryTrackerCreateFuture = null;
                    delayedDeliveryTrackerRecoverySkipFuture = null;
                    delayedDeliveryTrackerCreateFailureFuture = null;
                    delayedDeliveryTrackerCreateBackoff.reset();
                    delayedDeliveryTracker = Optional.of(tracker);
                    installed = true;
                    addPendingMessagesToTracker(tracker);
                }
            }
        } finally {
            if (installed) {
                createFuture.complete(null);
                if (resumeDispatch) {
                    readMoreEntriesAsync();
                }
            }
        }

        if (failedCreation != null) {
            failedCreation.completeExceptionally(ex);
        }
        if (installed) {
            log.debug()
                    .attr("durationMillis", durationMillis)
                    .attr("pendingDelayedMessages", pendingDelayedMessages)
                    .attr("trackerType", tracker.getClass().getSimpleName())
                    .log("Created delayed delivery tracker");
        } else if (stale) {
            if (tracker != null) {
                log.debug("Closing a delayed delivery tracker created after the dispatcher was closed");
                tracker.closeAsync();
            }
        } else {
            log.warn()
                    .attr("durationMillis", durationMillis)
                    .attr("pendingDelayedMessages", pendingDelayedMessages)
                    .attr("retryDelayMillis", retryDelayMillis)
                    .exception(FutureUtil.unwrapCompletionException(ex))
                    .log("Failed to create delayed delivery tracker, dispatch stays paused until a retry succeeds");
            try {
                topic.getBrokerService().executor().schedule(() -> {
                    if (delayedDeliveryTrackerCreateFuture == createFuture) {
                        createDelayedDeliveryTracker(createFuture, skipRecovery, true);
                    }
                }, retryDelayMillis, TimeUnit.MILLISECONDS);
            } catch (RejectedExecutionException e) {
                log.debug("Not retrying the delayed delivery tracker creation, the broker is shutting down");
            }
        }
    }

    private void addPendingMessagesToTracker(DelayedDeliveryTracker tracker) {
        tracker.resetTickTime(topic.getDelayedDeliveryTickTimeMillis());
        Position markDeletedPosition = cursor.getMarkDeletedPosition();
        try {
            var iterator = messagesPendingDelayedDeliveryTracker.entrySet().iterator();
            while (iterator.hasNext()) {
                Map.Entry<Position, Long> entry = iterator.next();
                Position position = entry.getKey();
                if (markDeletedPosition != null && position.compareTo(markDeletedPosition) <= 0) {
                    // The cursor moved past this position while the tracker was being created.
                    iterator.remove();
                    continue;
                }
                if (delayedDeliveryTrackerClearPending) {
                    // The backlog clear reinstalls these positions after clearing the tracker, so
                    // do not install or redeliver them here.
                    continue;
                }
                if (!tracker.addMessage(position.getLedgerId(), position.getEntryId(), entry.getValue())) {
                    // The delivery time has already passed
                    redeliveryMessages.add(position.getLedgerId(), position.getEntryId());
                }
                iterator.remove();
            }
        } finally {
            if (!delayedDeliveryTrackerClearPending) {
                // If the tracker failed, deliver the remaining messages rather than leaving them stuck
                messagesPendingDelayedDeliveryTracker.keySet().forEach(position ->
                        redeliveryMessages.add(position.getLedgerId(), position.getEntryId()));
                messagesPendingDelayedDeliveryTracker.clear();
            }
        }
    }

    private void scheduleDelayedDeliveryTrackerCreatePendingLog(CompletableFuture<Void> createFuture,
                                                                long startNanos) {
        try {
            topic.getBrokerService().executor().schedule(() -> {
                if (delayedDeliveryTrackerCreateFuture == createFuture) {
                    log.warn()
                            .attr("durationMillis", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos))
                            .attr("pendingDelayedMessages", messagesPendingDelayedDeliveryTracker.size())
                            .log("Delayed delivery tracker creation is still pending, dispatch is paused");
                }
            }, DELAYED_DELIVERY_TRACKER_CREATE_LOG_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // The broker is shutting down
        }
    }

    @VisibleForTesting
    boolean isDelayedDeliveryTrackerCreatePending() {
        return delayedDeliveryTrackerCreateFuture != null;
    }

    @VisibleForTesting
    int getDelayedDeliveryTrackerCreatePendingMessages() {
        return messagesPendingDelayedDeliveryTracker.size();
    }

    protected synchronized NavigableSet<Position> getMessagesToReplayNow(int maxMessagesToRead, long bytesToRead) {
        boolean delayedMessagesAvailable =
                delayedDeliveryTracker.isPresent() && delayedDeliveryTracker.get().hasMessageAvailable();
        if (!delayedMessagesAvailable && redeliveryMessages.isEmpty()) {
            // nothing to replay, the common case: skip the size cap's estimate, which the normal read computes again
            return Collections.emptyNavigableSet();
        }
        int cappedMaxMessagesToRead = cursor.applyMaxSizeCap(maxMessagesToRead, bytesToRead);
        if (cappedMaxMessagesToRead < maxMessagesToRead) {
            log.debug()
                    .attr("cappedMaxMessagesToRead", cappedMaxMessagesToRead)
                    .attr("maxMessagesToRead", maxMessagesToRead)
                    .log("Capped max messages to read from redelivery list");
        }
        if (delayedMessagesAvailable) {
            delayedDeliveryTracker.get().resetTickTime(topic.getDelayedDeliveryTickTimeMillis());
            NavigableSet<Position> messagesAvailableNow =
                    delayedDeliveryTracker.get().getScheduledMessages(cappedMaxMessagesToRead);
            messagesAvailableNow.forEach(p -> redeliveryMessages.add(p.getLedgerId(), p.getEntryId()));
        }
        if (!redeliveryMessages.isEmpty()) {
            return redeliveryMessages.getMessagesToReplayNow(cappedMaxMessagesToRead, createFilterForReplay());
        } else {
            return Collections.emptyNavigableSet();
        }
    }

    protected Optional<Position> getFirstPositionInReplay() {
        return redeliveryMessages.getFirstPositionInReplay();
    }

    /**
     * Creates a stateful filter for filtering replay positions.
     * This is only used for Key_Shared mode to skip replaying certain entries.
     * Filter out the entries that will be discarded due to the order guarantee mechanism of Key_Shared mode.
     * This method is in order to avoid the scenario below:
     * - Get positions from the Replay queue.
     * - Read entries from BK.
     * - The order guarantee mechanism of Key_Shared mode filtered out all the entries.
     * - Delivery non entry to the client, but we did a BK read.
     */
    protected Predicate<Position> createFilterForReplay() {
        // pick all positions from the replay
        return position -> true;
    }

    /**
     * Checks if the dispatcher is allowed to read messages from the cursor.
     */
    protected boolean isNormalReadAllowed() {
        return true;
    }


    protected boolean shouldPauseDeliveryForDelayTracker() {
        return delayedDeliveryTrackerCreateFuture != null
                || delayedDeliveryTracker.map(DelayedDeliveryTracker::shouldPauseAllDeliveries).orElse(false);
    }

    @Override
    public boolean isReadPausedByDelayTracker() {
        return readPausedByDelayTracker;
    }

    @Override
    public long getNumberOfDelayedMessages() {
        return delayedDeliveryTracker.map(DelayedDeliveryTracker::getNumberOfDelayedMessages).orElse(0L)
                + messagesPendingDelayedDeliveryTracker.size();
    }

    /**
     * Start buffering delayed entries before an ordinary backlog clear invokes the cursor clear.
     * Entries published after the clear tail is sampled must not be installed before the cursor and
     * tracker work settles. Only this dispatcher family tracks delayed messages, so the buffering
     * gate lives here instead of the {@code Dispatcher} interface.
     */
    public void startBufferingDelayedMessagesForBacklogClear() {
        synchronized (this) {
            // Arm regardless of the current policy: it is read live and can change while the
            // clear is in flight, and tracking consults the policy again anyway.
            delayedDeliveryTrackerClearPending = true;
        }
    }

    /**
     * Stop buffering delayed entries and install the buffered positions. Used when the cursor clear
     * fails or after the delayed-state cleanup settles. Idempotent.
     */
    public void releaseBufferedDelayedMessagesAfterBacklogClear() {
        installPendingAfterBacklogClear();
    }

    @Override
    public CompletableFuture<Void> clearDelayedMessagesAfterBacklogClear() {
        synchronized (this) {
            // An ordinary backlog clear only discards the entries up to the mark-delete position
            // captured when the clear started. Positions published after that capture are still
            // in the backlog and must remain pending for the retry to install. A cursor reset
            // clears the whole buffer in clearDelayedMessagesAfterCursorReset() instead.
            Position markDeletedPosition = cursor.getMarkDeletedPosition();
            if (markDeletedPosition != null) {
                messagesPendingDelayedDeliveryTracker.keySet().removeIf(position ->
                        position.compareTo(markDeletedPosition) <= 0);
            }
            // Keep positions arriving during the clear pending until the old tracker state is
            // cleared, then install them once. The release below runs regardless of the current
            // delayed-delivery policy: the policy is read live and can change while the clear is
            // in flight, and an armed gate must not outlive the clear.
            delayedDeliveryTrackerClearPending = true;
            CompletableFuture<Void> clearFuture;
            if (!topic.isDelayedDeliveryEnabled()) {
                clearFuture = CompletableFuture.completedFuture(null);
            } else {
                try {
                    if (delayedDeliveryTrackerCreateFuture == null) {
                        clearFuture = clearDelayedMessages();
                    } else {
                        clearFuture = delayedDeliveryTrackerCreateFuture
                                .applyToEither(delayedDeliveryTrackerCreateFailureFuture, result -> result)
                                .thenCompose(__ -> clearDelayedMessages());
                    }
                } catch (RuntimeException e) {
                    // A synchronous tracker failure must still release the buffered entries, so
                    // normalize it into the failed future the release handler is attached to.
                    clearFuture = FutureUtil.failedFuture(e);
                }
            }
            CompletableFuture<Void> skipRecovery = delayedDeliveryTrackerRecoverySkipFuture;
            CompletableFuture<Void> tracked =
                    clearFuture.whenComplete((__, clearEx) -> releaseBufferedDelayedMessagesAfterBacklogClear());
            if (skipRecovery != null) {
                skipRecovery.complete(null);
            }
            return tracked;
        }
    }

    private void installPendingAfterBacklogClear() {
        boolean installedOrStarted = false;
        synchronized (this) {
            delayedDeliveryTrackerClearPending = false;
            if (isClosed()) {
                // A closed dispatcher must not start a tracker or keep buffered positions.
                messagesPendingDelayedDeliveryTracker.clear();
                return;
            }
            if (delayedDeliveryTracker.isPresent()) {
                addPendingMessagesToTracker(delayedDeliveryTracker.get());
                installedOrStarted = true;
            } else if (delayedDeliveryTrackerCreateFuture == null
                    && !messagesPendingDelayedDeliveryTracker.isEmpty()) {
                startDelayedDeliveryTrackerCreation();
                installedOrStarted = true;
            }
        }
        if (installedOrStarted) {
            // Due entries moved to the replay set need a read to be dispatched; the release is not
            // running inside a read loop, so request one.
            readMoreEntriesAsync();
        }
    }

    private void startDelayedDeliveryTrackerCreation() {
        CompletableFuture<Void> createFuture;
        CompletableFuture<Void> skipRecovery;
        synchronized (this) {
            if (isClosed() || delayedDeliveryTrackerCreateFuture != null
                    || messagesPendingDelayedDeliveryTracker.isEmpty()) {
                return;
            }
            createFuture = new CompletableFuture<>();
            delayedDeliveryTrackerCreateFuture = createFuture;
            skipRecovery = new CompletableFuture<>();
            delayedDeliveryTrackerRecoverySkipFuture = skipRecovery;
            delayedDeliveryTrackerCreateFailureFuture = new CompletableFuture<>();
        }
        createDelayedDeliveryTracker(createFuture, skipRecovery, false);
    }

    @Override
    public CompletableFuture<Void> clearDelayedMessagesAfterCursorReset() {
        CompletableFuture<Void> createFuture;
        CompletableFuture<Void> createFailureFuture;
        CompletableFuture<Void> skipRecovery;
        synchronized (this) {
            // Invalidate any in-flight tracker creation. The reset is fenced and may delete the
            // snapshots that a late creation retry recovered, so the retry must close instead of
            // installing pre-reset state. Post-reset replay starts a fresh creation.
            createFuture = delayedDeliveryTrackerCreateFuture;
            delayedDeliveryTrackerCreateFuture = null;
            skipRecovery = delayedDeliveryTrackerRecoverySkipFuture;
            delayedDeliveryTrackerRecoverySkipFuture = null;
            createFailureFuture = delayedDeliveryTrackerCreateFailureFuture;
            delayedDeliveryTrackerCreateFailureFuture = null;
            // Drop every pre-reset pending position: a forward reset skips them, and a backward
            // reset re-derives them from the replay at the new cursor position.
            messagesPendingDelayedDeliveryTracker.clear();
        }
        if (createFuture != null) {
            // Fail the old creation so any clear waiting on it does not run a second residual
            // cleanup while the reset is deleting and republishing the same bucket keys.
            IllegalStateException invalidated =
                    new IllegalStateException("Tracker creation invalidated by cursor reset");
            createFuture.completeExceptionally(invalidated);
            if (createFailureFuture != null) {
                // Complete the separate failure signal too: it must not outlive the creation it
                // reports on.
                createFailureFuture.completeExceptionally(invalidated);
            }
        }
        if (skipRecovery != null) {
            skipRecovery.complete(null);
        }
        // A reset must clear regardless of the current delayed-delivery policy: an installed
        // tracker or the residual bucket cursor properties can predate a policy change, and the
        // replay re-derives the tracker from the new baseline only if the old state is gone.
        return clearDelayedMessages();
    }

    /**
     * Clears the delayed state whatever the current delayed-delivery policy is: disabling the policy
     * does not remove the state created while it was enabled.
     */
    @Override
    public synchronized CompletableFuture<Void> clearDelayedMessages() {
        if (delayedDeliveryTrackerCreateFuture != null) {
            return delayedDeliveryTrackerCreateFuture.thenCompose(__ -> clearDelayedMessages());
        }
        if (delayedDeliveryTracker.isPresent()) {
            return this.delayedDeliveryTracker.get().clear();
        } else {
            DelayedDeliveryTrackerFactory delayedDeliveryTrackerFactory =
                    topic.getBrokerService().getDelayedDeliveryTrackerFactory();
            if (delayedDeliveryTrackerFactory instanceof BucketDelayedDeliveryTrackerFactory
                    bucketDelayedDeliveryTrackerFactory) {
                return bucketDelayedDeliveryTrackerFactory.cleanResidualSnapshots(cursor);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public void cursorIsReset(Position position) {
        if (this.lastIndividualDeletedRangeFromCursorRecovery != null) {
            this.lastIndividualDeletedRangeFromCursorRecovery = null;
        }
    }

    protected boolean addMessageToReplay(long ledgerId, long entryId, long stickyKeyHash) {
        if (checkIfMessageIsUnacked(ledgerId, entryId)) {
            log.debug()
                    .attr("ledgerId", ledgerId)
                    .attr("entryId", entryId)
                    .attr("stickyKeyHash", stickyKeyHash)
                    .log("Adding message to replay for: hash");
            redeliveryMessages.add(ledgerId, entryId, stickyKeyHash);
            return true;
        } else {
            return false;
        }
    }

    /**
     * Notify the dispatcher that a message has been added to the redelivery list.
     */
    private void notifyRedeliveryMessageAdded() {
        readMoreEntriesAsync();
    }

    /**
     * Removes a position from the replay queue. All replay-dispatch removals must go through this
     * method rather than {@link MessageRedeliveryController#remove(long, long)} directly: while a
     * yielded normal read is in flight it records the position first, so that the read's skip
     * predicate keeps excluding it after the removal.
     */
    protected void removeFromReplayQueue(long ledgerId, long entryId) {
        ConcurrentLongPairSet removed = replayRemovedDuringYieldedRead;
        if (removed != null) {
            removed.add(ledgerId, entryId);
        }
        redeliveryMessages.remove(ledgerId, entryId);
    }

    protected boolean addMessageToReplay(long ledgerId, long entryId) {
        if (checkIfMessageIsUnacked(ledgerId, entryId)) {
            redeliveryMessages.add(ledgerId, entryId);
            return true;
        } else {
            return false;
        }
    }

    private boolean checkIfMessageIsUnacked(long ledgerId, long entryId) {
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        return (markDeletePosition == null || ledgerId > markDeletePosition.getLedgerId()
                || (ledgerId == markDeletePosition.getLedgerId() && entryId > markDeletePosition.getEntryId()));
    }

    @Override
    public boolean checkAndUnblockIfStuck() {
        if (cursor.checkAndUpdateReadPositionChanged()) {
            return false;
        }
        // consider dispatch is stuck if : dispatcher has backlog, available-permits and there is no pending read
        if (isAtleastOneConsumerAvailable() && !havePendingReplayRead && !havePendingRead
                && cursor.hasBacklog(false)) {
            log.warn("Dispatcher is stuck and unblocking by issuing reads");
            readMoreEntriesAsync();
            return true;
        }
        return false;
    }

    public PersistentTopic getTopic() {
        return topic;
    }


    public long getDelayedTrackerMemoryUsage() {
        return delayedDeliveryTracker.map(DelayedDeliveryTracker::getBufferMemoryUsage).orElse(0L);
    }

    public Map<String, TopicMetricBean> getBucketDelayedIndexStats() {
        return delayedDeliveryTracker
                .filter(BucketDelayedDeliveryTracker.class::isInstance)
                .map(tracker -> ((BucketDelayedDeliveryTracker) tracker).genTopicMetricMap())
                .orElse(Collections.emptyMap());
    }

    public ManagedCursor getCursor() {
        return cursor;
    }

    protected int getStickyKeyHash(Entry entry) {
        // There's no need to calculate the hash for Shared subscription
        return STICKY_KEY_HASH_NOT_SET;
    }

    public Subscription getSubscription() {
        return subscription;
    }

    public long getNumberOfMessagesInReplay() {
        return redeliveryMessages.size();
    }

    @Override
    public boolean isHavePendingRead() {
        return havePendingRead;
    }

    @Override
    public boolean isHavePendingReplayRead() {
        return havePendingReplayRead;
    }
}
