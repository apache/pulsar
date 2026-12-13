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
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.ConsistentHashingStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.DrainingHashesTracker;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.HashRangeAutoSplitStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.HashRangeExclusiveStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.ImpactedConsumersResult;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.util.FutureUtil;

public class PersistentStickyKeyDispatcherMultipleConsumers extends PersistentDispatcherMultipleConsumers implements
        StickyKeyDispatcher {

    private static final Logger LOG = Logger.get(PersistentStickyKeyDispatcherMultipleConsumers.class);
    protected final Logger log;

    private final boolean allowOutOfOrderDelivery;
    private final StickyKeyConsumerSelector selector;
    private final boolean drainingHashesRequired;

    private boolean skipNextReplayToTriggerLookAhead = false;
    private final KeySharedMode keySharedMode;
    @Getter
    private final DrainingHashesTracker drainingHashesTracker;

    private final RescheduleReadHandler rescheduleReadHandler;

    PersistentStickyKeyDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor,
            Subscription subscription, ServiceConfiguration conf, KeySharedMeta ksm) {
        this(topic, cursor, subscription, conf, ksm, createSelector(ksm, conf),
                // per-hash draining tracking is required only for AUTO_SPLIT mode when
                // out-of-order delivery is disabled
                ksm.getKeySharedMode() == KeySharedMode.AUTO_SPLIT && !ksm.isAllowOutOfOrderDelivery());
    }

    /**
     * Seam for subclasses (PIP-486 entry-bucket dispatch): supply a custom consumer selector and
     * opt out of the per-hash draining tracker (a subclass brings its own handoff tracking).
     */
    protected PersistentStickyKeyDispatcherMultipleConsumers(PersistentTopic topic, ManagedCursor cursor,
            Subscription subscription, ServiceConfiguration conf, KeySharedMeta ksm,
            StickyKeyConsumerSelector selector, boolean drainingHashesRequired) {
        super(topic, cursor, subscription, ksm.isAllowOutOfOrderDelivery());
        this.log = LOG.with().ctx(super.log).build();

        this.allowOutOfOrderDelivery = ksm.isAllowOutOfOrderDelivery();
        this.keySharedMode = ksm.getKeySharedMode();
        this.drainingHashesRequired = drainingHashesRequired;
        this.drainingHashesTracker =
                drainingHashesRequired ? new DrainingHashesTracker(this.getName(), this::stickyKeyHashUnblocked) : null;
        this.rescheduleReadHandler = new RescheduleReadHandler(conf::getKeySharedUnblockingIntervalMs,
                topic.getBrokerService().executor(), this::cancelPendingRead, () -> reScheduleReadInMs(0),
                () -> havePendingRead, this::getReadMoreEntriesCallCount, () -> !redeliveryMessages.isEmpty());
        this.selector = selector;
    }

    private static StickyKeyConsumerSelector createSelector(KeySharedMeta ksm, ServiceConfiguration conf) {
        boolean drainingHashesRequired =
                ksm.getKeySharedMode() == KeySharedMode.AUTO_SPLIT && !ksm.isAllowOutOfOrderDelivery();
        switch (ksm.getKeySharedMode()) {
        case AUTO_SPLIT:
            if (conf.isSubscriptionKeySharedUseConsistentHashing()) {
                return new ConsistentHashingStickyKeyConsumerSelector(
                        conf.getSubscriptionKeySharedConsistentHashingReplicaPoints(), drainingHashesRequired);
            }
            return new HashRangeAutoSplitStickyKeyConsumerSelector(drainingHashesRequired);
        case STICKY:
            return new HashRangeExclusiveStickyKeyConsumerSelector();
        default:
            throw new IllegalArgumentException("Invalid key-shared mode: " + ksm.getKeySharedMode());
        }
    }

    private void stickyKeyHashUnblocked(int stickyKeyHash) {
        if (stickyKeyHash > -1) {
            log.debug()
                    .attr("stickyKeyHash", stickyKeyHash)
                    .log("Sticky key hash is unblocked");
        } else {
            log.debug("Some sticky key hashes are unblocked");
        }
        reScheduleReadWithKeySharedUnblockingInterval();
    }

    private void reScheduleReadWithKeySharedUnblockingInterval() {
        rescheduleReadHandler.rescheduleRead();
    }

    @VisibleForTesting
    public StickyKeyConsumerSelector getSelector() {
        return selector;
    }

    // The positions of each sticky key hash that were added to the replay queue while a replay read was in flight,
    // such as the pending entries of a removed consumer. The replay read's entries of those hashes must not be
    // dispatched before the older ones that are still in the replay queue. A normal read needs no record:
    // canDispatchEntry blocks its entries of every hash that has entries in the replay queue. Guarded by the
    // dispatcher's monitor.
    private Int2ObjectOpenHashMap<NavigableSet<Position>> replayAdditions = new Int2ObjectOpenHashMap<>();
    // The replay reads that started and haven't been dispatched or ended yet: more than one only with
    // dispatcherDispatchMessagesInSubscriptionThread, where a replay read can start while the previous one's dispatch
    // is queued. The additions are recorded from the first of them, so that a queued dispatch keeps what it needs,
    // and a later read's dispatch gets a superset of its own additions.
    private int replayReadsInFlight;
    // The replay reads among them whose dispatch is queued on the subscription's thread
    private int replayDispatchesQueued;

    @Override
    protected synchronized void onReadStarted(ReadType readType) {
        if (allowOutOfOrderDelivery || readType != ReadType.Replay) {
            return;
        }
        if (replayDispatchesQueued == 0) {
            // no earlier replay read's dispatch waits, so it has been dispatched or has ended by now, also if a path
            // that ends it didn't say so
            replayReadsInFlight = 0;
            clearReplayAdditions();
        }
        replayReadsInFlight++;
    }

    @Override
    protected synchronized void onDispatchQueued(ReadType readType) {
        if (readType == ReadType.Replay && replayReadsInFlight > 0) {
            replayDispatchesQueued++;
        }
    }

    @Override
    protected synchronized void onDispatchDiscarded(ReadType readType) {
        if (readType == ReadType.Replay && replayDispatchesQueued > 0) {
            replayDispatchesQueued--;
        }
        onReadEnded(readType);
    }

    @Override
    protected synchronized void onReadEnded(ReadType readType) {
        if (readType == ReadType.Replay) {
            replayReadEnded();
        }
    }

    private void replayReadEnded() {
        if (replayReadsInFlight > 0) {
            replayReadsInFlight--;
        }
        if (replayReadsInFlight == 0) {
            clearReplayAdditions();
        }
    }

    /** The sticky key hashes with replay additions recorded for the replay reads in flight. */
    @VisibleForTesting
    synchronized int getReplayAdditionsHashCount() {
        return replayAdditions.size();
    }

    @VisibleForTesting
    synchronized int getReplayReadsInFlight() {
        return replayReadsInFlight;
    }

    @VisibleForTesting
    synchronized int getReplayDispatchesQueued() {
        return replayDispatchesQueued;
    }

    private void clearReplayAdditions() {
        if (!replayAdditions.isEmpty()) {
            replayAdditions = new Int2ObjectOpenHashMap<>();
        }
    }

    @Override
    protected synchronized boolean addMessageToReplay(long ledgerId, long entryId, long stickyKeyHash) {
        boolean added = super.addMessageToReplay(ledgerId, entryId, stickyKeyHash);
        if (added && replayReadsInFlight > 0) {
            replayAdditions.computeIfAbsent((int) stickyKeyHash, k -> new TreeSet<>())
                    .add(PositionFactory.create(ledgerId, entryId));
        }
        return added;
    }

    // The replay additions recorded while the dispatched replay read was in flight, null for a normal read or when
    // there are none. With a later replay read already in flight, the record is kept for it too, so that it gets a
    // superset of its own additions; an addition that has been dispatched meanwhile no longer blocks anything.
    private Int2ObjectOpenHashMap<NavigableSet<Position>> takeReplayAdditionsDuringRead(ReadType readType) {
        if (readType != ReadType.Replay) {
            return null;
        }
        if (replayDispatchesQueued > 0) {
            replayDispatchesQueued--;
        }
        Int2ObjectOpenHashMap<NavigableSet<Position>> taken = replayAdditions.isEmpty() ? null : replayAdditions;
        replayReadEnded();
        return taken;
    }

    // Whether a position of the hash that was added to the replay queue during the read, older than the entry, is
    // still there and wasn't dispatched earlier in this read. The positions that aren't in the replay queue any more
    // are pruned.
    private boolean olderReplayAdditionPending(Int2ObjectOpenHashMap<NavigableSet<Position>> replayAdditions,
                                               int stickyKeyHash, Position position,
                                               Set<Position> dispatchedInThisRead) {
        NavigableSet<Position> added = replayAdditions.get(stickyKeyHash);
        if (added == null) {
            return false;
        }
        for (Iterator<Position> older = added.headSet(position, false).iterator(); older.hasNext(); ) {
            Position olderPosition = older.next();
            if (dispatchedInThisRead.contains(olderPosition)) {
                continue;
            }
            if (redeliveryMessages.getHash(olderPosition.getLedgerId(), olderPosition.getEntryId()) == null) {
                older.remove();
                continue;
            }
            return true;
        }
        return false;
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
        return super.addConsumer(consumer).thenCompose(__ -> selector.addConsumer(consumer))
                .thenAccept(impactedConsumers ->
            // TODO: Add some way to prevent changes in between the time the consumer is added and the
            // time the draining hashes are applied. It might be fine for ConsistentHashingStickyKeyConsumerSelector
            // since it's not really asynchronous, although it returns a CompletableFuture
            handleConsumerAdded(consumer, impactedConsumers)
        ).exceptionally(ex -> {
            internalRemoveConsumer(consumer);
            throw FutureUtil.wrapToCompletionException(ex);
        });
    }

    /**
     * Hook invoked (under the dispatcher monitor) after a consumer was added to the selector, with
     * the ranges the addition moved between consumers. The base wires the AUTO_SPLIT per-hash
     * draining tracker; the PIP-486 entry-bucket subclass replaces this with per-bucket tracking.
     */
    protected synchronized void handleConsumerAdded(Consumer consumer,
                                                    Optional<ImpactedConsumersResult> impactedConsumers) {
        if (drainingHashesRequired) {
            consumer.setPendingAcksAddHandler(this::handleAddingPendingAck);
            consumer.setPendingAcksRemoveHandler(new PendingAcksMap.PendingAcksRemoveHandler() {
                @Override
                public void handleRemoving(Consumer consumer, long ledgerId, long entryId, int stickyKeyHash,
                                           boolean closing) {
                    drainingHashesTracker.reduceRefCount(consumer, stickyKeyHash, closing);
                }

                @Override
                public void startBatch() {
                    drainingHashesTracker.startBatch();
                }

                @Override
                public void endBatch() {
                    drainingHashesTracker.endBatch();
                }
            });
            consumer.setDrainingHashesConsumerStatsUpdater(drainingHashesTracker::updateConsumerStats);
            registerDrainingHashes(consumer, impactedConsumers.orElseThrow());
        }
    }

    private synchronized void registerDrainingHashes(Consumer skipConsumer,
                                                     ImpactedConsumersResult impactedConsumers) {
        impactedConsumers.processUpdatedHashRanges((c, updatedHashRanges, opType) -> {
            if (c != skipConsumer) {
                c.getPendingAcks().forEach((ledgerId, entryId, batchSize, stickyKeyHash) -> {
                    if (stickyKeyHash == STICKY_KEY_HASH_NOT_SET) {
                        log.warn()
                                .attr("ledgerId", ledgerId)
                                .attr("entryId", entryId)
                                .log("Sticky key hash was missing for");
                        return;
                    }
                    if (updatedHashRanges.containsStickyKey(stickyKeyHash)) {
                        switch (opType) {
                            //reduce ref count in case the stickyKeyHash was re-assigned to the original consumer
                            case ADD -> {
                                var entry = drainingHashesTracker.getEntry(stickyKeyHash);
                                if (entry != null && entry.getConsumer() == c) {
                                    drainingHashesTracker.reduceRefCount(c, stickyKeyHash, false);
                                }
                            }
                            // add the pending ack to the draining hashes tracker if the hash is in the range
                            case REMOVE -> drainingHashesTracker.addEntry(c, stickyKeyHash);
                        }
                    }
                });
            }
        });
    }

    @Override
    public synchronized void removeConsumer(Consumer consumer) throws BrokerServiceException {
        // A STICKY addition can finish its liveness check after dispatcher removal. Its selector removes by
        // identity, so repeat its cleanup even for an unregistered consumer without affecting replacements.
        if (keySharedMode != KeySharedMode.STICKY && !containsConsumerInstance(consumer)) {
            // Let the superclass repair stale list membership without touching a replacement's selector state.
            super.removeConsumer(consumer);
            return;
        }
        // The consumer must be removed from the selector before calling the superclass removeConsumer method.
        Optional<ImpactedConsumersResult> impactedConsumers = selector.removeConsumer(consumer);
        super.removeConsumer(consumer);
        handleConsumerRemoved(consumer, impactedConsumers);
    }

    /**
     * Hook invoked (under the dispatcher monitor) after a consumer was removed from the selector,
     * with the ranges the removal moved between the remaining consumers. See
     * {@link #handleConsumerAdded}.
     */
    protected synchronized void handleConsumerRemoved(Consumer consumer,
                                                      Optional<ImpactedConsumersResult> impactedConsumers) {
        if (drainingHashesRequired) {
            // register draining hashes for the impacted consumers and ranges, in case a hash switched from one
            // consumer to another. This will handle the case where a hash gets switched from an existing
            // consumer to another existing consumer during removal.
            registerDrainingHashes(consumer, impactedConsumers.orElseThrow());
            drainingHashesTracker.consumerRemoved(consumer);
        }
    }

    @Override
    protected synchronized void clearComponentsAfterRemovedAllConsumers() {
        super.clearComponentsAfterRemovedAllConsumers();
        if (drainingHashesRequired) {
            drainingHashesTracker.clear();
        }
    }

    @Override
    protected synchronized boolean trySendMessagesToConsumers(ReadType readType, List<Entry> entries) {
        Int2ObjectOpenHashMap<NavigableSet<Position>> replayAdditions = takeReplayAdditionsDuringRead(readType);
        lastNumberOfEntriesProcessed = 0;
        long totalMessagesSent = 0;
        long totalBytesSent = 0;
        long totalEntries = 0;
        long totalEntriesProcessed = 0;
        int entriesCount = entries.size();

        // Trigger read more messages
        if (entriesCount == 0) {
            return true;
        }

        if (consumerSet.isEmpty()) {
            entries.forEach(Entry::release);
            cursor.rewind();
            return false;
        }

        if (!allowOutOfOrderDelivery) {
            // A corner case that we have to retry a readMoreEntries in order to preserver order delivery.
            // This may happen when consumer closed. See issue #12885 for details.
            Optional<Position> firstReplayPosition = getFirstPositionInReplay();
            if (firstReplayPosition.isPresent()) {
                Position replayPosition = firstReplayPosition.get();
                if (this.minReplayedPosition != null) {
                    // If relayPosition is a new entry wither smaller position is inserted for redelivery during this
                    // async read, it is possible that this relayPosition should dispatch to consumer first. So in
                    // order to preserver order delivery, we need to discard this read result, and try to trigger a
                    // replay read, that containing "relayPosition", by calling readMoreEntries.
                    if (replayPosition.compareTo(minReplayedPosition) < 0) {
                        log.debug()
                                .attr("replayPosition", replayPosition)
                                .attr("minReplayedPosition", minReplayedPosition)
                                .attr("readType", readType)
                                .log("Position (<) is inserted for relay during current read, "
                                        + "discard this read and retry with readMoreEntries.");
                        if (readType == ReadType.Normal) {
                            entries.forEach(this::addEntryToReplay);
                        } else if (readType == ReadType.Replay) {
                            entries.forEach(Entry::release);
                        }
                        skipNextBackoff = true;
                        return true;
                    }
                }
            }
        }

        // returns a boolean indicating whether look-ahead could be useful, when there's a consumer
        // with available permits, and it's not able to make progress because of blocked hashes.
        MutableBoolean triggerLookAhead = new MutableBoolean();
        // filter and group the entries by consumer for dispatching
        final Map<Consumer, List<Entry>> entriesByConsumerForDispatching =
                filterAndGroupEntriesForDispatching(entries, readType, triggerLookAhead, replayAdditions);

        for (Map.Entry<Consumer, List<Entry>> current : entriesByConsumerForDispatching.entrySet()) {
            Consumer consumer = current.getKey();
            List<Entry> entriesForConsumer = current.getValue();
            log.debug()
                    .attr("consumerName", consumer.consumerName())
                    .attr("size", entriesForConsumer.size())
                    .attr("readType", readType)
                    .log("select consumer with messages num, read type is");
            // remove positions first from replay list first : sendMessages recycles entries
            if (readType == ReadType.Replay) {
                for (Entry entry : entriesForConsumer) {
                    redeliveryMessages.remove(entry.getLedgerId(), entry.getEntryId());
                }
            }

            SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
            EntryBatchSizes batchSizes = EntryBatchSizes.get(entriesForConsumer.size());
            EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(entriesForConsumer.size());
            totalEntries += filterEntriesForConsumer(entriesForConsumer, batchSizes, sendMessageInfo,
                    batchIndexesAcks, cursor, readType == ReadType.Replay, consumer);
            totalEntriesProcessed += entriesForConsumer.size();
            // read before sendMessages: it hands batchIndexesAcks to the consumer's event loop, which recycles it
            int totalAckedIndexCount = batchIndexesAcks.getTotalAckedIndexCount();
            consumer.sendMessages(entriesForConsumer, batchSizes, batchIndexesAcks,
                    sendMessageInfo.getTotalMessages(),
                    sendMessageInfo.getTotalBytes(), sendMessageInfo.getTotalChunkedMessages(),
                    getRedeliveryTracker()).addListener(future -> {
                // One blocked socket must not hold up consumers whose writes have completed.
                // The conflated read loop rechecks writability and permits before selecting a consumer.
                readMoreEntriesAsync();
            });

            TOTAL_AVAILABLE_PERMITS_UPDATER.getAndAdd(this,
                    -(sendMessageInfo.getTotalMessages() - totalAckedIndexCount));
            totalMessagesSent += sendMessageInfo.getTotalMessages();
            totalBytesSent += sendMessageInfo.getTotalBytes();
        }


        lastNumberOfEntriesProcessed = (int) totalEntriesProcessed;

        // acquire message-dispatch permits for already delivered messages
        acquirePermitsForDeliveredMessages(topic, cursor, totalEntries, totalMessagesSent, totalBytesSent);

        // trigger read more messages if necessary
        if (triggerLookAhead.booleanValue() && cursor.hasMoreEntries()) {
            // When all messages get filtered and no messages are sent, we should read more entries, "look ahead"
            // so that a possible next batch of messages might contain messages that can be dispatched.
            // This is done only when there's a consumer with available permits, and it's not able to make progress
            // because of blocked hashes. Without this rule we would be looking ahead in the stream while the
            // new consumers are not ready to accept the new messages,
            // therefore would be most likely only increase the distance between read-position and mark-delete position.
            // Look-ahead is engaged only when the cursor has more entries. Otherwise the next readMoreEntries call
            // would skip replaying the replay queue and pulling due messages from the delayed delivery tracker, and
            // instead issue a normal read that waits at the end of the topic for new entries. That would leave
            // deliverable messages stuck in the replay queue or the delayed delivery tracker until an unrelated event
            // (such as a consumer flow request) triggers another read, stalling dispatch (issue #21554).
            // The former "allowOutOfOrderDelivery ||" escape here was dropped once ReplayPositionFilter started
            // filtering out-of-order replay positions by available permits; don't re-add it without removing that.
            skipNextReplayToTriggerLookAhead = true;
            // skip backoff delay before reading ahead in the "look ahead" mode to prevent any additional latency
            skipNextBackoff = true;
            return true;
        }

        // if no messages were sent to consumers, we should retry
        if (totalEntries == 0) {
            return true;
        }

        // A completed write triggers the next read, but a blocked socket can hold its write indefinitely.
        // Read again now when a consumer that received nothing from this read can accept messages.
        return hasOtherConsumerWithPermits(entriesByConsumerForDispatching.keySet());
    }

    private boolean hasOtherConsumerWithPermits(Set<Consumer> dispatchedConsumers) {
        for (Consumer consumer : consumerList) {
            if (consumer != null && !consumer.isBlocked() && !dispatchedConsumers.contains(consumer)
                    && getAvailablePermits(consumer) > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Check if the sticky hash is already draining or blocked in the replay queue.
     * If it is, add the message to replay and return false so that the message isn't sent to a consumer.
     *
     * @param ledgerId the ledger id of the message
     * @param entryId the entry id of the message
     * @param stickyKeyHash the sticky hash of the message
     * @return true if the message should be added to pending acks and allow sending, false otherwise
     */
    private boolean handleAddingPendingAck(Consumer consumer, long ledgerId, long entryId, int stickyKeyHash) {
        if (stickyKeyHash == STICKY_KEY_HASH_NOT_SET) {
            log.warn()
                    .attr("ledgerId", ledgerId)
                    .attr("entryId", entryId)
                    .log("Sticky key hash is missing");
            throw new IllegalArgumentException("Sticky key hash is missing for " + ledgerId + ":" + entryId);
        }
        DrainingHashesTracker.DrainingHashEntry drainingHashEntry = drainingHashesTracker.getEntry(stickyKeyHash);
        if (drainingHashEntry != null && drainingHashEntry.getConsumer() != consumer) {
            log.warn()
                    .attr("drainingConsumer", drainingHashEntry.getConsumer())
                    .attr("stickyKeyHash", stickyKeyHash)
                    .attr("ledgerId", ledgerId)
                    .attr("entryId", entryId)
                    .attr("consumer", consumer)
                    .log("Another consumer id is already draining hash. Skipping adding to pending acks "
                            + "for consumer. Adding the message to replay.");
            addMessageToReplay(ledgerId, entryId, stickyKeyHash);
            // block message from sending
            return false;
        }
        log.debug()
                .attr("ledgerId", ledgerId)
                .attr("entryId", entryId)
                .attr("consumerId", consumer.consumerId())
                .attr("consumerName", consumer.consumerName())
                .attr("stickyKeyHash", stickyKeyHash)
                .log("Adding: to pending acks for consumer id: name: with sticky key hash");
        // allow adding the message to pending acks and sending the message to the consumer
        return true;
    }

    private boolean isReplayQueueSizeBelowLimit() {
        return redeliveryMessages.size() < getEffectiveLookAheadLimit();
    }

    private int getEffectiveLookAheadLimit() {
        return getEffectiveLookAheadLimit(serviceConfig, consumerList.size());
    }

    static int getEffectiveLookAheadLimit(ServiceConfiguration serviceConfig, int consumerCount) {
        int perConsumerLimit = serviceConfig.getKeySharedLookAheadMsgInReplayThresholdPerConsumer();
        int perSubscriptionLimit = serviceConfig.getKeySharedLookAheadMsgInReplayThresholdPerSubscription();
        int effectiveLimit;
        if (perConsumerLimit <= 0) {
            effectiveLimit = perSubscriptionLimit;
        } else {
            effectiveLimit = perConsumerLimit * consumerCount;
            if (perSubscriptionLimit > 0 && perSubscriptionLimit < effectiveLimit) {
                effectiveLimit = perSubscriptionLimit;
            }
        }
        if (effectiveLimit <= 0) {
            // use max unacked messages limits if key shared look-ahead limits are disabled
            int maxUnackedMessagesPerSubscription = serviceConfig.getMaxUnackedMessagesPerSubscription();
            if (maxUnackedMessagesPerSubscription <= 0) {
                maxUnackedMessagesPerSubscription = Integer.MAX_VALUE;
            }
            int maxUnackedMessagesByConsumers = consumerCount * serviceConfig.getMaxUnackedMessagesPerConsumer();
            if (maxUnackedMessagesByConsumers <= 0) {
                maxUnackedMessagesByConsumers = Integer.MAX_VALUE;
            }
            effectiveLimit = Math.min(maxUnackedMessagesPerSubscription, maxUnackedMessagesByConsumers);
        }
        return effectiveLimit;
    }

    // groups the entries by consumer and filters out the entries that should not be dispatched
    // the entries are handled in the order they are received instead of first grouping them by consumer and
    // then filtering them
    private Map<Consumer, List<Entry>> filterAndGroupEntriesForDispatching(
            List<Entry> entries, ReadType readType, MutableBoolean triggerLookAhead,
            Int2ObjectOpenHashMap<NavigableSet<Position>> replayAdditions) {
        // the recorded replay additions that this read selects for dispatch, before the newer entries of their hashes
        Set<Position> dispatchedReplayAdditions = replayAdditions != null ? new HashSet<>() : Set.of();
        // entries grouped by consumer
        Map<Consumer, List<Entry>> entriesGroupedByConsumer = new HashMap<>();
        // permits for consumer, permits are for entries/batches
        Map<Consumer, MutableInt> permitsForConsumer = new HashMap<>();
        boolean lookAheadAllowed = isReplayQueueSizeBelowLimit();
        // in normal read mode, keep track of consumers that are blocked by hash, to check if look-ahead could be useful
        Set<Consumer> blockedByHashConsumers = lookAheadAllowed && readType == ReadType.Normal ? new HashSet<>() : null;
        // in replay read mode, keep track of consumers for entries, used for look-ahead check
        Set<Consumer> consumersForEntriesForLookaheadCheck = lookAheadAllowed ? new HashSet<>() : null;
        // track already blocked hashes to block any further messages with the same hash
        IntOpenHashSet alreadyBlockedHashes = new IntOpenHashSet();

        for (Entry inputEntry : entries) {
            EntryAndMetadata entry;
            if (inputEntry instanceof EntryAndMetadata entryAndMetadataInstance) {
                entry = entryAndMetadataInstance;
            } else {
                // replace the input entry with EntryAndMetadata instance. In addition to the entry and metadata,
                // it will also carry the calculated sticky key hash
                entry = EntryAndMetadata.create(inputEntry);
            }
            int stickyKeyHash = getStickyKeyHash(entry);
            Consumer consumer = null;
            boolean blockedByHash = false;
            boolean dispatchEntry = false;
            // check if the hash is already blocked
            boolean hashIsAlreadyBlocked = alreadyBlockedHashes.contains(stickyKeyHash);
            if (!hashIsAlreadyBlocked && replayAdditions != null) {
                // an older entry of the hash was added to the replay queue while this read was in flight, is still
                // there, and isn't dispatched earlier in this read: block the hash, so that this entry is dispatched
                // after the older one, which a later replay read reads
                if (olderReplayAdditionPending(replayAdditions, stickyKeyHash, entry.getPosition(),
                        dispatchedReplayAdditions)) {
                    alreadyBlockedHashes.add(stickyKeyHash);
                    hashIsAlreadyBlocked = true;
                    // a later replay read dispatches this entry after the older one: read again without a backoff
                    skipNextBackoff = true;
                    if (lookAheadAllowed) {
                        // the hash's consumer can make progress once the replay read reads the older entry, so
                        // this isn't a reason for a look-ahead read
                        Consumer owner = selector.select(stickyKeyHash);
                        if (owner != null) {
                            consumersForEntriesForLookaheadCheck.add(owner);
                        }
                    }
                }
            }
            if (!hashIsAlreadyBlocked) {
                consumer = selector.select(stickyKeyHash);
                if (consumer != null) {
                    if (lookAheadAllowed) {
                        consumersForEntriesForLookaheadCheck.add(consumer);
                    }
                    final var canUpdateBlockedByHash = lookAheadAllowed && readType == ReadType.Normal;
                    MutableInt permits =
                            permitsForConsumer.computeIfAbsent(consumer,
                                    k -> new MutableInt(getAvailablePermits(k)));
                    // a consumer was found for the sticky key hash and the entry can be dispatched
                    if (permits.intValue() > 0) {
                        boolean canDispatchEntry = canDispatchEntry(consumer, entry, readType, stickyKeyHash);
                        if (canDispatchEntry) {
                            // decrement the permits for the consumer
                            permits.decrement();
                            // allow the entry to be dispatched
                            dispatchEntry = true;
                        } else if (canUpdateBlockedByHash) {
                            blockedByHash = true;
                        }
                    }
                }
            }
            if (dispatchEntry) {
                if (replayAdditions != null && replayAdditions.containsKey(stickyKeyHash)) {
                    // the consumer gets the entry before this read's newer entries of the hash
                    dispatchedReplayAdditions.add(entry.getPosition());
                }
                // add the entry to consumer's entry list for dispatching
                List<Entry> consumerEntries =
                        entriesGroupedByConsumer.computeIfAbsent(consumer, k -> new ArrayList<>());
                consumerEntries.add(entry);
            } else {
                if (!hashIsAlreadyBlocked) {
                    // the hash is blocked, add it to the set of blocked hashes
                    alreadyBlockedHashes.add(stickyKeyHash);
                }
                if (blockedByHash) {
                    // the entry is blocked by hash, add the consumer to the blocked set
                    blockedByHashConsumers.add(consumer);
                }
                if (entry.getReadCountHandler() != null) {
                    // increment the expected read count for the entry, so that it can be cached for a longer time
                    entry.getReadCountHandler().incrementExpectedReadCount();
                }
                // add the message to replay
                addMessageToReplay(entry.getLedgerId(), entry.getEntryId(), stickyKeyHash);
                // release the entry as it will not be dispatched
                entry.release();
            }
        }

        //
        // determine whether look-ahead could be useful for making more progress
        //
        if (lookAheadAllowed && entriesGroupedByConsumer.isEmpty()) {
            // check if look-ahead could be useful for the consumers that are blocked by a hash that is in the replay
            // queue. This check applies only to the normal read mode.
            if (readType == ReadType.Normal) {
                for (Consumer consumer : blockedByHashConsumers) {
                    // if the consumer isn't in the entriesGroupedByConsumer, it means that it won't receive any
                    // messages
                    // if it has available permits, then look-ahead could be useful for this particular consumer
                    // to make further progress
                    if (!entriesGroupedByConsumer.containsKey(consumer)
                            && permitsForConsumer.get(consumer).intValue() > 0) {
                        triggerLookAhead.setTrue();
                        break;
                    }
                }
            }
            // check if look-ahead could be useful for other consumers
            if (!triggerLookAhead.booleanValue()) {
                for (Consumer consumer : getConsumers()) {
                    // filter out the consumers that are already checked when the entries were processed for entries
                    if (!consumersForEntriesForLookaheadCheck.contains(consumer)) {
                        // if another consumer has available permits, then look-ahead could be useful
                        if (getAvailablePermits(consumer) > 0) {
                            triggerLookAhead.setTrue();
                            break;
                        }
                    }
                }
            }
        }
        return entriesGroupedByConsumer;
    }

    // checks if the entry can be dispatched to the consumer
    private boolean canDispatchEntry(Consumer consumer, Entry entry,
                                     ReadType readType, int stickyKeyHash) {
        // If redeliveryMessages contains messages that correspond to the same hash as the entry to be dispatched
        // do not send those messages for order guarantee
        if (readType == ReadType.Normal && redeliveryMessages.containsStickyKeyHash(stickyKeyHash)) {
            return false;
        }
        if (shouldBlockDispatch(consumer, stickyKeyHash)) {
            return false;
        }
        return true;
    }

    /**
     * Whether dispatching an entry with the given sticky key hash to the given consumer must be
     * held back for an in-progress handoff. The base blocks per-hash while AUTO_SPLIT draining is
     * active; the PIP-486 entry-bucket subclass blocks per moving bucket.
     */
    protected boolean shouldBlockDispatch(Consumer consumer, int stickyKeyHash) {
        // If the hash is draining, do not send the message
        return drainingHashesRequired && drainingHashesTracker.shouldBlockStickyKeyHash(consumer, stickyKeyHash);
    }

    /**
     * Creates a filter for replaying messages. The filter is stateful and shouldn't be cached or reused.
     * @see PersistentDispatcherMultipleConsumers#createFilterForReplay()
     */
    @Override
    protected Predicate<Position> createFilterForReplay() {
        return new ReplayPositionFilter();
    }

    /**
     * Filter for replaying messages. The filter is stateful for a single invocation and shouldn't be cached, shared
     * or reused. This is a short-lived object, and optimizing it for the "no garbage" coding style of Pulsar is
     * unnecessary since the JVM can optimize allocations for short-lived objects.
     */
    private class ReplayPositionFilter implements Predicate<Position> {
        // tracks the available permits for each consumer for the duration of the filter usage
        // the filter is stateful and shouldn't be shared or reused later
        private final Map<Consumer, MutableInt> availablePermitsMap = new HashMap<>();
        // tracks the hashes that have been blocked during the filtering
        // it is necessary to block all later messages after a hash gets blocked so that ordering is preserved
        private final Set<Long> hashesBlockedForOrdering = new HashSet<>();

        @Override
        public boolean test(Position position) {
            // Out-of-order delivery relaxes ordering, not routing: filterAndGroupEntriesForDispatching selects the
            // owning consumer by hash in both modes, so the hash is needed in both. It feeds the permit check below,
            // which keeps this read's bounded budget (see MessageRedeliveryController#getMessagesToReplayNow) off
            // positions that dispatch would only push straight back into the replay queue. Under out-of-order delivery,
            // that check and the no-consumer check are the only live rejections here, and they made the
            // "allowOutOfOrderDelivery ||" look-ahead escape removable.
            Long stickyKeyHash = redeliveryMessages.getHash(position.getLedgerId(), position.getEntryId());
            if (stickyKeyHash == null) {
                // The sticky key hash is missing for delayed messages and positions added through hash-less
                // redelivery paths. Filtering will happen at dispatch time after reading the entry from the ledger.
                log.debug()
                        .attr("position", position)
                        .log("replay of entry at position doesn't contain sticky key hash.");
                return true;
            }
            // check if the hash is already blocked, if so, then replaying of the position should be skipped
            // to preserve ordering
            if (hashesBlockedForOrdering.contains(stickyKeyHash)) {
                return false;
            }

            // find the consumer for the sticky key hash
            Consumer consumer = selector.select(stickyKeyHash.intValue());
            // skip replaying the message position if there's no assigned consumer
            if (consumer == null) {
                blockStickyKeyHashIfOrderingRequired(stickyKeyHash);
                return false;
            }

            // lookup the available permits for the consumer
            MutableInt availablePermits =
                    availablePermitsMap.computeIfAbsent(consumer,
                            k -> new MutableInt(getAvailablePermits(consumer)));
            // skip replaying the message position if the consumer has no available permits
            if (availablePermits.intValue() <= 0) {
                blockStickyKeyHashIfOrderingRequired(stickyKeyHash);
                return false;
            }

            if (shouldBlockDispatch(consumer, stickyKeyHash.intValue())) {
                // the hash is draining and the consumer is not the draining consumer
                blockStickyKeyHashIfOrderingRequired(stickyKeyHash);
                return false;
            }

            availablePermits.decrement();
            return true;
        }

        private void blockStickyKeyHashIfOrderingRequired(long stickyKeyHash) {
            if (!allowOutOfOrderDelivery) {
                hashesBlockedForOrdering.add(stickyKeyHash);
            }
        }
    }

    @Override
    protected int getStickyKeyHash(Entry entry) {
        if (entry instanceof EntryAndMetadata entryAndMetadata) {
            // use the cached sticky key hash if available, otherwise calculate the sticky key hash and cache it
            return entryAndMetadata.getOrUpdateCachedStickyKeyHash(selector);
        }
        return selector.makeStickyKeyHashOfKeyHash(peekStickyKeyHash(entry));
    }

    @Override
    public void markDeletePositionMoveForward() {
        // When draining hashes tracking is enabled, use the method that doesn't trigger the draining hash
        // handler to avoid prematurely decrementing the ref count and breaking the ordering guarantee for
        // Key_Shared subscriptions. See Issue #25627: pending-acks cleanup on mark-delete advance can break
        // ordering.
        //
        // Note: We need to synchronize on this dispatcher to maintain the same locking behavior as the
        // parent class's markDeletePositionMoveForward(). This is important for coordination with other
        // operations like removeConsumer that also need to acquire the dispatcher monitor.
        synchronized (this) {
            if (drainingHashesRequired && drainingHashesTracker != null) {
                removePendingAcksUpToMarkDeletePosition();
            } else {
                super.markDeletePositionMoveForward();
            }
        }
        // reschedule a read with a backoff after moving the mark-delete position forward since there might have
        // been consumers that were blocked by hash and couldn't make progress
        reScheduleReadWithKeySharedUnblockingInterval();
    }

    /**
     * Remove pending acks up to the mark-delete position without triggering the draining hash handler.
     * This is needed to avoid prematurely decrementing the draining hash ref count during
     * mark-delete cleanup, which would break the ordering guarantee for Key_Shared subscriptions.
     *
     * <p>Note: Unlike {@link PersistentDispatcherMultipleConsumers#markDeletePositionMoveForward()},
     * this method directly removes pending acks on each consumer's PendingAcksMap without going through
     * the draining handler callback. The cursor position is already at the mark-delete position when
     * this method is called - the actual position advancement happens elsewhere (e.g., via asyncMarkDelete).
     */
    private void removePendingAcksUpToMarkDeletePosition() {
        final Position markDeletePosition = cursor.getMarkDeletedPosition();
        if (markDeletePosition == null) {
            return;
        }
        final long markDeleteLedgerId = markDeletePosition.getLedgerId();
        final long markDeleteEntryId = markDeletePosition.getEntryId();

        // First, remove entries from the redelivery messages map (as the parent class does)
        redeliveryMessages.removeAllUpTo(markDeleteLedgerId, markDeleteEntryId);

        // Then, remove pending acks on each consumer without triggering the draining hash handler
        for (Consumer consumer : consumerList) {
            if (consumer != null) {
                consumer.removePendingAcksUpToPositionWithoutDrainingHandler(markDeleteLedgerId, markDeleteEntryId);
            }
        }
    }

    /**
     * The dispatcher will skip replaying messages when all messages in the replay queue are filtered out when
     * skipNextReplayToTriggerLookAhead=true. The flag gets resetted after the call.
     *
     * If we're stuck on replay, we want to move forward reading on the topic (until the configured look ahead
     * limits kick in), instead of keep replaying the same old messages, since the consumer that these
     * messages are routing to might be busy at the moment.
     *
     * Please see {@link ServiceConfiguration#getKeySharedLookAheadMsgInReplayThresholdPerConsumer} and
     * {@link ServiceConfiguration#getKeySharedLookAheadMsgInReplayThresholdPerSubscription} for configuring the limits.
     */
    @Override
    protected synchronized boolean canReplayMessages() {
        if (skipNextReplayToTriggerLookAhead) {
            skipNextReplayToTriggerLookAhead = false;
            return false;
        }
        return true;
    }

    private int getAvailablePermits(Consumer c) {
        // A writable notification resumes dispatch when this consumer can accept another batch.
        if (!c.cnx().isActive() || !c.isWritable()) {
            return 0;
        }
        int availablePermits = Math.max(c.getAvailablePermits(), 0);
        if (availablePermits > 0 && c.getMaxUnackedMessages() > 0) {
            // Calculate the maximum number of additional unacked messages allowed
            int maxAdditionalUnackedMessages = Math.max(c.getMaxUnackedMessages() - c.getUnackedMessages(), 0);
            if (maxAdditionalUnackedMessages == 0) {
                // if the consumer has reached the max unacked messages, then no more messages can be dispatched
                return 0;
            }
            // Estimate the remaining permits based on the average messages per entry
            // add "avgMessagesPerEntry - 1" to round up the division to the next integer without the need to use
            // floating point arithmetic
            int avgMessagesPerEntry = Math.max(c.getAvgMessagesPerEntry(), 1);
            int estimatedRemainingPermits =
                    (maxAdditionalUnackedMessages + avgMessagesPerEntry - 1) / avgMessagesPerEntry;
            // return the minimum of current available permits and estimated remaining permits
            return Math.min(availablePermits, estimatedRemainingPermits);
        } else {
            return availablePermits;
        }
    }

    /**
     * For Key_Shared subscription, the dispatcher will not read more entries while there are pending reads
     * or pending replay reads.
     * @return true if there are no pending reads or pending replay reads
     */
    @Override
    protected boolean doesntHavePendingRead() {
        return !havePendingRead && !havePendingReplayRead;
    }

    /**
     * For Key_Shared subscription, the dispatcher will not attempt to read more entries if the replay queue size
     * has reached the limit or if there are no consumers with permits.
     */
    @Override
    protected boolean isNormalReadAllowed() {
        // don't allow reading more if the replay queue size has reached the limit
        if (!isReplayQueueSizeBelowLimit()) {
            return false;
        }
        for (Consumer consumer : consumerList) {
            // skip blocked consumers
            if (consumer == null || consumer.isBlocked()) {
                continue;
            }
            // before reading more, check that there's at least one consumer that has permits
            if (getAvailablePermits(consumer) > 0) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected int getMaxEntriesReadLimit() {
        // prevent the redelivery queue from growing over the limit by limiting the number of entries to read
        // to the maximum number of entries that can be added to the redelivery queue
        return Math.max(getEffectiveLookAheadLimit() - redeliveryMessages.size(), 1);
    }

    /**
     * When a normal read is not allowed, the dispatcher will reschedule a read with a backoff.
     */
    @Override
    protected void handleNormalReadNotAllowed() {
        log.debug()
                .attr("topic", topic.getName())
                .log("Skipping read for the topic since normal read isn't allowed. "
                        + "Rescheduling a read with a backoff.");
        reScheduleReadWithBackoff();
    }

    @Override
    public SubType getType() {
        return SubType.Key_Shared;
    }

    @Override
    protected Set<? extends Position> asyncReplayEntries(Set<? extends Position> positions) {
        return cursor.asyncReplayEntries(positions, this, ReadType.Replay, true);
    }

    public KeySharedMode getKeySharedMode() {
        return this.keySharedMode;
    }

    public boolean isAllowOutOfOrderDelivery() {
        return this.allowOutOfOrderDelivery;
    }

    public boolean hasSameKeySharedPolicy(KeySharedMeta ksm) {
        return (ksm.getKeySharedMode() == this.keySharedMode
                && ksm.isAllowOutOfOrderDelivery() == this.allowOutOfOrderDelivery
                // PIP-486: entry-bucket subscriptions use PersistentEntryBucketDispatcherMultipleConsumers
                && !ksm.isEntryBucketDispatch());
    }

    public Map<Consumer, List<Range>> getConsumerKeyHashRanges() {
        return selector.getConsumerKeyHashRanges();
    }
}
