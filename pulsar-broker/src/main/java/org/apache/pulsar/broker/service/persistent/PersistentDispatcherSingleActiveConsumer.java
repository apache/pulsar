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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.readEntriesWithSkipOrWait;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Getter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentWaitCallbackException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.impl.NonDurableCursorImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.AbstractDispatcherSingleActiveConsumer;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.RedeliveryTrackerDisabled;
import org.apache.pulsar.broker.service.SendMessageInfo;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.transaction.exception.buffer.TransactionBufferException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopicUtils;
import org.apache.pulsar.compaction.Compactor;
import org.jspecify.annotations.Nullable;

public class PersistentDispatcherSingleActiveConsumer extends AbstractDispatcherSingleActiveConsumer
        implements Dispatcher {

    private static final Logger LOG = Logger.get(PersistentDispatcherSingleActiveConsumer.class);
    private final Logger log;

    private final AtomicBoolean isRescheduleReadInProgress = new AtomicBoolean(false);
    protected final PersistentTopic topic;
    protected final Executor executor;

    @Getter
    protected final String name;
    private Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();

    protected volatile boolean havePendingRead = false;
    // Monotonic identity of the read that havePendingRead currently refers to. Bumped under this monitor
    // whenever readMoreEntries issues a read; a completion mutates dispatcher state only when its captured
    // epoch still matches, so a completion whose read was disowned by a redeliver-driven rewind + re-arm
    // is ignored instead of clearing havePendingRead for the newer outstanding read. Guarded by "this".
    private long readOpEpoch = 0L;
    // The epoch of the last read that was issued before a redelivery rewound the cursor. Guarded by "this".
    private long readOpEpochAtRedelivery = 0L;

    // These positions are only tracked for a non-durable consumer that reads compacted data with a key hash range, see
    // acknowledgeDroppedEntries. Guarded by "this".
    // The last entry that was sent to the consumer, or that was not sent and is not acknowledged either.
    private Position lastSentEntry;
    // The last entry that was dropped because it is outside of the range, until it is acknowledged.
    private Position lastDroppedEntry;
    // The last entry that the consumer acknowledged cumulatively. The cursor doesn't know it if the ledger was trimmed.
    private Position lastCumulativeAck;
    // Whether an entry filter rescheduled an entry that the consumer can only get after the next rewind of the cursor.
    private boolean hasRescheduledEntry;
    private Position cursorResetPosition;

    protected volatile int readBatchSize;
    protected final DispatcherReadFailureBackoff readFailureBackoff;
    private ScheduledFuture<?> readOnActiveConsumerTask = null;

    private final RedeliveryTracker redeliveryTracker;

    public PersistentDispatcherSingleActiveConsumer(ManagedCursor cursor, SubType subscriptionType, int partitionIndex,
                                                    PersistentTopic topic, Subscription subscription) {
        super(subscriptionType, partitionIndex, topic.getName(), subscription,
                topic.getBrokerService().pulsar().getConfiguration(), cursor);
        this.topic = topic;
        this.executor = topic.getBrokerService().getTopicOrderedExecutor().chooseThread();
        this.name = topic.getName() + " / " + (cursor.getName() != null ? Codec.decode(cursor.getName())
                : ""/* NonDurableCursor doesn't have name */);
        this.log = LOG.with()
                .attr("topic", topic.getName())
                .attr("subscription", cursor.getName() != null ? Codec.decode(cursor.getName()) : "")
                .build();
        this.readBatchSize = serviceConfig.getDispatcherMaxReadBatchSize();
        this.readFailureBackoff = new DispatcherReadFailureBackoff(serviceConfig);
        this.redeliveryTracker = RedeliveryTrackerDisabled.REDELIVERY_TRACKER_DISABLED;
        this.initializeDispatchRateLimiterIfNeeded();
    }

    boolean isFirstRead() {
        return isFirstRead;
    }

    protected synchronized void scheduleReadOnActiveConsumer() {
        cancelPendingRead();
        resetSentAndDroppedEntries();
        lastCumulativeAck = null;

        if (havePendingRead) {
            return;
        }

        // When a new consumer is chosen, start delivery from unacked message.
        // If there is any pending read operation, let it finish and then rewind

        if (subscriptionType != SubType.Failover || serviceConfig.getActiveConsumerFailoverDelayTimeMillis() <= 0) {
            log.debug("Rewind cursor and read more entries without delay");
            Consumer activeConsumer = getActiveConsumer();
            rewindCursor(activeConsumer != null && activeConsumer.readCompacted());

            notifyActiveConsumerChanged(activeConsumer);
            readMoreEntries(activeConsumer);
            return;
        }

        // If subscription type is Failover, delay rewinding cursor and
        // reading more entries in order to prevent message duplication

        if (readOnActiveConsumerTask != null) {
            return;
        }

        readOnActiveConsumerTask = topic.getBrokerService().executor().schedule(() -> {
            synchronized (this) {
                log.debug()
                        .attr("activeConsumerFailoverDelayTimeMillis",
                                serviceConfig.getActiveConsumerFailoverDelayTimeMillis())
                        .log("Rewind cursor and read more entries after ms delay");
                Consumer activeConsumer = getActiveConsumer();
                try {
                    rewindCursor(activeConsumer != null && activeConsumer.readCompacted());
                } finally {
                    // Keep the handoff marker set until the cursor has been rewound. This prevents a concurrent
                    // FLOW callback from issuing a read from the old cursor position between marker cleanup and
                    // rewind. Clear it even if rewind fails so a later recovery attempt is not suppressed forever.
                    readOnActiveConsumerTask = null;
                }
                notifyActiveConsumerChanged(activeConsumer);
                readMoreEntries(activeConsumer);
            }
        }, serviceConfig.getActiveConsumerFailoverDelayTimeMillis(), TimeUnit.MILLISECONDS);

    }

    private void rewindCursor(boolean readCompacted) {
        cursor.rewind(readCompacted);
        // The compacted ledger can have unacknowledged messages before the mark-delete position, because a new cursor
        // starts at the first retained ledger. The first read starts before them, so repeat it. readMoreEntries
        // doesn't repeat it if the mark-delete position has moved by then.
        isFirstRead = true;
    }

    @Override
    protected boolean isConsumersExceededOnSubscription() {
        return isConsumersExceededOnSubscription(topic, consumers.size());
    }

    @Override
    protected void cancelPendingRead() {
        if (havePendingRead && cursor.cancelPendingReadRequest()) {
            havePendingRead = false;
        }
    }

    @Override
    public synchronized void cursorIsReset(Position position) {
        // Adding the next consumer initializes the read state when the dispatcher is empty.
        cursorResetPosition = consumers.isEmpty() ? null : position;
    }

    synchronized void readEntriesComplete(List<Entry> entries, Consumer readConsumer, long epoch,
                                          long readOpEpoch, Position originalLedgerReadPosition) {
        readEntriesComplete(entries, readConsumer, epoch, readOpEpoch, getActiveConsumerGeneration(),
                originalLedgerReadPosition);
    }

    private synchronized void readEntriesComplete(List<Entry> entries, Consumer readConsumer, long epoch,
                                                  long readOpEpoch, long readConsumerGeneration,
                                                  Position originalLedgerReadPosition) {
        if (readOpEpoch != this.readOpEpoch) {
            // Stale completion: this read was disowned by a redeliver-driven cursor rewind + re-arm
            // (internalRedeliverUnacknowledgedMessages) that already issued a newer read. Clearing
            // havePendingRead or dispatching here would strand the newer armed read and double-deliver;
            // release the entries (the newer read re-delivers from the rewound position) and do nothing else.
            log.debug()
                    .attr("readConsumer", readConsumer)
                    .attr("size", entries.size())
                    .attr("staleReadOpEpoch", readOpEpoch)
                    .attr("currentReadOpEpoch", this.readOpEpoch)
                    .log("Discarding stale read completion");
            entries.forEach(Entry::release);
            return;
        }
        log.debug()
                .attr("readConsumer", readConsumer)
                .attr("size", entries.size())
                .log("Got messages");

        havePendingRead = false;
        isFirstRead = false;
        if (originalLedgerReadPosition != null) {
            this.originalLedgerReadPosition = originalLedgerReadPosition;
        }

        if (readBatchSize < serviceConfig.getDispatcherMaxReadBatchSize()) {
            int newReadBatchSize = Math.min(readBatchSize * 2, serviceConfig.getDispatcherMaxReadBatchSize());
            log.debug()
                    .attr("readConsumer", readConsumer)
                    .attr("readBatchSize", readBatchSize)
                    .attr("newReadBatchSize", newReadBatchSize)
                    .log("Increasing read batch size from to");

            readBatchSize = newReadBatchSize;
        }

        Consumer currentConsumer = getActiveConsumer();

        if (currentConsumer != null && currentConsumer.getAvgMessagesPerEntry() <= 0) {
            initConsumerAvgMessagesPerEntry(entries, currentConsumer);
        }

        boolean activeConsumerChanged = readConsumer != currentConsumer
                || readConsumerGeneration != getActiveConsumerGeneration();
        // A read of the compacted ledger can't be cancelled. If no newer read replaced it after a redelivery, it
        // completes here, having moved the cursor past what it read. Acknowledging dropped entries from there would
        // skip the entries to redeliver, see acknowledgeDroppedEntries.
        boolean startedBeforeRedelivery = currentConsumer != null && isTrackingDroppedEntries(currentConsumer)
                && readOpEpoch == readOpEpochAtRedelivery;
        if (currentConsumer == null || !consumers.contains(currentConsumer)
                || activeConsumerChanged || startedBeforeRedelivery || topic.isTransferring()) {
            readFailureBackoff.reduceToHalf();
            // Active consumer has changed since the read request has been issued, the cursor was rewound for a
            // redelivery, or the topic is being transferred to another broker. We need to rewind the cursor and
            // re-issue the read request.
            if (currentConsumer == null) {
                log.debug("rewind because no available consumer found");
            } else if (!consumers.contains(currentConsumer)) {
                log.debug("rewind because consumer is no longer connected");
            } else if (activeConsumerChanged) {
                log.debug("rewind because active consumer changed");
            } else if (startedBeforeRedelivery) {
                log.debug("rewind because the read started before a redelivery");
            } else {
                log.debug("rewind because topic is transferring");
            }
            entries.forEach(Entry::release);
            resetSentAndDroppedEntries();
            rewindCursor(currentConsumer != null ? currentConsumer.readCompacted() : readConsumer.readCompacted());
            if (currentConsumer != null && consumers.contains(currentConsumer)) {
                notifyActiveConsumerChanged(currentConsumer);
                readMoreEntries(currentConsumer);
            }
        } else {
            Position droppedEntry = isKeyHashRangeFiltered
                    ? dropEntriesOutsideOfKeyHashRange(entries, currentConsumer) : null;
            EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
            SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
            EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(entries.size());
            // The filtering replaces the entries that are not sent with null
            List<Position> positions = isTrackingDroppedEntries(currentConsumer)
                    ? entries.stream().map(Entry::getPosition).toList() : null;
            try {
                filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, batchIndexesAcks, cursor, false,
                        currentConsumer);
            } catch (Throwable t) {
                log.error()
                        .attr("consumer", currentConsumer)
                        .exception(t)
                        .log("Filtering entries for consumer failed, reading the undispatched entries again");
                // This callback runs in whenCompleteAsync, which swallows the exception: without handling it here,
                // no new read would be scheduled and the undispatched entries would never reach the consumer.
                batchSizes.recyle();
                batchIndexesAcks.recycle();
                recoverFromFilterFailure(entries, currentConsumer);
                return;
            }
            // Filter failures retry with the same backoff as read failures.
            readFailureBackoff.reduceToHalf();
            if (positions != null) {
                trackSentAndDroppedEntries(entries, positions, droppedEntry);
            }
            dispatchEntriesToConsumer(currentConsumer, entries, batchSizes, batchIndexesAcks, sendMessageInfo, epoch);
        }
    }

    private boolean isTrackingDroppedEntries(Consumer consumer) {
        return isKeyHashRangeFiltered && consumer.readCompacted() && !cursor.isDurable();
    }

    private void resetSentAndDroppedEntries() {
        lastSentEntry = null;
        lastDroppedEntry = null;
        hasRescheduledEntry = false;
    }

    /**
     * The cursor can't tell that the entry is still needed if its ledger was trimmed, because the entry is before the
     * mark-delete position then. This is also called if the filtering fails for a later entry of the same read.
     */
    @Override
    protected void onEntryRescheduled(@Nullable MessageMetadata msgMetadata, Consumer consumer) {
        hasRescheduledEntry = true;
    }

    private void trackSentAndDroppedEntries(List<Entry> entries, List<Position> positions, Position droppedEntry) {
        for (int i = entries.size() - 1; i >= 0; i--) {
            // An entry that is not sent can still be unacknowledged, for example if a transaction acknowledges it
            if (entries.get(i) != null || !cursor.isMessageDeleted(positions.get(i))) {
                lastSentEntry = positions.get(i);
                break;
            }
        }
        if (droppedEntry != null) {
            lastDroppedEntry = droppedEntry;
        }
        acknowledgeDroppedEntries();
    }

    /**
     * Acknowledge the entries outside of the key hash range that follow the last entry sent to the consumer, once the
     * consumer has acknowledged that one. The consumer never gets them, so without this they stay in the backlog, and
     * the end of a terminated topic is never reported.
     * <p>
     * They are acknowledged cumulatively, because the entries that compaction removed in between are in the backlog
     * too. Waiting for the consumer is necessary because the backlog doesn't include the entries of trimmed ledgers,
     * which are only left in the compacted ledger: the end could be reported before the consumer has read them.
     * <p>
     * Nothing is acknowledged while an entry that an entry filter rescheduled waits for its redelivery, or it would be
     * skipped. The redelivery rewinds the cursor, and the dropped entries are read again.
     */
    private void acknowledgeDroppedEntries() {
        if (lastDroppedEntry == null || hasRescheduledEntry) {
            return;
        }
        if (lastSentEntry != null && (lastDroppedEntry.compareTo(lastSentEntry) < 0
                || lastCumulativeAck == null || lastCumulativeAck.compareTo(lastSentEntry) < 0)) {
            return;
        }
        Position position = lastDroppedEntry;
        lastDroppedEntry = null;
        subscription.acknowledgeMessageAsync(Collections.singletonList(position), AckType.Cumulative,
                Collections.emptyMap());
    }

    /**
     * Called for every cumulative acknowledgment, also for the ones of trimmed entries that the cursor ignores.
     */
    void cumulativeAckReceived(Position position) {
        Consumer consumer = getActiveConsumer();
        if (consumer == null || !isTrackingDroppedEntries(consumer)) {
            return;
        }
        // If the batch is only acknowledged partially, the entry before it is the last one that is consumed
        Position ackedEntry = AckSetStateUtil.hasAckSet(position)
                ? PositionFactory.create(position.getLedgerId(), position.getEntryId() - 1) : position;
        executor.execute(() -> {
            synchronized (this) {
                if (consumer == getActiveConsumer()
                        && (lastCumulativeAck == null || lastCumulativeAck.compareTo(ackedEntry) < 0)) {
                    lastCumulativeAck = ackedEntry;
                    acknowledgeDroppedEntries();
                }
            }
        });
    }

    /**
     * Release and remove the entries that are outside of the key hash range of the active consumer.
     * <p>
     * The consumer never gets these entries, so it can't acknowledge them. The ones after the last message in its
     * range would stay in the backlog, and the end of a terminated topic would never be reported. So they are
     * acknowledged here, except for:
     * <ul>
     * <li>A durable cursor, because the next consumer of the subscription can have another range.
     * <li>A consumer that reads compacted data, see {@link #acknowledgeDroppedEntries()}.
     * </ul>
     *
     * @return the position of the last dropped entry, or null if no entry was dropped
     */
    private Position dropEntriesOutsideOfKeyHashRange(List<Entry> entries, Consumer currentConsumer) {
        List<Position> droppedPositions = new ArrayList<>();
        Iterator<Entry> iterator = entries.iterator();
        while (iterator.hasNext()) {
            Entry entry = iterator.next();
            Consumer consumer = stickyKeyConsumerSelector.select(
                    stickyKeyConsumerSelector.makeStickyKeyHashOfKeyHash(peekStickyKeyHash(entry)));
            if (consumer != currentConsumer) {
                droppedPositions.add(entry.getPosition());
                entry.release();
                iterator.remove();
            }
        }
        if (!droppedPositions.isEmpty() && !cursor.isDurable() && !currentConsumer.readCompacted()) {
            subscription.acknowledgeMessageAsync(droppedPositions, AckType.Individual, Collections.emptyMap());
        }
        return droppedPositions.isEmpty() ? null : droppedPositions.get(droppedPositions.size() - 1);
    }

    /**
     * Release the entries of a read that failed while filtering, and read them again after the read failure
     * backoff. The entries the filter handling already settled (they are null in the list) were acknowledged or
     * scheduled for redelivery by the filter handling itself, so only the entries that still hold memory are read
     * again: the cursor goes back to the first of them. Nothing of this read was sent to the consumer, because the
     * entries are sent only after the filtering completed.
     */
    private void recoverFromFilterFailure(List<Entry> entries, Consumer currentConsumer) {
        Position firstUndispatchedPosition = null;
        for (Entry entry : entries) {
            if (entry != null) {
                if (firstUndispatchedPosition == null) {
                    firstUndispatchedPosition = entry.getPosition();
                }
                entry.release();
            }
        }
        if (firstUndispatchedPosition != null) {
            // A compacted entry can precede the mark-delete position if its original ledger was trimmed.
            cursor.seek(firstUndispatchedPosition, currentConsumer.readCompacted());
        }
        scheduleReadEntriesWithDelay(currentConsumer, readFailureBackoff.next().toMillis());
    }

    protected void dispatchEntriesToConsumer(Consumer currentConsumer, List<Entry> entries,
                                             EntryBatchSizes batchSizes, EntryBatchIndexesAcks batchIndexesAcks,
                                             SendMessageInfo sendMessageInfo, long epoch) {
        // sendMessageInfo is a thread-local instance that the next dispatch on this thread can overwrite before
        // the write listener below runs on the connection's event loop, so capture the counts here.
        final int totalMessages = sendMessageInfo.getTotalMessages();
        final long totalBytes = sendMessageInfo.getTotalBytes();
        currentConsumer
            .sendMessages(entries, batchSizes, batchIndexesAcks, totalMessages, totalBytes,
                    sendMessageInfo.getTotalChunkedMessages(), redeliveryTracker, epoch)
            .addListener(future -> {
                if (future.isSuccess()) {
                    acquirePermitsForDeliveredMessages(topic, cursor, entries.size(), totalMessages, totalBytes);

                    // Schedule a new read batch operation only after the previous batch has been written to the socket.
                    executor.execute(() -> readMoreEntries(getActiveConsumer()));
                }
            });
    }

    @Override
    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
        executor.execute(() -> internalConsumerFlow(consumer));
    }

    private synchronized void internalConsumerFlow(Consumer consumer) {
        if (havePendingRead) {
            log.debug()
                    .attr("consumer", consumer)
                    .log("Ignoring flow control message since we already have a pending read req");
        } else if (getActiveConsumer() != consumer) {
            log.debug()
                    .attr("consumer", consumer)
                    .log("Ignoring flow control message since consumer is not active partition consumer");
        } else if (readOnActiveConsumerTask != null) {
            log.debug()
                    .attr("consumer", consumer)
                    .log("Ignoring flow control message since consumer is waiting for cursor to be rewound");
        } else {
            log.debug()
                    .attr("consumer", consumer)
                    .log("Trigger new read after receiving flow control message");
            readMoreEntries(consumer);
        }
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        executor.execute(() -> internalRedeliverUnacknowledgedMessages(consumer, consumerEpoch));
    }

    private synchronized void internalRedeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {

        if (consumerEpoch > consumer.getConsumerEpoch()) {
            log.debug()
                    .attr("consumer", consumer)
                    .attr("oldEpoch", consumer.getConsumerEpoch())
                    .attr("newEpoch", consumerEpoch)
                    .log("Update epoch");
            consumer.setConsumerEpoch(consumerEpoch);
        }

        if (consumer != getActiveConsumer()) {
            log.info()
                    .attr("consumer", consumer)
                    .log("Ignoring reDeliverUnAcknowledgedMessages: Only the active consumer can call resend");
            return;
        }

        if (readOnActiveConsumerTask != null) {
            log.info()
                    .attr("consumer", consumer)
                    .log("Ignoring reDeliverUnAcknowledgedMessages: consumer is waiting for cursor to be rewound");
            return;
        }
        cursor.cancelPendingReadRequest();
        havePendingRead = false;
        readOpEpochAtRedelivery = readOpEpoch;
        resetSentAndDroppedEntries();
        rewindCursor(consumer.readCompacted());
        log.debug()
                .attr("consumer", consumer)
                .log("Cursor rewound, redelivering unacknowledged messages.");
        readMoreEntries(consumer);
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
        // We cannot redeliver single messages to single consumers to preserve ordering.
        redeliverUnacknowledgedMessages(consumer, DEFAULT_CONSUMER_EPOCH);
    }

    @VisibleForTesting
    void readMoreEntries(Consumer consumer) {
        if (cursor.isClosed()) {
            log.debug("Cursor is already closed, skipping read more entries");
            return;
        }
        // consumer can be null when all consumers are disconnected from broker.
        // so skip reading more entries if currently there is no active consumer.
        if (null == consumer) {
            log.debug("Skipping read due to the current consumer is null");
            return;
        }
        if (havePendingRead) {
            log.debug("Skipping read due to pending read");
            return;
        }
        if (topic.isTransferring()) {
            log.debug("Skipping read: topic is transferring");
            return;
        }

        if (consumer.getAvailablePermits() > 0) {
            synchronized (this) {
                final Consumer activeConsumer = getActiveConsumer();
                if (consumer != activeConsumer) {
                    log.info()
                            .attr("consumerName", consumer.consumerName())
                            .attr("activeConsumerName",
                                    activeConsumer != null ? activeConsumer.consumerName() : null)
                            .log("Cancel the readMoreEntries because consumer is no longer the active consumer");
                    return;
                }
                if (!consumers.contains(consumer)) {
                    log.info()
                            .attr("consumerName", consumer.consumerName())
                            .log("Cancel the readMoreEntries because consumer is no longer connected");
                    return;
                }
                if (havePendingRead) {
                    log.debug("Skipping read due to pending read");
                    return;
                }
                if (readOnActiveConsumerTask != null) {
                    log.debug()
                            .attr("consumer", consumer)
                            .log("Skipping read while waiting for cursor to be rewound");
                    return;
                }

                Pair<Integer, Long> calculateResult = calculateToRead(consumer);
                int messagesToRead = calculateResult.getLeft();
                long bytesToRead = calculateResult.getRight();

                if (-1 == messagesToRead || bytesToRead == -1) {
                    // Skip read as topic/dispatcher has exceed the dispatch rate.
                    return;
                }

                if (cursorResetPosition != null) {
                    // Apply the reset after any earlier read has finished. An explicit position at the start of
                    // the first retained ledger can have the same mark-delete position as an earliest reset.
                    isFirstRead = PositionFactory.EARLIEST.equals(cursorResetPosition);
                    // After a reset to the earliest position, this is the first read that later rewinds repeat. After
                    // a reset to another position they repeat none, as no mark-delete position equals EARLIEST.
                    firstReadMarkDeletePosition = isFirstRead ? null : PositionFactory.EARLIEST;
                    originalLedgerReadPosition = null;
                    cursorResetPosition = null;
                }

                // Schedule read
                log.debug()
                        .attr("consumer", consumer)
                        .attr("messagesToRead", messagesToRead)
                        .log("Schedule read of messages");
                havePendingRead = true;
                // Tag this read so a completion that has since been superseded by a redeliver-driven re-arm
                // can be detected as stale (see readEntriesComplete / readEntriesFailed).
                final long readOpEpoch = ++this.readOpEpoch;
                final long readConsumerGeneration = getActiveConsumerGeneration();
                // TODO: should we pass the consumer epoch for compacted read path? See
                //   https://github.com/apache/pulsar/issues/13690
                final var epoch = consumer.readCompacted() ? DEFAULT_CONSUMER_EPOCH : consumer.getConsumerEpoch();
                final CompletableFuture<List<Entry>> entriesFuture;
                final AtomicReference<Position> originalLedgerRead = new AtomicReference<>();
                if (isFirstRead) {
                    Position markDeletePosition = cursor.getMarkDeletedPosition();
                    if (firstReadMarkDeletePosition == null) {
                        firstReadMarkDeletePosition = markDeletePosition;
                    } else if (!firstReadMarkDeletePosition.equals(markDeletePosition)) {
                        // The position can move after the rewind, while the consumer has no permits. A repeated first
                        // read would then deliver acknowledged messages again.
                        isFirstRead = false;
                    }
                }
                if (consumer.readCompacted()) {
                    // A rejected or concurrent rollback can leave a time position on a reused subscription.
                    boolean resetByTimestamp = isFirstRead && cursor instanceof NonDurableCursorImpl reader
                            && reader.isResetByTimestamp()
                            && (consumer.isRollbackRequested()
                                || reader.wasResetFor(consumer.cnx(), consumer.consumerId()));
                    boolean readFromEarliest = isFirstRead && !resetByTimestamp
                            && MessageId.earliest.equals(consumer.getStartMessageId())
                            && (!cursor.isDurable() || cursor.getName().equals(Compactor.COMPACTION_SUBSCRIPTION)
                            || isInitialMarkDeletePosition(cursor));
                    entriesFuture = CompactedTopicUtils.asyncReadCompactedEntries(topic.getTopicCompactionService(),
                            cursor, messagesToRead, bytesToRead, topic.getMaxReadPosition(), readFromEarliest, true,
                            originalLedgerReadPosition, originalLedgerRead::set);
                } else {
                    // The continuation below dispatches to our executor. With inline read completion enabled,
                    // cache hits skip the managed-ledger executor handoff and its unrelated publishing work.
                    entriesFuture = readEntriesWithSkipOrWait(cursor, messagesToRead, bytesToRead,
                            topic.getMaxReadPosition(), null);
                }
                entriesFuture.whenCompleteAsync((entries, e) -> {
                    if (e == null) {
                        readEntriesComplete(entries, consumer, epoch, readOpEpoch, readConsumerGeneration,
                                originalLedgerRead.get());
                    } else {
                        readEntriesFailed(e, consumer, readOpEpoch, readConsumerGeneration);
                    }
                }, executor);
            }
        } else {
            log.debug().attr("consumer", consumer).log("Consumer buffer is full, pause reading");
        }
    }

    private boolean isInitialMarkDeletePosition(ManagedCursor cursor) {
        Position position = cursor.getMarkDeletedPosition();
        return position != null && position.getEntryId() == -1 && !position.isAcknowledgedLedgerBoundary();
    }

    @Override
    protected void reScheduleRead() {
        if (isRescheduleReadInProgress.compareAndSet(false, true)) {
            log.debug()
                    .attr("backoffMs", MESSAGE_RATE_BACKOFF_MS)
                    .log("Reschedule message read");
            topic.getBrokerService().executor().schedule(() -> {
                isRescheduleReadInProgress.set(false);
                Consumer currentConsumer = getActiveConsumer();
                readMoreEntries(currentConsumer);
            }, MESSAGE_RATE_BACKOFF_MS, TimeUnit.MILLISECONDS);
        }
    }

    protected Pair<Integer, Long> calculateToRead(Consumer consumer) {
        int availablePermits = consumer.getAvailablePermits();
        if (!consumer.isWritable()) {
            // If the connection is not currently writable, we issue the read request anyway, but for a single
            // message. The intent here is to keep use the request as a notification mechanism while avoiding to
            // read and dispatch a big batch of messages which will need to wait before getting written to the
            // socket.
            availablePermits = 1;
        }

        int maxReadBatchSize = Math.min(readBatchSize, serviceConfig.getDispatcherMaxReadBatchSize());
        int messagesToRead = Math.min(availablePermits, maxReadBatchSize);
        long bytesToRead = serviceConfig.getDispatcherMaxReadSizeBytes();
        // if turn of precise dispatcher flow control, adjust the records to read
        if (consumer.isPreciseDispatcherFlowControl()) {
            int avgMessagesPerEntry = Math.max(1, consumer.getAvgMessagesPerEntry());
            messagesToRead = Math.min((int) Math.ceil(availablePermits * 1.0 / avgMessagesPerEntry), maxReadBatchSize);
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

        // If messagesToRead is 0 or less, correct it to 1 to prevent IllegalArgumentException
        messagesToRead = Math.max(messagesToRead, 1);
        bytesToRead = Math.max(bytesToRead, 1);
        return Pair.of(messagesToRead, bytesToRead);
    }

    @VisibleForTesting
    public synchronized void readEntriesFailed(Throwable throwable, Consumer consumer, long readOpEpoch) {
        // The test-only entry point captures the current generation; production callbacks use the generation
        // captured when the read was issued, while ABA coverage exercises that path through readMoreEntries().
        readEntriesFailed(throwable, consumer, readOpEpoch, getActiveConsumerGeneration());
    }

    private synchronized void readEntriesFailed(Throwable throwable, Consumer consumer, long readOpEpoch,
                                                long readConsumerGeneration) {
        if (readOpEpoch != this.readOpEpoch) {
            // A newer read already replaced this one. Do not let the stale callback clear its pending-read state
            // or schedule another read against the newer cursor operation.
            log.debug()
                    .attr("consumer", consumer)
                    .attr("staleReadOpEpoch", readOpEpoch)
                    .attr("currentReadOpEpoch", this.readOpEpoch)
                    .log("Ignoring stale read failure");
            return;
        }
        havePendingRead = false;
        final var exception = FutureUtil.unwrapCompletionException(throwable);

        // Do not keep reading messages from a closed cursor.
        if (exception instanceof ManagedLedgerException.CursorAlreadyClosedException) {
            log.debug("Cursor was already closed, skipping read more entries");
            return;
        }

        if (cursor.isClosed()) {
            log.debug("Cursor closed after read failure, skipping active-consumer recovery");
            return;
        }

        if (exception instanceof ConcurrentWaitCallbackException) {
            // At most one pending read request is allowed when there are no more entries, we should not trigger more
            // read operations in this case and just wait the existing read operation completes.
            return;
        }

        Consumer currentConsumer = getActiveConsumer();
        if (consumer != currentConsumer || readConsumerGeneration != getActiveConsumerGeneration()) {
            // This read belongs to an older active-consumer generation, even if the same Consumer object became
            // active again (A->B->A). Resume the handoff from the acknowledged position instead of retrying from
            // the old read position.
            // Keep the next handoff read bounded after the I/O failure without applying the old owner's retry delay
            // to the new active consumer.
            readBatchSize = serviceConfig.getDispatcherMinReadBatchSize();
            scheduleReadOnActiveConsumer();
            return;
        }

        long waitTimeMillis = readFailureBackoff.next().toMillis();

        if (exception instanceof NoMoreEntriesToReadException) {
            if (!cursor.hasBacklog(false)) {
                // Topic has been terminated and there are no more entries to read
                // Notify the consumer only if all the messages were already acknowledged
                checkAndApplyReachedEndOfTopicOrTopicMigration(consumers);
            }
        } else if (exception.getCause() instanceof TransactionBufferException.TransactionNotSealedException
                || exception instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
            waitTimeMillis = 1;
            log.debug()
                    .exceptionMessage(exception)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Error reading entries - Retrying to read");
        } else if (!(exception instanceof TooManyRequestsException)) {
            log.error()
                    .attr("consumer", consumer)
                    .attr("readPosition", cursor.getReadPosition())
                    .exceptionMessage(exception)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Error reading entries - Retrying to read");
        } else {
            log.debug()
                    .attr("consumer", consumer)
                    .attr("readPosition", cursor.getReadPosition())
                    .exceptionMessage(exception)
                    .attr("retryInSeconds", waitTimeMillis / 1000.0)
                    .log("Got throttled by bookies while reading - Retrying to read");
        }

        // Reduce read batch size to avoid flooding bookies with retries
        readBatchSize = serviceConfig.getDispatcherMinReadBatchSize();

        scheduleReadEntriesWithDelay(consumer, waitTimeMillis);
    }

    @VisibleForTesting
    void scheduleReadEntriesWithDelay(Consumer c, long delay) {
        topic.getBrokerService().executor().schedule(() -> {

            // Jump again into dispatcher dedicated thread
            executor.execute(() -> {
                synchronized (PersistentDispatcherSingleActiveConsumer.this) {
                    Consumer currentConsumer = getActiveConsumer();
                    // we should retry the read if we have an active consumer and there is no pending read
                    if (currentConsumer != null && !havePendingRead) {
                        log.debug().attr("consumer", c).log("Retrying read operation");
                        if (currentConsumer != c) {
                            notifyActiveConsumerChanged(currentConsumer);
                        }
                        readMoreEntries(currentConsumer);
                    } else {
                        log.info()
                                .attr("consumer", c)
                                .attr("currentConsumer", currentConsumer)
                                .attr("havePendingRead", havePendingRead)
                                .log("Skipping read retry");
                    }
                }
            });
        }, delay, TimeUnit.MILLISECONDS);
    }

    @Override
    public void addUnAckedMessages(int unAckMessages) {
        // No-op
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
    public synchronized boolean checkAndUnblockIfStuck() {
        Consumer consumer = getActiveConsumer();
        if (consumer == null || readOnActiveConsumerTask != null || cursor.checkAndUpdateReadPositionChanged()) {
            return false;
        }
        boolean isConsumerAvailable = !consumer.isBlocked() && consumer.getAvailablePermits() > 0;
        // consider dispatch is stuck if : dispatcher has backlog, available-permits and there is no pending read
        if (isConsumerAvailable && !havePendingRead && cursor.hasBacklog(false)) {
            log.warn("Dispatcher is stuck and unblocking by issuing reads");
            readMoreEntries(consumer);
            return true;
        }
        return false;
    }
}
