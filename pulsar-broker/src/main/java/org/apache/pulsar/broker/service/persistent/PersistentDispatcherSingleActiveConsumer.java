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
import lombok.Getter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentWaitCallbackException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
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
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.CompactedTopicUtils;
import org.apache.pulsar.compaction.Compactor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PersistentDispatcherSingleActiveConsumer extends AbstractDispatcherSingleActiveConsumer
        implements Dispatcher {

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
    private Position cursorResetPosition;

    protected volatile int readBatchSize;
    protected final Backoff readFailureBackoff;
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
        this.readBatchSize = serviceConfig.getDispatcherMaxReadBatchSize();
        this.readFailureBackoff = new Backoff(serviceConfig.getDispatcherReadFailureBackoffInitialTimeInMs(),
            TimeUnit.MILLISECONDS, serviceConfig.getDispatcherReadFailureBackoffMaxTimeInMs(),
            TimeUnit.MILLISECONDS, serviceConfig.getDispatcherReadFailureBackoffMandatoryStopTimeInMs(),
            TimeUnit.MILLISECONDS);
        this.redeliveryTracker = RedeliveryTrackerDisabled.REDELIVERY_TRACKER_DISABLED;
        this.initializeDispatchRateLimiterIfNeeded();
    }

    boolean isFirstRead() {
        return isFirstRead;
    }

    protected void scheduleReadOnActiveConsumer() {
        cancelPendingRead();

        if (havePendingRead) {
            return;
        }

        // When a new consumer is chosen, start delivery from unacked message.
        // If there is any pending read operation, let it finish and then rewind

        if (subscriptionType != SubType.Failover || serviceConfig.getActiveConsumerFailoverDelayTimeMillis() <= 0) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Rewind cursor and read more entries without delay", name);
            }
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Rewind cursor and read more entries after {} ms delay", name,
                        serviceConfig.getActiveConsumerFailoverDelayTimeMillis());
            }
            Consumer activeConsumer = getActiveConsumer();
            rewindCursor(activeConsumer != null && activeConsumer.readCompacted());

            notifyActiveConsumerChanged(activeConsumer);
            readMoreEntries(activeConsumer);
            synchronized (this) {
                readOnActiveConsumerTask = null;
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

    private synchronized void readEntriesComplete(List<Entry> entries, Consumer readConsumer, long epoch,
                                                  long readOpEpoch) {
        if (readOpEpoch != this.readOpEpoch) {
            // Stale completion: this read was disowned by a redeliver-driven cursor rewind + re-arm
            // (internalRedeliverUnacknowledgedMessages) that already issued a newer read. Clearing
            // havePendingRead or dispatching here would strand the newer armed read and double-deliver;
            // release the entries (the newer read re-delivers from the rewound position) and do nothing else.
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Discarding stale read completion: size={}, staleReadOpEpoch={},"
                                + " currentReadOpEpoch={}",
                        name, readConsumer, entries.size(), readOpEpoch, this.readOpEpoch);
            }
            entries.forEach(Entry::release);
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}-{}] Got messages: {}", name, readConsumer, entries.size());
        }

        havePendingRead = false;
        isFirstRead = false;

        if (readBatchSize < serviceConfig.getDispatcherMaxReadBatchSize()) {
            int newReadBatchSize = Math.min(readBatchSize * 2, serviceConfig.getDispatcherMaxReadBatchSize());
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Increasing read batch size from {} to {}", name, readConsumer, readBatchSize,
                        newReadBatchSize);
            }

            readBatchSize = newReadBatchSize;
        }

        Consumer currentConsumer = getActiveConsumer();

        if (currentConsumer == null || !consumers.contains(currentConsumer)
                || readConsumer != currentConsumer || topic.isTransferring()) {
            readFailureBackoff.reduceToHalf();
            // Active consumer has changed since the read request has been issued, or the topic is being transferred to
            // another broker. We need to rewind the cursor and re-issue the read request for the new consumer.
            if (log.isDebugEnabled()) {
                if (currentConsumer == null) {
                    log.debug("[{}] rewind because no available consumer found", name);
                } else if (!consumers.contains(currentConsumer)) {
                    log.debug("[{}] rewind because consumer is no longer connected", name);
                } else if (readConsumer != currentConsumer) {
                    log.debug("[{}] rewind because active consumer changed", name);
                } else {
                    log.debug("[{}] rewind because topic is transferring", name);
                }
            }
            entries.forEach(Entry::release);
            rewindCursor(currentConsumer != null ? currentConsumer.readCompacted() : readConsumer.readCompacted());
            if (currentConsumer != null && consumers.contains(currentConsumer)) {
                notifyActiveConsumerChanged(currentConsumer);
                readMoreEntries(currentConsumer);
            }
        } else {
            if (isKeyHashRangeFiltered) {
                dropEntriesOutsideOfKeyHashRange(entries, currentConsumer);
            }
            EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
            SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
            EntryBatchIndexesAcks batchIndexesAcks = EntryBatchIndexesAcks.get(entries.size());
            try {
                filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, batchIndexesAcks, cursor, false,
                        currentConsumer);
            } catch (Throwable t) {
                log.error("[{}-{}] Filtering entries for consumer failed, reading the undispatched entries again",
                        name, currentConsumer, t);
                // This callback runs in whenCompleteAsync, which swallows the exception: without handling it here,
                // no new read would be scheduled and the undispatched entries would never reach the consumer.
                batchSizes.recyle();
                batchIndexesAcks.recycle();
                recoverFromFilterFailure(entries, currentConsumer);
                return;
            }
            // Filter failures retry with the same backoff as read failures.
            readFailureBackoff.reduceToHalf();
            dispatchEntriesToConsumer(currentConsumer, entries, batchSizes, batchIndexesAcks, sendMessageInfo, epoch);
        }
    }

    /**
     * Release and remove the entries that are outside of the key hash range of the active consumer.
     * <p>
     * The consumer never gets these entries, so it can't acknowledge them. The ones after the last message in its
     * range would stay in the backlog, and the end of a terminated topic would never be reported. So they are
     * acknowledged here, except for:
     * <ul>
     * <li>A durable cursor, because the next consumer of the subscription can have another range.
     * <li>A consumer that reads compacted data, because the backlog doesn't count the compacted messages of trimmed
     * ledgers. The end could be reported before the consumer has read them.
     * </ul>
     */
    private void dropEntriesOutsideOfKeyHashRange(List<Entry> entries, Consumer currentConsumer) {
        List<Position> droppedPositions = new ArrayList<>();
        Iterator<Entry> iterator = entries.iterator();
        while (iterator.hasNext()) {
            Entry entry = iterator.next();
            Consumer consumer = stickyKeyConsumerSelector.select(peekStickyKey(entry.getDataBuffer()));
            if (consumer != currentConsumer) {
                droppedPositions.add(entry.getPosition());
                entry.release();
                iterator.remove();
            }
        }
        if (!droppedPositions.isEmpty() && !cursor.isDurable() && !currentConsumer.readCompacted()) {
            subscription.acknowledgeMessage(droppedPositions, AckType.Individual, Collections.emptyMap());
        }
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
        scheduleReadEntriesWithDelay(currentConsumer, readFailureBackoff.next());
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
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Ignoring flow control message since we already have a pending read req", name,
                        consumer);
            }
        } else if (getActiveConsumer() != consumer) {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Ignoring flow control message since consumer is not active partition consumer", name,
                        consumer);
            }
        } else if (readOnActiveConsumerTask != null) {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Ignoring flow control message since consumer is waiting for cursor to be rewinded",
                        name, consumer);
            }
        } else {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Trigger new read after receiving flow control message", name, consumer);
            }
            readMoreEntries(consumer);
        }
    }

    @Override
    public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
        executor.execute(() -> internalRedeliverUnacknowledgedMessages(consumer, consumerEpoch));
    }

    private synchronized void internalRedeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {

        if (consumerEpoch > consumer.getConsumerEpoch()) {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Update epoch, old epoch [{}], new epoch [{}]",
                        name, consumer, consumer.getConsumerEpoch(), consumerEpoch);
            }
            consumer.setConsumerEpoch(consumerEpoch);
        }

        if (consumer != getActiveConsumer()) {
            log.info("[{}-{}] Ignoring reDeliverUnAcknowledgedMessages: Only the active consumer can call resend",
                    name, consumer);
            return;
        }

        if (readOnActiveConsumerTask != null) {
            log.info("[{}-{}] Ignoring reDeliverUnAcknowledgedMessages: consumer is waiting for cursor to be rewinded",
                    name, consumer);
            return;
        }
        cursor.cancelPendingReadRequest();
        havePendingRead = false;
        rewindCursor(consumer.readCompacted());
        if (log.isDebugEnabled()) {
            log.debug("[{}-{}] Cursor rewinded, redelivering unacknowledged messages. ", name, consumer);
        }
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
            if (log.isDebugEnabled()) {
                log.debug("[{}] Cursor is already closed, skipping read more entries", cursor.getName());
            }
            return;
        }
        // consumer can be null when all consumers are disconnected from broker.
        // so skip reading more entries if currently there is no active consumer.
        if (null == consumer) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Skipping read for the topic, Due to the current consumer is null", topic.getName(),
                        getSubscriptionName());
            }
            return;
        }
        if (havePendingRead) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Skipping read for the topic, Due to we have pending read.", topic.getName(),
                        getSubscriptionName());
            }
            return;
        }
        if (topic.isTransferring()) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Skipping read for the topic: topic is transferring", topic.getName());
            }
            return;
        }

        if (consumer.getAvailablePermits() > 0) {
            synchronized (this) {
                final Consumer activeConsumer = getActiveConsumer();
                if (consumer != activeConsumer) {
                    log.info("[{}] cancel the readMoreEntries because consumer {} is no longer the active consumer {}",
                            topic.getName(), consumer.consumerName(),
                            activeConsumer != null ? activeConsumer.consumerName() : null);
                    return;
                }
                if (!consumers.contains(consumer)) {
                    log.info("[{}-{}] Skip read because consumer is no longer connected", name, consumer);
                    return;
                }
                if (havePendingRead) {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Skipping read for the topic, Due to we have pending read.", topic.getName());
                    }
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
                    cursorResetPosition = null;
                }

                // Schedule read
                if (log.isDebugEnabled()) {
                    log.debug("[{}-{}] Schedule read of {} messages", name, consumer, messagesToRead);
                }
                havePendingRead = true;
                // Tag this read so a completion that has since been superseded by a redeliver-driven re-arm
                // can be detected as stale (see readEntriesComplete / readEntriesFailed).
                final long readOpEpoch = ++this.readOpEpoch;
                // TODO: should we pass the consumer epoch for compacted read path? See
                //   https://github.com/apache/pulsar/issues/13690
                final var epoch = consumer.readCompacted() ? DEFAULT_CONSUMER_EPOCH : consumer.getConsumerEpoch();
                final CompletableFuture<List<Entry>> entriesFuture;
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
                    boolean readFromEarliest = isFirstRead && MessageId.earliest.equals(consumer.getStartMessageId())
                            && (!cursor.isDurable() || cursor.getName().equals(Compactor.COMPACTION_SUBSCRIPTION)
                            || hasValidMarkDeletePosition(cursor));
                    entriesFuture = CompactedTopicUtils.asyncReadCompactedEntries(topic.getTopicCompactionService(),
                            cursor, messagesToRead, bytesToRead, topic.getMaxReadPosition(), readFromEarliest, true);
                } else {
                    entriesFuture = readEntriesWithSkipOrWait(cursor, messagesToRead, bytesToRead,
                            topic.getMaxReadPosition(), null);
                }
                entriesFuture.whenCompleteAsync((entries, e) -> {
                    if (e == null) {
                        readEntriesComplete(entries, consumer, epoch, readOpEpoch);
                    } else {
                        readEntriesFailed(e, consumer, readOpEpoch);
                    }
                }, executor);
            }
        } else {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Consumer buffer is full, pause reading", name, consumer);
            }
        }
    }

    private boolean hasValidMarkDeletePosition(ManagedCursor cursor) {
        // If `markDeletedPosition.entryID == -1L` then the md-position is an invalid position,
        // since the initial md-position of the consumer will be set to it.
        // See ManagedLedgerImpl#asyncOpenCursor and ManagedLedgerImpl#getFirstPosition
        return cursor.getMarkDeletedPosition() != null && cursor.getMarkDeletedPosition().getEntryId() == -1L;
    }

    @Override
    protected void reScheduleRead() {
        if (isRescheduleReadInProgress.compareAndSet(false, true)) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] [{}] Reschedule message read in {} ms", topic.getName(), name, MESSAGE_RATE_BACKOFF_MS);
            }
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
        if (readOpEpoch != this.readOpEpoch) {
            // Stale failure for a read already disowned by a redeliver-driven re-arm; clearing havePendingRead
            // or rescheduling here would disturb the newer outstanding read. Ignore it.
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Ignoring stale read failure: staleReadOpEpoch={}, currentReadOpEpoch={}",
                        name, consumer, readOpEpoch, this.readOpEpoch);
            }
            return;
        }
        havePendingRead = false;
        final var exception = FutureUtil.unwrapCompletionException(throwable);

        // Do not keep reading messages from a closed cursor.
        if (exception instanceof ManagedLedgerException.CursorAlreadyClosedException) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Cursor was already closed, skipping read more entries", cursor.getName());
            }
            return;
        }

        if (exception instanceof ConcurrentWaitCallbackException) {
            // At most one pending read request is allowed when there are no more entries, we should not trigger more
            // read operations in this case and just wait the existing read operation completes.
            return;
        }

        long waitTimeMillis = readFailureBackoff.next();

        if (exception instanceof NoMoreEntriesToReadException) {
            if (cursor.getNumberOfEntriesInBacklog(false) == 0) {
                // Topic has been terminated and there are no more entries to read
                // Notify the consumer only if all the messages were already acknowledged
                checkAndApplyReachedEndOfTopicOrTopicMigration(consumers);
            }
        } else if (exception.getCause() instanceof TransactionBufferException.TransactionNotSealedException
                || exception instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
            waitTimeMillis = 1;
            if (log.isDebugEnabled()) {
                log.debug("[{}] Error reading entries : {}, - Retrying to read in {} seconds", name,
                        exception.getMessage(), waitTimeMillis / 1000.0);
            }
        } else if (!(exception instanceof TooManyRequestsException)) {
            log.error("[{}-{}] Error reading entries at {} : {} - Retrying to read in {} seconds", name, consumer,
                    cursor.getReadPosition(), exception.getMessage(), waitTimeMillis / 1000.0);
        } else {
            if (log.isDebugEnabled()) {
                log.debug("[{}-{}] Got throttled by bookies while reading at {} : {} - Retrying to read in {} seconds",
                        name, consumer, cursor.getReadPosition(), exception.getMessage(), waitTimeMillis / 1000.0);
            }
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
                        if (log.isDebugEnabled()) {
                            log.debug("[{}-{}] Retrying read operation", name, c);
                        }
                        if (currentConsumer != c) {
                            notifyActiveConsumerChanged(currentConsumer);
                        }
                        readMoreEntries(currentConsumer);
                    } else {
                        log.info("[{}-{}] Skipping read retry: Current Consumer {}, havePendingRead {}", name, c,
                                currentConsumer, havePendingRead);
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
    public boolean checkAndUnblockIfStuck() {
        Consumer consumer = getActiveConsumer();
        if (consumer == null || cursor.checkAndUpdateReadPositionChanged()) {
            return false;
        }
        boolean isConsumerAvailable = !consumer.isBlocked() && consumer.getAvailablePermits() > 0;
        // consider dispatch is stuck if : dispatcher has backlog, available-permits and there is no pending read
        if (isConsumerAvailable && !havePendingRead && cursor.getNumberOfEntriesInBacklog(false) > 0) {
            log.warn("{}-{} Dispatcher is stuck and unblocking by issuing reads", topic.getName(), name);
            readMoreEntries(consumer);
            return true;
        }
        return false;
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentDispatcherSingleActiveConsumer.class);
}
