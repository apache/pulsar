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

import static org.apache.pulsar.broker.service.AbstractReplicator.State.Disconnected;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Disconnecting;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Started;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Starting;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Terminated;
import static org.apache.pulsar.broker.service.AbstractReplicator.State.Terminating;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ExecutionError;
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Data;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesWithStartCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.MessageExpirer;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.GeoReplicationProducerImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.OpSendMsgStats;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.SendCallback;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ReplicatorHealth;
import org.apache.pulsar.common.policies.data.ReplicatorInternalStats;
import org.apache.pulsar.common.policies.data.ReplicatorInternalStats.Failure;
import org.apache.pulsar.common.policies.data.ReplicatorInternalStats.ProducerRetry;
import org.apache.pulsar.common.policies.data.ReplicatorInternalStats.ReadTask;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.stats.Rate;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class PersistentReplicator extends AbstractReplicator
        implements Replicator, ReadEntriesWithStartCallback, DeleteCallback, MessageExpirer {

    private final ReplicationDiagnostics diagnostics;

    protected final PersistentTopic topic;
    protected final ManagedCursor cursor;
    protected final String localSchemaTopicName;

    protected Optional<DispatchRateLimiter> dispatchRateLimiter = Optional.empty();
    private final Object dispatchRateLimiterLock = new Object();

    private volatile int readBatchSize;

    private final int producerQueueThreshold;

    protected final Rate msgOut = new Rate();
    protected final Rate msgExpired = new Rate();

    protected int messageTTLInSeconds = 0;

    private final Backoff readFailureBackoff = new Backoff(1, TimeUnit.SECONDS,
            1, TimeUnit.MINUTES, 0, TimeUnit.MILLISECONDS);

    private final PersistentMessageExpiryMonitor expiryMonitor;
    // for connected subscriptions, message expiry will be checked if the backlog is greater than this threshold
    private static final int MINIMUM_BACKLOG_FOR_EXPIRY_CHECK = 1000;

    @Getter
    protected final ReplicatorStatsImpl stats = new ReplicatorStatsImpl();

    protected volatile int waitForCursorRewindingRefCnf = 0;

    protected enum ReasonOfWaitForCursorRewinding {
        Failed_Publishing,
        Fetching_Schema,
        Disconnecting,
        Terminating;
    }
    protected ReasonOfWaitForCursorRewinding reasonOfWaitForCursorRewinding = null;

    protected final LinkedList<InFlightTask> inFlightTasks = new LinkedList<>();

    public PersistentReplicator(String localCluster, PersistentTopic localTopic, ManagedCursor cursor,
                                   String remoteCluster, String remoteTopic,
                                   BrokerService brokerService, PulsarClientImpl replicationClient)
            throws PulsarServerException {
        super(localCluster, localTopic, remoteCluster, remoteTopic, localTopic.getReplicatorPrefix(),
                brokerService, replicationClient);
        this.topic = localTopic;
        this.localSchemaTopicName = TopicName.getPartitionedTopicName(localTopicName).toString();
        this.cursor = Objects.requireNonNull(cursor);
        this.diagnostics = new ReplicationDiagnostics();
        this.expiryMonitor = new PersistentMessageExpiryMonitor(localTopic,
                Codec.decode(cursor.getName()), cursor, null);

        readBatchSize = getMaxReadBatchSize();
        // The send callback resumes reads strictly below this threshold, even for a one-entry queue.
        producerQueueThreshold = Math.max(1, (int) (producerQueueSize * 0.9));

        this.initializeDispatchRateLimiterIfNeeded();

        startProducer();
    }

    private int getMaxReadSizeBytes() {
        // a non-positive value would make ReadLimits unreadable and stall the replicator; the dispatchers
        // guard against it the same way
        return Math.max(brokerService.pulsar().getConfiguration().getDispatcherMaxReadSizeBytes(), 1);
    }

    private int getMaxReadBatchSize() {
        return Math.min(producerQueueSize, brokerService.pulsar().getConfiguration().getDispatcherMaxReadBatchSize());
    }

    @Override
    protected void setProducerAndTriggerReadEntries(Producer<byte[]> producer) {
        /**
         * 1. Set the producer before changing the state to {@link Started}: {@link #terminate()} and
         *    {@link #closeProducerAsync(boolean)} change the state from {@link Started} and then close the producer
         *    they read, so another thread must not get a null value producer when the state is {@link Started}.
         * 2. Try change state to {@link Started}. Clear the producer and close it if change the state fail.
         */
        ProducerImpl producerImpl = producer instanceof ProducerImpl ? (ProducerImpl) producer : null;
        this.producer = producerImpl;
        Pair<Boolean, State> changeStateRes;
        changeStateRes = compareSetAndGetState(Starting, Started);
        if (changeStateRes.getLeft()) {
            if (producerImpl == null) {
                log.error("[{}] The partitions count between two clusters is not the same, the replicator can not be"
                        + " created successfully: {}", replicatorId, state);
                doCloseProducerAsync(producer, () -> {});
                throw new ClassCastException(producer.getClass().getName() + " can not be cast to ProducerImpl");
            }
            diagnostics.producerStarted(producerImpl);
            log.info("[{}] Created replicator producer, Replicator state: {}", replicatorId, state);
            backOff.reset();
            // activate cursor: so, entries can be cached.
            this.cursor.setActive();

            // read entries
            readMoreEntries();
        } else {
            if (changeStateRes.getRight() == Started) {
                // Since only one task can call "producerBuilder.createAsync()", this scenario is not expected.
                // So print a warn log.
                log.warn("[{}] Replicator was already started by another thread while creating the producer."
                        + " Closing the producer newly created. Replicator state: {}", replicatorId, state);
            } else if (changeStateRes.getRight() == Terminating || changeStateRes.getRight() == Terminated) {
                log.info("[{}] Replicator was terminated, so close the producer. Replicator state: {}",
                        replicatorId, state);
            } else {
                log.error("[{}] Replicator state is not expected, so close the producer. Replicator state: {}",
                        replicatorId, changeStateRes.getRight());
            }
            // Clear the producer set above and close it if change the state fail.
            this.producer = null;
            doCloseProducerAsync(producer, () -> {});
        }
    }

    @Override
    protected Position getReplicatorReadPosition() {
        return cursor.getMarkDeletedPosition();
    }

    @Override
    public long getNumberOfEntriesInBacklog() {
        return cursor.getNumberOfEntriesInBacklog(true);
    }

    public long getMessageExpiredCount() {
        return expiryMonitor.getTotalMessageExpired();
    }

    @Override
    protected void disableReplicatorRead() {
        // deactivate cursor after successfully close the producer
        this.cursor.setInactive();
    }

    private record ReadLimits(int messages, long bytes) {
        public boolean isReadable() {
            return messages > 0 && bytes > 0;
        }
    }

    /**
     * Calculate read limits for a read operation. Takes the rate limiter into account if it's enabled.
     * Also limits to current readBatchSize and the current dynamic maximum read size in bytes.
     */
    private ReadLimits getReadLimits(int permits) {

        // return 0, if Producer queue is full, it will pause read entries.
        if (permits <= 0) {
            if (log.isDebugEnabled()) {
                log.debug("[{}] Producer queue is full, permits: {}, pause reading", replicatorId, permits);
            }
            return new ReadLimits(0, 0);
        }

        long readLimitOnMsg;
        long readLimitOnByte;
        // read at use time so that a dynamic update of dispatcherMaxReadSizeBytes reaches running replicators
        int maxReadSizeBytes = getMaxReadSizeBytes();

        // handle rate limit
        if (dispatchRateLimiter.isPresent() && dispatchRateLimiter.get().isDispatchRateLimitingEnabled()) {
            DispatchRateLimiter rateLimiter = dispatchRateLimiter.get();
            // rateLimiter returns -1 if there is no rate limit configured
            readLimitOnMsg = rateLimiter.getAvailableDispatchRateLimitOnMsg();
            readLimitOnByte = rateLimiter.getAvailableDispatchRateLimitOnByte();
            // no permits from rate limit when either limit is 0
            if (readLimitOnByte == 0 || readLimitOnMsg == 0) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Message-read exceeded topic replicator rate limit,"
                                    + " dispatchRateOnMsg: {}, dispatchRateOnByte: {},"
                                    + " readLimitOnMsg: {}, readLimitOnByte: {}",
                            replicatorId,
                            rateLimiter.getDispatchRateOnMsg(),
                            rateLimiter.getDispatchRateOnByte(),
                            readLimitOnMsg,
                            readLimitOnByte);
                }
                diagnostics.setWaitingForDispatchRate(true);
                return new ReadLimits(-1, -1);
            }
            // use given permits if no rate limit configured, otherwise limit to returned rate limiter permits
            readLimitOnMsg = readLimitOnMsg == -1 ? permits : Math.min(permits, readLimitOnMsg);
            // use maxReadSizeBytes if no rate limit configured, otherwise limit to returned rate limiter permits
            readLimitOnByte = readLimitOnByte == -1 ? maxReadSizeBytes : Math.min(maxReadSizeBytes, readLimitOnByte);
        } else {
            readLimitOnMsg = permits;
            readLimitOnByte = maxReadSizeBytes;
        }

        // Limit messages by the adaptive batch size and the current dynamic maximum.
        int maxReadBatchSize = Math.min(readBatchSize, getMaxReadBatchSize());
        readLimitOnMsg = Math.min(readLimitOnMsg, maxReadBatchSize);

        diagnostics.setWaitingForDispatchRate(false);
        return new ReadLimits((int) readLimitOnMsg, readLimitOnByte);
    }

    public void disconnectIfNoTrafficAndBacklog() {
        // Disabled the feature.
        int threshold = brokerService.getPulsar().getConfig().getBrokerReplicationInactiveThresholdSeconds();
        if (threshold <= 0) {
            return;
        }
        // Has backlog.
        long backlog = getNumberOfEntriesInBacklog();
        if (backlog > 0) {
            return;
        }
        // Already disconnected.
        if (state != Started) {
            return;
        }

        // Disconnect if no backlog and no traffic for a long time.
        if (System.currentTimeMillis() - latestPublishTime > threshold * 1000L) {
            log.info("Disconnecting replication producers since no producer is active for a long time."
                    + " brokerReplicationInactiveThresholdSeconds: {}", threshold);
            disconnect();
        }
    }

    protected void readMoreEntries() {
        if (state.equals(Terminated) || state.equals(Terminating)) {
            return;
        }
        InFlightTask newInFlightTask = null;
        long readGeneration = 0;
        ReadLimits readLimits = null;
        synchronized (inFlightTasks) {
            if (hasPendingRead()) {
                log.debug("Skip the reading because there is a pending read task");
            } else if (waitForCursorRewindingRefCnf > 0) {
                log.debug("Skip the reading due to new detected schema");
            } else if (state != Started && state != Disconnected) {
                // A disconnected replicator does read, because readEntriesComplete starts the producer again.
                log.debug("Skip the reading because producer has not started");
            } else {
                int permits = getPermitsIfNoPendingRead();
                if (permits > 0) {
                    if (!isWritable()) {
                        log.debug("Throttling replication traffic to a single message permit because producer is not "
                                + "writable");
                        // Minimize the read size if the producer is disconnected or the window is already full.
                        permits = 1;
                    }

                    readLimits = getReadLimits(permits);
                    if (readLimits.isReadable()) {
                        newInFlightTask = createOrRecycleInFlightTaskIntoQueue(cursor.getReadPosition(),
                                readLimits.messages);
                        readGeneration = newInFlightTask.generation;
                    } else {
                        // no rate limiter permits from rate limit
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Throttling replication traffic. Messages To Read {}, Bytes To Read {}",
                                    replicatorId, readLimits.messages, readLimits.bytes);
                        }
                    }
                }
            }
        }
        if (newInFlightTask == null) {
            // no permits from rate limit
            if (log.isDebugEnabled()) {
                log.debug("[{}] Not scheduling read due to pending read or no permits.", replicatorId);
            }
            if (!hasPendingRead()) {
                topic.getBrokerService().executor().schedule(
                        () -> readMoreEntries(), MESSAGE_RATE_BACKOFF_MS, TimeUnit.MILLISECONDS);
            }
            return;
        }
        if (log.isDebugEnabled()) {
            log.debug("[{}] Schedule read of {} messages or {} bytes", replicatorId,
                    newInFlightTask.readingEntries, readLimits.bytes);
        }
        diagnostics.readRequested();
        try {
            cursor.asyncReadEntriesOrWait(newInFlightTask.readingEntries, readLimits.bytes, this,
                    newInFlightTask, topic.getMaxReadPosition());
        } catch (Throwable error) {
            Throwable cause = failureCause(error);
            synchronized (inFlightTasks) {
                // A callback can complete this batch and recycle its task before submission returns.
                if (newInFlightTask.generation != readGeneration || newInFlightTask.entries != null) {
                    return;
                }
                completeFailedReadTask(newInFlightTask, cause);
            }
            handleReadFailure(ManagedLedgerException.getManagedLedgerException(cause), newInFlightTask);
        }
    }

    @Override
    public void readEntriesStarted(Object ctx) {
        diagnostics.readStarted();
    }

    @Override
    public void readEntriesComplete(List<Entry> entries, Object ctx) {
        diagnostics.readCompleted();
        if (log.isDebugEnabled()) {
            log.debug("[{}] Read entries complete of {} messages", replicatorId, entries.size());
        }
        InFlightTask inFlightTask = (InFlightTask) ctx;

        latestPublishTime = System.currentTimeMillis();
        // The read result must be discarded because the replicator is terminating or the cursor was
        // rewound while this read was in flight (e.g. after a failed publish or a schema change).
        if (state == State.Terminated || state == State.Terminating
                || inFlightTask.isSkipReadResultDueToCursorRewind()) {
            for (Entry entry : entries) {
                entry.release();
            }
            boolean resumeReads = state != State.Terminated && state != State.Terminating;
            // Hold the inFlightTasks lock (the same lock doRewindCursor() and readMoreEntries()'s
            // read-scheduling path use) so completing the task and rewinding the cursor here are atomic with
            // respect to readMoreEntries(), which reads both the free read slot and the cursor read position
            // under that lock; otherwise a concurrent read could observe the freed slot but the stale
            // (advanced) read position.
            synchronized (inFlightTasks) {
                if (resumeReads) {
                    // The discarded read already advanced the cursor read position past these still-unacked
                    // messages (ManagedCursor advances the read position when a read completes), which
                    // overwrites the earlier doRewindCursor(). Rewind again so the messages are re-read;
                    // otherwise they stay stranded behind the read position and the backlog never drains.
                    // rewind() resets the read position to the mark-delete position, so only unacked
                    // messages are re-read; entries already acknowledged (replicated) are skipped on the
                    // re-read. This makes the recovery at-least-once, with duplicates bounded to the
                    // messages that were in flight when the rewind happened.
                    cursor.rewind();
                }
                // Complete the task with an empty result so it releases its permit and no longer counts
                // as a pending cursor read. Without this, a pending read that could not be cancelled
                // (cursor.cancelPendingReadRequest() returns false for an already-dispatched read, which
                // is the common case when there is a backlog) would stay entries == null forever, keeping
                // hasPendingRead() permanently true and stalling replication.
                if (inFlightTask.getEntries() == null) {
                    inFlightTask.setEntries(Collections.emptyList());
                }
            }
            if (resumeReads) {
                // Resume reading on the broker executor rather than calling readMoreEntries() directly:
                // cursor reads can complete inline (cache hit), so a direct call risks deep
                // readEntriesComplete -> readMoreEntries recursion (StackOverflowError), the same hazard
                // PersistentDispatcherMultipleConsumers.readMoreEntriesAsync() guards against.
                topic.getBrokerService().executor().execute(this::readMoreEntries);
            }
            return;
        }

        // Retry to trigger read completes if it is not started.
        Runnable retryReplicateEntries = () -> {
            long estimatedTimeStampProducerConnected = this.estimatedTimeStampProducerConnected;
            long delayMillis;
            if (estimatedTimeStampProducerConnected > System.currentTimeMillis()) {
                delayMillis = (estimatedTimeStampProducerConnected - System.currentTimeMillis()) + 100;
            } else {
                delayMillis = 100;
            }
            cursor.scheduleReadCallback(() -> readEntriesComplete(entries, ctx), delayMillis, TimeUnit.MILLISECONDS);
        };

        // Retry.
        if (state == Disconnecting ||  state == Starting) {
            retryReplicateEntries.run();
            return;
        }
        // Start producer and retry.
        if (state == Disconnected) {
            startProducer();
            retryReplicateEntries.run();
            return;
        }

        // After set entries, the next reading can be start.
        inFlightTask.setEntries(entries);

        // After the replicator starts, the speed will be gradually increased.
        int maxReadBatchSize = getMaxReadBatchSize();
        if (readBatchSize < maxReadBatchSize) {
            int newReadBatchSize = Math.min(readBatchSize * 2, maxReadBatchSize);
            if (log.isDebugEnabled()) {
                log.debug("[{}] Increasing read batch size from {} to {}", replicatorId, readBatchSize,
                        newReadBatchSize);
            }

            readBatchSize = newReadBatchSize;
        }

        readFailureBackoff.reduceToHalf();

        boolean atLeastOneMessageSentForReplication = replicateEntries(entries, inFlightTask);

        if (atLeastOneMessageSentForReplication && !isWritable() && getInflightMessagesCount() > 0) {
            // Don't read any more entries until the current pending entries are persisted
            if (log.isDebugEnabled()) {
                log.debug("[{}] Pausing replication traffic. at-least-one: {} is-writable: {}", replicatorId,
                        atLeastOneMessageSentForReplication, isWritable());
            }
        } else {
            readMoreEntries();
        }
    }

    protected abstract boolean replicateEntries(List<Entry> entries, InFlightTask inFlightTask);

    protected CompletableFuture<SchemaInfo> getSchemaInfo(MessageImpl msg) {
        try {
            if (msg.getSchemaVersion() == null || msg.getSchemaVersion().length == 0) {
                return CompletableFuture.completedFuture(null);
            }
            return client.getSchemaProviderLoadingCache().get(localSchemaTopicName)
                    .getSchemaByVersion(msg.getSchemaVersion());
        } catch (ExecutionException | RuntimeException | ExecutionError e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    public void updateCursorState() {
        if (isConnected()) {
            cursor.setActive();
        } else {
            cursor.setInactive();
        }
    }

    protected static final class ProducerSendCallback implements SendCallback {
        private PersistentReplicator replicator;
        private Entry entry;
        private MessageImpl msg;
        private InFlightTask inFlightTask;

        @Override
        public void sendComplete(Throwable exception, OpSendMsgStats opSendMsgStats) {
            if (exception != null && !(exception instanceof PulsarClientException.InvalidMessageException)) {
                replicator.recordPublishFailure(exception);
                ProducerImpl producer = replicator.producer;
                log.error("[{}] Error producing on remote broker， in-flight messages: {}, producer pending queue size:"
                        + " {}",
                        replicator.replicatorId, replicator.inFlightTasks,
                        producer == null ? 0 : producer.getPendingQueueSize(), exception);
                // cursor should be rewound since it was incremented when readMoreEntries
                replicator.beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding.Failed_Publishing);
                replicator.doRewindCursor(false);
                // The failed send has completed from the producer queue perspective. The cursor rewind
                // makes the entry readable again, so this in-flight task must release its permit.
                inFlightTask.incCompletedEntries();
            } else {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Message persisted on remote broker", replicator.replicatorId, exception);
                }
                inFlightTask.incCompletedEntries();
                replicator.diagnostics.sendCompleted(exception == null);
                replicator.cursor.asyncDelete(entry.getPosition(), replicator, entry.getPosition());
            }
            entry.release();

            // In general, we schedule a new batch read operation when the occupied queue size gets smaller than half
            // the max size, unless another read operation is already in progress.
            // If the producer is not currently writable (disconnected or TCP window full), we want to defer the reads
            // until we have emptied the whole queue, and at that point we will read a batch of 1 single message if the
            // producer is still not "writable".
            int permits = replicator.getPermitsIfNoPendingRead();
            if (replicator.producerQueueSize - permits < replicator.producerQueueThreshold) {
                if (replicator.producerQueueSize == permits || replicator.isWritable()) {
                    replicator.readMoreEntries();
                } else {
                    if (log.isDebugEnabled()) {
                        log.debug("[{}] Not resuming reads. pending: {} is-writable: {}",
                                replicator.replicatorId, replicator.producerQueueSize - permits,
                                replicator.isWritable());
                    }
                }
            }

            recycle();
        }

        private final Handle<ProducerSendCallback> recyclerHandle;

        private ProducerSendCallback(Handle<ProducerSendCallback> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        static ProducerSendCallback create(PersistentReplicator replicator, Entry entry, MessageImpl msg,
                                           InFlightTask inFlightTask) {
            ProducerSendCallback sendCallback = RECYCLER.get();
            sendCallback.replicator = replicator;
            sendCallback.entry = entry;
            sendCallback.msg = msg;
            sendCallback.inFlightTask = inFlightTask;
            return sendCallback;
        }

        private void recycle() {
            inFlightTask = null;
            replicator = null;
            entry = null; //already released and recycled on sendComplete
            if (msg != null) {
                msg.recycle();
                msg = null;
            }
            recyclerHandle.recycle(this);
        }

        private static final Recycler<ProducerSendCallback> RECYCLER = new Recycler<ProducerSendCallback>() {
            @Override
            protected ProducerSendCallback newObject(Handle<ProducerSendCallback> handle) {
                return new ProducerSendCallback(handle);
            }
        };

        @Override
        public void addCallback(MessageImpl<?> msg, SendCallback scb) {
            // noop
        }

        @Override
        public SendCallback getNextSendCallback() {
            return null;
        }

        @Override
        public MessageImpl<?> getNextMessage() {
            return null;
        }

        @Override
        public CompletableFuture<MessageId> getFuture() {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        synchronized (inFlightTasks) {
            completeFailedReadTask(ctx, exception);
        }
        handleReadFailure(exception, ctx);
    }

    private void handleReadFailure(ManagedLedgerException exception, Object ctx) {
        if (state == Terminating || state == Terminated) {
            log.info("[{}] Replicator was terminated while reading entries."
                            + " Stop reading. Replicator state: {}",
                    replicatorId, STATE_UPDATER.get(this));
            return;
        }

        // Reduce read batch size to avoid flooding bookies with retries
        readBatchSize = brokerService.pulsar().getConfiguration().getDispatcherMinReadBatchSize();

        long waitTimeMillis = readFailureBackoff.next();

        if (exception instanceof CursorAlreadyClosedException) {
            log.warn("[{}] Error reading entries because replicator is"
                            + " already deleted and cursor is already closed {}, ({})",
                    replicatorId, ctx, exception.getMessage(), exception);
            // replicator is already deleted and cursor is already closed so, producer should also be disconnected.
            terminate();
            return;
        } else if (!(exception instanceof TooManyRequestsException)) {
            log.error("[{}] Error reading entries at {}. Retrying to read in {}s. ({})",
                    replicatorId, ctx, waitTimeMillis / 1000.0, exception.getMessage(), exception);
        } else {
            log.debug("[{}] Throttled by bookies while reading at {}. Retrying to read in {}s. ({})",
                    replicatorId, ctx, waitTimeMillis / 1000.0, exception.getMessage(),
                    exception);
        }

        brokerService.executor().schedule(this::readMoreEntries, waitTimeMillis, TimeUnit.MILLISECONDS);
    }

    private void completeFailedReadTask(Object ctx, Throwable exception) {
        if (!(ctx instanceof InFlightTask)) {
            log.error("[{}] Unexpected read entries failed context {}", replicatorId, ctx);
            return;
        }

        InFlightTask inFlightTask = (InFlightTask) ctx;
        if (inFlightTask.entries == null) {
            if (inFlightTask.isSkipReadResultDueToCursorRewind() && state != Terminated && state != Terminating) {
                // A read can move the read position to the next ledger and then fail, which overwrites the rewind.
                cursor.rewind();
            }
            inFlightTask.readFailureMessage = diagnostics.readFailed(inFlightTask.readPos, exception);
            inFlightTask.setEntries(Collections.emptyList());
        } else {
            log.error("[{}] Unexpected completed in-flight task in read entries failed callback. inFlightTask={}",
                    replicatorId, inFlightTask);
        }
    }

    public CompletableFuture<Void> clearBacklog() {
        CompletableFuture<Void> future = new CompletableFuture<>();

        if (log.isDebugEnabled()) {
            log.debug("[{}] Backlog size before clearing: {}", replicatorId,
                    cursor.getNumberOfEntriesInBacklog(false));
        }

        cursor.asyncClearBacklog(new ClearBacklogCallback() {
            @Override
            public void clearBacklogComplete(Object ctx) {
                if (log.isDebugEnabled()) {
                    log.debug("[{}] Backlog size after clearing: {}", replicatorId,
                            cursor.getNumberOfEntriesInBacklog(false));
                }
                future.complete(null);
            }

            @Override
            public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                log.error("[{}] Failed to clear backlog", replicatorId, exception);
                future.completeExceptionally(exception);
            }
        }, null);

        return future;
    }

    public CompletableFuture<Void> skipMessages(int numMessagesToSkip) {
        CompletableFuture<Void> future = new CompletableFuture<>();

        if (log.isDebugEnabled()) {
            log.debug("[{}] Skipping {} messages, current backlog {}", replicatorId,
                    numMessagesToSkip, cursor.getNumberOfEntriesInBacklog(false));
        }
        cursor.asyncSkipEntries(numMessagesToSkip, IndividualDeletedEntries.Exclude,
                new AsyncCallbacks.SkipEntriesCallback() {
                    @Override
                    public void skipEntriesComplete(Object ctx) {
                        if (log.isDebugEnabled()) {
                            log.debug("[{}] Skipped {} messages, new backlog {}", replicatorId,
                                    numMessagesToSkip, cursor.getNumberOfEntriesInBacklog(false));
                        }
                        future.complete(null);
                    }

                    @Override
                    public void skipEntriesFailed(ManagedLedgerException exception, Object ctx) {
                        log.error("[{}] Failed to skip {} messages", replicatorId,
                                numMessagesToSkip, exception);
                        future.completeExceptionally(exception);
                    }
                }, null);

        return future;
    }

    public CompletableFuture<Entry> peekNthMessage(int messagePosition) {
        CompletableFuture<Entry> future = new CompletableFuture<>();

        if (log.isDebugEnabled()) {
            log.debug("[{}] Getting message at position {}", replicatorId,
                    messagePosition);
        }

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
                return String.format("Replication [%s] peek Nth message",
                        PersistentReplicator.this.producer.getProducerName());
            }
        }, null);

        return future;
    }

    @Override
    public void deleteComplete(Object ctx) {
        if (log.isDebugEnabled()) {
            log.debug("[{}] Deleted message at {}", replicatorId, ctx);
        }
    }

    @Override
    public void deleteFailed(ManagedLedgerException exception, Object ctx) {
        log.error("[{}] Failed to delete message at {}: {}", replicatorId, ctx,
                exception.getMessage(), exception);
        if (exception instanceof CursorAlreadyClosedException) {
            log.warn("[{}] Asynchronous ack failure because replicator is already deleted and cursor is already"
                            + " closed {}, ({})", replicatorId, ctx, exception.getMessage(), exception);
            // replicator is already deleted and cursor is already closed so, producer should also be disconnected.
            terminate();
            return;
        }
        if (ctx instanceof Position) {
            Position deletedEntry = (Position) ctx;
            if (deletedEntry.compareTo(cursor.getMarkDeletedPosition()) > 0) {
                brokerService.getPulsar().getExecutor().schedule(
                        () -> cursor.asyncDelete(deletedEntry, this, deletedEntry), 10,
                        TimeUnit.SECONDS);
            }
        }
    }

    public void updateRates() {
        msgOut.calculateRate();
        msgExpired.calculateRate();
        expiryMonitor.updateRates();

        stats.msgRateOut = msgOut.getRate();
        stats.msgThroughputOut = msgOut.getValueRate();
        stats.msgRateExpired = msgExpired.getRate() + expiryMonitor.getMessageExpiryRate();
    }

    /** Carries an action authored by the local broker while preserving the reported exception type. */
    protected static final class TargetMetadataFailure extends CompletionException {
        final String action;

        TargetMetadataFailure(String action, Throwable cause) {
            super(cause);
            this.action = action;
        }
    }

    @Override
    protected void producerStartFailed(Throwable error, boolean preparingTopic) {
        diagnostics.producerStartFailed(error, preparingTopic);
    }

    protected final void recordSendStarted() {
        diagnostics.sendStarted();
    }

    protected void recordPublishFailure(Throwable error) {
        diagnostics.publishFailed(error);
    }

    private static Throwable failureCause(Throwable error) {
        return Objects.requireNonNullElse(FutureUtil.unwrapCompletionException(error), error);
    }

    void entryPersisted(Position position) {
        diagnostics.entryPersisted(position);
    }

    ReplicatorInternalStats internalStats() {
        return diagnostics.internalStats();
    }

    void updateReplicationDiagnostics(ReplicatorStatsImpl row) {
        diagnostics.updateStats(row);
    }

    public ReplicatorStatsImpl computeStats() {
        stats.replicationBacklog = cursor.getNumberOfEntriesInBacklog(false);
        stats.connected = isConnected();
        stats.replicationDelayInSeconds = TimeUnit.MILLISECONDS.toSeconds(getReplicationDelayMs());

        ProducerImpl producer = this.producer;
        if (producer != null) {
            stats.outboundConnection = producer.getConnectionId();
            stats.outboundConnectedSince = producer.getConnectedSince();
        } else {
            stats.outboundConnection = null;
            stats.outboundConnectedSince = null;
        }

        return stats;
    }

    public void updateMessageTTL(int messageTTLInSeconds) {
        this.messageTTLInSeconds = messageTTLInSeconds;
    }

    @Override
    public boolean expireMessages(int messageTTLInSeconds) {
        long backlog = cursor.getNumberOfEntriesInBacklog(false);
        if ((backlog == 0) || (backlog < MINIMUM_BACKLOG_FOR_EXPIRY_CHECK
                        && !topic.isOldestMessageExpired(cursor, messageTTLInSeconds))) {
            // don't do anything for almost caught-up connected subscriptions
            return false;
        }

        return expiryMonitor.expireMessages(messageTTLInSeconds);
    }

    @Override
    public CompletableFuture<Boolean> expireMessagesAsync(int messageTTLInSeconds) {
        long backlog = cursor.getNumberOfEntriesInBacklog(false);
        if (backlog == 0) {
            return CompletableFuture.completedFuture(false);
        } else if (backlog < MINIMUM_BACKLOG_FOR_EXPIRY_CHECK) {
            return topic.isOldestMessageExpiredAsync(cursor, messageTTLInSeconds).thenCompose(oldestMsgExpired -> {
                if (oldestMsgExpired) {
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
        return expiryMonitor.expireMessages(position);
    }

    @Override
    public Optional<DispatchRateLimiter> getRateLimiter() {
        return dispatchRateLimiter;
    }

    @Override
    public void initializeDispatchRateLimiterIfNeeded() {
        synchronized (dispatchRateLimiterLock) {
            if (!dispatchRateLimiter.isPresent()
                    && DispatchRateLimiter.isDispatchRateEnabled(topic.getReplicatorDispatchRate())) {
                this.dispatchRateLimiter = Optional.of(
                        topic.getBrokerService().getDispatchRateLimiterFactory()
                                .createReplicatorDispatchRateLimiter(topic, Codec.decode(cursor.getName())));
            }
        }
    }

    @Override
    public void updateRateLimiter() {
        initializeDispatchRateLimiterIfNeeded();
        dispatchRateLimiter.ifPresent(DispatchRateLimiter::updateDispatchRate);
    }

    protected void checkReplicatedSubscriptionMarker(Position position, MessageImpl<?> msg, ByteBuf payload) {
        if (!msg.getMessageBuilder().hasMarkerType()) {
            // No marker is defined
            return;
        }

        int markerType = msg.getMessageBuilder().getMarkerType();

        if (!(msg.getMessageBuilder().hasReplicatedFrom()
                && remoteCluster.equals(msg.getMessageBuilder().getReplicatedFrom()))) {
            // Only consider markers that are coming from the same cluster that this
            // replicator instance is assigned to.
            // All the replicators will see all the markers, but we need to only process
            // it once.
            return;
        }

        switch (markerType) {
        case MarkerType.REPLICATED_SUBSCRIPTION_SNAPSHOT_REQUEST_VALUE:
        case MarkerType.REPLICATED_SUBSCRIPTION_SNAPSHOT_RESPONSE_VALUE:
        case MarkerType.REPLICATED_SUBSCRIPTION_UPDATE_VALUE:
            try {
                topic.receivedReplicatedSubscriptionMarker(position, markerType, payload);
            } catch (RuntimeException e) {
                // The caller discards this marker in any case. Retrying it would block the replication.
                log.error("[{}] Skipping a replicated subscription marker at {} that can't be handled: {}",
                        replicatorId, position, e.getMessage(), e);
            }
            break;

        default:
            // Do nothing
        }
    }

    @Override
    protected void doReleaseResources() {
        dispatchRateLimiter.ifPresent(DispatchRateLimiter::close);
    }

    private static final Logger log = LoggerFactory.getLogger(PersistentReplicator.class);

    public ManagedCursor getCursor() {
        return cursor;
    }

    @Data
    protected static class InFlightTask {
        Position readPos;
        int readingEntries;
        volatile List<Entry> entries;
        volatile int completedEntries;
        volatile String readFailureMessage;
        long generation;
        volatile boolean skipReadResultDueToCursorRewind;
        final String replicatorId;

        public synchronized void incCompletedEntries() {
            if (!CollectionUtils.isEmpty(entries) && completedEntries < entries.size()) {
                completedEntries++;
            } else {
                log.error("Unexpected calling of increase completed entries. {}", this.toString());
            }
        }

        synchronized void recycle(Position readStart, int readingEntries) {
            this.readPos = readStart;
            this.readingEntries = readingEntries;
            this.entries = null;
            this.completedEntries = 0;
            this.readFailureMessage = null;
            generation++;
            this.skipReadResultDueToCursorRewind = false;
        }

        public InFlightTask(Position readPos, int readingEntries, String replicatorId) {
            this.readPos = readPos;
            this.readingEntries = readingEntries;
            this.replicatorId = replicatorId;
        }

        public boolean isDone() {
            if (entries == null) {
                return false;
            }
            if (entries != null && entries.isEmpty()) {
                return true;
            }
            return completedEntries >= entries.size();
        }

        @Override
        public String toString() {
            return "Replicator InFlightTask "
                + "{replicatorId=" + replicatorId
                + ", readPos=" + readPos
                + ", readingEntries=" + readingEntries
                + ", readoutEntries=" + (entries == null ? "-1" : entries.size())
                + ", completedEntries=" + completedEntries
                + ", skipReadResultDueToCursorRewound=" + skipReadResultDueToCursorRewind
                + "}";
        }
    }

    @VisibleForTesting
    InFlightTask createOrRecycleInFlightTaskIntoQueue(Position readPos, int readingEntries) {
        synchronized (inFlightTasks) {
            // Reuse projects that has done.
            if (!inFlightTasks.isEmpty()) {
                InFlightTask first = inFlightTasks.peek();
                if (first.isDone()) {
                    // Remove from the first index, and add to the latest index.
                    inFlightTasks.poll();
                    first.recycle(readPos, readingEntries);
                    inFlightTasks.add(first);
                    return first;
                }
            }
            // New project if nothing can be reused.
            InFlightTask task = new InFlightTask(readPos, readingEntries, replicatorId);
            inFlightTasks.add(task);
            return task;
        }
    }

    protected int getPermitsIfNoPendingRead() {
        synchronized (inFlightTasks) {
            for (InFlightTask task : inFlightTasks) {
                boolean hasPendingCursorRead = task.readPos != null && task.entries == null;
                if (hasPendingCursorRead) {
                    // Skip the current reading if there is a pending cursor reading.
                    return 0;
                }
            }
            return producerQueueSize - getInflightMessagesCount();
        }
    }

    protected int getInflightMessagesCount() {
        int inFlight = 0;
        synchronized (inFlightTasks) {
            for (InFlightTask task : inFlightTasks) {
                if (task.isDone()) {
                    continue;
                }
                if (task.entries == null) {
                    inFlight += task.readingEntries;
                    continue;
                }
                inFlight += Math.max(task.entries.size() - task.completedEntries, 0);
            }
        }
        return inFlight;
    }

    protected CompletableFuture<Void> beforeDisconnect() {
        // Ensure no in-flight task.
        synchronized (inFlightTasks) {
            for (PersistentReplicator.InFlightTask task : inFlightTasks) {
                if (!task.isDone() && task.readPos.compareTo(cursor.getManagedLedger().getLastConfirmedEntry()) < 0) {
                    return CompletableFuture.failedFuture(new BrokerServiceException
                            .TopicBusyException("Cannot close a replicator with backlog"));
                }
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    protected void beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding reason) {
        synchronized (inFlightTasks) {
            boolean hasCanceledPendingRead = cursor.cancelPendingReadRequest();
            reasonOfWaitForCursorRewinding = reason;
            waitForCursorRewindingRefCnf += 1;
            cancelPendingReadTasks(hasCanceledPendingRead);
        }
    }

    /**
     * Rewinds the cursor like {@link #doRewindCursor(boolean)}, but keeps reads paused until the read failure
     * backoff elapses, so a persistent failure, such as a failing schema lookup, does not turn into a busy retry
     * loop. The rewinding reference taken by {@link #beforeTerminateOrCursorRewinding} is released by the retry.
     */
    protected void doRewindCursorAndDelayReadRetry() {
        long waitTimeMillis;
        synchronized (inFlightTasks) {
            cursor.rewind();
            waitTimeMillis = readFailureBackoff.next();
        }
        try {
            brokerService.executor().schedule(() -> {
                synchronized (inFlightTasks) {
                    waitForCursorRewindingRefCnf -= 1;
                    reasonOfWaitForCursorRewinding = null;
                }
                readMoreEntries();
            }, waitTimeMillis, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // The executor rejects tasks only when the broker shuts down, so the reads stay paused. The caller must
            // still be able to release its entries.
            log.warn("[{}] Failed to schedule the read retry", replicatorId, e);
        }
    }

    protected void doRewindCursor(boolean triggerReadMoreEntries) {
        synchronized (inFlightTasks) {
            cursor.rewind();
            waitForCursorRewindingRefCnf -= 1;
            reasonOfWaitForCursorRewinding = null;
        }
        if (triggerReadMoreEntries) {
            readMoreEntries();
        }
    }

    private void cancelPendingReadTasks(boolean canceledPendingRead) {
        InFlightTask readingTask = null;
        synchronized (inFlightTasks) {
            for (InFlightTask task : inFlightTasks) {
                task.setSkipReadResultDueToCursorRewind(true);
                if (task.entries == null) {
                    if (readingTask != null) {
                        log.error("Unexpected state because there are more than one tasks' state is pending read. {}",
                            inFlightTasks);
                    }
                    readingTask = task;
                }
            }
            // Correct state to avoid a replicate stuck because a pending reading task occupies permits.
            // There is at most one reading task.
            // The task will never receive a read completed callback if cancel pending reading successfully.
            if (canceledPendingRead && readingTask != null) {
                readingTask.setEntries(Collections.emptyList());
            }
        }
    }

    @Override
    public void beforeTerminate() {
        beforeTerminateOrCursorRewinding(ReasonOfWaitForCursorRewinding.Terminating);
    }

    protected boolean hasPendingRead() {
        synchronized (inFlightTasks) {
            for (InFlightTask task : inFlightTasks) {
                // The purpose of calling "getReadPos" instead of calling "readPos" is to make the test
                // "testReplicationTaskStoppedAfterTopicClosed" can counter the calling times of "readMoreEntries".
                if (task.getReadPos() != null && task.entries == null) {
                    // Skip the current reading if there is a pending cursor reading.
                    return true;
                }
            }
        }
        return false;
    }

    @VisibleForTesting
    String getReplicatorId() {
        return  replicatorId;
    }

    /** Diagnostic history follows the replicator across producer reconnects. */
    private final class ReplicationDiagnostics {
        private static final long HEALTH_WINDOW_MS = TimeUnit.MINUTES.toMillis(1);
        private static final ReplicatorHealth HEALTHY = new ReplicatorHealth(true, null);
        private final long createdAt = System.currentTimeMillis();
        private volatile long pendingSince;
        private volatile long lastCursorReadStartedAt;
        private volatile long lastSendStartedAt;
        private volatile long lastReplicationSucceededAt;
        private volatile long lastAcknowledgedAt;
        private volatile Failure lastProducerStartFailure;
        private volatile Failure lastReadFailure;
        private volatile Failure lastPublishFailure;
        private volatile ProducerRetry lastProducerRetry;
        private volatile ReplicatorHealth startupFailureHealth;
        private volatile ReplicatorHealth retryingReadHealth;
        private volatile boolean waitingForDispatchRate;

        private ReplicationDiagnostics() {
            if (cursor.getNumberOfEntriesInBacklog(true) > 0) {
                pendingSince = createdAt;
            }
        }

        private void producerStarted(ProducerImpl<?> current) {
            startupFailureHealth = null;
            if (current instanceof GeoReplicationProducerImpl geo) {
                geo.setRetryListener((reason, position) -> {
                    if (producer == geo) {
                        lastProducerRetry = new ProducerRetry(System.currentTimeMillis(), reason, position);
                    }
                });
            }
        }

        private void setWaitingForDispatchRate(boolean waiting) {
            if (waiting && pendingSince == 0 && cursor.getNumberOfEntriesInBacklog(true) > 0) {
                pendingSince = System.currentTimeMillis();
            }
            waitingForDispatchRate = waiting;
        }

        private void readRequested() {
            lastCursorReadStartedAt = 0;
        }

        private void readStarted() {
            long now = System.currentTimeMillis();
            lastCursorReadStartedAt = now;
            // A publish may race insertion of a newly constructed replicator into the topic's map.
            if (pendingSince == 0) {
                pendingSince = now;
            }
        }

        private void readCompleted() {
            retryingReadHealth = null;
        }

        /** Records the failure and returns the error text for the in-flight batch. */
        private String readFailed(Position readPos, Throwable cause) {
            String type = cause.getClass().getSimpleName();
            String detail = cause.getMessage();
            boolean noDetail = detail == null || detail.isBlank();
            String summary = noDetail ? type + " (no exception message)" : type;
            String message = noDetail ? summary : type + ": " + detail;
            if (readPos != null) {
                message = "readPos=" + readPos + " " + message;
            }
            long timestamp = System.currentTimeMillis();
            lastReadFailure = new Failure(timestamp, message);
            String batch = readPos == null ? "a batch" : "the batch starting at " + readPos;
            retryingReadHealth = new ReplicatorHealth(false, "Retrying the source cursor read for " + batch
                    + " after " + summary + ". Check lastReadFailure in stats-internal and the source broker log at "
                    + timestamp + ".");
            return Objects.requireNonNullElse(detail, type);
        }

        private void sendStarted() {
            lastSendStartedAt = System.currentTimeMillis();
        }

        private void sendCompleted(boolean acknowledged) {
            long now = System.currentTimeMillis();
            lastReplicationSucceededAt = now;
            // Skipping an invalid message requests a cursor delete without a target ACK.
            if (acknowledged) {
                lastAcknowledgedAt = now;
            }
        }

        private void producerStartFailed(Throwable error, boolean preparingTopic) {
            Throwable cause = failureCause(error);
            String action;
            if (error instanceof TargetMetadataFailure metadataFailure) {
                action = metadataFailure.action;
            } else if (preparingTopic && cause instanceof PulsarClientException.AuthorizationException) {
                action = "Topic preparation was denied. Verify the replication credentials "
                        + "and topic metadata permissions.";
            } else if (preparingTopic) {
                action = "Topic preparation failed. Check both clusters' topic metadata, "
                        + "partition counts and Admin URLs.";
            } else if (cause instanceof PulsarClientException.AuthorizationException) {
                action = "Producer creation was denied. Check the replication identity's "
                        + "publish permission on the target.";
            } else {
                action = "Producer creation failed. Check the target broker connection and replication credentials.";
            }
            lastProducerStartFailure = new Failure(System.currentTimeMillis(), cause.getClass().getSimpleName()
                    + ": " + action);
            startupFailureHealth = new ReplicatorHealth(false, action + " See lastProducerStartFailure "
                    + "in stats-internal and the source broker log at its timestamp.");
        }

        private void publishFailed(Throwable error) {
            Throwable cause = failureCause(error);
            if (!(cause instanceof PulsarClientException.InvalidMessageException)) {
                lastPublishFailure = new Failure(System.currentTimeMillis(), cause.getClass().getSimpleName());
            }
        }

        private void entryPersisted(Position position) {
            // The first entry after the mark starts a new observation window even after a long idle period.
            Position mark = cursor.getMarkDeletedPosition();
            if (mark != null && position.compareTo(mark) > 0 && (pendingSince == 0
                    || (position.getLedgerId() == mark.getLedgerId() && position.getEntryId() == mark.getEntryId() + 1)
                    || (position.getEntryId() == 0 && cursor.getManagedLedger().getPreviousPosition(position)
                            .compareTo(mark) <= 0))) {
                pendingSince = System.currentTimeMillis();
            }
        }

        private ReplicatorInternalStats internalStats() {
            var current = producer;
            var geo = current instanceof GeoReplicationProducerImpl p ? p : null;
            Integer queueSize = geo == null ? null : geo.getPendingEntryCount();
            Boolean compatible = geo == null ? null : geo.getSendingMessageSchemaCompatible();
            List<ReadTask> tasks = new ArrayList<>();
            synchronized (inFlightTasks) {
                for (InFlightTask task : inFlightTasks) {
                    if (!task.isDone()) {
                        tasks.add(new ReadTask(Objects.toString(task.readPos, null), task.readingEntries,
                                task.entries == null ? null : task.entries.size(), task.completedEntries,
                                task.skipReadResultDueToCursorRewind, task.readFailureMessage));
                    }
                }
            }
            return new ReplicatorInternalStats(queueSize, producerQueueSize, compatible,
                    lastProducerStartFailure, lastReadFailure, lastPublishFailure, lastProducerRetry, tasks);
        }

        private void updateStats(ReplicatorStatsImpl row) {
            State lifecycle = state;
            var current = producer;
            var geo = current instanceof GeoReplicationProducerImpl p ? p : null;
            row.replicatorState = lifecycle.name().toUpperCase(Locale.ROOT);
            row.producerState = geo == null ? null : geo.getReplicationProducerState();
            long read = lastCursorReadStartedAt;
            row.lastCursorReadStartedAt = read != 0 && cursor.hasMoreEntries()
                    && cursor.getReadPosition().compareTo(topic.getMaxReadPosition()) <= 0 ? read : null;
            long send = lastSendStartedAt;
            row.lastSendStartedAt = send == 0 ? null : send;
            long success = lastReplicationSucceededAt;
            row.lastReplicationSucceededAt = success == 0 ? null : success;
            row.replicatorHealth = health(row, lifecycle, geo);
        }

        private ReplicatorHealth health(ReplicatorStatsImpl row, State lifecycle, GeoReplicationProducerImpl geo) {
            if (lifecycle == Terminated || lifecycle == Terminating) {
                return null;
            }
            ReplicatorHealth startup = startupFailureHealth;
            if (startup != null) {
                return startup;
            }
            int queueSize = geo == null ? 0 : geo.getPendingQueueSize();
            if (row.replicationBacklog == 0 && queueSize == 0) {
                return HEALTHY;
            }
            long cutoff = System.currentTimeMillis() - HEALTH_WINDOW_MS;
            long markAdvanced = cursor.getLastMarkDeleteAdvancedAt();
            if (lastAcknowledgedAt >= cutoff || (markAdvanced >= createdAt && markAdvanced >= cutoff)) {
                return HEALTHY;
            }
            long start = pendingSince;
            if (start == 0 || start > cutoff) {
                return null;
            }
            if ("TERMINATED".equals(row.producerState)) {
                return new ReplicatorHealth(false, "The target topic is terminated and cannot accept "
                        + "replicated messages. Check lastPublishFailure in stats-internal.");
            }
            if (geo != null && Boolean.FALSE.equals(geo.getSendingMessageSchemaCompatible())) {
                return new ReplicatorHealth(false, "The target rejected the schema of the next message to replicate. "
                        + "Compare the source and target topic schemas and check the target schema "
                        + "compatibility policy.");
            }
            if ("REGISTERING_SCHEMA".equals(row.producerState)) {
                return new ReplicatorHealth(false, "Schema registration on the target is pending. "
                        + "Check the target broker logs for the registration request.");
            }
            if (queueSize > 0) {
                ProducerRetry retry = lastProducerRetry;
                if (retry != null && GeoReplicationProducerImpl.DEDUPLICATION_UNDECIDED.equals(retry.reason())
                        && geo.isQueueHeadAt(retry.sourcePosition())) {
                    return new ReplicatorHealth(false, "The target could not determine whether source entry "
                            + retry.sourcePosition() + " was already persisted. Check lastProducerRetry "
                            + "in stats-internal and outstanding writes on the target.");
                }
                String latestRetry = retry == null ? "" : " The latest producer retry was " + retry.reason()
                        + " at " + retry.timestamp() + ". See lastProducerRetry in stats-internal.";
                return new ReplicatorHealth(false, "Sends await target acknowledgements." + latestRetry
                        + " Check producerQueueSize, lastPublishFailure and target storage or connection errors.");
            }
            if (waitingForDispatchRate) {
                return new ReplicatorHealth(false,
                        "Check the effective replicatorDispatchRate and its available permits.");
            }
            ReplicatorHealth failedRead = retryingReadHealth;
            if (failedRead != null) {
                return failedRead;
            }
            if (row.lastCursorReadStartedAt != null) {
                return new ReplicatorHealth(false, "Check inFlightTasks and lastReadFailure in stats-internal "
                        + "for a stalled source cursor read.");
            }
            Position next = cursor.getReadPosition();
            if (next.compareTo(topic.getMaxReadPosition()) > 0
                    && next.compareTo(cursor.getManagedLedger().getLastConfirmedEntry()) <= 0) {
                return new ReplicatorHealth(false, "The next cursor entry is beyond the readable position. "
                        + "Compare readPosition with maxReadPosition in transaction-buffer-stats.");
            }
            return new ReplicatorHealth(false, "Check inFlightTasks, the replication cursor and lastPublishFailure "
                    + "in stats-internal.");
        }
    }
}
