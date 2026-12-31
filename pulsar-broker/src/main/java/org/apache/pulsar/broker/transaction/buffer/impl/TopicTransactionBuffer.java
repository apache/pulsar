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
package org.apache.pulsar.broker.transaction.buffer.impl;

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferReader;
import org.apache.pulsar.broker.transaction.buffer.TransactionMeta;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RecoverTimeRecord;
import org.jctools.queues.MessagePassingQueue;
import org.jctools.queues.SpscArrayQueue;

/**
 * Transaction buffer based on normal persistent topic.
 */
public class TopicTransactionBuffer extends TopicTransactionBufferState implements TransactionBuffer, TimerTask {

    private static final Logger LOG = Logger.get(TopicTransactionBuffer.class);
    private final Logger log;

    private final PersistentTopic topic;

    private volatile Position maxReadPosition;

    /**
     * Ongoing transaction, map for remove txn stable position, linked for find max read position.
     */
    private final LinkedMap<TxnID, Position> ongoingTxns = new LinkedMap<>();

    // when change max read position, the count will +1. Take snapshot will reset the count.
    private final AtomicLong changeMaxReadPositionCount = new AtomicLong();

    private final LongAdder txnCommittedCounter = new LongAdder();

    private final LongAdder txnAbortedCounter = new LongAdder();

    private final Timer timer;

    private final int takeSnapshotIntervalNumber;

    private final int takeSnapshotIntervalTime;

    // Complete outside the buffer monitor: inline continuations may acquire the topic monitor.
    private final CompletableFuture<Void> transactionBufferFuture = new CompletableFuture<>();

    /**
     * The map is used to store the lowWaterMarks which key is TC ID and value is lowWaterMark of the TC.
     */
    private final ConcurrentHashMap<Long, Long> lowWaterMarks = new ConcurrentHashMap<>();

    public final RecoverTimeRecord recoverTime = new RecoverTimeRecord();

    private final Semaphore handleLowWaterMark = new Semaphore(1);

    private final AbortedTxnProcessor snapshotAbortedTxnProcessor;

    private final AbortedTxnProcessor.SnapshotType snapshotType;
    private final MaxReadPositionCallBack maxReadPositionCallBack;
    private Future<?> recoveryReplayTask;
    private final boolean legacyAppend = TransactionBufferTrace.usesLegacyAppend(getClass(),
            TopicTransactionBuffer.class);
    /** if the first snapshot is in progress, it will pending following publishing tasks. **/
    private final LinkedList<PendingAppendTask> pendingAppendingTxnBufferTasks = new LinkedList<>();
    /**
     * Set while tasks are queued in {@link #pendingAppendingTxnBufferTasks}, and until a non-transactional publish
     * finds the queue empty, both under its lock. Volatile so that a non-transactional publish tells without the lock
     * that no task is queued.
     */
    private volatile boolean appendsQueued;

    private static AbortedTxnProcessor createSnapshotProcessor(PersistentTopic topic) {
        return topic.getBrokerService().getPulsar().getConfiguration().isTransactionBufferSegmentedSnapshotEnabled()
                ? new SnapshotSegmentAbortedTxnProcessorImpl(topic)
                : new SingleSnapshotAbortedTxnProcessorImpl(topic);
    }

    private static AbortedTxnProcessor.SnapshotType determineSnapshotType(PersistentTopic topic) {
        return topic.getBrokerService().getPulsar().getConfiguration().isTransactionBufferSegmentedSnapshotEnabled()
                ? AbortedTxnProcessor.SnapshotType.Segment
                : AbortedTxnProcessor.SnapshotType.Single;
    }

    public TopicTransactionBuffer(PersistentTopic topic) {
        this(topic, createSnapshotProcessor(topic), determineSnapshotType(topic));
    }

    @VisibleForTesting
    TopicTransactionBuffer(PersistentTopic topic, AbortedTxnProcessor snapshotAbortedTxnProcessor,
                           AbortedTxnProcessor.SnapshotType snapshotType) {
        super(State.None);
        this.topic = topic;
        this.log = LOG.with()
                .attr("topic", topic.getName())
                .attr("state", () -> getState())
                .build();
        this.timer = topic.getBrokerService().getPulsar().getTransactionTimer();
        this.takeSnapshotIntervalNumber = topic.getBrokerService().getPulsar()
                .getConfiguration().getTransactionBufferSnapshotMaxTransactionCount();
        this.takeSnapshotIntervalTime = topic.getBrokerService().getPulsar()
                .getConfiguration().getTransactionBufferSnapshotMinTimeInMillis();
        this.maxReadPosition = topic.getManagedLedger().getLastConfirmedEntry();
        this.snapshotAbortedTxnProcessor = snapshotAbortedTxnProcessor;
        this.snapshotType = snapshotType;
        this.maxReadPositionCallBack = topic.getMaxReadPositionCallBack();
        this.recover();
    }

    private long recoveryStartNs;
    private volatile long recoveryEndNs;
    private volatile long snapshotStartNs;
    private volatile long snapshotEndNs;
    private volatile boolean snapshotCompleted;

    private void recover() {
        recoveryStartNs = System.nanoTime();
        recoverTime.setRecoverStartTime(System.currentTimeMillis());
        this.topic.getBrokerService().getPulsar().getTransactionExecutorProvider().getExecutor(this)
                .execute(new TopicTransactionBufferRecover(new TopicTransactionBufferRecoverCallBack() {
                    @Override
                    public void recoverComplete() {
                        BrokerServiceException recoveryFailure = null;
                        synchronized (TopicTransactionBuffer.this) {
                            if (checkIfClosed()) {
                                return;
                            }
                            if (ongoingTxns.isEmpty()) {
                                updateMaxReadPositionAfterRecovery();
                            }
                            if (!changeToReadyState()) {
                                log.error("Transaction buffer recover fail");
                                recoveryFailure = new BrokerServiceException.ServiceUnitNotReadyException(
                                        "Transaction buffer recover failed to change the status to Ready,"
                                                + "current state is: " + getState());
                            } else {
                                timer.newTimeout(TopicTransactionBuffer.this,
                                        takeSnapshotIntervalTime, TimeUnit.MILLISECONDS);
                                recoverTime.setRecoverEndTime(System.currentTimeMillis());
                            }
                        }
                        if (recoveryFailure != null) {
                            getTransactionBufferFuture().completeExceptionally(recoveryFailure);
                        } else {
                            updateLastDispatchablePosition(null);
                            recoveryEndNs = System.nanoTime();
                            getTransactionBufferFuture().complete(null);
                        }
                    }

                    @Override
                    public void noNeedToRecover() {
                        synchronized (TopicTransactionBuffer.this) {
                            if (checkIfClosed()) {
                                return;
                            }
                            updateMaxReadPositionAfterRecovery();
                            if (!changeToNoSnapshotState()) {
                                log.error().log("Transaction buffer recover fail");
                                return;
                            }
                            recoverTime.setRecoverEndTime(System.currentTimeMillis());
                        }
                        updateLastDispatchablePosition(null);
                        recoveryEndNs = System.nanoTime();
                        getTransactionBufferFuture().complete(null);
                    }
                    @Override
                    public void handleTxnEntry(Entry entry) {
                        ByteBuf metadataAndPayload = entry.getDataBuffer();

                        MessageMetadata msgMetadata = entry.getMessageMetadata();
                        if (msgMetadata == null) {
                            msgMetadata = Commands.peekMessageMetadata(metadataAndPayload,
                                    TopicTransactionBufferRecover.SUBSCRIPTION_NAME, -1);
                        }
                        if (msgMetadata != null && msgMetadata.hasTxnidMostBits() && msgMetadata.hasTxnidLeastBits()) {
                            TxnID txnID = new TxnID(msgMetadata.getTxnidMostBits(), msgMetadata.getTxnidLeastBits());
                            Position position = PositionFactory.create(entry.getLedgerId(), entry.getEntryId());
                            boolean isTxnMarker = Markers.isTxnMarker(msgMetadata);
                            synchronized (TopicTransactionBuffer.this) {
                                if (checkIfClosed()) {
                                    return;
                                }
                                if (isTxnMarker) {
                                    if (Markers.isTxnAbortMarker(msgMetadata)) {
                                        snapshotAbortedTxnProcessor.putAbortedTxnAndPosition(txnID, position);
                                    }
                                    removeTxnAndUpdateMaxReadPosition(txnID);
                                } else {
                                    handleTransactionMessage(txnID, position);
                                }
                            }
                            if (isTxnMarker) {
                                updateLastDispatchablePosition(null);
                            }
                        }
                    }

                    @Override
                    public void recoverExceptionally(Throwable e) {
                        // when create reader or writer fail throw PulsarClientException,
                        // should close this topic and then reinit this topic
                        if (e instanceof PulsarClientException) {
                            // if transaction buffer recover fail throw PulsarClientException,
                            // we need to change the PulsarClientException to ServiceUnitNotReadyException,
                            // the tc do op will retry
                            getTransactionBufferFuture().completeExceptionally
                                    (new BrokerServiceException.ServiceUnitNotReadyException(e.getMessage(), e));
                        } else {
                            getTransactionBufferFuture().completeExceptionally(e);
                        }
                        recoverTime.setRecoverEndTime(System.currentTimeMillis());
                        if (checkIfClosed() || topic.isClosingOrDeleting()) {
                            return;
                        }
                        log.warn()
                                .exception(e)
                                .log("Closing topic due to read transaction buffer snapshot while recovering the"
                                        + " transaction buffer throw exception");
                        topic.close(true);
                    }
                }, this.topic, this, snapshotAbortedTxnProcessor));
    }

    private synchronized void submitRecoveryReplay(Runnable replay) {
        if (checkIfClosed()) {
            return;
        }
        // Replay polls for ledger reads, so it must stay off the live transaction executor.
        recoveryReplayTask = topic.getBrokerService().getPulsar().getTransactionSnapshotRecoverExecutorProvider()
                .chooseThread(TopicName.get(topic.getName()).getNamespace()).submit(replay);
    }

    @Override
    public CompletableFuture<TransactionMeta> getTransactionMeta(TxnID txnID) {
        return CompletableFuture.completedFuture(null);
    }

    @VisibleForTesting
    public CompletableFuture<Void> getTransactionBufferFuture() {
        return transactionBufferFuture;
    }

    @Override
    public CompletableFuture<Void> checkIfTBRecoverCompletely() {
        return getTransactionBufferFuture();
    }

    @Override
    public long getOngoingTxnCount() {
        return this.ongoingTxns.size();
    }

    @Override
    public long getAbortedTxnCount() {
        return this.txnAbortedCounter.sum();
    }

    @Override
    public long getCommittedTxnCount() {
        return this.txnCommittedCounter.sum();
    }

    /**
     * A publish held back in {@link #pendingAppendingTxnBufferTasks}.
     */
    private sealed interface PendingAppendTask permits PendingAppendingTxnBufferTask, PendingAddEntryTask {
        PublishTrace trace();
        long enqueued();
        void fail(Throwable throwable);
    }

    private record PendingAppendingTxnBufferTask(TxnID txnId, long sequenceId, ByteBuf buffer,
                                         CompletableFuture<Position> pendingPublishFuture, PublishContext context,
                                         PublishTrace trace, long enqueued)
            implements PendingAppendTask {

        @Override
        public void fail(Throwable throwable) {
            buffer.release();
            pendingPublishFuture.completeExceptionally(throwable);
        }
    }

    /**
     * The entry of a non-transactional message, published after the transactional messages held back before it.
     */
    private record PendingAddEntryTask(ManagedLedger ledger, ByteBuf buffer, int numberOfMessages,
                                       AsyncCallbacks.AddEntryCallback callback, Object ctx,
                                       PublishTrace trace, long enqueued)
            implements PendingAppendTask {

        void addEntry() {
            try {
                ledger.asyncAddEntry(buffer, numberOfMessages, callback, ctx);
            } catch (RuntimeException e) {
                // Only this publish fails: the ones behind it still go to the ledger.
                callback.addFailed(ManagedLedgerException.getManagedLedgerException(e), ctx);
            } finally {
                buffer.release();
            }
        }

        @Override
        public void fail(Throwable throwable) {
            buffer.release();
            callback.addFailed(ManagedLedgerException.getManagedLedgerException(throwable), ctx);
        }
    }

    @Override
    public CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer) {
        return append(txnId, sequenceId, buffer, null);
    }

    @Override
    public String publishTracePath() {
        return legacyAppend ? "custom_txn" : "topic_v4_txn";
    }

    @Override
    public CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer,
                                                         PublishContext context) {
        if (legacyAppend) {
            return TransactionBuffer.super.appendBufferToTxn(txnId, sequenceId, buffer, context);
        }
        return append(txnId, sequenceId, buffer, context);
    }

    private CompletableFuture<Position> append(TxnID txnId, long sequenceId, ByteBuf buffer, PublishContext context) {
        PublishTrace trace = PublishTrace.from(context);
        if (trace != null) {
            trace.path(publishTracePath());
        }
        long lockStart = PublishTrace.now(trace);
        synchronized (pendingAppendingTxnBufferTasks) {
            PublishTrace.finish(trace, Stage.ADMISSION_LOCK_WAIT, lockStart);
            // The first snapshot is in progress, the following publish tasks will be pending.
            if (!pendingAppendingTxnBufferTasks.isEmpty()) {
                CompletableFuture<Position> res = new CompletableFuture<>();
                buffer.retain();
                if (trace != null) {
                    trace.admission("queued_behind_pending");
                }
                pendingAppendingTxnBufferTasks.offer(new PendingAppendingTxnBufferTask(txnId, sequenceId, buffer, res,
                        context, trace, PublishTrace.now(trace)));
                return res;
            }

            // `publishFuture` will be completed after transaction buffer recover completely
            // during initializing, so this case should not happen.
            if (!checkIfReady() && !checkIfNoSnapshot() && !checkIfFirstSnapshotting() && !checkIfInitializing()) {
                log.error("Unexpected state when trying to take the first transaction buffer snapshot");
                return FutureUtil.failedFuture(new BrokerServiceException.ServiceUnitNotReadyException(
                        "Transaction Buffer recover failed, the current state is: " + getState()));
            }

            // The transaction buffer is ready to write.
            if (checkIfReady()) {
                if (trace != null) {
                    trace.admission("direct");
                }
                return appendWithContext(txnId, buffer, sequenceId, context);
            }

            // Pending the current publishing and trigger new snapshot if needed.
            CompletableFuture<Position> res = new CompletableFuture<>();
            buffer.retain();
            if (trace != null) {
                trace.admission("queued_first");
            }
            pendingAppendingTxnBufferTasks.offer(new PendingAppendingTxnBufferTask(txnId, sequenceId, buffer, res,
                    context, trace, PublishTrace.now(trace)));
            // The non-transactional publishes that follow queue behind it.
            appendsQueued = true;

            final java.util.function.Consumer<Throwable> failPendingTasks = throwable -> {
                synchronized (pendingAppendingTxnBufferTasks) {
                    PendingAppendTask pendingTask = null;
                    while ((pendingTask = pendingAppendingTxnBufferTasks.poll()) != null) {
                        pendingTask.fail(throwable);
                    }
                }
            };

            final Runnable flushPendingTasks = () -> {
                PendingAppendTask pendingTask = null;
                long drainLock = System.nanoTime();
                try {
                    synchronized (pendingAppendingTxnBufferTasks) {
                        long lockAcquired = System.nanoTime();
                        if (checkIfClosed()) {
                            failPendingTasks.accept(
                                    new BrokerServiceException.ServiceUnitNotReadyException("Topic is closed"));
                            return;
                        }
                        long drain = System.nanoTime();
                        while ((pendingTask = pendingAppendingTxnBufferTasks.poll()) != null) {
                            if (pendingTask.trace() != null) {
                                recordDequeue(pendingTask, drainLock, lockAcquired, drain, System.nanoTime());
                            }
                            if (pendingTask instanceof PendingAddEntryTask addEntryTask) {
                                addEntryTask.addEntry();
                                continue;
                            }
                            final PendingAppendingTxnBufferTask txnTask = (PendingAppendingTxnBufferTask) pendingTask;
                            final ByteBuf data = txnTask.buffer;
                            final CompletableFuture<Position> pendingFuture =
                                    txnTask.pendingPublishFuture;
                            appendWithContext(txnTask.txnId, txnTask.buffer,
                                    txnTask.sequenceId, txnTask.context)
                                    .whenComplete((positionAdded, ex3) -> {
                                        data.release();
                                        if (ex3 != null) {
                                            pendingFuture.completeExceptionally(ex3);
                                            return;
                                        }
                                        pendingFuture.complete(positionAdded);
                                    });
                        }
                    }
                } catch (Exception e) {
                    // If there are some error when adding entries or caching entries, this log will be printed.
                    log.error()
                            .exception(e)
                            .log("Failed to flush pending publishing requests after taking the first snapshot.");
                    if (pendingTask != null) {
                        pendingTask.fail(e);
                    }
                    failPendingTasks.accept(e);
                }
            };

            // Trigger the first snapshot.
            transactionBufferFuture.whenComplete((ignore1, ex1) -> {
                if (ex1 != null) {
                    log.error().exception(ex1).log("Transaction buffer recover failed");
                    failPendingTasks.accept(ex1);
                    return;
                }
                if (changeToFirstSnapshotting()) {
                    log.info().log("Start to take the first snapshot");
                    // Flush pending publishing after the first snapshot finished.
                    snapshotStartNs = System.nanoTime();
                    takeFirstSnapshot().whenComplete((ignore2, ex2) -> {
                        if (ex2 != null) {
                            log.error()
                                    .exception(ex2)
                                    .log("Failed to take the first snapshot, flushing failed publishing requests");
                            failPendingTasks.accept(ex2);
                            return;
                        }
                        log.info()
                                .attr("publishing", pendingAppendingTxnBufferTasks.size())
                                .log("Finished to take the first snapshot, flushing publishing requests");
                        flushPendingTasks.run();
                    });
                } else if (checkIfReady()) {
                    log.info()
                            .attr("publishing", pendingAppendingTxnBufferTasks.size())
                            .log("No need to take the first snapshot, flushing publishing requests");
                    flushPendingTasks.run();
                } else {
                    log.error("Transaction buffer recover failed");
                    failPendingTasks.accept(new BrokerServiceException.ServiceUnitNotReadyException(
                            "Transaction Buffer recover failed, the current state is: " + getState()));
                }
            });
            return res;
        }
    }

    @Override
    public void addEntryInPublishOrder(ManagedLedger ledger, ByteBuf headersAndPayload, int numberOfMessages,
                                       AsyncCallbacks.AddEntryCallback callback, Object ctx) {
        if (appendsQueued) {
            PublishTrace trace = PublishTrace.from(ctx);
            long lockStart = PublishTrace.now(trace);
            synchronized (pendingAppendingTxnBufferTasks) {
                PublishTrace.finish(trace, Stage.ADMISSION_LOCK_WAIT, lockStart);
                if (!pendingAppendingTxnBufferTasks.isEmpty()) {
                    // Transactional messages published before this one are held back, while the first snapshot is
                    // taken or the buffer recovers: the entry goes to the ledger after theirs, or fails with them.
                    headersAndPayload.retain();
                    pendingAppendingTxnBufferTasks.offer(new PendingAddEntryTask(ledger, headersAndPayload,
                            numberOfMessages, callback, ctx, trace, PublishTrace.now(trace)));
                    return;
                }
                // The tasks queued before were all handed to the ledger or failed.
                appendsQueued = false;
            }
        }
        ledger.asyncAddEntry(headersAndPayload, numberOfMessages, callback, ctx);
    }

    private void recordDequeue(PendingAppendTask task, long lockStart, long acquired,
                               long drain, long dequeued) {
        PublishTrace trace = task.trace();
        long queued = task.enqueued();
        trace.interval(Stage.TRANSACTION_BUFFER_PUBLISH_QUEUE, queued, dequeued);
        trace.drainStart(drain);
        overlap(trace, Stage.DRAIN_LOCK_WAIT, queued, dequeued, lockStart, acquired);
        overlap(trace, Stage.TRANSACTION_BUFFER_RECOVERY_WAIT, queued, dequeued, recoveryStartNs, recoveryEndNs);
        if (snapshotCompleted) {
            overlap(trace, Stage.TRANSACTION_BUFFER_FIRST_SNAPSHOT_WAIT, queued, dequeued,
                    snapshotStartNs, snapshotEndNs);
        }
    }

    private static void overlap(PublishTrace trace, Stage stage, long queued, long dequeued, long start, long end) {
        long begin = Math.max(queued, start);
        long finish = Math.min(dequeued, end);
        if (begin < finish) {
            trace.interval(stage, begin, finish);
        }
    }

    private CompletableFuture<Void> takeFirstSnapshot() {
        CompletableFuture<Void> firstSnapshottingFuture = new CompletableFuture<>();
        snapshotAbortedTxnProcessor.takeAbortedTxnsSnapshot(maxReadPosition).thenRun(() -> {
            if (changeToReadyStateFromNoSnapshot()) {
                timer.newTimeout(TopicTransactionBuffer.this,
                        takeSnapshotIntervalTime, TimeUnit.MILLISECONDS);
                snapshotEndNs = System.nanoTime();
                snapshotCompleted = true;
                updateLastDispatchablePosition(null);
                firstSnapshottingFuture.complete(null);
            } else {
                log.error()
                        .log("Failed to change state of transaction buffer to Ready from NoSnapshot");
                firstSnapshottingFuture.completeExceptionally(new BrokerServiceException
                        .ServiceUnitNotReadyException(
                        "Transaction Buffer take first snapshot failed, the current state is: " + getState()));
            }
        }).exceptionally(exception -> {
            log.error().attr("topic", this.topic.getName()).log("Topic failed to take snapshot");
            firstSnapshottingFuture.completeExceptionally(exception);
            return null;
        });
        return firstSnapshottingFuture;
    }

    @VisibleForTesting
    protected CompletableFuture<Position> internalAppendBufferToTxn(TxnID txnId, ByteBuf buffer, long seq) {
        return appendToLedger(txnId, buffer, null);
    }

    private CompletableFuture<Position> appendWithContext(TxnID txnId, ByteBuf buffer, long seq,
                                                          PublishContext context) {
        return context == null ? internalAppendBufferToTxn(txnId, buffer, seq) : appendToLedger(txnId, buffer, context);
    }

    private CompletableFuture<Position> appendToLedger(TxnID txnId, ByteBuf buffer, PublishContext context) {
        CompletableFuture<Position> completableFuture = new CompletableFuture<>();
        Long lowWaterMark = lowWaterMarks.get(txnId.getMostSigBits());
        if (lowWaterMark != null && lowWaterMark >= txnId.getLeastSigBits()) {
            completableFuture.completeExceptionally(new BrokerServiceException
                    .NotAllowedException("Transaction [" + txnId + "] has been ended. "
                    + "Please use a new transaction to send message."));
            return completableFuture;
        }
        topic.getManagedLedger().asyncAddEntry(buffer, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                PublishTrace trace = PublishTrace.from(ctx);
                long start = PublishTrace.now(trace);
                synchronized (TopicTransactionBuffer.this) {
                    handleTransactionMessage(txnId, position);
                }
                PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_POST_APPEND, start);
                completableFuture.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                log.error().attr("txn", txnId).exception(exception).log("Failed to append buffer to txn");
                completableFuture.completeExceptionally(exception);
            }
        }, context);
        return completableFuture;
    }

    private void handleTransactionMessage(TxnID txnId, Position position) {
        if (!ongoingTxns.containsKey(txnId) && !this.snapshotAbortedTxnProcessor
                .checkAbortedTransaction(txnId)) {
            ongoingTxns.put(txnId, position);
            Position firstPosition = ongoingTxns.get(ongoingTxns.firstKey());
            // max read position is less than first ongoing transaction message position
            updateMaxReadPosition(topic.getManagedLedger().getPreviousPosition(firstPosition),
                    false);
        }
    }

    // Acquires the topic monitor: never call while holding the buffer monitor, since topic close takes both.
    private void updateLastDispatchablePosition(Position position) {
        topic.updateLastDispatchablePosition(position);
    }

    @Override
    public CompletableFuture<TransactionBufferReader> openTransactionBufferReader(TxnID txnID, long startSequenceId) {
        return null;
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, long lowWaterMark) {
            log.debug()
                    .attr("transaction", txnID.toString())
                    .log("Transaction commit on topic .");
                CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        //Wait TB recover completely.
        getTransactionBufferFuture().thenRun(() -> {
            ByteBuf commitMarker = Markers.newTxnCommitMarker(-1L, txnID.getMostSigBits(),
                    txnID.getLeastSigBits());
            try {
                topic.getManagedLedger().asyncAddEntry(commitMarker, new AsyncCallbacks.AddEntryCallback() {
                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                        synchronized (TopicTransactionBuffer.this) {
                            removeTxnAndUpdateMaxReadPosition(txnID);
                            handleLowWaterMark(txnID, lowWaterMark);
                            snapshotAbortedTxnProcessor.trimExpiredAbortedTxns();
                            takeSnapshotByChangeTimes();
                        }
                        updateLastDispatchablePosition(null);
                        txnCommittedCounter.increment();
                        completableFuture.complete(null);
                    }

                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                        log.error().attr("txn", txnID).exception(exception).log("Failed to commit for txn");
                        checkAppendMarkerException(exception);
                        completableFuture.completeExceptionally(new PersistenceException(exception));
                    }
                }, null);
            } finally {
                commitMarker.release();
            }
        }).exceptionally(exception -> {
            log.error()
                    .attr("transaction", txnID.toString())
                    .exception(exception.getCause())
                    .log("Transaction commit on topic .");
            completableFuture.completeExceptionally(exception.getCause());
            return null;
        });
        return completableFuture;
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
            log.debug()
                    .attr("transaction", txnID.toString())
                    .log("Transaction abort on topic .");
                CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        //Wait TB recover completely.
        getTransactionBufferFuture().thenRun(() -> {
            //no message sent, need not to add abort mark by txn timeout.
            if (!checkIfReady()) {
                completableFuture.complete(null);
                return;
            }
            ByteBuf abortMarker = Markers.newTxnAbortMarker(-1L, txnID.getMostSigBits(), txnID.getLeastSigBits());
            try {
                topic.getManagedLedger().asyncAddEntry(abortMarker, new AsyncCallbacks.AddEntryCallback() {
                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                        synchronized (TopicTransactionBuffer.this) {
                            snapshotAbortedTxnProcessor.putAbortedTxnAndPosition(txnID, position);
                            removeTxnAndUpdateMaxReadPosition(txnID);
                            snapshotAbortedTxnProcessor.trimExpiredAbortedTxns();
                            takeSnapshotByChangeTimes();
                        }
                        updateLastDispatchablePosition(null);
                        txnAbortedCounter.increment();
                        completableFuture.complete(null);
                        // Complete first so the low-water-mark abort continuation releases its permit before
                        // we scan for the next transaction. Completion must remain outside the buffer monitor.
                        synchronized (TopicTransactionBuffer.this) {
                            handleLowWaterMark(txnID, lowWaterMark);
                        }
                    }

                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                        log.error().attr("txn", txnID).exception(exception).log("Failed to abort for txn");
                        checkAppendMarkerException(exception);
                        completableFuture.completeExceptionally(new PersistenceException(exception));
                    }
                }, null);
            } finally {
                abortMarker.release();
            }
        }).exceptionally(exception -> {
            log.error()
                    .attr("transaction", txnID.toString())
                    .exception(exception.getCause())
                    .log("Transaction abort on topic .");
            completableFuture.completeExceptionally(exception.getCause());
            return null;
        });
        return completableFuture;
    }

    private void checkAppendMarkerException(ManagedLedgerException exception) {
        if (exception instanceof ManagedLedgerException.ManagedLedgerAlreadyClosedException) {
            topic.getManagedLedger().readyToCreateNewLedger();
        }
    }

    private void handleLowWaterMark(TxnID txnID, long lowWaterMark) {
        lowWaterMarks.compute(txnID.getMostSigBits(), (tcId, oldLowWaterMark) -> {
            if (oldLowWaterMark == null || oldLowWaterMark < lowWaterMark) {
                return lowWaterMark;
            } else {
                return oldLowWaterMark;
            }
        });
        if (handleLowWaterMark.tryAcquire()) {
            if (!ongoingTxns.isEmpty()) {
                TxnID firstTxn = ongoingTxns.firstKey();
                long tCId = firstTxn.getMostSigBits();
                Long lowWaterMarkOfFirstTxnId = lowWaterMarks.get(tCId);
                if (lowWaterMarkOfFirstTxnId != null && firstTxn.getLeastSigBits() <= lowWaterMarkOfFirstTxnId) {
                    abortTxn(firstTxn, lowWaterMarkOfFirstTxnId)
                            .thenRun(() -> {
                                log.warn()
                                        .attr("txn", firstTxn)
                                        .attr("lowWatermark", lowWaterMarkOfFirstTxnId)
                                        .log("Successfully aborted low water mark for txn");
                                handleLowWaterMark.release();
                            })
                            .exceptionally(ex -> {
                                log.warn()
                                        .attr("txn", firstTxn)
                                        .attr("lowWatermark", lowWaterMarkOfFirstTxnId)
                                        .exception(ex)
                                        .log("Failed to abort low water mark for txn");
                                handleLowWaterMark.release();
                                return null;
                            });
                    return;
                }
            }
            handleLowWaterMark.release();
        }
    }

    private void takeSnapshotByChangeTimes() {
        if (changeMaxReadPositionCount.get() >= takeSnapshotIntervalNumber) {
            takeSnapshot();
        }
    }

    private void takeSnapshotByTimeout() {
        if (changeMaxReadPositionCount.get() > 0) {
            takeSnapshot();
        }
        this.timer.newTimeout(TopicTransactionBuffer.this,
                takeSnapshotIntervalTime, TimeUnit.MILLISECONDS);
    }

    private void takeSnapshot() {
        changeMaxReadPositionCount.set(0);
        snapshotAbortedTxnProcessor.takeAbortedTxnsSnapshot(maxReadPosition).whenComplete((ignored, error) -> {
            if (error != null) {
                // Keep a timed retry pending even on an idle topic, preserving changes since this attempt.
                // Restoring the old count could trigger another canceled attempt on every commit while busy.
                changeMaxReadPositionCount.updateAndGet(changes -> Math.max(changes, 1));
                log.debug().exception(error).log("Failed to take transaction buffer snapshot; will retry");
            }
        });
    }

    /**
     * remove the specified transaction from ongoing transaction list and update the max read position.
     * @param txnID
     */
    void removeTxnAndUpdateMaxReadPosition(TxnID txnID) {
        ongoingTxns.remove(txnID);
        if (!ongoingTxns.isEmpty()) {
            Position position = ongoingTxns.get(ongoingTxns.firstKey());
            updateMaxReadPosition(topic.getManagedLedger().getPreviousPosition(position), false);
        } else {
            updateMaxReadPosition(topic.getManagedLedger().getLastConfirmedEntry(), false);
        }
    }

    /**
     * update the max read position. if the new position is greater than the current max read position,
     * we will trigger the callback, unless the disableCallback is true.
     * Currently, we only use the callback to update the lastMaxReadPositionMovedForwardTimestamp while a
     * replicated-subscription controller is active.
     * For non-transactional production, some marker messages will be sent to the topic, in which case we don't need
     * to trigger the callback.
     * @param newPosition new max read position to update.
     * @param disableCallback whether disable the callback.
     */
    void updateMaxReadPosition(Position newPosition, boolean disableCallback) {
        Position preMaxReadPosition = this.maxReadPosition;
        this.maxReadPosition = newPosition;
        if (preMaxReadPosition.compareTo(this.maxReadPosition) < 0) {
            if (!checkIfNoSnapshot()) {
                this.changeMaxReadPositionCount.getAndIncrement();
            }
            if (!disableCallback) {
                maxReadPositionCallBack.maxReadPositionMovedForward(preMaxReadPosition, this.maxReadPosition);
            }
        }
    }

    /**
     * Advance the max read position to the last confirmed entry when recovery finishes. While the transaction
     * buffer is recovering, {@link #syncMaxReadPositionForNormalPublish(Position, boolean)} ignores publishes, so
     * messages published during recovery would otherwise never trigger the maxReadPositionMovedForward callback.
     * {@link PersistentTopic} uses that callback to maintain lastMaxReadPositionMovedForwardTimestamp while a
     * ReplicatedSubscriptionsController is active. The controller relies on it to detect new data when deciding
     * whether to start a snapshot.
     * Must be called while synchronized on this transaction buffer.
     */
    private void updateMaxReadPositionAfterRecovery() {
        Position preMaxReadPosition = this.maxReadPosition;
        this.maxReadPosition = topic.getManagedLedger().getLastConfirmedEntry();
        if (this.maxReadPosition != null
                && (preMaxReadPosition == null || preMaxReadPosition.compareTo(this.maxReadPosition) < 0)) {
            this.maxReadPositionCallBack.maxReadPositionMovedForward(preMaxReadPosition, this.maxReadPosition);
        }
    }

    @Override
    public CompletableFuture<Void> purgeTxns(List<Long> dataLedgers) {
        return null;
    }

    @Override
    public CompletableFuture<Void> clearSnapshot() {
        return snapshotAbortedTxnProcessor.clearAbortedTxnSnapshot();
    }

    @Override
    public CompletableFuture<Void> clearSnapshotAndClose() {
        if (checkIfClosedAndCleared()) {
            return CompletableFuture.completedFuture(null);
        }
        // Removing the aborted txn snapshot is best-effort. It writes a tombstone to the
        // __transaction_buffer_snapshot system topic of this namespace, which can fail permanently, for
        // instance when the snapshot topic itself is gone or its producer has been closed. The topic must
        // stay deletable in that case: callers such as PersistentTopic#checkReplication treat a failed
        // deletion as retriable and would otherwise retry it forever. Failing here would also skip
        // closeAsync() and leak the snapshot writer reference.
        return snapshotAbortedTxnProcessor.clearAbortedTxnSnapshot()
            .exceptionally(ex -> {
                log.warn().exception(ex)
                        .log("Failed to delete the aborted transaction snapshot, closing the transaction "
                                + "buffer anyway. A stale snapshot entry may be left behind.");
                return null;
            })
            .thenCompose(__ -> closeAsync())
            .thenAccept(__ -> {
                changeToClosedAndClearedState();
            });
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        boolean closeStarted;
        // Serialize closure with recovery entry handling and replay submission, which use the same monitor.
        synchronized (this) {
            closeStarted = !checkIfClosed();
            changeToCloseState();
            if (recoveryReplayTask != null) {
                recoveryReplayTask.cancel(false);
                recoveryReplayTask = null;
            }
        }
        // Cancel snapshot recovery before completing futures whose callbacks may run inline.
        CompletableFuture<Void> processorCloseFuture = this.snapshotAbortedTxnProcessor.closeAsync();
        if (closeStarted) {
            Throwable closeException =
                    new BrokerServiceException.ServiceUnitNotReadyException("Topic is closed");
            getTransactionBufferFuture().completeExceptionally(closeException);
            synchronized (pendingAppendingTxnBufferTasks) {
                PendingAppendTask pendingTask = null;
                while ((pendingTask = pendingAppendingTxnBufferTasks.poll()) != null) {
                    pendingTask.fail(closeException);
                }
            }
        }
        return processorCloseFuture;
    }

    @Override
    public synchronized boolean isTxnAborted(TxnID txnID, Position readPosition) {
        return snapshotAbortedTxnProcessor.checkAbortedTransaction(txnID);
    }

    @Override
    public synchronized boolean isTxnOngoing(TxnID txnID) {
        return ongoingTxns.containsKey(txnID);
    }

    /**
     * Sync max read position for normal publish.
     * @param position {@link Position} the position to sync.
     * @param isMarkerMessage whether the message is marker message, in such case, we
     *                       don't need to trigger the callback to update lastMaxReadPositionMovedForwardTimestamp.
     */
    @Override
    public void syncMaxReadPositionForNormalPublish(Position position, boolean isMarkerMessage) {
        // when ongoing transaction is empty, proved that lastAddConfirm is can read max position, because callback
        // thread is the same tread, in this time the lastAddConfirm don't content transaction message.
        synchronized (TopicTransactionBuffer.this) {
            if (checkIfNoSnapshot()) {
                updateMaxReadPosition(position, isMarkerMessage);
            } else if (checkIfReady()) {
                if (ongoingTxns.isEmpty()) {
                    updateMaxReadPosition(position, isMarkerMessage);
                }
            }
        }
        // If the message is a normal message, update the last dispatchable position.
        if (!isMarkerMessage) {
            updateLastDispatchablePosition(position);
        }
    }

    @Override
    public AbortedTxnProcessor.SnapshotType getSnapshotType() {
        return snapshotType;
    }

    @Override
    public Position getMaxReadPosition() {
        if (checkIfReady() || checkIfNoSnapshot()) {
            return this.maxReadPosition;
        } else {
            return PositionFactory.EARLIEST;
        }
    }

    /**
     * Returns the max read position when the buffer is ready or has no snapshot, or {@code null} while it is
     * initializing or taking its first snapshot. In those states {@link #getMaxReadPosition()} returns the
     * {@link PositionFactory#EARLIEST} placeholder, so callers must not cache a position searched from it.
     */
    public Position getMaxReadPositionIfAvailable() {
        if (checkIfReady() || checkIfNoSnapshot()) {
            return this.maxReadPosition;
        }
        return null;
    }

    @Override
    public TransactionInBufferStats getTransactionInBufferStats(TxnID txnID) {
        TransactionInBufferStats stats = new TransactionInBufferStats();
        // Sample readiness before reading transaction data that may still be recovering.
        stats.tbState = getState().name();
        synchronized (this) {
            // Abort records the marker and removes the ongoing transaction under this same lock.
            Position startPosition = ongoingTxns.get(txnID);
            if (startPosition != null) {
                stats.startPosition = startPosition.toString();
            } else {
                stats.aborted = isTxnAborted(txnID, null);
            }
        }
        var firstLedger = topic.getManagedLedger().getLedgersInfo().firstEntry();
        stats.firstLedgerId = firstLedger == null ? null : firstLedger.getKey();
        return stats;
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
        TransactionBufferStats transactionBufferStats;
        // Aborts and trims update the processor's collections under this monitor; listing them without it can fail.
        synchronized (this) {
            transactionBufferStats = this.snapshotAbortedTxnProcessor.generateSnapshotStats(segmentStats);
        }
        transactionBufferStats.snapshotType = snapshotType.toString();
        transactionBufferStats.state = this.getState().name();
        transactionBufferStats.maxReadPosition = this.maxReadPosition.toString();
        if (lowWaterMarks) {
            transactionBufferStats.lowWaterMarks = this.lowWaterMarks;
        }
        transactionBufferStats.ongoingTxnSize = ongoingTxns.size();

        transactionBufferStats.recoverStartTime = recoverTime.getRecoverStartTime();
        transactionBufferStats.recoverEndTime = recoverTime.getRecoverEndTime();
        return transactionBufferStats;
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks) {
        return getStats(lowWaterMarks, false);
    }

    @Override
    public void run(Timeout timeout) {
        if (checkIfReady()) {
            synchronized (TopicTransactionBuffer.this) {
                takeSnapshotByTimeout();
            }
        }
    }

    // we store the maxReadPosition from snapshot then open the non-durable cursor by this topic's manageLedger.
    // the non-durable cursor will read to lastConfirmedEntry.
    @VisibleForTesting
    public static class TopicTransactionBufferRecover implements Runnable {

        private final PersistentTopic topic;

        private final TopicTransactionBufferRecoverCallBack callBack;

        private final SpscArrayQueue<Entry> entryQueue;

        private final AtomicLong exceptionNumber = new AtomicLong();

        public static final String SUBSCRIPTION_NAME = "transaction-buffer-sub";

        private final TopicTransactionBuffer topicTransactionBuffer;

        private final AbortedTxnProcessor abortedTxnProcessor;

        private TopicTransactionBufferRecover(TopicTransactionBufferRecoverCallBack callBack, PersistentTopic topic,
                                              TopicTransactionBuffer transactionBuffer,
                                              AbortedTxnProcessor abortedTxnProcessor) {
            this.topic = topic;
            this.callBack = callBack;
            this.entryQueue = new SpscArrayQueue<>(2000);
            this.topicTransactionBuffer = transactionBuffer;
            this.abortedTxnProcessor = abortedTxnProcessor;
        }

        @Override
        public void run() {
            if (!this.topicTransactionBuffer.changeToInitializingState()) {
                topicTransactionBuffer.log.warn()
                        .attr("transactionBuffer", this)
                        .log("TransactionBuffer of topic can not change state to Initializing");
                return;
            }
            abortedTxnProcessor.recoverFromSnapshot().thenAccept(this::submitReplay)
                    .exceptionally(this::handleRecoveryFailure);
        }

        private void submitReplay(Position recoveredPosition) {
            topicTransactionBuffer.submitRecoveryReplay(() -> {
                try {
                    replayTransactionBuffer(recoveredPosition);
                } catch (Throwable error) {
                    handleRecoveryFailure(error);
                }
            });
        }

        private Void handleRecoveryFailure(Throwable error) {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (!shouldStopRecovery()) {
                topicTransactionBuffer.log.error()
                        .exception(cause)
                        .log("Transaction buffer failed to recover snapshot");
            }
            callBack.recoverExceptionally(cause);
            return null;
        }

        private boolean shouldStopRecovery() {
            // Topic deletion can be rolled back; only buffer closure is irreversible.
            return topicTransactionBuffer.checkIfClosed();
        }

        private void replayTransactionBuffer(Position recoveredPosition) {
            if (shouldStopRecovery()) {
                return;
            }
            // Transaction is not used for this topic, so just make maxReadPosition as LAC.
            if (recoveredPosition == null) {
                callBack.noNeedToRecover();
                return;
            }
            ManagedCursor managedCursor;
            try {
                managedCursor = topic.getManagedLedger()
                        .newNonDurableCursor(recoveredPosition, SUBSCRIPTION_NAME);
            } catch (ManagedLedgerException e) {
                if (!shouldStopRecovery()) {
                    callBack.recoverExceptionally(e);
                    topicTransactionBuffer.log.error()
                            .exception(e)
                            .log("Transaction buffer recover fail when open cursor!");
                }
                return;
            }
            Position lastConfirmedEntry = topic.getManagedLedger().getLastConfirmedEntry();
            Position currentLoadPosition = recoveredPosition;
            FillEntryQueueCallback fillEntryQueueCallback = new FillEntryQueueCallback(entryQueue,
                    managedCursor, TopicTransactionBufferRecover.this);
            try {
                // The last confirmed entry of a terminated topic can point to an empty ledger (entry id -1) while the
                // earlier ledgers hold entries to replay. fillQueue() ends the loop when there is nothing to read.
                while (!shouldStopRecovery()
                        && lastConfirmedEntry.compareTo(currentLoadPosition) > 0
                        && fillEntryQueueCallback.fillQueue()) {
                    Entry entry = entryQueue.poll();
                    if (entry != null) {
                        try {
                            currentLoadPosition = PositionFactory.create(entry.getLedgerId(),
                                    entry.getEntryId());
                            callBack.handleTxnEntry(entry);
                        } finally {
                            entry.release();
                        }
                    } else {
                        try {
                            Thread.sleep(1);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new CompletionException(e);
                        }
                    }
                }
            } finally {
                fillEntryQueueCallback.stopAndReleasePendingEntries();
                closeCursor(SUBSCRIPTION_NAME);
            }
            if (shouldStopRecovery()) {
                return;
            }
            boolean rebuilding = topicTransactionBuffer.snapshotType == AbortedTxnProcessor.SnapshotType.Single
                    && PositionFactory.EARLIEST.equals(recoveredPosition);
            ManagedLedgerException error = fillEntryQueueCallback.terminalReadError;
            if (currentLoadPosition.compareTo(lastConfirmedEntry) < 0
                    && (error instanceof ManagedLedgerFencedException
                    || (rebuilding && error instanceof ManagedLedgerException.CursorAlreadyClosedException))) {
                callBack.recoverExceptionally(error);
                return;
            }
            if (rebuilding) {
                // A failed checkpoint leaves the segmented index available for the next load.
                topicTransactionBuffer.takeSnapshot();
            }
            callBack.recoverComplete();
        }

        private void closeCursor(String subscriptionName) {
            topic.getManagedLedger().asyncDeleteCursor(Codec.encode(subscriptionName),
                    new AsyncCallbacks.DeleteCursorCallback() {
                @Override
                public void deleteCursorComplete(Object ctx) {
                    topicTransactionBuffer.log.info("Transaction buffer snapshot recover cursor close complete");
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    topicTransactionBuffer.log.error("Transaction buffer snapshot recover cursor close fail");
                }

            }, null);
        }

        private void callBackException(ManagedLedgerException e) {
            topicTransactionBuffer.log.error().exception(e)
                    .log("Transaction buffer recover fail when recovering transaction entry");
            this.exceptionNumber.getAndIncrement();
        }

        private void closeReader(SystemTopicClient.Reader<TransactionBufferSnapshot> reader) {
            reader.closeAsync().exceptionally(e -> {
                topicTransactionBuffer.log.error().exception(e).log("Transaction buffer reader close error");
                return null;
            });
        }
    }

    /**
     * A functional interface to handle the max read position move forward.
     */
    public interface MaxReadPositionCallBack {
        /**
         * callback method when max read position move forward.
         * @param oldPosition the old max read position.
         * @param newPosition the new max read position.
         */
        void maxReadPositionMovedForward(Position oldPosition, Position newPosition);
    }

    static class FillEntryQueueCallback implements AsyncCallbacks.ReadEntriesCallback {

        private final AtomicLong outstandingReadsRequests = new AtomicLong(0);

        private final SpscArrayQueue<Entry> entryQueue;

        private final ManagedCursor cursor;

        private final TopicTransactionBufferRecover recover;

        private volatile boolean isReadable = true;

        private volatile ManagedLedgerException terminalReadError;

        private boolean stopped;

        private static final int NUMBER_OF_PER_READ_ENTRY = 100;

        private FillEntryQueueCallback(SpscArrayQueue<Entry> entryQueue, ManagedCursor cursor,
                                       TopicTransactionBufferRecover recover) {
            this.entryQueue = entryQueue;
            this.cursor = cursor;
            this.recover = recover;
        }
        boolean fillQueue() {
            if (entryQueue.size() + NUMBER_OF_PER_READ_ENTRY < entryQueue.capacity()
                    && outstandingReadsRequests.get() == 0) {
                if (cursor.hasMoreEntries()) {
                    outstandingReadsRequests.incrementAndGet();
                    cursor.asyncReadEntries(NUMBER_OF_PER_READ_ENTRY,
                            this, System.nanoTime(), PositionFactory.LATEST);
                } else {
                    if (entryQueue.size() == 0) {
                        isReadable = false;
                    }
                }
            }
            return isReadable;
        }

        @Override
        public synchronized void readEntriesComplete(List<Entry> entries, Object ctx) {
            if (stopped) {
                // An asynchronous read can complete after replay has stopped and no longer has a consumer.
                entries.forEach(Entry::release);
                return;
            }
            entryQueue.fill(new MessagePassingQueue.Supplier<Entry>() {
                private int i = 0;
                @Override
                public Entry get() {
                    Entry entry = entries.get(i);
                    i++;
                    return entry;
                }
            }, entries.size());

            outstandingReadsRequests.decrementAndGet();
        }

        private synchronized void stopAndReleasePendingEntries() {
            stopped = true;
            Entry entry;
            while ((entry = entryQueue.poll()) != null) {
                entry.release();
            }
        }

        @Override
        public synchronized void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            if (stopped) {
                return;
            }
            if (recover.topic.getManagedLedger().getConfig().isAutoSkipNonRecoverableData()
                    && exception instanceof ManagedLedgerException.NonRecoverableLedgerException
                    || exception instanceof ManagedLedgerFencedException
                    || exception instanceof ManagedLedgerException.CursorAlreadyClosedException) {
                terminalReadError = exception;
                isReadable = false;
            } else {
                outstandingReadsRequests.decrementAndGet();
            }
            recover.callBackException(exception);
        }
    }
}
