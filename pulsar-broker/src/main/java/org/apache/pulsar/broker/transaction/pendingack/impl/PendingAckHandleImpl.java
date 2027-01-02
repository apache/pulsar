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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.createPositionWithAckSet;
import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.getAckSetArrayOrNull;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.compareToWithAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetOverlap;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.Getter;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandleStats;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RecoverTimeRecord;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;

/**
 * The default implementation of {@link PendingAckHandle}.
 */
public class PendingAckHandleImpl extends PendingAckHandleState implements PendingAckHandle {

    private static final Logger LOG = Logger.get(PendingAckHandleImpl.class);
    private final Logger log;

    /**
     * Each open transaction keeps its own positions, ack sets and batch sizes. The merged mask in
     * {@link #individualAckPositions} may be pruned before the transaction finishes. The position used as
     * the key holds the transaction's ack set, which is updated in place for subsequent acks of the same batch.
     * <p>
     * All mutations, including store replay on {@link #internalPinnedExecutor}, must hold the handle's
     * monitor because the cursor reset callback iterates both maps on another thread.
     */
    private LinkedMap<TxnID, Map<Position, MutablePair<Position, Integer>>> individualAckOfTransaction;

    // Historical COMMITs whose cursor callbacks have not yet removed the transaction. Guarded by this.
    private Set<TxnID> replayedIndividualCommits;

    /**
     * The map is for individual ack of positions for transaction.
     * <p>
     *     When no batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     If it exits in the map, prove than it has been acked by another transaction. Broker will throw the
     *     TransactionConflictException {@link TransactionConflictException}.
     *     If it does not exits int the map, the position will be added to the map.
     * <p>
     *     When batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     <p>
     *         If it exits in the map, it will checked to see if it duplicates the existing bit set point.
     *         If it exits at the bit set point, broker will throw the
     *         TransactionConflictException {@link TransactionConflictException}.
     *         If it exits at the bit set point, the bit set of the acked position will do the operation `and` for the
     *         two positions bit set.
     *     <p>
     *         If it does not exits the map, the position will be added to the map.
     */
    private volatile ConcurrentSkipListMap<Position, MutablePair<Position, Integer>> individualAckPositions;

    /**
     * The map is for transaction with position witch was cumulative acked by this transaction.
     * Only one cumulative ack position was acked by one transaction at the same time.
     */
    private Pair<TxnID, Position> cumulativeAckOfTransaction;

    private final String topicName;

    private final String subName;

    private final PersistentSubscription persistentSubscription;

    private CompletableFuture<PendingAckStore> pendingAckStoreFuture;

    private final CompletableFuture<PendingAckHandle> pendingAckHandleCompletableFuture = new CompletableFuture<>();

    private final TransactionPendingAckStoreProvider pendingAckStoreProvider;

    private final BlockingQueue<Runnable> acceptQueue = new LinkedBlockingDeque<>();

    /**
     * The map is used to store the lowWaterMarks which key is TC ID and value is lowWaterMark of the TC.
     */
    private final ConcurrentHashMap<Long, Long> lowWaterMarks = new ConcurrentHashMap<>();

    private final Semaphore handleLowWaterMark = new Semaphore(1);

    @Getter
    private final ExecutorService internalPinnedExecutor;

    private final PendingAckHandleStats handleStats;

    public final RecoverTimeRecord recoverTime = new RecoverTimeRecord();

    private final long pendingAckInitFailureBackoffInitialTimeInMs = 100;

    public final Backoff backoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(pendingAckInitFailureBackoffInitialTimeInMs))
            .build();

    private final Timer transactionOpTimer;

    // Whether the cursor keeps the acks of a part of a batch. The broker setting isn't dynamic, so it is read once.
    private final boolean batchIndexAckEnabled;

    public PendingAckHandleImpl(PersistentSubscription persistentSubscription) {
        super(State.None);
        this.topicName = persistentSubscription.getTopicName();
        this.subName = persistentSubscription.getName();
        this.persistentSubscription = persistentSubscription;
        this.log = LOG.with()
                .attr("topic", topicName)
                .attr("subscription", subName)
                .build();
        var pulsar = persistentSubscription.getTopic().getBrokerService().getPulsar();
        internalPinnedExecutor = pulsar.getTransactionExecutorProvider().getExecutor(this);

        this.handleStats = PendingAckHandleStats.create(
                topicName, subName, pulsar.getConfig().isExposeTopicLevelMetricsInPrometheus());

        this.pendingAckStoreProvider = pulsar.getTransactionPendingAckStoreProvider();
        transactionOpTimer = pulsar.getTransactionTimer();
        this.batchIndexAckEnabled = pulsar.getConfig().isAcknowledgmentAtBatchIndexLevelEnabled();
        init();
    }

    private void init() {
        pendingAckStoreProvider.checkInitializedBefore(persistentSubscription)
                .thenAcceptAsync(init -> {
                    if (init) {
                        initPendingAckStore();
                    } else {
                        completeHandleFuture();
                    }
                }, internalPinnedExecutor)
                .exceptionallyAsync(e -> {
                    Throwable t = FutureUtil.unwrapCompletionException(e);
                    // Handling the exceptions in `exceptionHandleFuture`,
                    // it will be helpful to make the exception handling clearer.
                    exceptionHandleFuture(t);
                    return null;
                }, internalPinnedExecutor)
                .exceptionally(this::failHandleFutureIfRejected);
    }

    /**
     * The init stages above are handed to {@link #internalPinnedExecutor}, which is shut down when the broker closes.
     * A rejected stage fails its future without running the handler, so no stage on that executor completes the
     * handle future. This plain (non-async) fallback ends the chain on the calling thread so that the handle future
     * is never left pending.
     */
    private Void failHandleFutureIfRejected(Throwable e) {
        if (!pendingAckHandleCompletableFuture.isDone()) {
            exceptionHandleFuture(FutureUtil.unwrapCompletionException(e));
        }
        return null;
    }

    /**
     * A closed handle doesn't open or replay its store, so nothing else completes the handle future. The consumers that
     * wait for it need the error to subscribe again once the topic is loaded. {@link #closeAsync()} must not fail the
     * future itself: without a store, {@link #init()} still completes it, and the subscription needs that to accept
     * consumers again if the close or the deletion fails afterwards.
     */
    private void failHandleFutureIfClosed() {
        if (checkIfClose()) {
            pendingAckHandleCompletableFuture.completeExceptionally(
                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
        }
    }

    private void initPendingAckStore() {
        CompletableFuture<PendingAckStore> storeFuture = null;
        synchronized (this) {
            if (changeToInitializingState()) {
                // Publish ownership before calling the provider so closeAsync() also waits for a store
                // whose creation has started but whose future has not yet been returned.
                storeFuture = new CompletableFuture<>();
                this.pendingAckStoreFuture = storeFuture;
            }
        }
        if (storeFuture == null) {
            // Outside the lock, because this runs the callbacks of the waiting consumers.
            failHandleFutureIfClosed();
            return;
        }
        storeFuture.thenAccept(pendingAckStore -> {
            if (!checkIfClose()) {
                recoverTime.setRecoverStartTime(System.currentTimeMillis());
                pendingAckStore.replayAsync(this, internalPinnedExecutor);
            } else {
                failHandleFutureIfClosed();
            }
        }).exceptionallyAsync(e -> {
            exceptionHandleFuture(FutureUtil.unwrapCompletionException(e));
            return null;
        }, internalPinnedExecutor).exceptionally(this::failHandleFutureIfRejected);
        try {
            FutureUtil.completeAfter(storeFuture, pendingAckStoreProvider.newPendingAckStore(persistentSubscription));
        } catch (Exception e) {
            storeFuture.completeExceptionally(e);
        }
    }

    private void addIndividualAcknowledgeMessageRequest(TxnID txnID,
                                                        List<MutablePair<Position, Integer>> positions,
                                                        CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalIndividualAcknowledgeMessage(txnID, positions, completableFuture));
    }

    private void internalIndividualAcknowledgeMessage(TxnID txnID, List<MutablePair<Position, Integer>> positions,
                                                      CompletableFuture<Void> completableFuture) {
        if (txnID == null) {
            completableFuture.completeExceptionally(new NotAllowedException("txnID can not be null."));
            return;

        }
        if (positions == null) {
            completableFuture.completeExceptionally(new NotAllowedException("Positions can not be null."));
            return;
        }

        this.pendingAckStoreFuture.thenCompose(pendingAckStore ->
                pendingAckStore.appendIndividualAck(txnID, positions).thenAcceptAsync(v -> {
                    synchronized (PendingAckHandleImpl.this) {
                        for (MutablePair<Position, Integer> positionIntegerMutablePair : positions) {
                                log.debug()
                                        .attr("position", positionIntegerMutablePair.left)
                                        .attr("txnId", txnID)
                                        .log("individualAcknowledgeMessage");
                                                        Position position = positionIntegerMutablePair.left;

                            // If try to ack message already acked by committed transaction or
                            // normal acknowledge,throw exception.
                            if (persistentSubscription.getCursor().isMessageDeleted(position)) {
                                String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                                        + " try to ack message:" + position + " already acked before.";
                                log.error(errorMsg);
                                completableFuture
                                        .completeExceptionally(new TransactionConflictException(errorMsg));
                                return;
                            }

                            long[] positionAckSet = getAckSetArrayOrNull(position);
                            if (positionAckSet != null) {
                                int batchSize = positionIntegerMutablePair.right;
                                if (isAckSetOverlap(positionAckSet, persistentSubscription.getCursor()
                                                .getBatchPositionAckSet(position), batchSize)) {
                                    String errorMsg = "[" + topicName + "][" + subName + "] Transaction:"
                                            + txnID + " try to ack message:"
                                            + position + " already acked before.";
                                    log.error(errorMsg);
                                    completableFuture
                                            .completeExceptionally(new TransactionConflictException(errorMsg));
                                    return;
                                }

                                if (individualAckPositions != null
                                        && individualAckPositions.containsKey(position)
                                        && isAckSetOverlap(getAckSetArrayOrNull(individualAckPositions
                                        .get(position).getLeft()), positionAckSet, batchSize)) {
                                    String errorMsg = "[" + topicName + "][" + subName + "] Transaction:"
                                            + txnID + " try to ack batch message:"
                                            + position + " in pending ack status.";
                                    log.error(errorMsg);
                                    completableFuture
                                            .completeExceptionally(new TransactionConflictException(errorMsg));
                                    return;
                                }
                            } else {
                                if (individualAckPositions != null
                                        && individualAckPositions.containsKey(position)) {
                                    String errorMsg = "[" + topicName + "][" + subName + "] Transaction:"
                                            + txnID + " try to ack message:"
                                            + position + " in pending ack status.";
                                    log.error(errorMsg);
                                    completableFuture
                                            .completeExceptionally(new TransactionConflictException(errorMsg));
                                    return;
                                }
                            }
                        }

                        handleIndividualAck(txnID, positions);
                        completableFuture.complete(null);
                    }
                }, internalPinnedExecutor).exceptionallyAsync(e -> {
                    synchronized (PendingAckHandleImpl.this) {
                        // we also modify the in memory state when append fail,
                        // because we don't know the persistent state, when were replay it,
                        // it will produce the wrong operation. so we append fail,
                        // we should wait tc time out or client abort this transaction.
                        handleIndividualAck(txnID, positions);
                        completableFuture.completeExceptionally(e.getCause());
                    }
                    return null;
                }, internalPinnedExecutor)).exceptionally(e -> {
            completableFuture.completeExceptionally(e);
            return null;
        });
    }

    @Override
    public CompletableFuture<Void> individualAcknowledgeMessage(TxnID txnID,
                                                                List<MutablePair<Position, Integer>> positions) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addIndividualAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        return;
                    case None:
                        addIndividualAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        return;
                    case Close:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        return;
                    default:
                        break;
                }
            }
            internalIndividualAcknowledgeMessage(txnID, positions, completableFuture);
        });
        return completableFuture;
    }

    private void addCumulativeAcknowledgeMessageRequest(TxnID txnID,
                                                        List<Position> positions,
                                                        CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCumulativeAcknowledgeMessage(txnID, positions, completableFuture));
    }

    public void internalCumulativeAcknowledgeMessage(TxnID txnID,
                                                     List<Position> positions,
                                                     CompletableFuture<Void> completableFuture) {
        if (txnID == null) {
            completableFuture.completeExceptionally(new NotAllowedException("TransactionID can not be null."));
            return;
        }
        if (positions == null) {
            completableFuture.completeExceptionally(new NotAllowedException("Positions can not be null."));
            return;
        }

        if (positions.size() != 1) {
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " invalid cumulative ack received with multiple message ids.";
            log.error(errorMsg);
            completableFuture.completeExceptionally(new NotAllowedException(errorMsg));
            return;
        }

        Position position = positions.get(0);

        this.pendingAckStoreFuture.thenCompose(pendingAckStore ->
                pendingAckStore.appendCumulativeAck(txnID, position).thenAcceptAsync(v -> {
                        log.debug()
                                .attr("txnId", txnID)
                                .attr("position", position)
                                .log("cumulativeAcknowledgeMessage");
                    applyAppendedCumulativeAck(pendingAckStore, txnID, position, completableFuture, true);
                }, internalPinnedExecutor).exceptionallyAsync(e -> {
                    //we also modify the in memory state when append fail, because we don't know the persistent
                    // state, when wereplay it, it will produce the wrong operation. so we append fail, we should
                    // wait tc time out or client abort this transaction.
                    handleCumulativeAck(txnID, position);
                    completableFuture.completeExceptionally(e.getCause());
                    return null;
                }, internalPinnedExecutor)
        ).exceptionally(e -> {
            completableFuture.completeExceptionally(e);
            return null;
        });
    }

    private void applyAppendedCumulativeAck(PendingAckStore pendingAckStore, TxnID txnID, Position position,
                                            CompletableFuture<Void> completableFuture,
                                            boolean applyOtherTxnIfTerminal) {
        if (position.compareTo(persistentSubscription.getCursor().getMarkDeletedPosition()) <= 0) {
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " try to cumulative ack position: " + position + " within range of cursor's "
                    + "markDeletePosition: "
                    + persistentSubscription.getCursor().getMarkDeletedPosition();
            log.error(errorMsg);
            completableFuture.completeExceptionally(new TransactionConflictException(errorMsg));
            return;
        }

        if (cumulativeAckOfTransaction != null && (!cumulativeAckOfTransaction.getKey().equals(txnID)
                || compareToWithAckSet(position, cumulativeAckOfTransaction.getValue()) <= 0)) {
            TxnID otherTxnID = cumulativeAckOfTransaction.getKey();
            if (applyOtherTxnIfTerminal && !otherTxnID.equals(txnID)) {
                // The other transaction may already be committed or aborted, with the outcome not applied here
                // yet: apply it first, then check again.
                pendingAckStore.applyIfTerminal(otherTxnID).whenCompleteAsync((__, e) -> {
                    if (e != null) {
                        log.warn()
                                .attr("txnId", otherTxnID)
                                .exception(e)
                                .log("Failed to apply the outcome of the transaction holding the cumulative ack");
                    }
                    try {
                        applyAppendedCumulativeAck(pendingAckStore, txnID, position, completableFuture, false);
                    } catch (Throwable t) {
                        completableFuture.completeExceptionally(t);
                    }
                }, internalPinnedExecutor);
                return;
            }
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " try to cumulative batch ack position: " + position + " within range of current "
                    + "currentPosition: " + cumulativeAckOfTransaction.getValue();
            log.error(errorMsg);
            completableFuture.completeExceptionally(new TransactionConflictException(errorMsg));
            return;
        }

        handleCumulativeAck(txnID, position);
        completableFuture.complete(null);
    }

    @Override
    public CompletableFuture<Void> cumulativeAcknowledgeMessage(TxnID txnID, List<Position> positions) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addCumulativeAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        return;
                    case None:
                        addCumulativeAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        return;
                    case Close:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        return;
                    default:
                        break;
                }
            }
            internalCumulativeAcknowledgeMessage(txnID, positions, completableFuture);
        });

        return completableFuture;
    }

    private void addCommitTxnRequest(TxnID txnId, Map<String, Long> properties, long lowWaterMark,
                                    CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCommitTxn(txnId, properties, lowWaterMark, completableFuture));
    }

    private boolean holdsCumulativeAck(TxnID txnID) {
        return cumulativeAckOfTransaction != null && cumulativeAckOfTransaction.getKey().equals(txnID);
    }

    private void internalCommitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark,
                                   CompletableFuture<Void> commitFuture) {
        // It's valid to create transaction then commit without doing any operation, which will cause
        // pendingAckMessagesMap to be null.
        if (holdsCumulativeAck(txnID)) {
            pendingAckStoreFuture.thenAccept(pendingAckStore -> pendingAckStore
                    .appendCommitMark(txnID, AckType.Cumulative).thenAcceptAsync(v -> {
                        log.debug()
                                .attr("txnId", txnID)
                                .log("Transaction pending ack store commit cumulative success");
                        persistentSubscription.acknowledgeMessageAsync(
                                        Collections.singletonList(cumulativeAckOfTransaction.getValue()),
                                        AckType.Cumulative, properties)
                                .thenRunAsync(() -> {
                                    cumulativeAckOfTransaction = null;
                                    commitFuture.complete(null);
                                }, internalPinnedExecutor).exceptionally(ackError -> {
                                    commitFuture.completeExceptionally(ackError);
                                    return null;
                                });
                    }, internalPinnedExecutor).exceptionally(e -> {
                        log.error()
                                .attr("txnId", txnID)
                                .exception(e)
                                .log("Transaction pending ack store commit fail!");
                        commitFuture.completeExceptionally(e);
                        return null;
                    })).exceptionally(e -> {
                commitFuture.completeExceptionally(e);
                return null;
            });
        } else {
            pendingAckStoreFuture.thenAccept(pendingAckStore ->
                    pendingAckStore.appendCommitMark(txnID, AckType.Individual).thenAcceptAsync(v -> {
                        synchronized (PendingAckHandleImpl.this) {
                            if (individualAckOfTransaction != null && individualAckOfTransaction.containsKey(txnID)) {
                                var pendingAckMessageForCurrentTxn = individualAckOfTransaction.get(txnID);
                                    log.debug()
                                            .attr("txnId", txnID)
                                            .log("Transaction pending ack store commit individual success");
                                individualAckCommitCommon(txnID, pendingAckMessageForCurrentTxn, properties)
                                        .thenRun(() -> {
                                            commitFuture.complete(null);
                                            handleLowWaterMark(txnID, lowWaterMark);
                                        }).exceptionally(ackError -> {
                                            commitFuture.completeExceptionally(ackError);
                                            return null;
                                        });
                            } else {
                                commitFuture.complete(null);
                            }
                        }
                    }, internalPinnedExecutor).exceptionally(e -> {
                        log.error()
                                .attr("txnId", txnID)
                                .exception(e)
                                .log("Transaction pending ack store commit fail!");
                        commitFuture.completeExceptionally(e.getCause());
                        return null;
                    })).exceptionally(e -> {
                commitFuture.completeExceptionally(e);
                return null;
            });
        }
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark) {
        long start = System.nanoTime();
        CompletableFuture<Void> commitFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addCommitTxnRequest(txnID, properties, lowWaterMark, commitFuture);
                        return;
                    case None:
                        addCommitTxnRequest(txnID, properties, lowWaterMark, commitFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        if (state == State.Error) {
                            commitFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        } else {
                            commitFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        }
                        return;
                }
            }
            internalCommitTxn(txnID, properties, lowWaterMark, commitFuture);
        });
        return commitFuture.whenComplete((__, t) ->
                this.handleStats.recordCommitTxn(t == null, System.nanoTime() - start)
        );
    }

    private void addAbortTxnRequest(TxnID txnId, Consumer consumer, long lowWaterMark,
                                    CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalAbortTxn(txnId, consumer, lowWaterMark, completableFuture));
    }

    private CompletableFuture<Void> internalAbortTxn(TxnID txnId, Consumer consumer,
                                 long lowWaterMark, CompletableFuture<Void> abortFuture) {
        if (holdsCumulativeAck(txnId)) {
            pendingAckStoreFuture.thenAccept(pendingAckStore ->
                    pendingAckStore.appendAbortMark(txnId, AckType.Cumulative).thenAcceptAsync(v -> {
                            log.debug()
                                    .attr("txnId", txnId)
                                    .log("Transaction pending ack store abort cumulative success");
                        // another commit or abort may have cleared it while the abort mark was being written
                        if (holdsCumulativeAck(txnId)) {
                            cumulativeAckOfTransaction = null;
                        }
                        abortFuture.complete(null);

                        // in cumulative ack with transaction, don't depend on server redeliver message,
                        // it will cause the messages to be out of order
                    }, internalPinnedExecutor).exceptionally(e -> {
                        log.error()
                                .attr("txnId", txnId)
                                .exception(e)
                                .log("Transaction pending ack store abort fail!");
                        abortFuture.completeExceptionally(e);
                        return null;
                    })
            ).exceptionally(e -> {
                abortFuture.completeExceptionally(e);
                return null;
            });
        } else {
            // A conflicting cumulative ack is logged before it is rejected, so it still needs an abort mark.
            // Older brokers only clear a rejected cumulative ack on a Cumulative abort mark, so an abort
            // with individual acks writes an Individual mark followed by a Cumulative one.
            boolean hasIndividualAck = individualAckOfTransaction != null
                    && individualAckOfTransaction.containsKey(txnId);
            pendingAckStoreFuture.thenAccept(pendingAckStore -> {
                CompletableFuture<Void> abortMarkFuture = pendingAckStore.appendAbortMark(txnId,
                        hasIndividualAck ? AckType.Individual : AckType.Cumulative);
                if (hasIndividualAck) {
                    abortMarkFuture = abortMarkFuture.thenCompose(v ->
                            pendingAckStore.appendAbortMark(txnId, AckType.Cumulative));
                }
                abortMarkFuture.thenAcceptAsync(v -> {
                        synchronized (PendingAckHandleImpl.this) {
                            var pendingAckMessageForCurrentTxn = individualAckOfTransaction == null
                                    ? null : individualAckOfTransaction.get(txnId);
                            if (pendingAckMessageForCurrentTxn != null) {
                                    log.debug()
                                            .attr("txnId", txnId)
                                            .log("Transaction pending ack store abort individual success");
                                                                individualAckAbortCommon(txnId,
                                                                        pendingAckMessageForCurrentTxn);
                                List<Position> positionsToRedeliver =
                                        new ArrayList<>(pendingAckMessageForCurrentTxn.keySet());
                                releaseConsumersPendingAcks(positionsToRedeliver);
                                persistentSubscription.redeliverUnacknowledgedMessages(consumer,
                                        positionsToRedeliver);
                                abortFuture.complete(null);
                                handleLowWaterMark(txnId, lowWaterMark);
                            } else {
                                abortFuture.complete(null);
                            }
                        }
                    }, internalPinnedExecutor).exceptionally(e -> {
                        log.error()
                                .attr("txnId", txnId)
                                .exception(e)
                                .log("Transaction pending ack store abort fail!");
                        abortFuture.completeExceptionally(e);
                        return null;
                    });
            }).exceptionally(e -> {
                log.error().attr("txnId", txnId).exception(e).log("abortTxn");
                abortFuture.completeExceptionally(e);
                return null;
            });
        }
        return abortFuture.whenComplete((__, t) -> this.handleStats.recordAbortTxn(t == null));
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnId, Consumer consumer, long lowWaterMark) {
        CompletableFuture<Void> abortFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addAbortTxnRequest(txnId, consumer, lowWaterMark, abortFuture);
                        return;
                    case None:
                        addAbortTxnRequest(txnId, consumer, lowWaterMark, abortFuture);
                        initPendingAckStore();
                        return;
                    default:
                        if (state == State.Error) {
                            abortFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        } else {
                            abortFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        }
                        return;
                }
            }
            internalAbortTxn(txnId, consumer, lowWaterMark, abortFuture);
        });
        return abortFuture;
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
            if (individualAckOfTransaction != null && !individualAckOfTransaction.isEmpty()) {
                TxnID firstTxn = individualAckOfTransaction.firstKey();
                long tCId = firstTxn.getMostSigBits();
                Long lowWaterMarkOfFirstTxnId = lowWaterMarks.get(tCId);
                if (lowWaterMarkOfFirstTxnId != null && firstTxn.getLeastSigBits() <= lowWaterMarkOfFirstTxnId) {
                    abortTxn(firstTxn, null, lowWaterMarkOfFirstTxnId).thenRun(() -> {
                        log.warn()
                                .attr("txnId", firstTxn)
                                .attr("lowWatermark", lowWaterMarkOfFirstTxnId)
                                .log("Transaction pending ack handle low water mark success");
                        handleLowWaterMark.release();
                    }).exceptionally(ex -> {
                        log.warn()
                                .attr("txnId", firstTxn)
                                .attr("lowWatermark", lowWaterMarkOfFirstTxnId)
                                .log("Transaction pending ack handle low water mark failed");
                        handleLowWaterMark.release();
                        return null;
                    });
                    return;
                }
            }
            handleLowWaterMark.release();
        }
    }

    /**
     * A redelivered batch skips indexes held by transactions. The client can report these as acknowledged,
     * even omitting the ack set entirely when it acknowledges the last visible message.
     */
    public Position prepareIndividualAck(Position position, boolean trackBatchAcks) {
        // A whole-entry ack normally needs neither the handle's lock nor a pending-ack entry.
        if ((!trackBatchAcks || !AckSetStateUtil.hasAckSet(position))
                && (!batchIndexAckEnabled || getPositionInPendingAck(position) == null)) {
            return position;
        }
        synchronized (this) {
            Position cursorPosition = excludePendingBatchIndexes(position);
            if (trackBatchAcks && AckSetStateUtil.hasAckSet(cursorPosition)) {
                syncBatchPositionAckSetForTransaction(cursorPosition);
            }
            return cursorPosition;
        }
    }

    private Position excludePendingBatchIndexes(Position position) {
        if (!batchIndexAckEnabled || individualAckOfTransaction == null || individualAckOfTransaction.isEmpty()) {
            return position;
        }
        var pending = individualAckPositions.get(position);
        if (pending == null || pending.right <= 0 || !AckSetStateUtil.hasAckSet(pending.left)) {
            return position;
        }
        // Only acknowledge indexes that were still available before merging this ack. The cursor intersects
        // this with its own ack set, so previously committed indexes stay acknowledged. Use the batch size
        // supplied by the transaction since trailing zero words may be absent from the pending ack set.
        BitSet remaining = BitSet.valueOf(getAckSetArrayOrNull(pending.left));
        remaining.flip(0, pending.right);
        long[] ackSet = getAckSetArrayOrNull(position);
        if (ackSet != null) {
            remaining.or(BitSet.valueOf(ackSet));
        }
        return createPositionWithAckSet(position.getLedgerId(), position.getEntryId(), remaining.toLongArray());
    }

    @Override
    public synchronized void syncBatchPositionAckSetForTransaction(Position position) {
        if (individualAckPositions == null) {
            individualAckPositions = new ConcurrentSkipListMap<>();
        }
        // sync don't carry the batch size
        // when one position is ack by transaction the batch size is for `and` operation.
        if (!individualAckPositions.containsKey(position)) {
            // The caller acknowledges the position in the cursor next, and that must not include the acks of
            // transactions that are merged into this map meanwhile. Without batch index acks, the cursor ignores the
            // acks of a part of a batch. Acks that overlap can only complete the batch there by sharing the position.
            Position pending = batchIndexAckEnabled ? copyWithAckSet(position) : position;
            this.individualAckPositions.put(position, new MutablePair<>(pending, 0));
        } else {
            andAckSet(this.individualAckPositions.get(position).left, position);
        }
    }

    @Override
    public synchronized boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        if (!individualAckPositions.containsKey(position)) {
            return true;
        } else {
            position = individualAckPositions.get(position).left;
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                BitSetRecyclable bitSetRecyclable = BitSetRecyclable.valueOf(positionAckSet);
                if (bitSetRecyclable.isEmpty()) {
                    bitSetRecyclable.recycle();
                    return true;
                } else {
                    bitSetRecyclable.recycle();
                    return false;
                }
            } else {
                return true;
            }
        }
    }

    protected synchronized void handleAbort(TxnID txnID, AckType ignored) {
        // Older brokers could log a cumulative abort for individual acks. A rejected cumulative ack
        // can also be recovered after the cursor advances past the ack it conflicted with.
        if (holdsCumulativeAck(txnID)) {
            cumulativeAckOfTransaction = null;
        }
        if (individualAckOfTransaction != null) {
            var pendingAckMessageForCurrentTxn = individualAckOfTransaction.get(txnID);
            if (pendingAckMessageForCurrentTxn != null) {
                individualAckAbortCommon(txnID, pendingAckMessageForCurrentTxn);
            }
        }
    }

    /**
     * The entries of an aborted transaction are redelivered by the dispatcher, possibly to another consumer. A
     * consumer that received an entry and acknowledged part of it in the transaction still holds its pending ack
     * and the unacked messages of it, which nothing else releases once the entry is acknowledged through the
     * consumer that receives the redelivery.
     */
    private void releaseConsumersPendingAcks(List<Position> positions) {
        if (!Subscription.isIndividualAckMode(persistentSubscription.getType())) {
            return;
        }
        for (Consumer subscriptionConsumer : persistentSubscription.getConsumers()) {
            for (Position position : positions) {
                subscriptionConsumer.removePendingAckAndDecrementUnacked(position.getLedgerId(),
                        position.getEntryId());
            }
        }
    }

    private void individualAckAbortCommon(TxnID txnID, Map<Position, MutablePair<Position, Integer>> currentTxn) {
        for (Position position : currentTxn.keySet()) {
            long[] entryValueAckSet = getAckSetArrayOrNull(position);
            MutablePair<Position, Integer> merged = individualAckPositions.get(position);
            if (entryValueAckSet != null && merged != null) {
                BitSetRecyclable thisBitSet =
                        BitSetRecyclable.valueOf(entryValueAckSet);
                int batchSize = merged.right;
                thisBitSet.flip(0, batchSize);
                AckSetState individualAckPositionAckSetState =
                        AckSetStateUtil.getAckSetState(merged.left);
                BitSetRecyclable otherBitSet =
                        BitSetRecyclable.valueOf(individualAckPositionAckSetState.getAckSet());
                otherBitSet.or(thisBitSet);
                if (otherBitSet.cardinality() == batchSize) {
                    individualAckPositions.remove(position);
                } else {
                    individualAckPositionAckSetState.setAckSet(otherBitSet.toLongArray());
                }
                otherBitSet.recycle();
                thisBitSet.recycle();
            } else {
                individualAckPositions.remove(position);
            }
        }
        removeIndividualTransaction(txnID);
    }

    private void removeIndividualTransaction(TxnID txnID) {
        individualAckOfTransaction.remove(txnID);
        if (replayedIndividualCommits != null && replayedIndividualCommits.remove(txnID)
                && replayedIndividualCommits.isEmpty()) {
            replayedIndividualCommits = null;
        }
    }

    protected synchronized void handleCommit(TxnID txnID, AckType ackType, Map<String, Long> properties) {
        if (ackType == AckType.Cumulative) {
            if (holdsCumulativeAck(txnID)) {
                persistentSubscription.acknowledgeMessageAsync(
                        Collections.singletonList(this.cumulativeAckOfTransaction.getValue()),
                        AckType.Cumulative, properties);
                cumulativeAckOfTransaction = null;
            }
        } else {
            if (individualAckOfTransaction != null) {
                var currentTxn = individualAckOfTransaction.get(txnID);
                if (currentTxn != null) {
                    // Reset waits for replay. Submit the historical ACK now, even during a timestamp lookup.
                    if (replayedIndividualCommits == null) {
                        replayedIndividualCommits = new HashSet<>();
                    }
                    replayedIndividualCommits.add(txnID);
                    applyIndividualAck(txnID, currentTxn, null);
                }
            }
            if (holdsCumulativeAck(txnID)) {
                this.cumulativeAckOfTransaction = null;
            }
        }
    }

    private CompletableFuture<Void> applyIndividualAck(TxnID txnID,
                                                       Map<Position, MutablePair<Position, Integer>> currentTxn,
                                                       Map<String, Long> properties) {
        return persistentSubscription.acknowledgeMessageAsync(new ArrayList<>(currentTxn.keySet()),
                AckType.Individual, properties).thenRunAsync(() -> {
                    synchronized (PendingAckHandleImpl.this) {
                        removeIndividualTransaction(txnID);
                    }
                }, internalPinnedExecutor);
    }

    private CompletableFuture<Void> individualAckCommitCommon(TxnID txnID,
                                                              Map<Position, MutablePair<Position, Integer>> currentTxn,
                                                              Map<String, Long> properties) {
        if (currentTxn == null) {
            return CompletableFuture.completedFuture(null);
        }
        // COMMIT is already in the pending-ack log. A reset rebuilds the masks of open transactions,
        // so apply this ACK against the resulting cursor state, even if the reset fails.
        CompletableFuture<Void> reset = persistentSubscription.getLastCursorResetFuture();
        if (reset != null && !reset.isDone()) {
            return commitIndividualAckAfterReset(txnID, properties, reset);
        }
        return applyIndividualAck(txnID, currentTxn, properties).exceptionallyCompose(error -> {
            // A new reset can start between the check and cursor admission. Only retry a
            // rejected ACK. A persistence failure may have already changed the cursor.
            if (FutureUtil.unwrapCompletionException(error) instanceof CursorResetInProgressException) {
                CompletableFuture<Void> latest = persistentSubscription.getLastCursorResetFuture();
                if (latest != null && latest != reset) {
                    return commitIndividualAckAfterReset(txnID, properties, latest);
                }
            }
            return CompletableFuture.failedFuture(error);
        });
    }

    private CompletableFuture<Void> commitIndividualAckAfterReset(TxnID txnID, Map<String, Long> properties,
                                                                   CompletableFuture<Void> reset) {
        return reset.handle((__, error) -> null).thenComposeAsync(__ -> {
            synchronized (PendingAckHandleImpl.this) {
                if (checkIfClose()) {
                    return CompletableFuture.failedFuture(
                            new ServiceUnitNotReadyException("Pending ack handle closed"));
                }
                // A duplicate commit may have finished, or another reset may have been admitted.
                return individualAckCommitCommon(txnID, individualAckOfTransaction.get(txnID), properties);
            }
        }, internalPinnedExecutor);
    }

    private void handleIndividualAck(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        if (positions.isEmpty()) {
            return;
        }
        log.debug()
                .attr("txnId", txnID.toString())
                .attr("positions", positions)
                .log("Individual acks");
        if (individualAckOfTransaction == null) {
            individualAckOfTransaction = new LinkedMap<>();
        }
        if (individualAckPositions == null) {
            individualAckPositions = new ConcurrentSkipListMap<>();
        }

        var txnAcks = individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());
        for (MutablePair<Position, Integer> ack : positions) {
            MutablePair<Position, Integer> previous = txnAcks.putIfAbsent(ack.left, ack);
            if (previous != null && getAckSetArrayOrNull(ack.left) != null) {
                andAckSet(previous.left, ack.left);
            }
            mergeIndividualAckPosition(individualAckPositions, ack);
        }
    }

    private static Position copyWithAckSet(Position position) {
        long[] ackSet = getAckSetArrayOrNull(position);
        return createPositionWithAckSet(position.getLedgerId(), position.getEntryId(),
                ackSet == null ? null : Arrays.copyOf(ackSet, ackSet.length));
    }

    private static void mergeIndividualAckPosition(Map<Position, MutablePair<Position, Integer>> positions,
                                                   MutablePair<Position, Integer> ack) {
        Position position = ack.left;
        long[] ackSet = getAckSetArrayOrNull(position);
        if (ackSet == null) {
            positions.putIfAbsent(position, ack);
            return;
        }
        MutablePair<Position, Integer> merged = positions.get(position);
        if (merged == null) {
            // Merging another transaction's indexes must not change the mask this transaction commits.
            positions.put(position, MutablePair.of(copyWithAckSet(position), ack.right));
        } else {
            merged.setRight(ack.right);
            andAckSet(merged.left, position);
        }
    }

    private void handleCumulativeAck(TxnID txnID, Position position) {
        if (this.cumulativeAckOfTransaction == null) {
            this.cumulativeAckOfTransaction = MutablePair.of(txnID, position);
        } else if (this.cumulativeAckOfTransaction.getKey().equals(txnID)
                && compareToWithAckSet(position, this.cumulativeAckOfTransaction.getValue()) > 0) {
            this.cumulativeAckOfTransaction.setValue(position);
        }
    }

    synchronized void clearRecoveredCumulativeAck() {
        cumulativeAckOfTransaction = null;
    }

    protected void handleCumulativeAckRecover(TxnID txnID, Position position) {
        if ((position.compareTo(persistentSubscription.getCursor()
                .getMarkDeletedPosition()) > 0) && (cumulativeAckOfTransaction == null
                || (cumulativeAckOfTransaction.getKey().equals(txnID)
                && compareToWithAckSet(position, cumulativeAckOfTransaction.getValue()) > 0))) {
            handleCumulativeAck(txnID, position);
        }
    }

    protected synchronized void handleIndividualAckRecover(TxnID txnID,
                                                           List<MutablePair<Position, Integer>> positions) {
        for (MutablePair<Position, Integer> positionIntegerMutablePair : positions) {
            Position position = positionIntegerMutablePair.left;

            // If try to ack message already acked by committed transaction or
            // normal acknowledge,throw exception.
            if (persistentSubscription.getCursor().isMessageDeleted(position)) {
                return;
            }

            long[] positionAckSet = getAckSetArrayOrNull(position);

            if (positionAckSet != null) {
                int batchSize = positionIntegerMutablePair.right;
                if (isAckSetOverlap(positionAckSet,
                        persistentSubscription.getCursor().getBatchPositionAckSet(position), batchSize)) {
                    return;
                }

                if (individualAckPositions != null
                        && individualAckPositions.containsKey(position) && isAckSetOverlap(
                        getAckSetArrayOrNull(individualAckPositions.get(position).getLeft()), positionAckSet,
                        batchSize)) {
                    return;
                }
            } else {
                if (individualAckPositions != null
                        && individualAckPositions.containsKey(position)) {
                    return;
                }
            }
        }
        handleIndividualAck(txnID, positions);
    }

    public String getTopicName() {
        return topicName;
    }

    public String getSubName() {
        return subName;
    }

    @Override
    public synchronized void clearIndividualPosition(Position position) {
        if (individualAckPositions == null) {
            return;
        }

        individualAckPositions.remove(position);

        while (individualAckPositions.firstEntry() != null) {
            if (individualAckPositions.firstKey().compareTo(persistentSubscription
                    .getCursor().getMarkDeletedPosition()) < 0) {
                individualAckPositions.remove(individualAckPositions.firstKey());
            } else {
                break;
            }
        }
    }

    @Override
    public synchronized void rebuildIndividualAckPositionsAfterReset() {
        // A successful reset supersedes all ACKs submitted during replay. Their cursor callbacks
        // may still be queued on the pinned executor, but these transactions are already committed.
        if (replayedIndividualCommits != null) {
            replayedIndividualCommits.forEach(individualAckOfTransaction::remove);
            replayedIndividualCommits = null;
        }
        var previous = individualAckPositions;
        if (previous == null) {
            return;
        }
        // An individual ack can prune entries below mark-delete even while a transaction is open.
        // Rebuild solely from open transactions, including entries missing from the old map.
        ConcurrentSkipListMap<Position, MutablePair<Position, Integer>> rebuilt = new ConcurrentSkipListMap<>();
        if (individualAckOfTransaction != null) {
            for (var txnAcks : individualAckOfTransaction.values()) {
                for (var ack : txnAcks.values()) {
                    mergeIndividualAckPosition(rebuilt, ack);
                }
            }
        }
        individualAckPositions = rebuilt;
        log.debug(e -> {
            long retained = previous.keySet().stream().filter(rebuilt::containsKey).count();
            e.attr("readPosition", persistentSubscription.getCursor().getReadPosition())
                    .attr("droppedPositions", previous.size() - retained)
                    .attr("retainedPositions", retained)
                    .attr("restoredPositions", rebuilt.size() - retained)
                    .log("Rebuilt individual pending acks after cursor reset");
        });
    }

    @Override
    public CompletableFuture<PendingAckHandle> pendingAckHandleFuture() {
        return pendingAckHandleCompletableFuture;
    }

    @Override
    public synchronized TransactionPendingAckStats getStats(boolean lowWaterMarks) {
        TransactionPendingAckStats transactionPendingAckStats = new TransactionPendingAckStats();
        transactionPendingAckStats.state = this.getState().name();
        if (lowWaterMarks) {
            transactionPendingAckStats.lowWaterMarks = this.lowWaterMarks;
        }
        if (individualAckOfTransaction != null) {
            transactionPendingAckStats.ongoingTxnSize = individualAckOfTransaction.size();
        } else {
            transactionPendingAckStats.ongoingTxnSize = 0;
        }
        transactionPendingAckStats.recoverStartTime = recoverTime.getRecoverStartTime();
        transactionPendingAckStats.recoverEndTime = recoverTime.getRecoverEndTime();
        return transactionPendingAckStats;
    }

    public void completeHandleFuture() {
        this.pendingAckHandleCompletableFuture.complete(PendingAckHandleImpl.this);
        if (recoverTime.getRecoverStartTime() != 0L && recoverTime.getRecoverEndTime() == 0L) {
            recoverTime.setRecoverEndTime(System.currentTimeMillis());
        }
    }

    public void exceptionHandleFuture(Throwable t) {
        // Preserve Close atomically: closeAsync() changes the state outside the handle monitor.
        // Resetting it after a separate close check could allow initPendingAckStore() to reopen the store.
        boolean retryable = isRetryableException(t);
        if (retryable && changeToNoneStateIfNotClosed()) {
            long retryTime = backoff.next().toMillis();
            log.warn()
                    .attr("name", persistentSubscription.getTopic().getName())
                    .attr("retryTimeMs", retryTime)
                    .exception(t)
                    .log("Failed to init transaction pending ack. It will be retried");
            transactionOpTimer.newTimeout((timeout) -> init(), retryTime, TimeUnit.MILLISECONDS);
            return;
        }
        log.error()
                .exception(t)
                .log("PendingAckHandleImpl init fail!");
        handleCacheRequest();
        changeToErrorState();
        // ToDo: Add a new serverError `TransactionComponentLoadFailedException`
        //  and before that a `Unknown` will be returned first.
        // Keep the original store future, including for non-retryable replay failures, so closeAsync()
        // can still close the store. Report initialization failure through the handle future below.
        final boolean completedNow = this.pendingAckHandleCompletableFuture.completeExceptionally(
                new BrokerServiceException(
                String.format("[%s][%s] Failed to init transaction pending ack.", topicName, subName)));
        if (completedNow) {
            recoverTime.setRecoverEndTime(System.currentTimeMillis());
        }
    }

    private static boolean isRetryableException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return (realCause instanceof ManagedLedgerException
                && !(realCause instanceof ManagedLedgerException.ManagedLedgerFencedException)
                && !(realCause instanceof ManagedLedgerException.NonRecoverableLedgerException))
                || realCause instanceof PulsarClientException.BrokerPersistenceException
                || realCause instanceof PulsarClientException.LookupException
                || realCause instanceof PulsarClientException.ConnectException
                || realCause instanceof MetadataStoreException
                || realCause instanceof BKException;
    }

    @Override
    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID) {
        TransactionInPendingAckStats transactionInPendingAckStats = new TransactionInPendingAckStats();
        if (cumulativeAckOfTransaction != null && cumulativeAckOfTransaction.getLeft().equals(txnID)) {
            Position position = cumulativeAckOfTransaction.getRight();
            StringBuilder stringBuilder = new StringBuilder()
                    .append(position.getLedgerId())
                    .append(':')
                    .append(position.getEntryId());
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                BitSetRecyclable bitSetRecyclable =
                        BitSetRecyclable.valueOf(positionAckSet);
                if (!bitSetRecyclable.isEmpty()) {
                    stringBuilder.append(":").append(bitSetRecyclable.nextSetBit(0) - 1);
                }
            }
            transactionInPendingAckStats.cumulativeAckPosition = stringBuilder.toString();
        }
        return transactionInPendingAckStats;
    }

    @Override
    public PendingAckHandleStats getPendingAckHandleStats() {
        return handleStats;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        changeToCloseState();
        handleStats.close();
        synchronized (PendingAckHandleImpl.this) {
            if (this.pendingAckStoreFuture != null) {
                CompletableFuture<Void> closeFuture = new CompletableFuture<>();
                this.pendingAckStoreFuture.whenComplete((pendingAckStore, e) -> {
                    if (e != null) {
                        // init pending ack store fail, close don't need to
                        // retry and throw exception, complete directly
                        closeFuture.complete(null);
                    } else {
                        pendingAckStore.closeAsync().whenComplete((q, ex) -> {
                            if (ex != null) {
                                Throwable t = FutureUtil.unwrapCompletionException(ex);
                                closeFuture.completeExceptionally(t);
                            } else {
                                closeFuture.complete(null);
                            }
                        });
                    }
                });

                return closeFuture;
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }
    }

    public CompletableFuture<ManagedLedger> getStoreManageLedger() {
        if (this.pendingAckStoreFuture != null && this.pendingAckStoreFuture.isDone()) {
            return this.pendingAckStoreFuture.thenCompose(pendingAckStore -> {
                if (pendingAckStore instanceof MLPendingAckStore) {
                    return ((MLPendingAckStore) pendingAckStore).getManagedLedger();
                } else {
                    return FutureUtil.failedFuture(
                            new NotAllowedException("Pending ack handle don't use managedLedger!"));
                }
            });
        } else {
            return FutureUtil.failedFuture(new ServiceUnitNotReadyException("Pending ack have not init success!"));
        }
    }

    @Override
    public PositionInPendingAckStats checkPositionInPendingAckState(Position position, Integer batchIndex) {
        if (!state.equals(State.Ready)) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAckNotReady);
        }
        if (persistentSubscription.getCursor().getPersistentMarkDeletedPosition() != null && position.compareTo(
                        persistentSubscription.getCursor().getPersistentMarkDeletedPosition()) <= 0) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.MarkDelete);
        } else if (individualAckPositions == null) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
        }
        MutablePair<Position, Integer> positionIntegerMutablePair = individualAckPositions.get(position);
        if (positionIntegerMutablePair != null) {
            if (batchIndex == null) {
                return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
            } else {
                if (batchIndex < 0 || batchIndex >= positionIntegerMutablePair.right) {
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.InvalidPosition);
                }
                BitSetRecyclable bitSetRecyclable = BitSetRecyclable
                        .valueOf(getAckSetArrayOrNull(positionIntegerMutablePair.left));
                if (bitSetRecyclable.get(batchIndex)) {
                    bitSetRecyclable.recycle();
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
                } else {
                    bitSetRecyclable.recycle();
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
                }
            }
        } else {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
        }
    }

    @VisibleForTesting
    public Map<Position, MutablePair<Position, Integer>> getIndividualAckPositions() {
        return individualAckPositions;
    }

    @Override
    public boolean checkIfPendingAckStoreInit() {
        return this.pendingAckStoreFuture != null && this.pendingAckStoreFuture.isDone();
    }

    @Override
    public Position getPositionInPendingAck(Position position) {
        if (individualAckPositions != null) {
            MutablePair<Position, Integer> positionPair = this.individualAckPositions.get(position);
            if (positionPair != null) {
                return positionPair.getLeft();
            }
        }
        return null;
    }

    protected void handleCacheRequest() {
        while (true) {
            Runnable runnable = acceptQueue.poll();

            if (runnable != null) {
                runnable.run();
            } else {
                break;
            }
        }
    }
}
