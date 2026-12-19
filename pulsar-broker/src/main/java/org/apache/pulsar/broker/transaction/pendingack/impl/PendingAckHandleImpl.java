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
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetEmpty;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetOverlap;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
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
     * The map is for transaction with position witch was individual acked by this transaction.
     * <p>
     *     If the position is no batch position, it will be added to the map.
     * <p>
     *     If the position is batch position and it does not exits the map, will be added to the map.
     *     If the position is batch position and it exits the map, will do operation `and` for this
     *     two positions bit set.
     * <p>
     *     Not thread safe: it is only modified on {@link #internalPinnedExecutor} while holding the handle's monitor.
     */
    private LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction;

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

    // Ordinary ACKs share the delivery view, but belong to the current cursor position, not to a transaction.
    private volatile ConcurrentSkipListMap<Position, OrdinaryBatchAck> ordinaryBatchAcks;
    private volatile long ordinaryAckGeneration;

    private record OrdinaryBatchAck(Position position, int batchSize) {
    }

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
                }, internalPinnedExecutor);
    }

    private void initPendingAckStore() {
        CompletableFuture<PendingAckStore> storeFuture;
        synchronized (this) {
            if (!changeToInitializingState()) {
                return;
            }
            // Publish ownership before calling the provider so closeAsync() also waits for a store
            // whose creation has started but whose future has not yet been returned.
            storeFuture = new CompletableFuture<>();
            this.pendingAckStoreFuture = storeFuture;
        }
        storeFuture.thenAccept(pendingAckStore -> {
            if (!checkIfClose()) {
                recoverTime.setRecoverStartTime(System.currentTimeMillis());
                pendingAckStore.replayAsync(this, internalPinnedExecutor);
            }
        }).exceptionallyAsync(e -> {
            exceptionHandleFuture(FutureUtil.unwrapCompletionException(e));
            return null;
        }, internalPinnedExecutor);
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

        this.pendingAckStoreFuture.thenAccept(pendingAckStore ->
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
                                //in order to jude the bit set is over lap, so set the covering
                                // the batch size bit to 1,should know the two
                                // bit set don't have the same point is 0
                                BitSetRecyclable bitSetRecyclable =
                                        BitSetRecyclable.valueOf(positionAckSet);
                                if (positionIntegerMutablePair.right > bitSetRecyclable.size()) {
                                    bitSetRecyclable.set(positionIntegerMutablePair.right);
                                }
                                bitSetRecyclable.set(positionIntegerMutablePair.right, bitSetRecyclable.size());
                                long[] ackSetOverlap = bitSetRecyclable.toLongArray();
                                bitSetRecyclable.recycle();
                                if (isAckSetOverlap(ackSetOverlap, persistentSubscription.getCursor()
                                                .getBatchPositionAckSet(position))) {
                                    String errorMsg = "[" + topicName + "][" + subName + "] Transaction:"
                                            + txnID + " try to ack message:"
                                            + position + " already acked before.";
                                    log.error(errorMsg);
                                    completableFuture
                                            .completeExceptionally(new TransactionConflictException(errorMsg));
                                    return;
                                }

                                if (overlapsPendingBatchAck(position, ackSetOverlap)) {
                                    String errorMsg = "[" + topicName + "][" + subName + "] Transaction:"
                                            + txnID + " try to ack batch message:"
                                            + position + " in pending ack status.";
                                    log.error(errorMsg);
                                    completableFuture
                                            .completeExceptionally(new TransactionConflictException(errorMsg));
                                    return;
                                }
                            } else {
                                if (getPositionInPendingAck(position) != null) {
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

        this.pendingAckStoreFuture.thenAccept(pendingAckStore ->
                pendingAckStore.appendCumulativeAck(txnID, position).thenAcceptAsync(v -> {
                        log.debug()
                                .attr("txnId", txnID)
                                .attr("position", position)
                                .log("cumulativeAcknowledgeMessage");
                                        if (position.compareTo(persistentSubscription.getCursor()
                            .getMarkDeletedPosition()) <= 0) {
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
                        String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                                + " try to cumulative batch ack position: " + position + " within range of current "
                                + "currentPosition: " + cumulativeAckOfTransaction.getValue();
                        log.error(errorMsg);
                        completableFuture.completeExceptionally(new TransactionConflictException(errorMsg));
                        return;
                    }

                    handleCumulativeAck(txnID, position);
                    completableFuture.complete(null);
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

    private void internalCommitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark,
                                   CompletableFuture<Void> commitFuture) {
        // It's valid to create transaction then commit without doing any operation, which will cause
        // pendingAckMessagesMap to be null.
        if (this.cumulativeAckOfTransaction != null) {
            if (cumulativeAckOfTransaction.getKey().equals(txnID)) {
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
                commitFuture.complete(null);
            }
        } else {
            pendingAckStoreFuture.thenAccept(pendingAckStore ->
                    pendingAckStore.appendCommitMark(txnID, AckType.Individual).thenAcceptAsync(v -> {
                        synchronized (PendingAckHandleImpl.this) {
                            if (individualAckOfTransaction != null && individualAckOfTransaction.containsKey(txnID)) {
                                HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                                        individualAckOfTransaction.get(txnID);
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
        if (this.cumulativeAckOfTransaction != null) {
            pendingAckStoreFuture.thenAccept(pendingAckStore ->
                    pendingAckStore.appendAbortMark(txnId, AckType.Cumulative).thenAcceptAsync(v -> {
                            log.debug()
                                    .attr("txnId", txnId)
                                    .log("Transaction pending ack store abort cumulative success");
                        // another commit or abort may have cleared it while the abort mark was being written
                        if (cumulativeAckOfTransaction != null && cumulativeAckOfTransaction.getKey().equals(txnId)) {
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
        } else if (this.individualAckOfTransaction != null) {
            pendingAckStoreFuture.thenAccept(pendingAckStore ->
                    pendingAckStore.appendAbortMark(txnId, AckType.Individual).thenAcceptAsync(v -> {
                        synchronized (PendingAckHandleImpl.this) {
                            HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                                    individualAckOfTransaction.get(txnId);
                            if (pendingAckMessageForCurrentTxn != null) {
                                    log.debug()
                                            .attr("txnId", txnId)
                                            .log("Transaction pending ack store abort individual success");
                                                                individualAckAbortCommon(txnId,
                                                                        pendingAckMessageForCurrentTxn);
                                persistentSubscription.redeliverUnacknowledgedMessages(consumer,
                                        new ArrayList<>(pendingAckMessageForCurrentTxn.values()));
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
                    })
            ).exceptionally(e -> {
                log.error().attr("txnId", txnId).exception(e).log("abortTxn");
                abortFuture.completeExceptionally(e);
                return null;
            });
        } else {
            abortFuture.complete(null);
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

    @Override
    public long getOrdinaryAckGeneration() {
        return ordinaryAckGeneration;
    }

    @Override
    public synchronized void recordOrdinaryBatchAcks(long generation, List<Position> positions) {
        if (generation != ordinaryAckGeneration) {
            return;
        }
        for (Position position : positions) {
            long[] ackSet = getAckSetArrayOrNull(position);
            if (ackSet == null) {
                continue;
            }
            if (ordinaryBatchAcks == null) {
                ordinaryBatchAcks = new ConcurrentSkipListMap<>();
            }
            OrdinaryBatchAck previous = ordinaryBatchAcks.get(position);
            long[] remaining = previous == null ? ackSet : andAckSet(getAckSetArrayOrNull(previous.position()), ackSet);
            Position updated = createPositionWithAckSet(position.getLedgerId(), position.getEntryId(), remaining);
            ordinaryBatchAcks.put(position, new OrdinaryBatchAck(updated, previous == null ? 0 : previous.batchSize()));
        }
    }

    @Override
    public synchronized void discardOrdinaryBatchAcks() {
        ordinaryBatchAcks = null;
        ordinaryAckGeneration++;
    }

    @Override
    public synchronized boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        Position pending = getPositionInPendingAck(position);
        long[] ackSet = pending == null ? null : getAckSetArrayOrNull(pending);
        return ackSet == null || isAckSetEmpty(ackSet);
    }

    protected void handleAbort(TxnID txnID, AckType ackType) {
        if (ackType == AckType.Cumulative) {
            this.cumulativeAckOfTransaction = null;
        } else {
            if (this.individualAckOfTransaction != null) {
                HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                        individualAckOfTransaction.get(txnID);
                if (pendingAckMessageForCurrentTxn != null) {
                    individualAckAbortCommon(txnID, pendingAckMessageForCurrentTxn);
                }
            }
        }
    }

    private void individualAckAbortCommon(TxnID txnID, HashMap<Position, Position> currentTxn) {
        for (Map.Entry<Position, Position> entry :
                currentTxn.entrySet()) {
            long[] entryValueAckSet = getAckSetArrayOrNull(entry.getValue());
            if (entryValueAckSet != null
                    && individualAckPositions.containsKey(entry.getValue())) {
                BitSetRecyclable thisBitSet =
                        BitSetRecyclable.valueOf(entryValueAckSet);
                int batchSize = individualAckPositions.get(entry.getValue()).right;
                thisBitSet.flip(0, batchSize);
                AckSetState individualAckPositionAckSetState =
                        AckSetStateUtil.getAckSetState(individualAckPositions.get(entry.getValue()).left);
                BitSetRecyclable otherBitSet =
                        BitSetRecyclable.valueOf(individualAckPositionAckSetState.getAckSet());
                otherBitSet.or(thisBitSet);
                if (otherBitSet.cardinality() == batchSize) {
                    // The ordinary ACK remains visible to diagnostics after the transaction reservation is removed.
                    var ordinaryAcks = ordinaryBatchAcks;
                    if (ordinaryAcks != null) {
                        ordinaryAcks.computeIfPresent(entry.getKey(), (position, ordinaryAck) ->
                                new OrdinaryBatchAck(ordinaryAck.position(), batchSize));
                    }
                    individualAckPositions.remove(entry.getValue());
                } else {
                    individualAckPositionAckSetState.setAckSet(otherBitSet.toLongArray());
                }
                otherBitSet.recycle();
                thisBitSet.recycle();
            } else {
                individualAckPositions.remove(entry.getValue());
            }
        }
        individualAckOfTransaction.remove(txnID);
    }

    protected void handleCommit(TxnID txnID, AckType ackType, Map<String, Long> properties) {
        if (ackType == AckType.Cumulative) {
            if (this.cumulativeAckOfTransaction != null) {
                persistentSubscription.acknowledgeMessageAsync(
                        Collections.singletonList(this.cumulativeAckOfTransaction.getValue()),
                        AckType.Cumulative, properties);
            }
            this.cumulativeAckOfTransaction = null;
        } else {
            if (this.individualAckOfTransaction != null) {
                HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                        individualAckOfTransaction.get(txnID);
                if (pendingAckMessageForCurrentTxn != null) {
                    individualAckCommitCommon(txnID, pendingAckMessageForCurrentTxn, null);
                }
            }
        }
    }

    private CompletableFuture<Void> individualAckCommitCommon(TxnID txnID,
                                                              HashMap<Position, Position> currentTxn,
                                                              Map<String, Long> properties) {
        if (currentTxn == null) {
            return CompletableFuture.completedFuture(null);
        }
        // The cursor completes the ack on its own thread, while other transactions may be updating
        // individualAckOfTransaction, so the removal must go back to the pinned executor and the lock.
        return acknowledgeIndividualPositionsForCommit(txnID, currentTxn, properties).thenCompose(acknowledged -> {
            if (!acknowledged) {
                return CompletableFuture.completedFuture(null);
            }
            return CompletableFuture.runAsync(() -> {
                synchronized (PendingAckHandleImpl.this) {
                    if (individualAckOfTransaction.get(txnID) == currentTxn) {
                        individualAckOfTransaction.remove(txnID);
                    }
                }
            }, internalPinnedExecutor);
        });
    }

    private CompletableFuture<Boolean> acknowledgeIndividualPositionsForCommit(TxnID txnID,
            HashMap<Position, Position> currentTxn, Map<String, Long> properties) {
        return persistentSubscription.acknowledgeMessageAsync(new ArrayList<>(currentTxn.values()),
                AckType.Individual, properties).thenApply(ignored -> true).exceptionallyCompose(error -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(error);
                    if (!(cause instanceof CursorResetInProgressException reset)) {
                        return CompletableFuture.failedFuture(error);
                    }
                    // Keep the original commit operation and retry only the cursor ACK after this reset.
                    return reset.getResetCompletion().thenComposeAsync(ignored -> {
                        synchronized (PendingAckHandleImpl.this) {
                            if (state == State.Close) {
                                return CompletableFuture.failedFuture(new ServiceUnitNotReadyException(
                                        "Pending ack handle is closed"));
                            }
                            if (individualAckOfTransaction.get(txnID) != currentTxn) {
                                return CompletableFuture.completedFuture(false);
                            }
                            return acknowledgeIndividualPositionsForCommit(txnID, currentTxn, properties);
                        }
                    }, internalPinnedExecutor).exceptionallyCompose(retryError -> {
                        Throwable retryCause = FutureUtil.unwrapCompletionException(retryError);
                        return CompletableFuture.failedFuture(retryCause instanceof CursorAlreadyClosedException
                                ? new ServiceUnitNotReadyException(retryCause.getMessage(), retryCause) : retryError);
                    });
                });
    }

    private void handleIndividualAck(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        for (int i = 0; i < positions.size(); i++) {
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

            Position position = positions.get(i).left;
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {

                HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                        individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());

                if (pendingAckMessageForCurrentTxn.containsKey(position)) {
                    andAckSet(pendingAckMessageForCurrentTxn.get(position), position);
                } else {
                    pendingAckMessageForCurrentTxn.put(position, position);
                }

                if (!individualAckPositions.containsKey(position)) {
                    /**
                     *  if the position does not exist in individualAckPositions {@link individualAckPositions},
                     *  should new the same position and put the new position into
                     *  the individualAckPositions {@link individualAckPositions}
                     *  because when another ack the same batch message will change the ackSet with the new transaction
                     *  when the tc commits the first txn will ack all of the ackSet which has in pending ack status
                     *  individualAckPositions{@link individualAckPositions} can't include the same position
                     *  object on individualAckOfTransaction {@link individualAckOfTransaction}
                     */
                    MutablePair<Position, Integer> positionPair = positions.get(i);
                    long[] positionPairLeftAckSet = getAckSetArrayOrNull(positionPair.left);
                    positionPair.left = createPositionWithAckSet(positionPair.left.getLedgerId(),
                            positionPair.left.getEntryId(),
                            Arrays.copyOf(positionPairLeftAckSet, positionPairLeftAckSet.length));
                    this.individualAckPositions.put(position, positionPair);
                } else {
                    MutablePair<Position, Integer> positionPair =
                            this.individualAckPositions.get(position);
                    positionPair.setRight(positions.get(i).right);
                    andAckSet(positionPair.getLeft(), position);
                }

            } else {
                HashMap<Position, Position> pendingAckMessageForCurrentTxn =
                        individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());
                pendingAckMessageForCurrentTxn.put(position, position);
                this.individualAckPositions.putIfAbsent(position, positions.get(i));
            }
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

    protected void handleCumulativeAckRecover(TxnID txnID, Position position) {
        if ((position.compareTo(persistentSubscription.getCursor()
                .getMarkDeletedPosition()) > 0) && (cumulativeAckOfTransaction == null
                || (cumulativeAckOfTransaction.getKey().equals(txnID)
                && compareToWithAckSet(position, cumulativeAckOfTransaction.getValue()) > 0))) {
            handleCumulativeAck(txnID, position);
        }
    }

    protected void handleIndividualAckRecover(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        for (MutablePair<Position, Integer> positionIntegerMutablePair : positions) {
            Position position = positionIntegerMutablePair.left;

            // If try to ack message already acked by committed transaction or
            // normal acknowledge,throw exception.
            if (persistentSubscription.getCursor().isMessageDeleted(position)) {
                return;
            }

            long[] positionAckSet = getAckSetArrayOrNull(position);

            if (positionAckSet != null) {
                //in order to jude the bit set is over lap, so set the covering
                // the batch size bit to 1,should know the two
                // bit set don't have the same point is 0
                BitSetRecyclable bitSetRecyclable =
                        BitSetRecyclable.valueOf(positionAckSet);
                if (positionIntegerMutablePair.right > bitSetRecyclable.size()) {
                    bitSetRecyclable.set(positionIntegerMutablePair.right);
                }
                bitSetRecyclable.set(positionIntegerMutablePair.right, bitSetRecyclable.size());
                long[] ackSetOverlap = bitSetRecyclable.toLongArray();
                bitSetRecyclable.recycle();
                if (isAckSetOverlap(ackSetOverlap,
                        persistentSubscription.getCursor().getBatchPositionAckSet(position))) {
                    return;
                }

                if (overlapsPendingBatchAck(position, ackSetOverlap)) {
                    return;
                }
            } else {
                if (getPositionInPendingAck(position) != null) {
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
        var cursor = persistentSubscription.getCursor();
        if ((individualAckPositions == null && ordinaryBatchAcks == null) || !cursor.isMessageDeleted(position)) {
            return;
        }
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        if (ordinaryBatchAcks != null) {
            ordinaryBatchAcks.remove(position);
            ordinaryBatchAcks.headMap(markDeletePosition, false).clear();
        }
        if (individualAckPositions != null) {
            individualAckPositions.remove(position);
            individualAckPositions.headMap(markDeletePosition, false).clear();
        }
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
        }
        var transactionAcks = individualAckPositions;
        MutablePair<Position, Integer> transactionAck = transactionAcks == null ? null : transactionAcks.get(position);
        OrdinaryBatchAck ordinaryAck = getOrdinaryBatchAck(position);
        Position pending = mergePendingAcks(position, transactionAck, ordinaryAck);
        if (pending != null) {
            if (batchIndex == null) {
                return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
            } else {
                int batchSize = transactionAck == null ? ordinaryAck.batchSize() : transactionAck.right;
                if (batchIndex < 0 || batchIndex >= batchSize) {
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.InvalidPosition);
                }
                BitSetRecyclable bitSetRecyclable = BitSetRecyclable
                        .valueOf(getAckSetArrayOrNull(pending));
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
        var transactionAcks = individualAckPositions;
        MutablePair<Position, Integer> transactionAck = transactionAcks == null ? null : transactionAcks.get(position);
        return mergePendingAcks(position, transactionAck, getOrdinaryBatchAck(position));
    }

    private boolean overlapsPendingBatchAck(Position position, long[] ackSet) {
        Position pending = getPositionInPendingAck(position);
        return pending != null && isAckSetOverlap(getAckSetArrayOrNull(pending), ackSet);
    }

    private OrdinaryBatchAck getOrdinaryBatchAck(Position position) {
        var ordinaryAcks = ordinaryBatchAcks;
        return ordinaryAcks == null ? null : ordinaryAcks.get(position);
    }

    private static Position mergePendingAcks(Position position, MutablePair<Position, Integer> transactionAck,
            OrdinaryBatchAck ordinaryAck) {
        if (transactionAck == null) {
            return ordinaryAck == null ? null : ordinaryAck.position();
        }
        long[] transactionAckSet = getAckSetArrayOrNull(transactionAck.left);
        if (ordinaryAck == null || transactionAckSet == null) {
            return transactionAck.left;
        }
        long[] ackSet = andAckSet(transactionAckSet, getAckSetArrayOrNull(ordinaryAck.position()));
        return createPositionWithAckSet(position.getLedgerId(), position.getEntryId(), ackSet);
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
