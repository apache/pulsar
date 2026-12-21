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
package org.apache.pulsar.broker.transaction.pendingack;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;

/**
 * To store transaction pending ack.
 */
public interface PendingAckStore {
    /**
     * Replay pending ack to recover the pending ack subscription pending ack state.
     *
     * @param pendingAckHandle the handle of pending ack
     * @param executorService the replay executor service
     */
    void replayAsync(PendingAckHandleImpl pendingAckHandle, ExecutorService executorService);

    /**
     * Close the transaction pending ack store.
     *
     * @return a future represents the result of this operation
     */
    CompletableFuture<Void> closeAsync();

    /**
     * Append the individual pending ack operation to the ack persistent store.
     *
     * @param txnID {@link TxnID} transaction id.
     * @param positions {@link List} the list of position and batch size.
     * @return a future represents the result of this operation
     */
    CompletableFuture<Void> appendIndividualAck(TxnID txnID, List<MutablePair<Position, Integer>> positions);

    /**
     * Append the cumulative pending ack operation to the ack persistent store.
     *
     * @param txnID {@link TxnID} transaction id.
     * @param position {@link Position} the pending ack position.
     * @return a future represents the result of this operation
     */
    CompletableFuture<Void> appendCumulativeAck(TxnID txnID, Position position);

    /**
     * Append the pending ack commit mark to the ack persistent store.
     *
     * @param txnID {@link TxnID} the transaction id for add commit mark.
     * @param ackType {@link AckType} the ack type of the commit.
     * @return a future represents the result of this operation
     */
    CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType);

    /**
     * Append the pending ack abort mark to the ack persistent store.
     *
     * @param txnID {@link Position} the txnID
     * @param ackType {@link AckType} the ack type of the abort.
     * @return a future represents the result of this operation
     */
    CompletableFuture<Void> appendAbortMark(TxnID txnID, AckType ackType);

    /**
     * Prepare for a reset of the subscription cursor, before the reset is persisted. A store that keeps the
     * records of acknowledgements already applied to the cursor, to reapply them after a restart, must keep them
     * from being reapplied once the reset is persisted: the reset replaces that cursor state, and reapplying them
     * would undo the reset. The reset fails if the returned future fails. {@link #afterCursorReset} follows,
     * whether this succeeds or not.
     *
     * @return a future represents the result of this operation
     */
    default CompletableFuture<Void> beforeCursorReset() {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Complete the reset {@link #beforeCursorReset} prepared for. If the reset was not persisted, the cursor
     * state those records protect still stands, so a store must be able to reapply them again.
     *
     * @param persisted whether the cursor reset was persisted
     * @return a future represents the result of this operation
     */
    default CompletableFuture<Void> afterCursorReset(boolean persisted) {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Discard the records {@link #appendIndividualAck} or {@link #appendCumulativeAck} appended for an
     * acknowledgement the handle then rejected as a conflict. A store that replays its records in the order they
     * were appended rejects such an acknowledgement again on replay. A store that does not must discard its records,
     * or after a restart the rejected acknowledgement could take the place of the one accepted before it.
     *
     * @param txnID the transaction of the rejected acknowledgement
     * @param positions the positions and batch sizes it acknowledged, as appended
     * @param cumulative whether it was a cumulative acknowledgement
     * @return a future represents the result of this operation
     */
    default CompletableFuture<Void> discardRejectedAck(TxnID txnID, List<MutablePair<Position, Integer>> positions,
                                                       boolean cumulative) {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Apply the outcome of the transaction to the pending ack handle if the transaction is already committed or
     * aborted but the store has not applied that yet. This is for stores that learn the outcome asynchronously,
     * after the end-txn response was sent to the client.
     *
     * @param txnID {@link TxnID} the transaction id.
     * @return a future that completes once the outcome, if it is already decided, has been applied
     */
    default CompletableFuture<Void> applyIfTerminal(TxnID txnID) {
        return CompletableFuture.completedFuture(null);
    }
}