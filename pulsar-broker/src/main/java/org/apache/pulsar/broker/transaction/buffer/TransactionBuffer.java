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
package org.apache.pulsar.broker.transaction.buffer;

import com.google.common.annotations.Beta;
import io.netty.buffer.ByteBuf;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.transaction.exception.TransactionException.TransactionSealedException;
import org.apache.pulsar.broker.transaction.exception.buffer.TransactionBufferException.TransactionNotFoundException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;

/**
 * A class represent a transaction buffer. The transaction buffer
 * is per partition. All the messages published within transactions
 * are appended to a transaction buffer. They are not visible to consumers
 * or readers before the transaction is committed.
 *
 * <p>When committing transaction starts, the broker will append a `COMMITTED`
 * marker to the data partition first to mark the transaction is committed.
 * The broker knows the data ledger of the commit marker and calls
 * {@link TransactionBuffer#commitTxn(TxnID, long)} to commit and seal the buffer.
 *
 * <p>When the marker is appended to the data partition, all the entries are visible
 * to the consumers. So a transaction reader {@link TransactionBufferReader} will be
 * opened to read the entries when the broker sees the commit marker. There is a chance
 * broker crashes after writing the marker to data partition but before committing
 * the transaction in transaction buffer. That is fine. Because the transaction buffer
 * will fail opening the transaction buffer reader since the transaction is still marked
 * as open. The broker can keep retry until the TC (transaction coordinator) eventually
 * commits the buffer again.
 */
@Beta
public interface TransactionBuffer {

    /**
     * Return the metadata of a transaction in the buffer.
     *
     * @param txnID the transaction id
     * @return a future represents the result of the operation
     * @throws TransactionNotFoundException if the transaction is not in the buffer.
     */
    CompletableFuture<TransactionMeta> getTransactionMeta(TxnID txnID);

    /**
     * Append the buffer to the transaction buffer.
     *
     * <p>The entry will be indexed by <tt>txnId</tt> and <tt>sequenceId</tt>.
     *
     * @param txnId the transaction id
     * @param sequenceId the sequence id of the entry in this transaction buffer.
     * @param buffer the entry buffer
     * @return a future represents the result of the operation.
     * @throws TransactionSealedException if the transaction has been sealed.
     */
    CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer);

    /** Carry a native SEND through providers that support publish tracing. */
    default CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer,
                                                           PublishContext context) {
        PublishTrace trace = PublishTrace.from(context);
        if (trace != null) {
            trace.path("custom_txn");
        }
        return appendBufferToTxn(txnId, sequenceId, buffer);
    }

    /** Also identifies a duplicate transactional SEND, which never reaches append admission. */
    default String publishTracePath() {
        return "custom_txn";
    }

    /**
     * Add the entry of a non-transactional message to the topic's managed ledger, after the entries of the
     * transactional messages published before it: publishes are acknowledged in the order their entries are added,
     * and a producer acknowledged out of order drops its connection and re-sends its pending messages. A buffer
     * that hands the entry of a transactional message to the ledger some time after it's published holds back the
     * non-transactional entries published in the meantime.
     *
     * <p>The default implementation adds the entry right away.
     *
     * @param ledger the topic's managed ledger
     * @param headersAndPayload the entry, which the caller may release once this method returns
     * @param numberOfMessages the number of messages in the entry
     * @param callback the callback of the add
     * @param ctx the context passed to the callback
     */
    default void addEntryInPublishOrder(ManagedLedger ledger, ByteBuf headersAndPayload, int numberOfMessages,
                                        AddEntryCallback callback, Object ctx) {
        ledger.asyncAddEntry(headersAndPayload, numberOfMessages, callback, ctx);
    }

    /**
     * Open a {@link TransactionBufferReader} to read entries of a given transaction
     * starting from the provided <tt>sequenceId</tt>.
     *
     * @param txnID transaction id
     * @param startSequenceId the sequence id to start read
     * @return a future represents the result of open operation.
     * @throws TransactionNotFoundException if the transaction is not in the buffer.
     */
    CompletableFuture<TransactionBufferReader> openTransactionBufferReader(TxnID txnID, long startSequenceId);

    /**
     * Commit the transaction and seal the buffer for this transaction.
     *
     * <p>If a transaction is sealed, no more entries can be {@link #appendBufferToTxn(TxnID, long, ByteBuf)}.
     *
     * @param txnID the transaction id
     * @param lowWaterMark the low water mark of this transaction
     * @return a future represents the result of commit operation.
     * @throws TransactionNotFoundException if the transaction is not in the buffer.
     */
    CompletableFuture<Void> commitTxn(TxnID txnID, long lowWaterMark);

    /**
     * Abort the transaction and all the entries of this transaction will
     * be discarded.
     *
     * @param txnID the transaction id
     * @param lowWaterMark the low water mark of this transaction
     * @return a future represents the result of abort operation.
     * @throws TransactionNotFoundException if the transaction is not in the buffer.
     */
    CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark);

    /**
     * Purge all the data of the transactions who are committed and stored
     * in the provided data ledgers.
     *
     * <p>This method will be called by the broker before they delete the ledgers.
     * It ensures that all the transactions committed in those ledgers can be purged.
     *
     * @param dataLedgers the list of data ledgers.
     * @return a future represents the result of purge operations.
     */
    CompletableFuture<Void> purgeTxns(List<Long> dataLedgers);

    /**
     * Clear up the snapshot of the TransactionBuffer.
     *
     * @return Clear up operation result.
     */
    CompletableFuture<Void> clearSnapshot();

    /**
     * Clear up the snapshot of the TransactionBuffer and close it.
     */
    CompletableFuture<Void> clearSnapshotAndClose();

    /**
     * Close the buffer asynchronously.
     *
     * @return
     */
    CompletableFuture<Void> closeAsync();

    /**
     * Check if the txn is aborted.
     * TODO: To avoid broker oom, we will load the aborted txn from snapshot on demand.
     *       So we need the readPosition to check if the txn is loaded.
     * @param txnID {@link TxnID} txnId.
     * @param readPosition the persistent position of the txn message.
     * @return whether the txn is aborted.
     */
    boolean isTxnAborted(TxnID txnID, Position readPosition);

    /**
     * Check if the transaction is still ongoing (not committed and not aborted).
     *
     * @param txnID {@link TxnID} the transaction id.
     * @return whether the txn is ongoing (uncommitted).
     */
    boolean isTxnOngoing(TxnID txnID);

    /**
     * Sync max read position for normal publish.
     * @param position {@link Position} the position to sync.
     * @param isMarkerMessage whether the message is marker message.
     */
    void syncMaxReadPositionForNormalPublish(Position position, boolean isMarkerMessage);

    /**
     * Get the can read max position.
     * @return the stable position.
     */
    Position getMaxReadPosition();

    /**
     * Get the snapshot type.
     *
     * The snapshot type can be either "Single" or "Segment". In "Single" mode, a single snapshot log is used
     * to record the transaction buffer stats. In "Segment" mode, a snapshot segment topic is used to record
     * the stats, and a separate snapshot segment index topic is used to index these stats.
     *
     * @return the snapshot type
     */
    AbortedTxnProcessor.SnapshotType getSnapshotType();

    /**
     * Get transaction in buffer stats.
     * @return the transaction in buffer stats.
     */
    TransactionInBufferStats getTransactionInBufferStats(TxnID txnID);

    /**
     * Get transaction stats in buffer.
     * @return the transaction stats in buffer.
     */
    TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats);

    /**
     * Get transaction stats in buffer.
     * @return the transaction stats in buffer.
     */
    TransactionBufferStats getStats(boolean lowWaterMarks);

    /**
     * Wait TransactionBuffer recovers completely.
     *
     * @return a future that will be completed after the transaction buffer recover completely.
     */
    CompletableFuture<Void> checkIfTBRecoverCompletely();

    long getOngoingTxnCount();

    long getAbortedTxnCount();

    long getCommittedTxnCount();
}
