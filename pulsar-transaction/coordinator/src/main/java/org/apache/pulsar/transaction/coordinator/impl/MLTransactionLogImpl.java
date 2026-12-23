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
package org.apache.pulsar.transaction.coordinator.impl;

import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER;
import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER_LEN;
import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_VERSION_LEN;
import io.netty.buffer.ByteBuf;
import io.netty.util.Timer;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionLog;
import org.apache.pulsar.transaction.coordinator.TransactionLogReplayCallback;
import org.apache.pulsar.transaction.coordinator.proto.BatchedTransactionMetadataEntry;
import org.apache.pulsar.transaction.coordinator.proto.TransactionMetadataEntry;
import org.jctools.queues.MessagePassingQueue;
import org.jctools.queues.SpscArrayQueue;

@CustomLog
public class MLTransactionLogImpl implements TransactionLog {
    private final ManagedLedgerFactory managedLedgerFactory;
    private final ManagedLedgerConfig managedLedgerConfig;
    private ManagedLedger managedLedger;

    public static final String TRANSACTION_LOG_PREFIX = "__transaction_log_";

    private ManagedCursor cursor;

    public static final String TRANSACTION_SUBSCRIPTION_NAME = "transaction.subscription";

    private final SpscArrayQueue<Entry> entryQueue;

    private final long tcId;

    private final TopicName topicName;

    private TxnLogBufferedWriter<TransactionMetadataEntry> bufferedWriter;

    private final Timer timer;

    private final TxnLogBufferedWriterConfig txnLogBufferedWriterConfig;

    private final TxnLogBufferedWriterMetricsStats bufferedWriterMetrics;

    public MLTransactionLogImpl(TransactionCoordinatorID tcID,
                                ManagedLedgerFactory managedLedgerFactory,
                                ManagedLedgerConfig managedLedgerConfig,
                                TxnLogBufferedWriterConfig txnLogBufferedWriterConfig,
                                Timer timer,
                                TxnLogBufferedWriterMetricsStats bufferedWriterMetrics) {
        this.topicName = getMLTransactionLogName(tcID);
        this.tcId = tcID.getId();
        this.managedLedgerFactory = managedLedgerFactory;
        this.managedLedgerConfig = managedLedgerConfig;
        this.managedLedgerConfig.setLoggerContext(log.with().attr("tcId", tcId).build());
        this.timer = timer;
        this.txnLogBufferedWriterConfig = txnLogBufferedWriterConfig;
        if (txnLogBufferedWriterConfig.isBatchEnabled()) {
            this.managedLedgerConfig.setDeletionAtBatchIndexLevelEnabled(true);
        }
        // the transaction log keeps TransactionMetadataEntry records, not Pulsar messages
        this.managedLedgerConfig.setPulsarMessageEntries(false);
        this.entryQueue = new SpscArrayQueue<>(2000);
        this.bufferedWriterMetrics = bufferedWriterMetrics;
    }

    public static TopicName getMLTransactionLogName(TransactionCoordinatorID tcID) {
        return TopicName.get(TopicDomain.persistent.value(),
                NamespaceName.SYSTEM_NAMESPACE, TRANSACTION_LOG_PREFIX + tcID.getId());
    }

    @Override
    public CompletableFuture<Void> initialize() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        managedLedgerFactory.asyncOpen(topicName.getPersistenceNamingEncoding(),
                managedLedgerConfig,
                new AsyncCallbacks.OpenLedgerCallback() {
                    @Override
                    public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                        MLTransactionLogImpl.this.managedLedger = ledger;
                        MLTransactionLogImpl.this.bufferedWriter = new TxnLogBufferedWriter<>(
                                managedLedger, ((ManagedLedgerImpl) managedLedger).getExecutor(),
                                timer, TransactionLogDataSerializer.INSTANCE,
                                txnLogBufferedWriterConfig.getBatchedWriteMaxRecords(),
                                txnLogBufferedWriterConfig.getBatchedWriteMaxSize(),
                                txnLogBufferedWriterConfig.getBatchedWriteMaxDelayInMillis(),
                                txnLogBufferedWriterConfig.isBatchEnabled(),
                                bufferedWriterMetrics);

                        managedLedger.asyncOpenCursor(TRANSACTION_SUBSCRIPTION_NAME,
                                CommandSubscribe.InitialPosition.Earliest, new AsyncCallbacks.OpenCursorCallback() {
                                    @Override
                                    public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                                        MLTransactionLogImpl.this.cursor = cursor;
                                        future.complete(null);
                                    }

                                    @Override
                                    public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                                        future.completeExceptionally(exception);
                                    }
                                }, null);
                    }

                    @Override
                    public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        future.completeExceptionally(exception);
                    }
                }, null, null);
        return future;
    }

    @Override
    public void replayAsync(TransactionLogReplayCallback transactionLogReplayCallback) {
        new TransactionLogReplayer(transactionLogReplayCallback).start();
    }

    private void readAsync(int numberOfEntriesToRead,
                           AsyncCallbacks.ReadEntriesCallback readEntriesCallback) {
        cursor.asyncReadEntries(numberOfEntriesToRead, readEntriesCallback, System.nanoTime(), PositionFactory.LATEST);
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();

        managedLedger.asyncClose(new AsyncCallbacks.CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                log.info().attr("value", tcId).log("Transaction log with tcId :close managedLedger successful!");
                completableFuture.complete(null);
                bufferedWriter.close();
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                // If close managed ledger failure, should not close buffered writer.
                log.error().attr("value", tcId).log("Transaction log with tcId :close managedLedger fail!");
                completableFuture.completeExceptionally(exception);
            }
        }, null);

        return completableFuture;
    }

    @Override
    public CompletableFuture<Position> append(TransactionMetadataEntry transactionMetadataEntry) {
        CompletableFuture<Position> completableFuture = new CompletableFuture<>();
        bufferedWriter.asyncAddData(transactionMetadataEntry, new TxnLogBufferedWriter.AddDataCallback() {
            @Override
            public void addComplete(Position position, Object context) {
                completableFuture.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                log.error().exception(exception).log("Transaction log write transaction operation error");
                if (exception instanceof ManagedLedgerAlreadyClosedException) {
                    managedLedger.readyToCreateNewLedger();
                }
                completableFuture.completeExceptionally(exception);
            }
        }, null);

        return completableFuture;
    }

    public CompletableFuture<Void> deletePosition(List<Position> positions) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        // Change the flag in ackSet to deleted.
        for (Position position : positions) {
            if (position instanceof TxnBatchedPositionImpl batchedPosition){
                batchedPosition.setAckSetByIndex();
            }
        }
        this.cursor.asyncDelete(positions, new AsyncCallbacks.DeleteCallback() {
            @Override
            public void deleteComplete(Object position) {
                log.debug().attr("topic", topicName)
                        .attr("subscription", TRANSACTION_SUBSCRIPTION_NAME)
                        .attr("position", position).log("Deleted message");
                completableFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                log.warn().attr("topic", topicName)
                        .attr("subscription", TRANSACTION_SUBSCRIPTION_NAME)
                        .attr("position", ctx).exception(exception)
                        .log("Failed to delete message");
                completableFuture.completeExceptionally(exception);
            }
        }, null);
        return completableFuture;
    }

    public ManagedLedger getManagedLedger() {
        return this.managedLedger;
    }

    class TransactionLogReplayer {

        private final FillEntryQueueCallback fillEntryQueueCallback;
        private final TransactionLogReplayCallback transactionLogReplayCallback;

        TransactionLogReplayer(TransactionLogReplayCallback transactionLogReplayCallback) {
            this.fillEntryQueueCallback = new FillEntryQueueCallback();
            this.transactionLogReplayCallback = transactionLogReplayCallback;
        }

        public void start() {
            ManagedLedgerException readFailure;
            while ((readFailure = replayUntilReadFailure()) != null) {
                // The cursor is closed after the wait if the broker shut down meanwhile. Another read would then end
                // the replay as complete, and nobody would close the store.
                if (!canRetryRead(readFailure) || !waitBeforeReadRetry() || cursor.isClosed()) {
                    transactionLogReplayCallback.replayFailed(readFailure);
                    return;
                }
            }
            transactionLogReplayCallback.replayComplete();
        }

        private boolean canRetryRead(ManagedLedgerException readFailure) {
            // A non-recoverable failure gets here only when autoSkipNonRecoverableData is disabled. The read position
            // then stays at the lost data, and every retry fails too.
            // A rejected completion means that the managed ledger executor is shutting down. The read position has
            // already moved past the entries that were not delivered, so a retry would skip them.
            return !(readFailure instanceof ManagedLedgerException.NonRecoverableLedgerException)
                    && !(readFailure.getCause() instanceof RejectedExecutionException);
        }

        /**
         * Waits on the replay thread, which has nothing else to do until the replay ends.
         *
         * @return false if the thread was interrupted, because its executor is being shut down
         */
        private boolean waitBeforeReadRetry() {
            long delayMs = fillEntryQueueCallback.nextReadRetryDelayMs();
            log.warn().attr("tcId", tcId).attr("retryDelayMs", delayMs)
                    .log("Transaction log read failed during the replay, retrying it");
            try {
                Thread.sleep(delayMs);
                return true;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }

        /**
         * Replays the entries up to the end of the log, or up to a failed read. The entries that were read before the
         * failure have been handled when this method returns, and the next call continues after them.
         *
         * @return the read failure, or null if the replay is complete
         */
        private ManagedLedgerException replayUntilReadFailure() {
            while (fillEntryQueueCallback.fillQueue() || entryQueue.size() > 0) {
                Entry entry = entryQueue.poll();
                if (entry != null) {
                    try {
                        List<TransactionMetadataEntry> logs = deserializeEntry(entry);
                        if (logs.isEmpty()){
                            continue;
                        } else if (logs.size() == 1){
                            TransactionMetadataEntry log = logs.get(0);
                            transactionLogReplayCallback.handleMetadataEntry(entry.getPosition(), log);
                        } else {
                            /**
                             * 1. Query batch index of current entry from cursor.
                             * 2. Filter the data which has already ack.
                             * 3. Build batched position and handle valid data.
                             */
                            long[] ackSetAlreadyAck = cursor.getDeletedBatchIndexesAsLongArray(
                                    PositionFactory.create(entry.getLedgerId(), entry.getEntryId()));
                            BitSetRecyclable bitSetAlreadyAck = null;
                            if (ackSetAlreadyAck != null){
                                bitSetAlreadyAck = BitSetRecyclable.valueOf(ackSetAlreadyAck);
                            }
                            int batchSize = logs.size();
                            for (int batchIndex = 0; batchIndex < batchSize; batchIndex++){
                                if (bitSetAlreadyAck != null && !bitSetAlreadyAck.get(batchIndex)){
                                   continue;
                                }
                                TransactionMetadataEntry log = logs.get(batchIndex);
                                TxnBatchedPositionImpl batchedPosition = new TxnBatchedPositionImpl(entry.getLedgerId(),
                                        entry.getEntryId(), batchSize, batchIndex);
                                transactionLogReplayCallback.handleMetadataEntry(batchedPosition, log);
                            }
                            if (ackSetAlreadyAck != null){
                                bitSetAlreadyAck.recycle();
                            }
                        }
                    } finally {
                        entry.release();
                    }
                } else {
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException e) {
                        //no-op
                    }
                }
            }
            return fillEntryQueueCallback.takeReadFailure();
        }
    }

    public static List<TransactionMetadataEntry> deserializeEntry(ByteBuf buffer){
        // Check whether it is batched Entry.
        buffer.markReaderIndex();
        short magicNum = buffer.readShort();
        buffer.resetReaderIndex();
        if (magicNum == BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER){
            // skip magic num and version mark.
            buffer.skipBytes(BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER_LEN + BATCHED_ENTRY_DATA_PREFIX_VERSION_LEN);
            BatchedTransactionMetadataEntry batchedLog = new BatchedTransactionMetadataEntry();
            batchedLog.parseFrom(buffer, buffer.readableBytes());
            return batchedLog.getTransactionLogsList();
        } else {
            TransactionMetadataEntry log = new TransactionMetadataEntry();
            log.parseFrom(buffer, buffer.readableBytes());
            return Collections.singletonList(log);
        }
    }

    public static List<TransactionMetadataEntry> deserializeEntry(Entry entry){
        return deserializeEntry(entry.getDataBuffer());
    }

    class FillEntryQueueCallback implements AsyncCallbacks.ReadEntriesCallback {

        private final AtomicLong outstandingReadsRequests = new AtomicLong(0);
        private volatile boolean isReadable = true;
        // A read failure that the replay thread has not handled yet. No read is issued while it is set.
        private volatile ManagedLedgerException readFailure;
        // Not thread-safe. The replay thread uses it only when no read is outstanding.
        private final Backoff readRetryBackoff = Backoff.create();
        private static final int NUMBER_OF_PER_READ_ENTRY = 100;

        boolean fillQueue() {
            if (entryQueue.size() + NUMBER_OF_PER_READ_ENTRY < entryQueue.capacity()
                    && outstandingReadsRequests.get() == 0) {
                // Checked after outstandingReadsRequests, because readEntriesFailed sets it before the decrement.
                if (readFailure != null) {
                    return false;
                }
                if (cursor.hasMoreEntries()) {
                    outstandingReadsRequests.incrementAndGet();
                    readAsync(NUMBER_OF_PER_READ_ENTRY, this);
                    return isReadable;
                } else {
                    return false;
                }
            } else {
                return isReadable;
            }
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            entryQueue.fill(new MessagePassingQueue.Supplier<Entry>() {
                private int i = 0;
                @Override
                public Entry get() {
                    Entry entry = entries.get(i);
                    i++;
                    return entry;
                }
            }, entries.size());

            readRetryBackoff.reset();
            outstandingReadsRequests.decrementAndGet();
        }

        /**
         * Returns the failure that stopped the reads, or null, and allows reads again.
         */
        ManagedLedgerException takeReadFailure() {
            ManagedLedgerException failure = readFailure;
            readFailure = null;
            return failure;
        }

        long nextReadRetryDelayMs() {
            return readRetryBackoff.next().toMillis();
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            if (managedLedgerConfig.isAutoSkipNonRecoverableData()
                    && exception instanceof ManagedLedgerException.NonRecoverableLedgerException
                    || exception instanceof ManagedLedgerException.ManagedLedgerFencedException
                    || exception instanceof ManagedLedgerException.CursorAlreadyClosedException) {
                isReadable = false;
            } else {
                readFailure = exception;
                outstandingReadsRequests.decrementAndGet();
            }
            log.error().exception(exception).log("Transaction log init fail error!");
        }

    }

    /**
     * Used only for buffered writer. Since all cmd-writes in buffered writer are in the same thread, so we can use
     * threadLocal variables here. Why need to be on the same thread ?
     * Because {@link BatchedTransactionMetadataEntry#clear()} will modifies the elements in the attribute
     * {@link BatchedTransactionMetadataEntry#getTransactionLogsList()} ()}, this will cause problems by multi-thread
     * write.
     */
    private static final FastThreadLocal<BatchedTransactionMetadataEntry> localBatchedTransactionLogCache =
            new FastThreadLocal<>() {
                @Override
                protected BatchedTransactionMetadataEntry initialValue() throws Exception {
                    return new BatchedTransactionMetadataEntry();
                }
            };

    private static class TransactionLogDataSerializer
            implements TxnLogBufferedWriter.DataSerializer<TransactionMetadataEntry>{

        private static final TransactionLogDataSerializer INSTANCE = new TransactionLogDataSerializer();

        @Override
        public int getSerializedSize(TransactionMetadataEntry data) {
            return data.getSerializedSize();
        }

        @Override
        public ByteBuf serialize(TransactionMetadataEntry data) {
            int transactionMetadataEntrySize = data.getSerializedSize();
            ByteBuf buf =
                    PulsarByteBufAllocator.DEFAULT.buffer(transactionMetadataEntrySize, transactionMetadataEntrySize);
            data.writeTo(buf);
            return buf;
        }

        @Override
        public ByteBuf serialize(ArrayList<TransactionMetadataEntry> transactionLogArray) {
            // Since all writes are in the same thread, so we can use threadLocal variables here.
            BatchedTransactionMetadataEntry data = localBatchedTransactionLogCache.get();
            data.clear();
            data.addAllTransactionLogs(transactionLogArray);
            int bytesSize = data.getSerializedSize();
            ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(bytesSize, bytesSize);
            data.writeTo(buf);
            return buf;
        }
    }
}