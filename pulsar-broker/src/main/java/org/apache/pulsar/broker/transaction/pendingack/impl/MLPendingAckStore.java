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

import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER;
import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER_LEN;
import static org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter.BATCHED_ENTRY_DATA_PREFIX_VERSION_LEN;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ComparisonChain;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.util.Timer;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException.PersistenceException;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckReplyCallBack;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.proto.BatchedPendingAckMetadataEntry;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadata;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadataEntry;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckOp;
import org.apache.pulsar.broker.transaction.util.LogIndexLagBackoff;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.transaction.coordinator.impl.TxnBatchedPositionImpl;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriter;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriterConfig;
import org.apache.pulsar.transaction.coordinator.impl.TxnLogBufferedWriterMetricsStats;
import org.jctools.queues.MessagePassingQueue;
import org.jctools.queues.SpscArrayQueue;

/**
 * The implement of the pending ack store by manageLedger.
 */
public class MLPendingAckStore implements PendingAckStore {

    private static final Logger LOG = Logger.get(MLPendingAckStore.class);
    private static final String SKIPPED_REPLAY_RANGES = "#pulsar_internal.pendingAckSkippedReplayRanges";
    static final String SKIPPED_LAST_LEDGER = "#pulsar_internal.pendingAckSkippedLastLedger";
    private static final int MAX_UNAVAILABLE_READ_RETRIES = 3;
    private final Logger log;

    private final ManagedLedger managedLedger;

    private final ManagedCursor cursor;

    private final SpscArrayQueue<Entry> entryQueue;

    //this is for replay
    private final Position lastConfirmedEntry;

    private Position currentLoadPosition;

    private final AtomicLong currentIndexLag = new AtomicLong(0);
    private volatile long maxIndexLag;

    protected Position maxAckPosition = PositionFactory.EARLIEST;
    private final LogIndexLagBackoff logIndexBackoff;

    /**
     * If the Batch feature is enabled by {@link #bufferedWriter}, {@link #handleMetadataEntry(Position, List)} is
     * executed after all data in the batch is written, instead of
     * {@link #handleMetadataEntry(Position, PendingAckMetadataEntry)} after each data is written. This is because
     * method {@link #clearUselessLogData()} deletes the data in the unit of Entry.
     */
    private final ArrayList<PendingAckMetadataEntry> batchedPendingAckLogsWaitingForHandle;

    /**
     * The map is for pending ack store clear useless data.
     * <p>
     *     key:the largest ack position of origin topic, corresponds to the value position.
     * <p>
     *     value:the position persistent by pendingAck log.
     * <p>
     *     It will judge the position with the max sub cursor position (key) whether smaller than the subCursor mark
     *     delete position.
     *     <p>
     *         If the max position (key) is smaller than the subCursor mark delete position,
     *         the log cursor will mark delete the position before log position (value).
     */
    final ConcurrentSkipListMap<Position, Position> pendingAckLogIndex;

    private final ManagedCursor subManagedCursor;

    private TxnLogBufferedWriter<PendingAckMetadataEntry> bufferedWriter;

    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();

    private final AtomicReference<CompletableFuture<Void>> bufferedWriterCloseFuture = new AtomicReference<>();

    private final Timer timer;

    @SuppressWarnings("unchecked")
    public MLPendingAckStore(ManagedLedger managedLedger, ManagedCursor cursor,
                             ManagedCursor subManagedCursor, long transactionPendingAckLogIndexMinLag,
                             TxnLogBufferedWriterConfig bufferedWriterConfig,
                             Timer timer, TxnLogBufferedWriterMetricsStats bufferedWriterMetrics, Executor executor) {
        this.managedLedger = managedLedger;
        this.cursor = cursor;
        this.log = LOG.with()
                .attr("managedLedger", managedLedger.getName())
                .attr("cursor", cursor.getName())
                .build();
        this.currentLoadPosition = this.cursor.getMarkDeletedPosition();
        this.entryQueue = new SpscArrayQueue<>(2000);
        this.lastConfirmedEntry = managedLedger.getLastConfirmedEntry();
        this.pendingAckLogIndex = new ConcurrentSkipListMap<>();
        this.subManagedCursor = subManagedCursor;
        this.timer = timer;
        this.logIndexBackoff = new LogIndexLagBackoff(transactionPendingAckLogIndexMinLag, Long.MAX_VALUE, 1);
        this.maxIndexLag = logIndexBackoff.next(0);
        this.bufferedWriter = new TxnLogBufferedWriter(managedLedger, executor,
                timer, PendingAckLogSerializer.INSTANCE,
                bufferedWriterConfig.getBatchedWriteMaxRecords(), bufferedWriterConfig.getBatchedWriteMaxSize(),
                bufferedWriterConfig.getBatchedWriteMaxDelayInMillis(), bufferedWriterConfig.isBatchEnabled(),
                bufferedWriterMetrics);
        this.batchedPendingAckLogsWaitingForHandle = new ArrayList<>();
    }

    @Override
    public void replayAsync(PendingAckHandleImpl pendingAckHandle, ExecutorService transactionReplayExecutor) {
        transactionReplayExecutor.execute(new PendingAckReplay(new MLPendingAckReplyCallBack(pendingAckHandle),
                transactionReplayExecutor));
    }

    //TODO can control the number of entry to read
    private void readAsync(int numberOfEntriesToRead,
                           AsyncCallbacks.ReadEntriesCallback readEntriesCallback, Position maxPosition) {
        cursor.asyncReadEntries(numberOfEntriesToRead, readEntriesCallback, System.nanoTime(), maxPosition);
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (!closeFuture.compareAndSet(null, result)) {
            return closeFuture.get();
        }
        // Publish the shared outcome before invoking callbacks, which may run inline or reenter close.
        try {
            cursor.asyncClose(new AsyncCallbacks.CloseCallback() {
                @Override
                public void closeComplete(Object ctx) {
                    closeManagedLedger(result, null);
                }

                @Override
                public void closeFailed(ManagedLedgerException exception, Object ctx) {
                    closeManagedLedger(result, exception);
                }
            }, null);
        } catch (Throwable error) {
            closeManagedLedger(result, error);
        }
        return result;
    }

    private void closeManagedLedger(CompletableFuture<Void> result, Throwable cursorError) {
        Throwable failure = FutureUtil.unwrapCompletionException(cursorError);
        if (failure instanceof BadVersionException || failure instanceof ManagedLedgerFencedException) {
            // This cursor checkpoints replay progress, not business ACK durability. A stale close must not
            // overwrite a newer owner's checkpoint; retained log entries can be replayed after reopening.
            log.debug().exceptionMessage(failure).log("Pending ACK replay cursor was fenced while closing");
            failure = null;
        }
        final Throwable cursorFailure = failure;
        try {
            managedLedger.asyncClose(new AsyncCallbacks.CloseCallback() {
                @Override
                public void closeComplete(Object ctx) {
                    closeBufferedWriter(result, cursorFailure);
                }

                @Override
                public void closeFailed(ManagedLedgerException exception, Object ctx) {
                    // A fenced managed ledger has already canceled its tasks and evicted its factory entry.
                    Throwable ledgerFailure = exception instanceof ManagedLedgerFencedException ? null : exception;
                    closeBufferedWriter(result, retainCloseFailure(cursorFailure, ledgerFailure));
                }
            }, null);
        } catch (Throwable error) {
            closeBufferedWriter(result, retainCloseFailure(cursorFailure, error));
        }
    }

    private void closeBufferedWriter(CompletableFuture<Void> result, Throwable failure) {
        closeBufferedWriter().whenComplete((ignored, error) ->
                completeClose(result, retainCloseFailure(failure, FutureUtil.unwrapCompletionException(error))));
    }

    private CompletableFuture<Void> closeBufferedWriter() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (!bufferedWriterCloseFuture.compareAndSet(null, result)) {
            return bufferedWriterCloseFuture.get();
        }
        // Replay failure can start cleanup before store close. A second writer.close() would return
        // immediately while the first cleanup is still queued, so share its actual completion here.
        FutureUtil.completeAfter(result, FutureUtil.supplySafely(bufferedWriter::close));
        return result;
    }

    private static Throwable retainCloseFailure(Throwable primary, Throwable additional) {
        if (primary == null) {
            return additional;
        }
        if (additional != null && primary != additional) {
            primary.addSuppressed(additional);
        }
        return primary;
    }

    private void completeClose(CompletableFuture<Void> result, Throwable failure) {
        if (failure == null) {
            log.debug("MLPendingAckStore closed successfully");
            result.complete(null);
        } else {
            log.debug().exceptionMessage(failure).log("MLPendingAckStore close failed after cleanup");
            // A failed subscription delete keeps this store and retries the close, so let the next caller start a
            // new attempt; the closing cursor and closed ledger complete it. Reset before completing so a retry
            // from a failure callback does not get this attempt. The writer cleanup outcome stays shared.
            closeFuture.compareAndSet(result, null);
            result.completeExceptionally(failure);
        }
    }

    @Override
    public CompletableFuture<Void> appendIndividualAck(TxnID txnID,
                                                       List<MutablePair<Position, Integer>> positions) {
        PendingAckMetadataEntry pendingAckMetadataEntry = new PendingAckMetadataEntry();
        pendingAckMetadataEntry.setPendingAckOp(PendingAckOp.ACK);
        pendingAckMetadataEntry.setAckType(AckType.Individual);
        List<PendingAckMetadata> pendingAckMetadataList = new ArrayList<>();
        positions.forEach(positionIntegerMutablePair -> {
            PendingAckMetadata pendingAckMetadata = new PendingAckMetadata();
            Position position = positionIntegerMutablePair.getLeft();
            int batchSize = positionIntegerMutablePair.getRight();
            long[] positionAckSet = AckSetStateUtil.getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                for (long l : positionAckSet) {
                    pendingAckMetadata.addAckSet(l);
                }
            }
            pendingAckMetadata.setLedgerId(position.getLedgerId());
            pendingAckMetadata.setEntryId(position.getEntryId());
            pendingAckMetadata.setBatchSize(batchSize);
            pendingAckMetadataList.add(pendingAckMetadata);
        });
        pendingAckMetadataEntry.addAllPendingAckMetadatas(pendingAckMetadataList);
        return appendCommon(pendingAckMetadataEntry, txnID);
    }

    @Override
    public CompletableFuture<Void> appendCumulativeAck(TxnID txnID, Position position) {
        PendingAckMetadataEntry pendingAckMetadataEntry = new PendingAckMetadataEntry();
        pendingAckMetadataEntry.setPendingAckOp(PendingAckOp.ACK);
        pendingAckMetadataEntry.setAckType(AckType.Cumulative);
        PendingAckMetadata pendingAckMetadata = new PendingAckMetadata();
        long[] positionAckSet = AckSetStateUtil.getAckSetArrayOrNull(position);
        if (positionAckSet != null) {
            for (long l : positionAckSet) {
                pendingAckMetadata.addAckSet(l);
            }
        }
        pendingAckMetadata.setLedgerId(position.getLedgerId());
        pendingAckMetadata.setEntryId(position.getEntryId());
        pendingAckMetadataEntry.addAllPendingAckMetadatas(Collections.singleton(pendingAckMetadata));
        return appendCommon(pendingAckMetadataEntry, txnID);
    }

    @Override
    public CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType) {
        PendingAckMetadataEntry pendingAckMetadataEntry = new PendingAckMetadataEntry();
        pendingAckMetadataEntry.setPendingAckOp(PendingAckOp.COMMIT);
        pendingAckMetadataEntry.setAckType(ackType);
        return appendCommon(pendingAckMetadataEntry, txnID);
    }

    @Override
    public CompletableFuture<Void> appendAbortMark(TxnID txnID, AckType ackType) {
        PendingAckMetadataEntry pendingAckMetadataEntry = new PendingAckMetadataEntry();
        pendingAckMetadataEntry.setPendingAckOp(PendingAckOp.ABORT);
        pendingAckMetadataEntry.setAckType(ackType);
        return appendCommon(pendingAckMetadataEntry, txnID);
    }

    private CompletableFuture<Void> appendCommon(PendingAckMetadataEntry pendingAckMetadataEntry, TxnID txnID) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        pendingAckMetadataEntry.setTxnidLeastBits(txnID.getLeastSigBits());
        pendingAckMetadataEntry.setTxnidMostBits(txnID.getMostSigBits());
        bufferedWriter.asyncAddData(pendingAckMetadataEntry, new TxnLogBufferedWriter.AddDataCallback() {

            @Override
            public void addComplete(Position position, Object ctx) {
                log.debug()
                        .attr("position", position)
                        .attr("txnId", txnID)
                        .attr("operation", pendingAckMetadataEntry.getPendingAckOp())
                        .log("MLPendingAckStore message append success");
                currentIndexLag.incrementAndGet();
                /**
                 * If the Batch feature is enabled by {@link #bufferedWriter},
                 * {@link #handleMetadataEntry(Position, List)} is executed after all data in the batch is written,
                 * instead of {@link #handleMetadataEntry(Position, PendingAckMetadataEntry)} after each data is
                 * written. This is because method {@link #clearUselessLogData()} deletes the data in the unit of Entry.
                 * {@link TxnLogBufferedWriter.AddDataCallback#addComplete} for elements in a batch is executed
                 * simultaneously and in strict order, so when the last element in a batch is complete, the whole
                 * batch is complete.
                 */
                if (position instanceof TxnBatchedPositionImpl batchedPosition){
                    batchedPendingAckLogsWaitingForHandle.add(pendingAckMetadataEntry);
                    if (batchedPosition.getBatchIndex() == batchedPosition.getBatchSize() - 1){
                        handleMetadataEntry(position, batchedPendingAckLogsWaitingForHandle);
                        batchedPendingAckLogsWaitingForHandle.clear();
                    }
                } else {
                    handleMetadataEntry(position, pendingAckMetadataEntry);
                }
                // Trim before completing, so the index this append leaves is in place when the caller resumes.
                clearUselessLogData();
                completableFuture.complete(null);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                log.error()
                        .exceptionMessage(exception)
                        .attr("operation", pendingAckMetadataEntry.getPendingAckOp())
                        .log("MLPendingAckStore message append failed");

                if (exception instanceof ManagedLedgerException.ManagedLedgerAlreadyClosedException) {
                    managedLedger.readyToCreateNewLedger();
                }
                completableFuture.completeExceptionally(new PersistenceException(exception));
            }
        }, null);
        return completableFuture;
    }

    /**
     * Build the index mapping of Transaction pending ack log (aka t-log) and Topic message log (aka m-log).
     * When m-log has been ack, t-log which holds m-log is no longer useful, this method builder the mapping of them.
     *
     * If a Ledger Entry has many t-log, we only need to care about the record that carries the largest acknowledgement
     * info. Because all Commit/Abort log after this record describes behavior acknowledgement, if the behavior
     * acknowledgement has been handle correct, these Commit/Abort log is no longer useful.
     * @param logPosition The position of batch log Entry.
     * @param logList Pending ack log records in a batch log Entry.
     */
    private void handleMetadataEntry(Position logPosition,
                                     List<PendingAckMetadataEntry> logList) {
        Stream<PendingAckMetadata> pendingAckMetaStream = logList.stream()
                .filter(log -> bothNotAbortAndCommitPredicate.test(log))
                .flatMap(log -> log.getPendingAckMetadatasList().stream());
        handleMetadataEntry(logPosition, pendingAckMetaStream);
    }

    private final Predicate<PendingAckMetadataEntry> bothNotAbortAndCommitPredicate = (pendingAckLog) ->
            pendingAckLog.getPendingAckOp() != PendingAckOp.ABORT
            && pendingAckLog.getPendingAckOp() != PendingAckOp.COMMIT;

    private void handleMetadataEntry(Position logPosition,
                                     PendingAckMetadataEntry pendingAckMetadataEntry) {
        // store the persistent position in to memory
        // store the max position of this entry retain
        if (bothNotAbortAndCommitPredicate.test(pendingAckMetadataEntry)) {
            handleMetadataEntry(logPosition, pendingAckMetadataEntry.getPendingAckMetadatasList().stream());
        }
    }

    private void handleMetadataEntry(Position logPosition, Stream<PendingAckMetadata> pendingAckListStream) {
        // store the persistent position in to memory
        // store the max position of this entry retain
        Optional<PendingAckMetadata> optional = pendingAckListStream
                .max((o1, o2) -> ComparisonChain.start().compare(o1.getLedgerId(),
                        o2.getLedgerId()).compare(o1.getEntryId(), o2.getEntryId()).result());
        optional.ifPresent(pendingAckMetadata -> {
            Position nowPosition = PositionFactory.create(pendingAckMetadata.getLedgerId(),
                    pendingAckMetadata.getEntryId());
            if (nowPosition.compareTo(maxAckPosition) > 0) {
                maxAckPosition = nowPosition;
            }
            if (currentIndexLag.get() >= maxIndexLag) {
                pendingAckLogIndex.compute(maxAckPosition,
                        (thisPosition, otherPosition) -> logPosition);
                maxIndexLag = logIndexBackoff.next(pendingAckLogIndex.size());
                currentIndexLag.set(0);
            }
        });
    }

    @VisibleForTesting
    void clearUselessLogData() {
        if (!pendingAckLogIndex.isEmpty()) {
            Position deletePosition = null;
            while (!pendingAckLogIndex.isEmpty()
                    && pendingAckLogIndex.firstKey() != null
                    && subManagedCursor.getPersistentMarkDeletedPosition() != null
                    && pendingAckLogIndex.firstEntry().getKey()
                    .compareTo(subManagedCursor.getPersistentMarkDeletedPosition()) <= 0) {
                deletePosition = pendingAckLogIndex.remove(pendingAckLogIndex.firstKey());
            }

            if (deletePosition != null) {
                maxIndexLag = logIndexBackoff.next(pendingAckLogIndex.size());
                Position finalDeletePosition = deletePosition;
                cursor.asyncMarkDelete(deletePosition,
                        new AsyncCallbacks.MarkDeleteCallback() {
                            @Override
                            public void markDeleteComplete(Object ctx) {
                                log.debug()
                                        .attr("position", finalDeletePosition)
                                        .log("Transaction pending ack store mark delete position success");
                            }

                            @Override
                            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                                log.error()
                                        .attr("position", finalDeletePosition)
                                        .exception(exception)
                                        .log("Transaction pending ack store mark delete position fail");
                            }
                        }, null);
            }
        }
    }

    // Each range records (last replayed position, last skipped position] in the pending ack log.
    private static RangeSet<Position> readSkippedReplayRanges(Map<String, String> properties) {
        RangeSet<Position> ranges = TreeRangeSet.create();
        String encoded = properties == null ? null : properties.get(SKIPPED_REPLAY_RANGES);
        if (encoded != null) {
            for (String range : encoded.split(",", -1)) {
                String[] positions = range.split(":", -1);
                if (positions.length != 4) {
                    throw new IllegalArgumentException("Invalid pending ack replay skip range");
                }
                ranges.add(Range.openClosed(
                        PositionFactory.create(Long.parseLong(positions[0]), Long.parseLong(positions[1])),
                        PositionFactory.create(Long.parseLong(positions[2]), Long.parseLong(positions[3]))));
            }
        }
        return ranges;
    }

    private Deque<Range<Position>> loadSkippedRanges() {
        RangeSet<Position> ranges = readSkippedReplayRanges(cursor.getCursorProperties());
        // A last ledger lost at open is already absent from the replay snapshot. Treat its boundary
        // like a read-time skip, including on later loads with force recovery turned off.
        for (var ledger : managedLedger.getLedgersInfo().values()) {
            for (int i = 0; i < ledger.getPropertiesCount(); i++) {
                var property = ledger.getPropertyAt(i);
                if (SKIPPED_LAST_LEDGER.equals(property.getKey())) {
                    Position prefix = PositionFactory.create(ledger.getLedgerId(), ledger.getEntries() - 1);
                    Position gap = PositionFactory.create(Long.parseLong(property.getValue()), -1);
                    ranges.add(Range.openClosed(prefix, gap));
                    break;
                }
            }
        }
        return new ArrayDeque<>(ranges.asRanges());
    }

    class PendingAckReplay implements Runnable {

        private final FillEntryQueueCallback fillEntryQueueCallback;
        private final PendingAckReplyCallBack pendingAckReplyCallBack;
        private final Executor replayExecutor;
        private final Backoff readRetryBackoff = Backoff.builder().build();
        private boolean retryingRead;
        private int unavailableReadRetries;
        private Deque<Range<Position>> skippedRanges;

        PendingAckReplay(PendingAckReplyCallBack pendingAckReplyCallBack, Executor replayExecutor) {
            this.fillEntryQueueCallback = new FillEntryQueueCallback();
            this.pendingAckReplyCallBack = pendingAckReplyCallBack;
            this.replayExecutor = replayExecutor;
        }

        @Override
        public void run() {
            try {
                if (cursor.isClosed()) {
                    failReplay(new ManagedLedgerException
                            .CursorAlreadyClosedException("MLPendingAckStore cursor have been closed."));
                    log.warn("MLPendingAckStore cursor have been closed, close replay thread");
                    return;
                }
                if (skippedRanges == null) {
                    skippedRanges = loadSkippedRanges();
                    skippedRanges.removeIf(range -> range.upperEndpoint().compareTo(currentLoadPosition) <= 0);
                }
                while (fillEntryQueueCallback.fillQueue(this)) {
                    if (retryingRead && fillEntryQueueCallback.hasReadSucceededSinceFailure()) {
                        retryingRead = false;
                        readRetryBackoff.reset();
                        unavailableReadRetries = 0;
                    }
                    Entry entry = entryQueue.poll();
                    if (entry != null) {
                        try {
                            currentLoadPosition = PositionFactory.create(entry.getLedgerId(), entry.getEntryId());
                            List<PendingAckMetadataEntry> logs = deserializeEntry(entry);
                            if (logs.isEmpty()){
                                continue;
                            } else if (logs.size() == 1){
                                currentIndexLag.incrementAndGet();
                                PendingAckMetadataEntry log = logs.get(0);
                                handleMetadataEntry(PositionFactory.create(entry.getLedgerId(), entry.getEntryId()),
                                        log);
                                pendingAckReplyCallBack.handleMetadataEntry(log);
                            } else {
                                int batchSize = logs.size();
                                for (int batchIndex = 0; batchIndex < batchSize; batchIndex++){
                                    PendingAckMetadataEntry log = logs.get(batchIndex);
                                    pendingAckReplyCallBack.handleMetadataEntry(log);
                                }
                                currentIndexLag.addAndGet(batchSize);
                                handleMetadataEntry(PositionFactory.create(entry.getLedgerId(), entry.getEntryId()),
                                        logs);
                            }
                        } finally {
                            entry.release();
                        }
                        clearUselessLogData();
                    } else {
                        // Covers a read that was issued but whose callback never arrives: no failure is
                        // ever delivered, so readEntriesFailed cannot notice the close. A cursor closed
                        // between two reads takes a different path -- that read fails synchronously in
                        // ManagedCursorImpl#asyncReadEntriesWithSkip, which clears isReadable and ends
                        // the loop through the existing read failure handling.
                        if (cursor.isClosed()) {
                            failReplay(new ManagedLedgerException
                                    .CursorAlreadyClosedException("MLPendingAckStore cursor was closed "
                                    + "while replaying."));
                            log.warn("MLPendingAckStore cursor was closed while replaying, close replay thread");
                            return;
                        }
                        try {
                            Thread.sleep(1);
                        } catch (InterruptedException e) {
                            // Restore the interrupt flag and stop. The replay is incomplete, so it must not
                            // be reported as successful: replayFailed() lets PendingAckHandleImpl decide
                            // whether to retry instead of leaving the handle Ready with partial state.
                            Thread.currentThread().interrupt();
                            failReplay(e);
                            log.warn()
                                    .exception(e)
                                    .log("Transaction pending ack replay thread was interrupted");
                            return;
                        }
                    }
                }
            } catch (Exception e) {
                failReplay(e);
                log.error().exception(e).log("Pending ack recover fail");
                return;
            }
            ManagedLedgerException readFailure = fillEntryQueueCallback.takeReadFailure();
            if (readFailure != null && lastConfirmedEntry.compareTo(currentLoadPosition) > 0) {
                // A read failed before the replay caught up. If it had already caught up, the failure of a
                // read beyond the last confirmed entry does not matter.
                boolean nonRecoverable = readFailure instanceof ManagedLedgerException.NonRecoverableLedgerException;
                boolean ledgerUnavailable = readFailure instanceof ManagedLedgerException.LedgerUnavailableException;
                if (managedLedger.getConfig().isLedgerForceRecovery() && !cursor.isClosed() && closeFuture.get() == null
                        && (nonRecoverable || (ledgerUnavailable
                        && unavailableReadRetries >= MAX_UNAVAILABLE_READ_RETRIES))) {
                    persistSkippedRange(readFailure);
                    return;
                } else if (nonRecoverable
                        || readFailure.getCause() instanceof RejectedExecutionException) {
                    // A non-recoverable failure means autoSkipNonRecoverableData is disabled (otherwise the
                    // replay was completed), so the read position cannot move and retrying can never succeed.
                    // A rejected completion means the read succeeded and moved the read position, but the
                    // managed ledger executor, which is shutting down, could not deliver the entries; retrying
                    // would skip them.
                    failReplay(readFailure);
                    return;
                } else {
                    unavailableReadRetries = ledgerUnavailable ? unavailableReadRetries + 1 : 0;
                    retryReadLater(readFailure);
                    return;
                }
            }
            if (!skippedRanges.isEmpty()) {
                // The replay can run out of entries before reaching a range if the ledger tail was removed.
                pendingAckReplyCallBack.replaySkipped();
            }
            stopReplay();
            pendingAckReplyCallBack.replayComplete();
        }

        private void persistSkippedRange(ManagedLedgerException readFailure) {
            Range<Position> skipped = Range.openClosed(currentLoadPosition, lastConfirmedEntry);
            stopReplay();
            // A concurrent mark-delete can advance the cursor version. Retry only the idempotent save.
            Futures.executeWithRetry(() -> cursor.updateCursorProperties(properties -> {
                RangeSet<Position> ranges = readSkippedReplayRanges(properties);
                Position checkpoint = cursor.getPersistentMarkDeletedPosition();
                if (checkpoint != null) {
                    ranges.remove(Range.atMost(checkpoint));
                }
                ranges.add(skipped);
                properties.put(SKIPPED_REPLAY_RANGES, ranges.asRanges().stream()
                        .map(range -> range.lowerEndpoint() + ":" + range.upperEndpoint())
                        .collect(Collectors.joining(",")));
                return properties;
            }), BadVersionException.class, 3).thenRunAsync(() -> {
                log.warn()
                        .exception(readFailure)
                        .attr("skippedRange", skipped)
                        .log("Force recovery skipped pending ack log entries. Messages may be redelivered");
                applySkippedRange(skipped.upperEndpoint());
                pendingAckReplyCallBack.replayComplete();
            }, replayExecutor).exceptionally(error -> {
                // Fail this handle if the checkpoint could not be saved. A new load can replay from the start.
                failReplay(new PersistenceException(FutureUtil.unwrapCompletionException(error)));
                return null;
            });
        }

        private void applySkippedRange(Position end) {
            pendingAckReplyCallBack.replaySkipped();
            currentLoadPosition = end;
            if (!cursor.isClosed() && cursor.getReadPosition().compareTo(end) <= 0) {
                cursor.seek(managedLedger.getNextValidPosition(end));
            }
        }

        /**
         * Pauses the replay after a transient read failure and resumes it after a backoff delay, releasing the
         * replay thread meanwhile: it is shared by every subscription assigned to it. The attempt continues
         * where it stopped, with its replayed state and the cursor left as they are. A failed read does not move
         * the cursor's read position, so nothing is skipped or replayed twice. Starting a new attempt instead
         * would replay the log again on top of the state the handle has already built, and the replay handlers
         * are not idempotent. The entries read before the failure have already been processed, see
         * {@link FillEntryQueueCallback#fillQueue()}.
         */
        private void retryReadLater(ManagedLedgerException readFailure) {
            long delayMs = readRetryBackoff.next().toMillis();
            retryingRead = true;
            log.warn()
                    .exceptionMessage(readFailure)
                    .attr("currentLoadPosition", currentLoadPosition)
                    .attr("retryDelayMs", delayMs)
                    .log("Pending ack replay read failed, retrying the read");
            try {
                timer.newTimeout(timeout -> {
                    try {
                        replayExecutor.execute(this);
                    } catch (RejectedExecutionException e) {
                        failReplay(e);
                    }
                }, delayMs, TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                // The timer has been stopped: the broker is shutting down.
                failReplay(e);
            }
        }

        /**
         * Ends the replay. Entries that were read but never processed are released, and any read that is
         * still in flight will release its entries itself instead of queueing them, so nothing is left
         * holding a buffer once the replay thread is gone. Called whenever the replay ends.
         */
        private void stopReplay() {
            for (Entry entry : fillEntryQueueCallback.stopAndDrain()) {
                entry.release();
            }
        }

        /**
         * Ends this replay attempt as failed. If the handle retries, it creates a new store and never closes this
         * one, so the buffered writer is closed here to cancel its recurring flush timer. Closing it is
         * idempotent, and no append can be in flight because acknowledgements are queued until the handle is
         * ready; if the handle gives up instead, the queued requests it then drains fail against the closed
         * writer rather than being persisted on top of an incomplete replay. The cursor and the managed ledger
         * stay open: they are cached and reused by the next attempt.
         */
        private void failReplay(Throwable t) {
            stopReplay();
            closeBufferedWriter();
            pendingAckReplyCallBack.replayFailed(t);
        }
    }

    private List<PendingAckMetadataEntry> deserializeEntry(Entry entry){
        ByteBuf buffer = entry.getDataBuffer();
        // Check whether it is batched Entry.
        buffer.markReaderIndex();
        short magicNum = buffer.readShort();
        buffer.resetReaderIndex();
        if (magicNum == BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER){
            // skip version
            buffer.skipBytes(BATCHED_ENTRY_DATA_PREFIX_MAGIC_NUMBER_LEN + BATCHED_ENTRY_DATA_PREFIX_VERSION_LEN);
            BatchedPendingAckMetadataEntry batchedPendingAckMetadataEntry = new BatchedPendingAckMetadataEntry();
            batchedPendingAckMetadataEntry.parseFrom(buffer, buffer.readableBytes());
            return batchedPendingAckMetadataEntry.getPendingAckLogsList();
        } else {
            PendingAckMetadataEntry pendingAckMetadataEntry = new PendingAckMetadataEntry();
            pendingAckMetadataEntry.parseFrom(buffer, buffer.readableBytes());
            return Collections.singletonList(pendingAckMetadataEntry);
        }
    }

    class FillEntryQueueCallback implements AsyncCallbacks.ReadEntriesCallback {

        private volatile boolean isReadable = true;
        /**
         * A read failure that the replay thread has not handled yet, or null. While it is set, no read is issued.
         */
        private volatile ManagedLedgerException readFailure;
        private volatile boolean readSucceededSinceFailure;
        private final AtomicLong outstandingReadsRequests = new AtomicLong(0);
        private static final int NUMBER_OF_PER_READ_ENTRY = 100;
        /**
         * Guards {@link #stopped} against {@link #readEntriesComplete}. A read can still be in flight when
         * the replay ends, and its completion can run concurrently on another thread, so handing ownership of the
         * entries over has to be atomic with respect to enqueuing them.
         */
        private final Object stopLock = new Object();
        private boolean stopped;

        boolean fillQueue(PendingAckReplay replay) {
            if (lastConfirmedEntry.compareTo(currentLoadPosition) <= 0 && replay.skippedRanges.isEmpty()) {
                return false;
            }
            // isReadable and readFailure must be checked after outstandingReadsRequests: readEntriesFailed sets
            // them before decrementing, so no read is ever issued after a failed one.
            if (entryQueue.size() + NUMBER_OF_PER_READ_ENTRY < entryQueue.capacity()
                    && outstandingReadsRequests.get() == 0
                    && isReadable
                    && readFailure == null) {
                var skippedRanges = replay.skippedRanges;
                while (!skippedRanges.isEmpty()
                        && cursor.getReadPosition().compareTo(skippedRanges.peek().lowerEndpoint()) > 0) {
                    // Apply the entire readable prefix before crossing the gap and clearing its cumulative ack.
                    if (!entryQueue.isEmpty()) {
                        return true;
                    }
                    replay.applySkippedRange(skippedRanges.remove().upperEndpoint());
                }
                if (lastConfirmedEntry.compareTo(currentLoadPosition) <= 0) {
                    return false;
                }
                if (cursor.hasMoreEntries()) {
                    outstandingReadsRequests.incrementAndGet();
                    Position maxPosition = lastConfirmedEntry;
                    if (!skippedRanges.isEmpty() && skippedRanges.peek().lowerEndpoint().compareTo(maxPosition) < 0) {
                        maxPosition = skippedRanges.peek().lowerEndpoint();
                    }
                    readAsync(NUMBER_OF_PER_READ_ENTRY, this, maxPosition);
                } else if (entryQueue.size() == 0) {
                    // Nothing left to read and everything read so far has been processed: the replay is
                    // done. The comparison with lastConfirmedEntry (a snapshot taken when this store was created)
                    // cannot detect this on its own because it compares that snapshot
                    // against currentLoadPosition, which starts at the cursor's mark-delete position,
                    // while whether anything can still be read is decided by the cursor's read position.
                    // Those two can disagree permanently, e.g. when the ledger holding the mark-delete
                    // position was trimmed and the cursor was recovered onto a later ledger. Entries
                    // below the mark-delete position have already been applied, so completing here is
                    // correct. TopicTransactionBuffer's equivalent loop was fixed the same way in
                    // https://github.com/apache/pulsar/pull/13739
                    log.debug()
                            .attr("lastConfirmedEntry", lastConfirmedEntry)
                            .attr("currentLoadPosition", currentLoadPosition)
                            .attr("markDeletePosition", cursor.getMarkDeletedPosition())
                            .attr("readPosition", cursor.getReadPosition())
                            .log("Pending ack replay stopped before reaching the last confirmed entry "
                                    + "because the cursor has nothing left to read");
                    isReadable = false;
                }
            }
            if (readFailure != null) {
                // Process the entries read before the failure, then let the replay thread handle it. Queued
                // entries hold read permits until they are released, so retrying first could fail forever.
                return !entryQueue.isEmpty();
            }
            return isReadable;
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            List<Entry> entriesToRelease = null;
            synchronized (stopLock) {
                if (stopped) {
                    // The replay already finished, so nothing will ever consume these.
                    entriesToRelease = entries;
                } else {
                    int filled = entryQueue.fill(new MessagePassingQueue.Supplier<Entry>() {
                        private int i = 0;
                        @Override
                        public Entry get() {
                            Entry entry = entries.get(i);
                            i++;
                            return entry;
                        }
                    }, entries.size());
                    if (filled < entries.size()) {
                        entriesToRelease = entries.subList(filled, entries.size());
                    }
                }
            }
            readSucceededSinceFailure = true;
            // Released outside the lock: releasing an entry can run a deallocation callback.
            if (entriesToRelease != null) {
                entriesToRelease.forEach(Entry::release);
            }
            outstandingReadsRequests.decrementAndGet();
        }

        /**
         * Stops accepting entries and returns everything still queued, so that the replay thread can
         * release them. Must only be called by the replay thread, which is the queue's single consumer.
         */
        List<Entry> stopAndDrain() {
            List<Entry> drained = new ArrayList<>();
            synchronized (stopLock) {
                stopped = true;
                Entry entry;
                while ((entry = entryQueue.poll()) != null) {
                    drained.add(entry);
                }
            }
            return drained;
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            // These failures complete the replay as if it had reached the end of the log: the unreadable
            // data is skipped by explicit configuration, or the store is being taken over or torn down
            // and the handle must still become ready to release its callers.
            boolean completesReplay = (managedLedger.getConfig().isAutoSkipNonRecoverableData()
                    && exception instanceof ManagedLedgerException.NonRecoverableLedgerException)
                    || exception instanceof ManagedLedgerException.ManagedLedgerFencedException
                    || exception instanceof ManagedLedgerException.CursorAlreadyClosedException;
            if (completesReplay) {
                // Nothing downstream logs this: the handle goes on to report a successful recovery.
                log.warn()
                        .exception(exception)
                        .attr("currentLoadPosition", currentLoadPosition)
                        .attr("lastConfirmedEntry", lastConfirmedEntry)
                        .log("Pending ack replay read failed, completing the replay");
                isReadable = false;
            } else {
                // Any other failure stops reading instead of re-issuing the same read in a hot loop; the replay
                // thread then retries it with backoff or fails the replay.
                readFailure = exception;
            }
            // Set before the decrement, see fillQueue().
            outstandingReadsRequests.decrementAndGet();
        }

        /**
         * Returns and clears the read failure that stopped the replay loop, or null, letting reads be issued
         * again. Only called by the replay thread once the loop has exited, when no read is in flight.
         */
        ManagedLedgerException takeReadFailure() {
            ManagedLedgerException failure = readFailure;
            readSucceededSinceFailure = false;
            readFailure = null;
            return failure;
        }

        boolean hasReadSucceededSinceFailure() {
            return readSucceededSinceFailure;
        }

    }

    public CompletableFuture<ManagedLedger> getManagedLedger() {
        return CompletableFuture.completedFuture(this.managedLedger);
    }

    public static String getTransactionPendingAckStoreSuffix(String originTopicName, String subName) {
        TopicName origin = TopicName.get(originTopicName);
        // URL-encode the subscription name so that any '/' characters it contains do not create
        // extra path segments when the resulting string is parsed as a topic name. TopicName.get
        // doesn't decode the local name: the encoded text stays in it literally, and the managed
        // ledger name encodes it once more (getPersistenceNamingEncoding).
        String encodedSubName = Codec.encode(subName);
        // Segment topics ("segment://tenant/ns/topic/<hexStart>-<hexEnd>-<segmentId>") cannot
        // host a derived pending-ack topic in the segment domain — the descriptor parser would
        // reject any name with extra dashes appended. Map to a flat persistent topic in the same
        // namespace, encoding the segment descriptor into the local name. The parent's local name
        // is URL-encoded so that a '/' in it does not create extra path segments. URL encoding
        // escapes ':', so the ':' separators keep the name unique for every parent, descriptor and
        // subscription.
        if (origin.isSegment()) {
            return String.format("persistent://%s/%s/%s:%s:%s:%s",
                    origin.getTenant(), origin.getNamespacePortion(), origin.getEncodedLocalName(),
                    origin.getSegmentDescriptor(), encodedSubName, SystemTopicNames.PENDING_ACK_STORE_SUFFIX);
        }
        return origin + "-" + encodedSubName + SystemTopicNames.PENDING_ACK_STORE_SUFFIX;
    }

    public static String getTransactionPendingAckStoreCursorName() {
        return SystemTopicNames.PENDING_ACK_STORE_CURSOR_NAME;
    }
    /**
     * Used only for buffered writer. Since all cmd-writes in buffered writer are in the same thread, so we can use
     * threadLocal variables here. Why need to be on the same thread ?
     * Because {@link BatchedPendingAckMetadataEntry#clear()} will modifies the elements in the attribute
     * {@link BatchedPendingAckMetadataEntry#getPendingAckLogsList()}, this will cause problems by multi-thread write.
     */
    private static final FastThreadLocal<BatchedPendingAckMetadataEntry> batchedMetaThreadLocalForBufferedWriter =
            new FastThreadLocal<>() {
                @Override
                protected BatchedPendingAckMetadataEntry initialValue() throws Exception {
                    return new BatchedPendingAckMetadataEntry();
                }
            };

    private static class PendingAckLogSerializer
            implements TxnLogBufferedWriter.DataSerializer<PendingAckMetadataEntry>{

        private static final PendingAckLogSerializer INSTANCE = new PendingAckLogSerializer();

        @Override
        public int getSerializedSize(PendingAckMetadataEntry data) {
            return data.getSerializedSize();
        }

        @Override
        public ByteBuf serialize(PendingAckMetadataEntry data) {
            int batchSize = data.getSerializedSize();
            ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(batchSize, batchSize);
            data.writeTo(buf);
            return buf;
        }

        @Override
        public ByteBuf serialize(ArrayList<PendingAckMetadataEntry> dataArray) {
            // Since all writes are in the same thread, so we can use threadLocal variables here.
            BatchedPendingAckMetadataEntry batch = batchedMetaThreadLocalForBufferedWriter.get();
            batch.clear();
            batch.addAllPendingAckLogs(dataArray);
            int batchSize = batch.getSerializedSize();
            ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(batchSize, batchSize);
            batch.writeTo(buf);
            return buf;
        }
    }
}
