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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.concurrent.FastThreadLocal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesWithStartCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.collections4.CollectionUtils;

@CustomLog
class OpReadEntry implements ReadEntriesCallback {

    /**
     * JVM-wide nesting limit, read once at class initialization. Clamp to at least one so a queued completion
     * can make progress instead of repeatedly rescheduling itself.
     */
    static final int MAX_NESTED_INLINE_COMPLETIONS = readMaxNestedInlineCompletions(System.getProperties());
    // Match CompletableFuture's common-pool threshold; a disabled pool can accept work without executing it.
    private static final boolean USE_COMMON_POOL = ForkJoinPool.getCommonPoolParallelism() > 1;

    static {
        log.debug().attr("maxReadCompletionDepth", MAX_NESTED_INLINE_COMPLETIONS)
                .attr("useCommonPool", USE_COMMON_POOL)
                .log("Initialized managed-ledger read completion depth limit");
    }

    @VisibleForTesting
    static int readMaxNestedInlineCompletions(Properties properties) {
        String configuredDepth = properties.getProperty("pulsar.managedLedger.maxReadCompletionDepth");
        if (configuredDepth != null) {
            try {
                return Math.max(1, Integer.decode(configuredDepth));
            } catch (NumberFormatException ignored) {
                // Match Integer.getInteger: a malformed property uses the default.
            }
        }
        return 10;
    }

    /** Nesting depth of read completions running inline on the current thread. */
    private static final FastThreadLocal<int[]> INLINE_COMPLETION_DEPTH = new FastThreadLocal<>() {
        @Override
        protected int[] initialValue() {
            return new int[1];
        }
    };
    static final OpReadEntry WAITING_READ_OP_FOR_CLOSED_CURSOR = new OpReadEntry();
    private static final AtomicInteger opReadIdGenerator = new AtomicInteger(1);
    /**
     * id for this read operation. Value can be negative when integer value overflow happens.
     * A pooled instance gets a new id each time it is created, so logs can tell its reads apart. The cursor's wait
     * slot does not rely on it: it claims a registration by its never-reused {@code ManagedCursorImpl.WaitingRead}.
     */
    int id;
    ManagedCursorImpl cursor;
    ManagedCursorImpl.ReadGeneration generation;
    boolean ownsRead;
    private long ackVersion;
    private boolean retriedSamePosition;
    Position readPosition;
    private int count;
    long maxSizeBytes;
    private ReadEntriesCallback callback;
    private ReadEntriesWithStartCallback startCallback;
    Object ctx;

    // Results
    private List<Entry> entries;
    Position nextReadPosition;
    Position maxPosition;

    Predicate<Position> skipCondition;
    /**
     * Whether {@link #skipCondition} is only the cursor's {@code isMessageDeleted} check, which allows the skip
     * loop to avoid allocating {@link Position} objects.
     */
    boolean skipOnlyMessageDeleted = false;
    boolean skipOpenLedgerFullyAcked = false;
    /**
     * Whether the last ledger read of this operation ended at the managed ledger's last confirmed entry. Such a read
     * completes with the entries it has instead of reading the entries confirmed since then, so that a read that
     * catches up with the tail is not extended on the managed ledger's executor.
     */
    boolean readUpToLastConfirmedEntry = false;

    public static OpReadEntry create(ManagedCursorImpl cursor, Position readPositionRef, int count,
                                     long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition,
                                     Predicate<Position> skipCondition,
                                     boolean skipOpenLedgerFullyAcked) {
        OpReadEntry op = RECYCLER.get();
        op.id = opReadIdGenerator.getAndIncrement();
        op.cursor = cursor;
        op.generation = cursor.readGeneration;
        op.startAt(readPositionRef);
        op.count = count;
        op.maxSizeBytes = maxSizeBytes;
        op.callback = callback;
        op.startCallback = callback instanceof ReadEntriesWithStartCallback observer ? observer : null;
        op.entries = count == 1 ? new ArrayList<>(1) : new ArrayList<>();
        if (maxPosition == null) {
            maxPosition = PositionFactory.LATEST;
        }
        op.maxPosition = maxPosition;
        op.skipCondition = skipCondition;
        op.skipOpenLedgerFullyAcked = skipOpenLedgerFullyAcked;
        op.readUpToLastConfirmedEntry = false;
        op.ctx = ctx;
        return op;
    }

    void startAt(Position position) {
        ackVersion = cursor.ackVersion;
        readPosition = cursor.ledger.startReadOperationOnLedger(position);
        nextReadPosition = readPosition;
    }

    boolean isStale() {
        return !cursor.isCurrentRead(generation);
    }

    void completeWaitingRead() {
        complete(ctx);
    }

    void notifyReadStarted() {
        if (startCallback != null && readPosition.compareTo(maxPosition) <= 0
                && readPosition.compareTo(cursor.ledger.getLastConfirmedEntry()) <= 0) {
            var observer = startCallback;
            startCallback = null;
            observer.readEntriesStarted(ctx);
        }
    }

    void internalReadEntriesComplete(List<Entry> returnedEntries, Position lastReadPosition)
            throws ManagedLedgerException {
        if (returnedEntries.isEmpty() && lastReadPosition == null) {
            log.warn().attr("op", this).log("Read no entries unexpectedly");
            // Storage may transiently return an empty range for confirmed entries.
            nextReadPosition = readPosition;
            checkReadCompletion(true);
            return;
        }
        // The size loop below dereferences every slot. A null slot (e.g. a mixed range-cache
        // read whose storage leg answers short of the missing range leaves the slot unfilled)
        // would throw a bare NPE whose fallback path leaks the whole batch's buffers. Fail the
        // read explicitly instead: discard the batch and surface a proper read failure.
        for (int i = 0; i < returnedEntries.size(); i++) {
            if (returnedEntries.get(i) == null) {
                log.warn().attr("op", this).attr("slot", i)
                        .log("Delivered entry batch contains a null slot");
                returnedEntries.forEach(EntryImpl::releaseDiscarded);
                throw new ManagedLedgerException("Delivered entry batch contains a null slot at index " + i);
            }
        }
        // Filter the returned entries for individual deleted messages
        int entriesCount = returnedEntries.size();
        long entriesSize = 0;
        for (int i = 0; i < entriesCount; i++) {
            entriesSize += returnedEntries.get(i).getLength();
        }

        log.debug()
                .attr("managedLedger", cursor.ledger.getName())
                .attr("cursor", cursor.getName())
                .attr("batchSize", returnedEntries.size())
                .attr("cumulativeSize", entries.size())
                .attr("requestedCount", count)
                .log("Read entries succeeded");

        // Entries might be released after `filterReadEntries`, so retrieve the last position before that
        final var lastPosition = lastReadPosition != null ? lastReadPosition
                : returnedEntries.get(entriesCount - 1).getPosition();
        if (callback instanceof OpScan) {
            List<Entry> filtered = cursor.filterReadEntries(returnedEntries);
            entries.addAll(filtered);
            nextReadPosition = lastReadPosition != null || entriesCount != filtered.size()
                    ? cursor.getNextAvailablePosition(lastPosition) : lastPosition.getNext();
        } else {
            List<Entry> filtered;
            try {
                filtered = cursor.commitRead(this, returnedEntries, lastPosition,
                        lastReadPosition != null, entriesSize);
            } catch (Throwable error) {
                EntryImpl.releaseDiscarded(returnedEntries);
                throw error;
            }
            if (filtered == null) {
                EntryImpl.releaseDiscarded(returnedEntries);
            } else if (filtered.size() == 1) {
                // ArrayList.addAll copies even a singleton into a temporary array.
                entries.add(filtered.getFirst());
            } else {
                entries.addAll(filtered);
            }
        }
        checkReadCompletion();
    }

    @Override
    public void readEntriesComplete(List<Entry> returnedEntries, Object ctx) {
        readEntriesCompleteGuarded(returnedEntries, null, ctx);
    }

    @Override
    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
        readEntriesFailedGuarded(Collections.emptyList(), exception, ctx);
    }

    // A claimed wait that was never dispatched has no pending read to complete.
    void failWaitingRead(ManagedLedgerException exception) {
        fail(exception, ctx);
    }

    void endOfTopic() {
        // A wait-only read never incremented pendingReadOps. Release it before the callback can reenter.
        ReadEntriesCallback observer = callback;
        Object context = ctx;
        recycle();
        try {
            observer.readEntriesFailed(new NoMoreEntriesToReadException("Topic was terminated"), context);
        } catch (Throwable error) {
            // An observer failure is not a second completion of the terminal read.
            log.debug().exception(error).log("Terminal read callback failed");
        }
    }

    void internalReadEntriesFailed(Collection<Entry> ret, ManagedLedgerException exception, Object ctx) {
        if (isStale()) {
            EntryImpl.releaseDiscarded(ret);
            EntryImpl.releaseDiscarded(entries);
            entries.clear();
            cursor.readOperationCompleted();
            fail(exception, ctx);
            return;
        }
        if (CollectionUtils.isNotEmpty(ret)) {
            entries.addAll(ret);
        }
        if (!entries.isEmpty()) {
            // There were already some entries that were read before, we can return them
            cursor.readOperationCompleted();
            complete(ctx);
            return;
        }
        if (cursor.getConfig().isAutoSkipNonRecoverableData()
                && exception instanceof NonRecoverableLedgerException) {
            log.warn()
                    .attr("managedLedger", cursor.ledger.getName())
                    .attr("cursor", cursor.getName())
                    .attr("readPosition", readPosition)
                    .exceptionMessage(exception)
                    .log("Read failed from ledger");
            try {
                final ManagedLedgerImpl ledger = (ManagedLedgerImpl) cursor.getManagedLedger();
                Position nextPosition;
                Long lostLedger = null;
                if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
                    // try to find and move to next valid ledger
                    nextPosition = cursor.getNextLedgerPosition(readPosition.getLedgerId());
                    lostLedger = readPosition.getLedgerId();
                } else {
                    // Skip this read operation
                    nextPosition = ledger.getValidPositionAfterSkippedEntries(readPosition, count);
                }
                // A scan can skip a lost range, but only its private continuation moves. It cannot
                // acknowledge the skipped entries for this cursor or the other readers of a lost ledger.
                boolean scan = callback instanceof OpScan;
                boolean advanced = nextPosition != null && (scan || lostLedger == null
                        ? updateReadPosition(nextPosition)
                        : ledger.skipNonRecoverableLedger(lostLedger, this, nextPosition));
                if (!advanced) {
                    cursor.readOperationCompleted();
                    fail(exception, ctx);
                    return;
                }
                if (!scan && lostLedger == null) {
                    cursor.skipNonRecoverableEntries(readPosition, nextPosition, generation);
                }
                // The read continues on the next ledger and keeps the pending-read count: its terminal
                // completion decrements it once, and the catch below does if the continuation fails.
                checkReadCompletion();
            } catch (Throwable t) {
                cursor.readOperationCompleted();
                fail(ManagedLedgerException.getManagedLedgerException(t), ctx);
            }
            return;
        }
        if (!(exception instanceof TooManyRequestsException)) {
            log.warn()
                    .attr("managedLedger", cursor.ledger.getName())
                    .attr("cursor", cursor.getName())
                    .attr("readPosition", readPosition)
                    .exception(exception)
                    .log("Read failed from ledger");
        } else {
            log.debug()
                    .attr("managedLedger", cursor.ledger.getName())
                    .attr("cursor", cursor.getName())
                    .attr("readPosition", readPosition)
                    .log("Read throttled failed from ledger");
        }

        cursor.readOperationCompleted();
        fail(exception, ctx);
    }

    /**
     * Guarded completion entry point: falls back to {@code readEntriesFailed} on any Throwable so the
     * pending-read accounting is always settled, while supporting the last-read position of a batched
     * scan window ({@code null} for a plain sequential read completion). Must only be invoked without
     * holding a batch callback's monitor.
     */
    void readEntriesCompleteGuarded(List<Entry> returnedEntries, Position lastReadPosition, Object ctx) {
        try {
            internalReadEntriesComplete(returnedEntries, lastReadPosition);
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable)
                    .log("Fallback to readEntriesFailed for exception in batched read completion");
            readEntriesFailed(ManagedLedgerException.getManagedLedgerException(throwable), ctx);
        }
    }

    /**
     * Guarded failure entry point: optionally advances the read position past a delivered prefix
     * (filtering entries that were individually deleted while batched range reads were in flight, and
     * releasing the entries the filter drops), delegates to {@link #internalReadEntriesFailed}, and
     * converts any Throwable into the failure callback so the pending-read accounting is always
     * settled. Must only be invoked without holding a batch callback's monitor.
     */
    void readEntriesFailedGuarded(List<Entry> prefix, ManagedLedgerException exception, Object ctx) {
        List<Entry> filteredPrefix = prefix;
        try {
            if (!prefix.isEmpty()) {
                if (callback instanceof OpScan) {
                    filteredPrefix = cursor.filterReadEntries(prefix);
                    if (!filteredPrefix.isEmpty()) {
                        Entry last = filteredPrefix.get(filteredPrefix.size() - 1);
                        nextReadPosition = cursor.getNextAvailablePosition(last.getPosition());
                    }
                } else {
                    filteredPrefix = cursor.commitRead(this, prefix, null, false, 0);
                    if (filteredPrefix == null) {
                        EntryImpl.releaseDiscarded(prefix);
                        filteredPrefix = Collections.emptyList();
                    }
                }
            }
        } catch (Throwable error) {
            // The prefix has not been handed off. Discard it and use the ordinary failure path to
            // settle the pending read once, so it cannot hold a queued cursor reset indefinitely.
            EntryImpl.releaseDiscarded(filteredPrefix);
            filteredPrefix = Collections.emptyList();
            exception = ManagedLedgerException.getManagedLedgerException(error);
        }
        try {
            internalReadEntriesFailed(filteredPrefix, exception, ctx);
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable)
                    .log("Fallback to readEntriesFailed for exception in batched read failure finalize");
            fail(ManagedLedgerException.getManagedLedgerException(throwable), ctx);
        }
    }

    Position getNextReadPosition() {
        return nextReadPosition;
    }

    boolean updateReadPosition(Position next) {
        if (callback instanceof OpScan) {
            nextReadPosition = next;
        } else {
            nextReadPosition = cursor.advanceReadPosition(generation, next);
        }
        return nextReadPosition != null;
    }

    void checkReadCompletion() {
        // The tail can become readable after the ledger sampled its last confirmed entry, even
        // across a rollover. If nothing was delivered, let hasMoreEntries recheck that position.
        boolean atTail = readUpToLastConfirmedEntry && entries.isEmpty() && readPosition.equals(nextReadPosition);
        checkReadCompletion(atTail);
    }

    private void checkReadCompletion(boolean retrySamePosition) {
        if (entries.size() < count && !(readUpToLastConfirmedEntry && !entries.isEmpty())
                && !isStale()
                && (retrySamePosition ? !retriedSamePosition : nextReadPosition.compareTo(readPosition) > 0)
                && nextReadPosition.compareTo(maxPosition) <= 0
                && (callback instanceof OpScan ? cursor.hasMoreEntries(nextReadPosition) : cursor.hasMoreEntries())) {
            // Allow only one retry without progress, including when storage keeps returning empty batches.
            retriedSamePosition = retrySamePosition;
            cursor.ledger.getExecutor().execute(() -> {
                try {
                    readPosition = cursor.ledger.startReadOperationOnLedger(nextReadPosition);
                } catch (Throwable error) {
                    readEntriesFailed(ManagedLedgerException.getManagedLedgerException(error), ctx);
                    return;
                }
                cursor.ledger.asyncReadEntries(OpReadEntry.this);
            });
        } else {
            try {
                cursor.readOperationCompleted();
            } finally {
                complete(ctx);
            }
        }
    }

    public int getNumberOfEntriesToRead() {
        return count - entries.size();
    }

    boolean hasReadEntries() {
        return !entries.isEmpty();
    }

    private final Handle<OpReadEntry> recyclerHandle;

    private OpReadEntry(Handle<OpReadEntry> recyclerHandle) {
        this.recyclerHandle = recyclerHandle;
    }

    // no-op constructor for EMPTY instance
    private OpReadEntry() {
        this.recyclerHandle = null;
        this.callback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                // no-op
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                // no-op
            }
        };
    }

    private static final Recycler<OpReadEntry> RECYCLER = new Recycler<>() {
        @Override
        protected OpReadEntry newObject(Recycler.Handle<OpReadEntry> recyclerHandle) {
            return new OpReadEntry(recyclerHandle);
        }
    };

    public void recycle() {
        if (recyclerHandle == null) {
            // This is the no-op instance, do not recycle
            return;
        }
        id = -1;
        count = 0;
        maxSizeBytes = NO_MAX_SIZE_LIMIT;
        // Cancellation and terminal waits recycle directly, without a normal completion.
        releaseRead();
        generation = null;
        cursor = null;
        readPosition = null;
        callback = null;
        startCallback = null;
        ctx = null;
        entries = null;
        nextReadPosition = null;
        maxPosition = null;
        skipCondition = null;
        skipOnlyMessageDeleted = false;
        skipOpenLedgerFullyAcked = false;
        retriedSamePosition = false;
        readUpToLastConfirmedEntry = false;
        recyclerHandle.recycle(this);
    }

    private void complete(Object ctx) {
        if (cursor.ledger.isReadEntriesCallbackInline() || cursor.ledger.getExecutor().isCurrentThread()) {
            completeWithDepthLimit(ctx);
        } else {
            try {
                cursor.ledger.getExecutor().execute(() -> completeWithDepthLimit(ctx));
            } catch (RejectedExecutionException e) {
                failCompletion(e, ctx);
            }
        }
    }

    private void completeWithDepthLimit(Object ctx) {
        // Both modes can complete inline. Bound nested callbacks even on the ledger executor.
        int[] depth = INLINE_COMPLETION_DEPTH.get();
        if (depth[0] < MAX_NESTED_INLINE_COMPLETIONS) {
            depth[0]++;
            try {
                completeNow(ctx);
            } finally {
                depth[0]--;
            }
        } else {
            try {
                // Queue so the current callback stack can unwind. An inline cached-read chain can then continue
                // on common-pool workers until a cross-ledger read, cache miss, cursor wait, or caller handoff
                // changes its execution context. Legacy mode retains ledger-executor affinity.
                if (cursor.ledger.isReadEntriesCallbackInline() && USE_COMMON_POOL) {
                    ForkJoinPool.commonPool().execute(() -> completeWithDepthLimit(ctx));
                } else {
                    cursor.ledger.getExecutor().execute(() -> completeWithDepthLimit(ctx));
                }
            } catch (RejectedExecutionException e) {
                failCompletion(e, ctx);
            }
        }
    }

    private void failCompletion(RejectedExecutionException exception, Object ctx) {
        // Read accounting has already completed, but ownership never reached the callback.
        for (Entry entry : entries) {
            try {
                EntryImpl.releaseDiscarded(entry);
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to release entry after read-completion executor rejection");
            }
        }
        entries.clear();
        fail(ManagedLedgerException.getManagedLedgerException(exception), ctx);
    }

    // Drop ownership before user code can re-enter. An old read only releases its own generation.
    private void releaseRead() {
        if (ownsRead) {
            // The next admission acquires this slot with compareAndSet.
            generation.reading.setRelease(false);
            ownsRead = false;
        }
    }

    private void completeNow(Object ctx) {
        if (ackVersion != cursor.ackVersion && !entries.isEmpty() && !(callback instanceof OpScan)
                && !isStale()) {
            entries = cursor.filterReadEntries(entries, true);
        }
        if (isStale()) {
            EntryImpl.releaseDiscarded(entries);
            entries.clear();
        }
        releaseRead();
        try {
            callback.readEntriesComplete(entries, ctx);
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable).log("readEntriesComplete failed");
        } finally {
            recycle();
        }
    }

    private void fail(ManagedLedgerException e, Object ctx) {
        releaseRead();
        try {
            callback.readEntriesFailed(e, ctx);
            cursor.ledger.mbean.recordReadEntriesError();
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable).exceptionMessage(e)
                    .log("readEntriesFailed failed");
        } finally {
            recycle();
        }
    }

    @Override
    public String toString() {
        final var cursor = this.cursor;
        final var readPosition = this.readPosition;
        final var nextReadPosition = this.nextReadPosition;
        final var entries = this.entries;
        final var maxPosition = this.maxPosition;
        final var count = this.count;
        if (cursor != null) {
            return cursor.ledger.getName() + " " + cursor.getName() + "{ readPosition: "
                    + (readPosition != null ? readPosition : "(null)") + ", nextReadPosition: "
                    + (nextReadPosition != null ? nextReadPosition : "(null)") + ", maxPosition: "
                    + (maxPosition != null ? maxPosition : "(null)") + ", entries count: "
                    + (entries != null ? entries.size() : "(null)") + ", count: " + count + " }";
        } else {
            return "(null)";
        }
    }

}
