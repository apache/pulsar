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
import java.util.SortedSet;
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
    Position readPosition;
    private int count;
    long maxSizeBytes;
    private ReadEntriesCallback callback;
    private ReadEntriesWithStartCallback startCallback;
    Object ctx;

    // Results
    private List<Entry> entries;
    private Position nextReadPosition;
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
    /**
     * Whether the entries at the read position are read one by one, because a read of all of them failed on a lost
     * entry and doesn't tell which one it is. It ends when the read position moves.
     */
    boolean readOneByOne = false;

    public static OpReadEntry create(ManagedCursorImpl cursor, Position readPositionRef, int count,
                                     long maxSizeBytes, ReadEntriesCallback callback, Object ctx, Position maxPosition,
                                     Predicate<Position> skipCondition,
                                     boolean skipOpenLedgerFullyAcked) {
        OpReadEntry op = RECYCLER.get();
        op.id = opReadIdGenerator.getAndIncrement();
        op.readPosition = cursor.ledger.startReadOperationOnLedger(readPositionRef);
        op.cursor = cursor;
        op.count = count;
        op.maxSizeBytes = maxSizeBytes;
        op.callback = callback;
        op.startCallback = callback instanceof ReadEntriesWithStartCallback observer ? observer : null;
        op.entries = new ArrayList<>();
        if (maxPosition == null) {
            maxPosition = PositionFactory.LATEST;
        }
        op.maxPosition = maxPosition;
        op.skipCondition = skipCondition;
        op.skipOpenLedgerFullyAcked = skipOpenLedgerFullyAcked;
        op.readUpToLastConfirmedEntry = false;
        op.readOneByOne = false;
        op.ctx = ctx;
        op.nextReadPosition = PositionFactory.create(op.readPosition);
        return op;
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
            checkReadCompletion();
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
        cursor.updateReadStats(entriesCount, entriesSize);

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
        // A read one by one returns no entries when all of them are lost
        final var filteredEntries = returnedEntries.isEmpty() ? returnedEntries
                : cursor.filterReadEntries(returnedEntries);
        entries.addAll(filteredEntries);

        // if entries have been filtered out then try to skip reading of already deletedMessages in that range
        final Position nexReadPosition = lastReadPosition != null || entriesCount != filteredEntries.size()
                ? cursor.getNextAvailablePosition(lastPosition) : lastPosition.getNext();
        updateReadPosition(nexReadPosition);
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
        if (CollectionUtils.isNotEmpty(ret)) {
            entries.addAll(ret);
        }
        if (!entries.isEmpty()) {
            // There were already some entries that were read before, we can return them
            cursor.readOperationCompleted();
            complete(ctx);
            return;
        }
        if (!cursor.isClosed() && cursor.getConfig().isAutoSkipNonRecoverableData()
                && exception instanceof NonRecoverableLedgerException) {
            log.warn()
                    .attr("managedLedger", cursor.ledger.getName())
                    .attr("cursor", cursor.getName())
                    .attr("readPosition", readPosition)
                    .exceptionMessage(exception)
                    .log("Read failed from ledger");
            try {
                final ManagedLedgerImpl ledger = (ManagedLedgerImpl) cursor.getManagedLedger();
                Position nexReadPosition;
                Long lostLedger = null;
                if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
                    // try to find and move to next valid ledger
                    nexReadPosition = cursor.getNextLedgerPosition(readPosition.getLedgerId());
                    lostLedger = readPosition.getLedgerId();
                } else if (!readOneByOne) {
                    // The failure doesn't tell which entry is lost: read the same entries again one by one, so that
                    // only the lost ones are skipped. It is still the same pending read.
                    readOneByOne = true;
                    ledger.getExecutor().execute(() -> ledger.asyncReadEntries(this));
                    return;
                } else {
                    // A read one by one skips the lost entries itself, so none of the entries could be read, e.g.
                    // because the ledger couldn't be opened: skip this read operation
                    nexReadPosition = ledger.getValidPositionAfterSkippedEntries(readPosition, count);
                }
                // fail callback if it couldn't find next valid ledger
                if (nexReadPosition == null) {
                    cursor.readOperationCompleted();
                    fail(exception, ctx);
                    return;
                }
                updateReadPosition(nexReadPosition);
                if (lostLedger != null) {
                    cursor.getManagedLedger().skipNonRecoverableLedger(lostLedger);
                } else {
                    cursor.skipNonRecoverableEntries(readPosition, nexReadPosition);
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
        try {
            // Entries that were individually deleted while the range reads were in flight must not be
            // delivered; filterReadEntries releases the entries it drops. Matches the sequential path,
            // which filters every delivered batch in internalReadEntriesComplete.
            List<Entry> filteredPrefix = prefix.isEmpty() ? prefix : cursor.filterReadEntries(prefix);
            if (!filteredPrefix.isEmpty()) {
                // Move the read position of the cursor to the next position of the last read entry,
                // or the same entry would be delivered to the consumer more than once.
                Entry entry = filteredPrefix.get(filteredPrefix.size() - 1);
                Position nextReadPosition = cursor.getNextAvailablePosition(entry.getPosition());
                updateReadPosition(nextReadPosition);
            }
            internalReadEntriesFailed(filteredPrefix, exception, ctx);
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable)
                    .log("Fallback to readEntriesFailed for exception in batched read failure finalize");
            fail(ManagedLedgerException.getManagedLedgerException(throwable), ctx);
        }
    }

    /**
     * Skips the entries of the ledger that a read one by one found to be lost.
     */
    void skipLostEntries(long ledgerId, SortedSet<Long> lostEntries) {
        try {
            long firstEntry = lostEntries.first();
            long lastEntry = firstEntry;
            for (long entryId : lostEntries) {
                if (entryId > lastEntry + 1) {
                    skipLostEntries(ledgerId, firstEntry, lastEntry);
                    firstEntry = entryId;
                }
                lastEntry = entryId;
            }
            skipLostEntries(ledgerId, firstEntry, lastEntry);
        } catch (Throwable t) {
            // The entries stay unacknowledged, and are found to be lost again when they are read the next time
            log.warn().attr("op", this).attr("ledgerId", ledgerId).exception(t).log("Failed to skip lost entries");
        }
    }

    private void skipLostEntries(long ledgerId, long firstEntry, long lastEntry) {
        cursor.skipNonRecoverableEntries(PositionFactory.create(ledgerId, firstEntry),
                PositionFactory.create(ledgerId, lastEntry + 1));
    }

    Position getNextReadPosition() {
        return nextReadPosition;
    }

    void updateReadPosition(Position newReadPosition) {
        readOneByOne = false;
        nextReadPosition = newReadPosition;
        cursor.setReadPosition(nextReadPosition);
    }

    void checkReadCompletion() {
        // op readPosition is smaller or equals maxPosition then can read again. A read that returned entries up to
        // the last confirmed entry completes with them, and the entries confirmed since then are left for the next read
        if (entries.size() < count && !(readUpToLastConfirmedEntry && !entries.isEmpty())
                && cursor.hasMoreEntries() && maxPosition.compareTo(readPosition) > 0) {

            // The read continues on the next ledger: asyncReadEntries never fails synchronously, and
            // the pending-read count is decremented at the continuation's terminal point.
            cursor.ledger.getExecutor().execute(() -> {
                readPosition = cursor.ledger.startReadOperationOnLedger(nextReadPosition);
                cursor.ledger.asyncReadEntries(OpReadEntry.this);
            });
        } else {
            // The reading was already completed, release resources and trigger callback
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
        readUpToLastConfirmedEntry = false;
        readOneByOne = false;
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
                entry.release();
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to release entry after read-completion executor rejection");
            }
        }
        entries.clear();
        fail(ManagedLedgerException.getManagedLedgerException(exception), ctx);
    }

    private void completeNow(Object ctx) {
        try {
            callback.readEntriesComplete(entries, ctx);
            recycle();
        } catch (Throwable throwable) {
            log.error().attr("op", this)
                    .attr("lastPosition", lastEntryPosition())
                    .exception(throwable)
                    .log("readEntriesComplete failed");
        }
    }

    private void fail(ManagedLedgerException e, Object ctx) {
        try {
            callback.readEntriesFailed(e, ctx);
            cursor.ledger.mbean.recordReadEntriesError();
            recycle();
        } catch (Throwable throwable) {
            log.error().attr("op", this).exception(throwable).exceptionMessage(e)
                    .log("readEntriesFailed failed");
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

    private String lastEntryPosition() {
        final var entries = this.entries;
        if (entries != null) {
            return entries.isEmpty() ? "(empty)" : entries.get(entries.size() - 1).getPosition().toString();
        } else {
            return "(null)";
        }
    }

}
