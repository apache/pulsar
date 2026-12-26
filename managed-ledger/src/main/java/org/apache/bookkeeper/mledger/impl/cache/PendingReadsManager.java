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
package org.apache.bookkeeper.mledger.impl.cache;

import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.isEntryLost;
import io.prometheus.metrics.core.metrics.Counter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;
import lombok.CustomLog;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * PendingReadsManager tries to prevent sending duplicate reads to BK.
 */
@CustomLog
public class PendingReadsManager {

    // Nothing exports exemplars, so the counters skip the sampling that 1.x counters do by default.
    private static final Counter COUNT_ENTRIES_READ_FROM_BK = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_entries_read")
            .help("Total number of entries read from BK")
            .withoutExemplars()
            .register();

    private static final Counter COUNT_ENTRIES_NOTREAD_FROM_BK = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_entries_notread")
            .help("Total number of entries not read from BK")
            .withoutExemplars()
            .register();

    private static final Counter COUNT_PENDING_READS_MATCHED = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_matched")
            .help("Pending reads reused with perfect range match")
            .withoutExemplars()
            .register();
    private static final Counter COUNT_PENDING_READS_MATCHED_INCLUDED = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_matched_included")
            .help("Pending reads reused by attaching to a read with a larger range")
            .withoutExemplars()
            .register();
    private static final Counter COUNT_PENDING_READS_MISSED = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_missed")
            .help("Pending reads that didn't find a match")
            .withoutExemplars()
            .register();

    private static final Counter COUNT_PENDING_READS_MATCHED_OVERLAPPING_MISS_LEFT = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_left")
            .help("Pending reads that didn't find a match but they partially overlap with another read")
            .withoutExemplars()
            .register();

    private static final Counter COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_RIGHT = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_right")
            .help("Pending reads that didn't find a match but they partially overlap with another read")
            .withoutExemplars()
            .register();

    private static final Counter COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_BOTH = Counter
            .builder()
            .name("pulsar_ml_cache_pendingreads_matched_overlapping_miss_both")
            .help("Pending reads that didn't find a match but they partially overlap with another read")
            .withoutExemplars()
            .register();

    private final RangeEntryCacheImpl rangeEntryCache;
    private final ConcurrentHashMap<Long, LedgerPendingReads> cachedPendingReads = new ConcurrentHashMap<>();

    /**
     * A ledger's pending reads, and among them those of more than one entry. A read of a single entry, such as each
     * read of a dispatcher's replay, can only match a pending read of the same entry or be included in a read of more
     * entries, so that it doesn't visit the ledger's other single-entry reads: with hundreds of them pending, a full
     * visit for each made a replay's reads quadratic.
     */
    private static final class LedgerPendingReads {
        final ConcurrentHashMap<PendingReadKey, PendingRead> all = new ConcurrentHashMap<>();
        final ConcurrentHashMap<PendingReadKey, PendingRead> multiEntry = new ConcurrentHashMap<>();

        void put(PendingReadKey key, PendingRead read) {
            all.put(key, read);
            if (key.size() > 1) {
                multiEntry.put(key, read);
            }
        }

        void remove(PendingReadKey key, PendingRead read) {
            all.remove(key, read);
            if (key.size() > 1) {
                multiEntry.remove(key, read);
            }
        }
    }

    public PendingReadsManager(RangeEntryCacheImpl rangeEntryCache) {
        this.rangeEntryCache = rangeEntryCache;
    }

    private record PendingReadKey(long startEntry, long endEntry) {
        long size() {
            return endEntry - startEntry + 1;
        }

        boolean includes(PendingReadKey other) {
            return startEntry <= other.startEntry && other.endEntry <= endEntry;
        }

        boolean overlaps(PendingReadKey other) {
            return (other.startEntry <= startEntry && startEntry <= other.endEntry)
                    || (other.startEntry <= endEntry && endEntry <= other.endEntry);
        }

        PendingReadKey reminderOnLeft(PendingReadKey other) {
            //   S******-----E
            //          S----------E
            if (other.startEntry <= endEntry
                    && other.startEntry > startEntry) {
                return new PendingReadKey(startEntry, other.startEntry - 1);
            }
            return null;
        }

        PendingReadKey reminderOnRight(PendingReadKey other) {
            //          S-----*******E
            //   S-----------E
            if (startEntry <= other.endEntry
                    && other.endEntry < endEntry) {
                return new PendingReadKey(other.endEntry + 1, endEntry);
            }
            return null;
        }

    }

    private record ReadEntriesCallbackWithContext(AsyncCallbacks.ReadEntriesCallback callback, Object ctx,
                                                  long startEntry, long endEntry, StorageReader storageReader) {
    }

    /**
     * Reads a range from storage with the parameters of the read that a listener was added for.
     */
    private interface StorageReader {
        CompletableFuture<List<Entry>> read(long firstEntry, long lastEntry);
    }

    private record FindPendingReadOutcome(PendingRead pendingRead,
                                          PendingReadKey missingOnLeft, PendingReadKey missingOnRight) {
        boolean needsAdditionalReads() {
            return missingOnLeft != null || missingOnRight != null;
        }
    }

    private FindPendingReadOutcome findPendingRead(PendingReadKey key, LedgerPendingReads ledgerCache,
                                                   AtomicBoolean created) {
        return findPendingRead(key, ledgerCache, created, false);
    }

    /**
     * @param createOnly create the pending read only if no pending read includes or overlaps the key; returns null
     *                   without counting a match otherwise
     */
    private FindPendingReadOutcome findPendingRead(PendingReadKey key, LedgerPendingReads ledgerCache,
                                                   AtomicBoolean created, boolean createOnly) {
        synchronized (ledgerCache) {
            if (createOnly && isOverlappingReadPending(ledgerCache, key)) {
                return null;
            }
            PendingRead existing = ledgerCache.all.get(key);
            if (existing != null) {
                COUNT_PENDING_READS_MATCHED.inc(key.size());
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(key.size());
                return new FindPendingReadOutcome(existing, null, null);
            }
            FindPendingReadOutcome foundButMissingSomethingOnLeft = null;
            FindPendingReadOutcome foundButMissingSomethingOnRight = null;
            FindPendingReadOutcome foundButMissingSomethingOnBoth = null;

            // a single entry is either the key of a pending read, or included in a read of more entries
            Map<PendingReadKey, PendingRead> candidates = key.size() == 1 ? ledgerCache.multiEntry : ledgerCache.all;
            for (Map.Entry<PendingReadKey, PendingRead> entry : candidates.entrySet()) {
                PendingReadKey entryKey = entry.getKey();
                if (entryKey.includes(key)) {
                    COUNT_PENDING_READS_MATCHED_INCLUDED.inc(key.size());
                    COUNT_ENTRIES_NOTREAD_FROM_BK.inc(key.size());
                    return new FindPendingReadOutcome(entry.getValue(), null, null);
                }
                if (entryKey.overlaps(key)) {
                    PendingReadKey reminderOnLeft = key.reminderOnLeft(entryKey);
                    PendingReadKey reminderOnRight = key.reminderOnRight(entryKey);
                    if (reminderOnLeft != null && reminderOnRight != null) {
                        foundButMissingSomethingOnBoth = new FindPendingReadOutcome(entry.getValue(),
                                reminderOnLeft, reminderOnRight);
                    } else if (reminderOnRight != null && reminderOnLeft == null) {
                        foundButMissingSomethingOnRight = new FindPendingReadOutcome(entry.getValue(),
                                null, reminderOnRight);
                    } else if (reminderOnLeft != null && reminderOnRight == null) {
                        foundButMissingSomethingOnLeft = new FindPendingReadOutcome(entry.getValue(),
                                reminderOnLeft, null);
                    }
                }
            }

            if (foundButMissingSomethingOnRight != null) {
                long delta = key.size()
                        - foundButMissingSomethingOnRight.missingOnRight.size();
                COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_RIGHT.inc(delta);
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                return foundButMissingSomethingOnRight;
            } else if (foundButMissingSomethingOnLeft != null) {
                long delta = key.size()
                        - foundButMissingSomethingOnLeft.missingOnLeft.size();
                COUNT_PENDING_READS_MATCHED_OVERLAPPING_MISS_LEFT.inc(delta);
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                return foundButMissingSomethingOnLeft;
            } else if (foundButMissingSomethingOnBoth != null) {
                long delta = key.size()
                        - foundButMissingSomethingOnBoth.missingOnRight.size()
                        - foundButMissingSomethingOnBoth.missingOnLeft.size();
                COUNT_ENTRIES_NOTREAD_FROM_BK.inc(delta);
                COUNT_PENDING_READS_MATCHED_BUT_OVERLAPPING_MISS_BOTH.inc(delta);
                return foundButMissingSomethingOnBoth;
            }

            created.set(true);
            PendingRead newRead = new PendingRead(key, ledgerCache);
            ledgerCache.put(key, newRead);
            long delta = key.size();
            COUNT_PENDING_READS_MISSED.inc(delta);
            COUNT_ENTRIES_READ_FROM_BK.inc(delta);
            return new FindPendingReadOutcome(newRead, null, null);
        }
    }

    private class PendingRead {
        final PendingReadKey key;
        final LedgerPendingReads ledgerCache;
        final List<ReadEntriesCallbackWithContext> listeners = new ArrayList<>(1);
        PendingReadState state = PendingReadState.INITIALISED;

        enum PendingReadState {
            INITIALISED,
            ATTACHED,
            COMPLETED
        }

        public PendingRead(PendingReadKey key, LedgerPendingReads ledgerCache) {
            this.key = key;
            this.ledgerCache = ledgerCache;
        }

        public void attach(CompletableFuture<List<Entry>> handle) {
            synchronized (this) {
                if (state != PendingReadState.INITIALISED) {
                    // this shouldn't ever happen. this is here to prevent misuse in future changes
                    throw new IllegalStateException("Unexpected state " + state + " for PendingRead for key " + key);
                }
                state = PendingReadState.ATTACHED;
            }
            // Registered outside the monitor: an already completed handle runs this callback inline, and the
            // listeners must never be invoked while holding the lock that addListener takes from other threads
            handle.whenComplete((entriesToReturn, error) -> {
                // execute in the completing thread and return a copy of the listeners
                List<ReadEntriesCallbackWithContext> callbacks = completeAndRemoveFromCache();
                // execute the callbacks in the managed ledger executor, inline when the read completed on its thread
                rangeEntryCache.getManagedLedger().getExecutor().executeOrRun(() -> {
                    if (error != null) {
                        readEntriesFailed(callbacks, error);
                    } else {
                        readEntriesComplete(callbacks, entriesToReturn);
                    }
                });
            });
        }

        synchronized boolean addListener(AsyncCallbacks.ReadEntriesCallback callback,
                                         Object ctx, long startEntry, long endEntry, StorageReader storageReader) {
            if (state == PendingReadState.COMPLETED) {
                return false;
            }
            listeners.add(new ReadEntriesCallbackWithContext(callback, ctx, startEntry, endEntry, storageReader));
            return true;
        }

        private synchronized List<ReadEntriesCallbackWithContext> completeAndRemoveFromCache() {
            state = PendingReadState.COMPLETED;
            // When the read has completed, remove the instance from the ledgerCache map
            // so that new reads will go to a new instance.
            // this is required because we are going to do refcount management
            // on the results of the callback
            ledgerCache.remove(key, this);
            // return a copy of the listeners
            return List.copyOf(listeners);
        }

        // this method isn't synchronized since that could lead to deadlocks
        private void readEntriesComplete(List<ReadEntriesCallbackWithContext> callbacks,
                                         List<Entry> entriesToReturn) {
            if (callbacks.size() == 1) {
                ReadEntriesCallbackWithContext first = callbacks.get(0);
                if (first.startEntry == key.startEntry
                        && first.endEntry == key.endEntry) {
                    // perfect match, no copy, this is the most common case
                    first.callback.readEntriesComplete(entriesToReturn, first.ctx);
                } else {
                    first.callback.readEntriesComplete(
                            keepEntries(entriesToReturn, first.startEntry, first.endEntry), first.ctx);
                }
            } else {
                for (ReadEntriesCallbackWithContext callback : callbacks) {
                    callback.callback.readEntriesComplete(
                            copyEntries(entriesToReturn, callback.startEntry, callback.endEntry), callback.ctx);
                }
                for (Entry entry : entriesToReturn) {
                    // don't decrease the read count when these entries are released
                    ((EntryImpl) entry).setDecreaseReadCountOnRelease(false);
                    entry.release();
                }
            }
        }

        // this method isn't synchronized since that could lead to deadlocks
        private void readEntriesFailed(List<ReadEntriesCallbackWithContext> callbacks, Throwable error) {
            for (ReadEntriesCallbackWithContext callback : callbacks) {
                ManagedLedgerException mlException = createManagedLedgerException(error);
                long firstEntry = Math.max(callback.startEntry, key.startEntry);
                long lastEntry = Math.min(callback.endEntry, key.endEntry);
                if (isEntryLost(mlException) && lastEntry - firstEntry + 1 < key.size()) {
                    // The lost entry may be one that this listener didn't ask for
                    readWithoutJoining(callback, firstEntry, lastEntry);
                } else {
                    callback.callback.readEntriesFailed(mlException, callback.ctx);
                }
            }
        }

        /**
         * Reads the listener's part of a failed pending read with a storage read of its own, which other reads don't
         * join, so that it fails only if one of these entries can't be read.
         */
        private void readWithoutJoining(ReadEntriesCallbackWithContext listener, long firstEntry, long lastEntry) {
            FutureUtil.supplySafely(() -> listener.storageReader.read(firstEntry, lastEntry))
                    .whenComplete((entries, error) ->
                            rangeEntryCache.getManagedLedger().getExecutor().executeOrRun(() -> {
                                if (error != null) {
                                    listener.callback.readEntriesFailed(createManagedLedgerException(error),
                                            listener.ctx);
                                } else {
                                    listener.callback.readEntriesComplete(entries, listener.ctx);
                                }
                            }));
        }

        private static List<Entry> keepEntries(List<Entry> list, long startEntry, long endEntry) {
            List<Entry> result = new ArrayList<>((int) (endEntry - startEntry + 1));
            for (Entry entry : list) {
                long entryId = entry.getEntryId();
                if (startEntry <= entryId && entryId <= endEntry) {
                    result.add(entry);
                } else {
                    entry.release();
                }
            }
            return result;
        }

        private static List<Entry> copyEntries(List<Entry> entriesToReturn, long startEntry, long endEntry) {
            List<Entry> result = new ArrayList<>((int) (endEntry - startEntry + 1));
            for (Entry entry : entriesToReturn) {
                long entryId = entry.getEntryId();
                if (startEntry <= entryId && entryId <= endEntry) {
                    EntryImpl entryCopy = EntryImpl.create(entry);
                    result.add(entryCopy);
                }
            }
            return result;
        }
    }


    private static boolean isOverlappingReadPending(LedgerPendingReads ledgerCache, PendingReadKey key) {
        for (PendingReadKey entryKey : ledgerCache.all.keySet()) {
            if (entryKey.equals(key) || entryKey.includes(key) || entryKey.overlaps(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether a read of a range that overlaps the given one is pending, without the lock of the ledger's
     * pending reads: a cheap check before {@link #readEntriesIfNotPending}, which checks it again atomically.
     */
    boolean isOverlappingReadPending(long ledgerId, long firstEntry, long lastEntry) {
        LedgerPendingReads ledgerCache = cachedPendingReads.get(ledgerId);
        return ledgerCache != null
                && isOverlappingReadPending(ledgerCache, new PendingReadKey(firstEntry, lastEntry));
    }

    /**
     * Reads the entries from storage, as a pending read that later reads of overlapping ranges join, only if no read
     * of an overlapping range is pending: the callback then gets the storage read's own entries. Returns whether the
     * read was started.
     */
    boolean readEntriesIfNotPending(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
                                    IntSupplier expectedReadCount,
                                    final AsyncCallbacks.ReadEntriesCallback callback, Object ctx) {
        final PendingReadKey key = new PendingReadKey(firstEntry, lastEntry);
        LedgerPendingReads pendingReadsForLedger =
                cachedPendingReads.computeIfAbsent(lh.getId(), (l) -> new LedgerPendingReads());
        AtomicBoolean createdByThisThread = new AtomicBoolean();
        FindPendingReadOutcome outcome = findPendingRead(key, pendingReadsForLedger, createdByThisThread, true);
        if (outcome == null || !createdByThisThread.get()) {
            return false;
        }
        PendingRead pendingRead = outcome.pendingRead;
        StorageReader storageReader = (first, last) ->
                rangeEntryCache.readFromStorage(lh, first, last, maxSizeBytes, expectedReadCount);
        // A new pending read accepts listeners until its result is attached
        boolean listenerAdded = pendingRead.addListener(callback, ctx, firstEntry, lastEntry, storageReader);
        // A storage read that fails to start fails the pending read, which removes it and completes its listeners
        pendingRead.attach(FutureUtil.supplySafely(() -> storageReader.read(firstEntry, lastEntry)));
        return listenerAdded;
    }

    void readEntries(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
                     IntSupplier expectedReadCount, final AsyncCallbacks.ReadEntriesCallback callback, Object ctx) {
        final PendingReadKey key = new PendingReadKey(firstEntry, lastEntry);
        final StorageReader storageReader = (first, last) ->
                rangeEntryCache.readFromStorage(lh, first, last, maxSizeBytes, expectedReadCount);

        LedgerPendingReads pendingReadsForLedger =
                cachedPendingReads.computeIfAbsent(lh.getId(), (l) -> new LedgerPendingReads());

        boolean listenerAdded = false;
        while (!listenerAdded) {
            AtomicBoolean createdByThisThread = new AtomicBoolean();
            FindPendingReadOutcome findBestCandidateOutcome = findPendingRead(key,
                    pendingReadsForLedger, createdByThisThread);
            PendingRead pendingRead = findBestCandidateOutcome.pendingRead;

            if (findBestCandidateOutcome.needsAdditionalReads()) {
                CompletableFuture<List<Entry>> readFromMidFuture = new CompletableFuture<>();
                ReadEntriesCallback presentReadCallback = new ReadEntriesCallback(readFromMidFuture);
                listenerAdded = pendingRead.addListener(presentReadCallback, ctx, key.startEntry, key.endEntry,
                        storageReader);
                if (!listenerAdded) {
                    continue;
                }
                CompletableFuture<List<Entry>> readFromLeftFuture =
                        recursiveReadMissingEntriesAsync(lh, maxSizeBytes, expectedReadCount,
                                findBestCandidateOutcome.missingOnLeft);
                CompletableFuture<List<Entry>> readFromRightFuture =
                        recursiveReadMissingEntriesAsync(lh, maxSizeBytes, expectedReadCount,
                                findBestCandidateOutcome.missingOnRight);
                readFromLeftFuture
                        .thenCombine(readFromMidFuture, (left, mid) -> {
                            List<Entry> result = new ArrayList<>(left);
                            result.addAll(mid);
                            return result;
                        })
                        .thenCombine(readFromRightFuture, (combined, right) -> {
                            combined.addAll(right);
                            return combined;
                        })
                        .whenComplete((finalResult, e) -> {
                            if (e != null) {
                                callback.readEntriesFailed(createManagedLedgerException(e), ctx);
                                releaseEntriesSafely(readFromLeftFuture);
                                releaseEntriesSafely(readFromMidFuture);
                                releaseEntriesSafely(readFromRightFuture);
                            } else {
                                callback.readEntriesComplete(finalResult, ctx);
                            }
                        });
            } else {
                listenerAdded = pendingRead.addListener(callback, ctx, key.startEntry, key.endEntry, storageReader);
            }

            if (createdByThisThread.get()) {
                pendingRead.attach(storageReader.read(firstEntry, lastEntry));
            }
        }
    }

    private CompletableFuture<List<Entry>> recursiveReadMissingEntriesAsync(ReadHandle lh,
                                                                            long maxSizeBytes,
                                                                            IntSupplier expectedReadCount,
                                                                            PendingReadKey missingKey) {
        CompletableFuture<List<Entry>> future;
        if (missingKey != null) {
            future = new CompletableFuture<>();
            ReadEntriesCallback callback = new ReadEntriesCallback(future);
            rangeEntryCache.asyncReadEntry0(lh, missingKey.startEntry, missingKey.endEntry, maxSizeBytes,
                    expectedReadCount, callback, null, false);
        } else {
            future = CompletableFuture.completedFuture(Collections.emptyList());
        }
        return future;
    }

    private void releaseEntriesSafely(CompletableFuture<List<Entry>> future) {
        if (!future.isCompletedExceptionally()) {
            // a leg read through the cache may deliver a sparse list whose null slots have nothing
            // to release; the discard also skips them and keeps the shared expected-read counts
            // intact, since no entry of the failed read reached a reader
            future.thenAccept(EntryImpl::releaseDiscarded);
        }
    }


    void clear() {
        cachedPendingReads.clear();
    }

    void invalidateLedger(long id) {
        cachedPendingReads.remove(id);
    }

    static class ReadEntriesCallback implements AsyncCallbacks.ReadEntriesCallback {

        private final CompletableFuture<List<Entry>> completableFuture;

        public ReadEntriesCallback(CompletableFuture<List<Entry>> completableFuture) {
            this.completableFuture = completableFuture;
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            completableFuture.complete(entries);
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            completableFuture.completeExceptionally(exception);
        }
    }
}
