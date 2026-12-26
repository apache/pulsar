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

import static org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheImpl.BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerBatchReadModelTest extends MockedBookKeeperTestCase {

    private static final int FIRST_WINDOW_END = 95;

    @DataProvider
    public Object[][] seeds() {
        return new Object[][]{
                {0x5EEDL, 4096}, {0xBACC10CL, 4096}, {0xC0FFEE42L, 4096}, {0x1234ABCDL, 4096},
                {0x6A09E667L, 8192}, {0xBB67AE85L, 16384}
        };
    }

    @Test(dataProvider = "seeds", timeOut = 120000)
    public void batchesMatchTheWrittenLogAcrossLedgersAndCache(long seed, int entryCount) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerConfig config = defaultConfig()
                .setEnsembleSize(1)
                .setWriteQuorumSize(1)
                .setAckQuorumSize(1)
                .setMaxEntriesPerLedger(random.nextInt(127, 257))
                .setRetentionTime(-1, TimeUnit.MILLISECONDS)
                .setRetentionSizeInMB(-1);
        config.setReadAheadEnabled(false);
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(0);
        String name = "batch-read-model-" + Long.toHexString(seed);
        CallbackAudit callbacks = new CallbackAudit();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        try {
            ManagedCursor cursor = ledger.openCursor("reader");
            List<WrittenEntry> log = append(ledger, random, entryCount, config.getMaxEntriesPerLedger());
            List<Integer> boundaries = ledgerStarts(log);
            assertThat(boundaries).as("physical ledger segments for seed %x", seed).hasSizeGreaterThan(12);

            BitSet acknowledged = randomRuns(random, entryCount);
            BitSet excluded = randomRuns(random, entryCount);
            setBoundaryCases(acknowledged, excluded, boundaries);
            cursor.delete(acknowledged.stream().mapToObj(index -> log.get(index).position()).toList());
            Predicate<Position> skip = skipPredicate(log, excluded);
            List<ReadWindow> windows = windows(random, entryCount, boundaries);

            config.setBatchReadEnabled(false);
            assertThat(ledger.isBatchReadEnabled()).isFalse();
            assertWindows(callbacks, cursor, log, acknowledged, excluded, skip, windows,
                    "seed=" + seed + ", ordinary");

            config.setBatchReadEnabled(true);
            assertThat(ledger.isBatchReadEnabled()).isTrue();
            assertWindows(callbacks, cursor, log, acknowledged, excluded, skip, windows,
                    "seed=" + seed + ", cold batch");

            ledger.close();
            factory.getEntryCacheManager().updateCacheSizeAndThreshold(32 * 1024 * 1024);
            ledger = (ManagedLedgerImpl) factory.open(name, config);
            cursor = ledger.openCursor("reader");
            warmCache(ledger, log, random);
            assertWindows(callbacks, cursor, log, acknowledged, excluded, skip, windows,
                    "seed=" + seed + ", mixed cache");
        } catch (Exception | AssertionError error) {
            throw new AssertionError("ledger batch seed=0x" + Long.toHexString(seed)
                    + ", entries=" + entryCount + ", entriesPerLedger=" + config.getMaxEntriesPerLedger(), error);
        } finally {
            ledger.close();
        }
        callbacks.verifyAfterClose(ledger);
    }

    @DataProvider
    public Object[][] budgetSeeds() {
        return new Object[][]{{0x5EEDL}, {0xC0FFEE42L}, {0x1234ABCDL}};
    }

    @Test(dataProvider = "budgetSeeds", timeOut = 30000)
    public void uniformEntryEstimatesAndCacheMissesMatchBoundedWindows(long seed) throws Exception {
        Random random = new Random(seed);
        int payloadSize = random.nextInt(96, 513);
        int targetCount = random.nextInt(5, 9);
        long cost = payloadSize + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        int requested = targetCount + 3;
        long[] budgets = {cost - 1, cost * targetCount - 1, cost * targetCount, cost * targetCount + 1,
                NO_MAX_SIZE_LIMIT};
        int[] counts = {1, targetCount - 1, targetCount, targetCount, requested};
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(128);
        config.setBatchReadEnabled(true);
        config.setReadAheadEnabled(false);
        factory.updateCacheEvictionTimeThreshold(TimeUnit.MINUTES.toNanos(1));
        CallbackAudit callbacks = new CallbackAudit();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("batch-cache-budget-" + seed, config);
        try {
            ManagedCursor cursor = ledger.openCursor("reader");
            List<WrittenEntry> log = new ArrayList<>();
            for (int index = 0; index < 96; index++) {
                byte[] bytes = new byte[payloadSize];
                random.nextBytes(bytes);
                log.add(new WrittenEntry(ledger.addEntry(bytes), bytes));
            }
            var fetched = new ConcurrentLinkedQueue<Position>();
            bkc.setReadHandleInterceptor((ledgerId, first, last, entries) -> {
                for (long entryId = first; entryId <= last; entryId++) {
                    fetched.add(PositionFactory.create(ledgerId, entryId));
                }
                return CompletableFuture.completedFuture(entries);
            });
            for (int budgetIndex = 0; budgetIndex < budgets.length; budgetIndex++) {
                int start = random.nextInt(1, log.size() - requested - 2);
                ReadWindow window = new ReadWindow(start + requested - 1, requested, budgets[budgetIndex]);
                List<WrittenEntry> expected = log.subList(start, start + requested);
                for (CacheLayout layout : CacheLayout.values()) {
                    cursor.seek(log.get(start).position());
                    ledger.entryCache.clear();
                    fetched.clear();
                    List<Position> misses = new ArrayList<>();
                    for (int index = 0; index < expected.size(); index++) {
                        WrittenEntry entry = expected.get(index);
                        if (layout == CacheLayout.WARM || (layout == CacheLayout.ALTERNATING && index % 2 == 0)) {
                            cacheEntry(ledger, entry);
                        } else {
                            misses.add(entry.position());
                        }
                    }
                    String context = "seed=" + seed + ", budget=" + window.bytes() + ", cache=" + layout;
                    // Only this homogeneous, single-ledger fixture has a known count estimate for every read.
                    int estimate = counts[budgetIndex];
                    assertThat(cursor.applyMaxSizeCap(requested, window.bytes())).as(context + ", count estimate")
                            .isEqualTo(estimate);
                    assertWindow(callbacks, cursor, log, null, window, expected, estimate, context);
                    // Count physical entries over the drained window. BookKeeper may split its requests.
                    assertThat(fetched).as(context + ", cold positions fetched")
                            .containsExactlyInAnyOrderElementsOf(misses);
                    assertThat(cursor.getReadPosition()).as(context + ", next unread position")
                            .isEqualTo(log.get(start + requested).position());
                }
            }
        } finally {
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
        callbacks.verifyAfterClose(ledger);
    }

    private enum CacheLayout {
        COLD, ALTERNATING, WARM
    }

    private static byte[] payload(Random random, int index, int entriesPerLedger) {
        int length = switch (index) {
            case 0 -> 0;
            case 1 -> 4096;
            case 2 -> 32;
            default -> index < entriesPerLedger ? random.nextInt(1, 65) : randomLength(random);
        };
        byte[] data = new byte[length];
        random.nextBytes(data);
        if (length >= Integer.BYTES) {
            ByteBuffer.wrap(data).putInt(index);
        }
        return data;
    }

    private static int randomLength(Random random) {
        return switch (random.nextInt(14)) {
            case 0 -> 0;
            case 1 -> 1;
            case 2 -> 63;
            case 3 -> 64;
            case 4 -> 65;
            case 5 -> 1023;
            case 6 -> 1024;
            case 7 -> 1025;
            case 8 -> random.nextInt(4096, 16385);
            default -> random.nextInt(4, 385);
        };
    }

    private static List<WrittenEntry> append(ManagedLedgerImpl ledger, Random random, int entryCount,
                                              int entriesPerLedger) throws Exception {
        List<WrittenEntry> log = new ArrayList<>(entryCount);
        for (int index = 0; index < entryCount; index++) {
            byte[] payload = payload(random, index, entriesPerLedger);
            Position position = ledger.addEntry(payload);
            if (!log.isEmpty()) {
                assertThat(position.compareTo(log.getLast().position())).as("append order at %s", index).isPositive();
            }
            log.add(new WrittenEntry(position, payload));
        }
        return log;
    }

    private static List<Integer> ledgerStarts(List<WrittenEntry> log) {
        List<Integer> result = new ArrayList<>();
        result.add(0);
        for (int index = 1; index < log.size(); index++) {
            if (log.get(index).position().getLedgerId() != log.get(index - 1).position().getLedgerId()) {
                result.add(index);
            }
        }
        return result;
    }

    private static BitSet randomRuns(Random random, int entryCount) {
        BitSet result = new BitSet(entryCount);
        int maxRetainedRun = random.nextInt(4, 48);
        int maxFilteredRun = random.nextInt(4, 48);
        int index = FIRST_WINDOW_END + 1;
        while (index < entryCount) {
            index += random.nextInt(1, maxRetainedRun + 1);
            int end = Math.min(entryCount, index + random.nextInt(1, maxFilteredRun + 1));
            if (index < end) {
                result.set(index, end);
            }
            index = end;
        }
        return result;
    }

    private static void setBoundaryCases(BitSet acknowledged, BitSet excluded, List<Integer> starts) {
        // One-, seven-, eight- and longer-entry holes in the first scan window.
        acknowledged.set(4);
        excluded.set(9, 16);
        acknowledged.set(21, 29);
        excluded.set(34, 43);
        acknowledged.set(48, 57);
        excluded.set(62, 79);
        // Skip complete ledgers via two different mechanisms.
        acknowledged.set(starts.get(1), starts.get(2));
        excluded.set(starts.get(2), starts.get(3));
    }

    private static Predicate<Position> skipPredicate(List<WrittenEntry> log, BitSet excluded) {
        Map<Long, BitSet> byLedger = new HashMap<>();
        excluded.stream().mapToObj(index -> log.get(index).position()).forEach(position ->
                byLedger.computeIfAbsent(position.getLedgerId(), ignored -> new BitSet())
                        .set(Math.toIntExact(position.getEntryId())));
        return position -> {
            BitSet ledger = byLedger.get(position.getLedgerId());
            return ledger != null && ledger.get(Math.toIntExact(position.getEntryId()));
        };
    }

    private static List<ReadWindow> windows(Random random, int entryCount, List<Integer> starts) {
        TreeSet<Integer> ends = new TreeSet<>();
        ends.add(entryCount - 1);
        for (int boundary = 1; boundary < starts.size(); boundary += 5) {
            ends.add(starts.get(boundary) - 1);
            ends.add(starts.get(boundary));
        }
        for (int end = FIRST_WINDOW_END + random.nextInt(12, 300); end < entryCount;
                end += random.nextInt(12, 300)) {
            ends.add(end);
        }
        int[] counts = {1, 3, 11, 63, 127, 256};
        long[] budgets = {256, 1024, 4096, 32768, 65536, NO_MAX_SIZE_LIMIT};
        List<ReadWindow> windows = new ArrayList<>();
        windows.add(new ReadWindow(FIRST_WINDOW_END, 128, NO_MAX_SIZE_LIMIT));
        for (int end : ends) {
            windows.add(new ReadWindow(end, counts[random.nextInt(counts.length)],
                    budgets[random.nextInt(budgets.length)]));
        }
        return windows;
    }

    private static void warmCache(ManagedLedgerImpl ledger, List<WrittenEntry> log, Random random) {
        for (int index = 2; index < log.size();) {
            int end = Math.min(log.size(), index + random.nextInt(3, 12));
            for (; index < end; index++) {
                cacheEntry(ledger, log.get(index));
            }
            index += random.nextInt(4, 19);
        }
        assertThat(ledger.entryCache.hasEntry(log.get(2).position())).as("warm entry").isTrue();
        assertThat(ledger.entryCache.hasEntry(log.get(1).position())).as("adjacent cache miss").isFalse();
    }

    private static void cacheEntry(ManagedLedgerImpl ledger, WrittenEntry stored) {
        Position position = stored.position();
        Entry entry = EntryImpl.create(position.getLedgerId(), position.getEntryId(), stored.payload());
        try {
            assertThat(ledger.entryCache.insert(entry)).as("seed cache at %s", position).isTrue();
        } finally {
            entry.release();
        }
    }

    private static void assertWindows(CallbackAudit callbacks, ManagedCursor cursor, List<WrittenEntry> log,
                                      BitSet acknowledged, BitSet excluded, Predicate<Position> skip,
                                      List<ReadWindow> windows, String context) throws Exception {
        cursor.rewind();
        int start = 0;
        for (ReadWindow window : windows) {
            List<WrittenEntry> expected = new ArrayList<>();
            for (int index = start; index <= window.end(); index++) {
                if (!acknowledged.get(index) && !excluded.get(index)) {
                    expected.add(log.get(index));
                }
            }
            assertWindow(callbacks, cursor, log, skip, window, expected, window.count(),
                    context + ", window " + start + ".." + window.end());
            start = window.end() + 1;
        }
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context + ", backlog after reading")
                .isEqualTo(log.size() - acknowledged.cardinality());
    }

    private static void assertWindow(CallbackAudit callbacks, ManagedCursor cursor, List<WrittenEntry> log,
                                     Predicate<Position> skip, ReadWindow window, List<WrittenEntry> expected,
                                     int maxEntriesPerCallback, String context) throws Exception {
        int delivered = 0;
        for (int attempts = 0; attempts <= expected.size(); attempts++) {
            List<Entry> entries = read(callbacks, cursor, window, log, skip);
            try {
                assertThat(entries.size()).as(context + ", entry count cap")
                        .isLessThanOrEqualTo(maxEntriesPerCallback);
                assertThat(delivered + entries.size()).as(context + ", inclusive max position")
                        .isLessThanOrEqualTo(expected.size());
                for (Entry entry : entries) {
                    assertEntry(entry, expected.get(delivered++), context);
                }
                if (entries.isEmpty()) {
                    assertThat(delivered).as(context + ", complete delivery").isEqualTo(expected.size());
                    return;
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }
        throw new AssertionError(context + ", read did not reach its bound");
    }

    private static List<Entry> read(CallbackAudit callbacks, ManagedCursor cursor, ReadWindow window,
                                    List<WrittenEntry> log, Predicate<Position> skip) throws Exception {
        CompletableFuture<List<Entry>> result = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkip(window.count(), window.bytes(), callbacks.observe(result, window), null,
                log.get(window.end()).position(), skip);
        try {
            return result.get(5, TimeUnit.SECONDS);
        } catch (InterruptedException | TimeoutException failure) {
            result.thenAccept(entries -> entries.forEach(Entry::release));
            throw failure;
        }
    }

    // Keep the violation independently of the first result, even when a previous read's callback arrives late.
    private static final class CallbackAudit {
        private final AtomicReference<String> duplicate = new AtomicReference<>();

        ReadEntriesCallback observe(CompletableFuture<List<Entry>> first, ReadWindow window) {
            return new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    if (!first.complete(entries)) {
                        duplicate.compareAndSet(null, "success for " + window);
                        entries.forEach(Entry::release);
                    }
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    if (!first.completeExceptionally(exception)) {
                        duplicate.compareAndSet(null, "failure for " + window + ": " + exception);
                    }
                }
            };
        }

        void verifyAfterClose(ManagedLedgerImpl ledger) throws Exception {
            // Include callbacks already queued on this ledger executor when the last read completed.
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
            assertNoDuplicates();
        }

        void assertNoDuplicates() {
            assertThat(duplicate.get()).as("second callback for one read").isNull();
        }
    }

    @Test
    public void callbackAuditDetectsLateSuccessAndFailureAfterEitherOutcome() {
        ReadWindow window = new ReadWindow(0, 1, NO_MAX_SIZE_LIMIT);
        ManagedLedgerException failure = new ManagedLedgerException("injected failure");
        for (boolean firstFails : List.of(false, true)) {
            for (boolean secondFails : List.of(false, true)) {
                CallbackAudit callbacks = new CallbackAudit();
                CompletableFuture<List<Entry>> first = new CompletableFuture<>();
                ReadEntriesCallback read = callbacks.observe(first, window);
                if (firstFails) {
                    read.readEntriesFailed(failure, null);
                } else {
                    read.readEntriesComplete(List.of(), null);
                }
                callbacks.observe(new CompletableFuture<>(), window).readEntriesComplete(List.of(), null);
                callbacks.assertNoDuplicates();
                if (secondFails) {
                    read.readEntriesFailed(failure, null);
                } else {
                    EntryImpl extra = EntryImpl.create(0, 0, new byte[]{1});
                    AtomicInteger releases = new AtomicInteger();
                    extra.onDeallocate(releases::incrementAndGet);
                    read.readEntriesComplete(List.of(extra), null);
                    assertThat(releases.get()).isOne();
                }
                assertThat(first.isCompletedExceptionally()).isEqualTo(firstFails);
                assertThatThrownBy(callbacks::assertNoDuplicates).isInstanceOf(AssertionError.class)
                        .hasMessageContaining("second callback for one read");
            }
        }
    }

    @Test
    public void boundedWindowAcceptsShortSuccessfulPrefixes() throws Exception {
        ManagedCursor cursor = mock(ManagedCursor.class);
        List<WrittenEntry> log = List.of(
                new WrittenEntry(PositionFactory.create(1, 0), new byte[]{0}),
                new WrittenEntry(PositionFactory.create(1, 1), new byte[]{1}),
                new WrittenEntry(PositionFactory.create(1, 2), new byte[]{2}));
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger releases = new AtomicInteger();
        doAnswer(invocation -> {
            int index = reads.getAndIncrement();
            ReadEntriesCallback cb = invocation.getArgument(2);
            if (index < log.size()) {
                EntryImpl entry = EntryImpl.create(1, index, log.get(index).payload());
                entry.onDeallocate(releases::incrementAndGet);
                cb.readEntriesComplete(List.of(entry), null);
            } else {
                cb.readEntriesComplete(List.of(), null);
            }
            return null;
        }).when(cursor).asyncReadEntriesWithSkip(anyInt(), anyLong(), any(), isNull(), any(), isNull());
        CallbackAudit callbacks = new CallbackAudit();
        ReadWindow window = new ReadWindow(2, 3, NO_MAX_SIZE_LIMIT);
        assertWindow(callbacks, cursor, log, null, window, log, window.count(), "single-entry prefixes");
        callbacks.assertNoDuplicates();
        assertThat(reads.get()).isEqualTo(4);
        assertThat(releases.get()).isEqualTo(3);
    }

    private static void assertEntry(Entry actual, WrittenEntry expected, String context) {
        assertThat(actual.getPosition()).as(context + ", position").isEqualTo(expected.position());
        assertThat(actual.getData()).as(context + ", payload at " + expected.position())
                .isEqualTo(expected.payload());
    }

    private record WrittenEntry(Position position, byte[] payload) {
    }

    private record ReadWindow(int end, int count, long bytes) {
    }
}
