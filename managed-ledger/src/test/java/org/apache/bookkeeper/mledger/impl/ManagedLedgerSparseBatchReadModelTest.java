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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.cache.InflightReadsLimiter;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerSparseBatchReadModelTest extends MockedBookKeeperTestCase {
    private static final long QUOTA = 4096;
    private static final int HELD_ENTRIES = 6;
    private static final int SHORT_HOLE = 2;
    private static final int ENTRY_COUNT = 96;

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        config.setManagedLedgerMaxReadsInFlightSize(QUOTA);
        config.setManagedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis(TimeUnit.SECONDS.toMillis(10));
    }

    @DataProvider
    public Object[][] schedules() {
        long[] seeds = {0x5EEDL, 0xBACC10CL, 0xC0FFEE42L, 0x1234ABCDL};
        List<Object[]> cases = new ArrayList<>();
        for (int i = 0; i < seeds.length; i++) {
            for (Schedule schedule : Schedule.values()) {
                cases.add(new Object[]{seeds[i], schedule, i % 2 == 0});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "schedules", timeOut = 30000)
    public void oneCursorResumesAtTheUndeliveredSuffix(long seed, Schedule schedule, boolean cacheEnabled)
            throws Exception {
        Random random = new Random(seed);
        Layout layout = Layout.generate(random, schedule.underPressure());
        String context = "seed=0x" + Long.toHexString(seed) + ", schedule=" + schedule + ", cache=" + cacheEnabled
                + ", layout=" + layout;
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(cacheEnabled ? 1024 * 1024 : 0);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(ENTRY_COUNT + 1)
                .setEnsembleSize(1).setWriteQuorumSize(1).setAckQuorumSize(1);
        config.setBatchReadEnabled(true);
        config.setReadAheadEnabled(false);
        config.setReadEntryTimeoutSeconds(0);
        config.setAutoSkipNonRecoverableData(schedule == Schedule.LATER_FAILURE);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("sparse-batch-" + Long.toHexString(seed)
                + "-" + schedule, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            List<StoredEntry> log = append(ledger, random, layout.payloadSize());
            assertThat(ledger.isBatchReadEnabled()).isTrue();
            BitSet acknowledged = layout.acknowledged();
            cursor.delete(acknowledged.stream().mapToObj(index -> log.get(index).position()).toList());
            BitSet skipped = layout.skipped();
            Predicate<Position> skip = position -> skipped.get(Math.toIntExact(position.getEntryId()));
            factory.getEntryCacheManager().clear();
            InflightReadsLimiter limiter = ((RangeEntryCacheManagerImpl) factory.getEntryCacheManager())
                    .getInflightReadsLimiter();
            assertThat(limiter.getRemainingBytes()).as("initial permits").isEqualTo(QUOTA);

            int delivered = runInitialRead(ledger, cursor, limiter, log, layout, schedule, acknowledged, skipped, skip);
            assertThat(limiter.getRemainingBytes()).as("permits after releasing the first callback")
                    .isEqualTo(QUOTA);

            List<StoredEntry> all = eligible(log, acknowledged, skipped, 0, layout.guard());
            assertNextRead(cursor, log, layout.guard() - 1, skip, all.subList(delivered, all.size()));
            assertNextRead(cursor, log, layout.guard() - 1, skip, List.of());
            assertNextRead(cursor, log, layout.guard(), skip, List.of(log.get(layout.guard())));

            assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("only explicitly ACKed entries leave backlog")
                    .isEqualTo(log.size() - acknowledged.cardinality());
            for (int i = 0; i < log.size(); i++) {
                assertThat(cursor.isMessageDeleted(log.get(i).position())).as("ACK state for entry %s", i)
                        .isEqualTo(acknowledged.get(i));
            }
            assertThat(limiter.getRemainingBytes()).as("final permits").isEqualTo(QUOTA);
            assertThat(cursor.getPendingReadOpsCount()).as("final pending reads").isZero();
        } catch (Exception | AssertionError failure) {
            throw new AssertionError(context, failure);
        } finally {
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
    }

    @DataProvider
    public Object[][] shortStorageReplies() {
        long[] seeds = {0x5EEDL, 0xBACC10CL, 0xC0FFEE42L, 0x1234ABCDL};
        List<Object[]> cases = new ArrayList<>();
        for (int i = 0; i < seeds.length; i++) {
            boolean cacheEnabled = i % 2 == 0;
            for (MiddleReply reply : MiddleReply.values()) {
                if (!cacheEnabled || reply != MiddleReply.EMPTY_BEFORE_TAIL) {
                    cases.add(new Object[]{seeds[i], reply, cacheEnabled});
                }
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "shortStorageReplies", timeOut = 30000)
    public void oneCursorRecoversFromShortOrEmptyMiddleRange(long seed, MiddleReply middleReply, boolean cacheEnabled)
            throws Exception {
        Random random = new Random(seed);
        Layout layout = Layout.generate(random, false);
        int prefixSize = random.nextInt(1, layout.second().end() - layout.second().start());
        String context = "seed=0x" + Long.toHexString(seed) + ", middleReply=" + middleReply + ", cache=" + cacheEnabled
                + ", shortPrefix=" + prefixSize + ", layout=" + layout;
        factory.getEntryCacheManager().updateCacheSizeAndThreshold(cacheEnabled ? 1024 * 1024 : 0);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(ENTRY_COUNT + 1)
                .setEnsembleSize(1).setWriteQuorumSize(1).setAckQuorumSize(1);
        config.setBatchReadEnabled(true);
        config.setReadAheadEnabled(false);
        config.setReadEntryTimeoutSeconds(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("sparse-short-" + Long.toHexString(seed)
                + "-" + middleReply, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            boolean sameReadContinues = middleReply == MiddleReply.EMPTY_BEFORE_TAIL;
            // Empty-middle replies at LAC return a short public read. With an entry beyond the bound, the same
            // read can continue past its collected prefix while keeping the original callback.
            int initialCount = layout.guard() + (sameReadContinues ? 1 : 0);
            List<StoredEntry> log = append(ledger, random, layout.payloadSize(), initialCount);
            assertThat(ledger.isBatchReadEnabled()).isTrue();
            BitSet acknowledged = layout.acknowledged();
            cursor.delete(acknowledged.stream().mapToObj(index -> log.get(index).position()).toList());
            BitSet skipped = layout.skipped();
            Predicate<Position> skip = position -> skipped.get(Math.toIntExact(position.getEntryId()));
            factory.getEntryCacheManager().clear();
            InflightReadsLimiter limiter = ((RangeEntryCacheManagerImpl) factory.getEntryCacheManager())
                    .getInflightReadsLimiter();
            assertThat(limiter.getRemainingBytes()).isEqualTo(QUOTA);
            List<StoredEntry> all = eligible(log, acknowledged, skipped, 0, layout.guard());
            boolean full = sameReadContinues || middleReply == MiddleReply.SHORT_THEN_COMPLETE;
            List<StoredEntry> expected = full ? all : eligible(log, acknowledged, skipped, 0, layout.first().end());

            readWithShortMiddle(ledger, cursor, log, layout, middleReply, prefixSize, skip, expected);
            assertThat(limiter.getRemainingBytes()).as("permits after the first callback").isEqualTo(QUOTA);
            assertNextRead(cursor, log, layout.guard() - 1, skip, all.subList(expected.size(), all.size()));
            assertNextRead(cursor, log, layout.guard() - 1, skip, List.of());

            if (!sameReadContinues) {
                log.add(appendEntry(ledger, random, layout.payloadSize(), layout.guard()));
            }
            assertNextRead(cursor, log, layout.guard(), skip, List.of(log.get(layout.guard())));
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(log.size() - acknowledged.cardinality());
            assertThat(limiter.getRemainingBytes()).as("final permits").isEqualTo(QUOTA);
            assertThat(cursor.getPendingReadOpsCount()).isZero();
        } catch (Exception | AssertionError failure) {
            throw new AssertionError(context, failure);
        } finally {
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
    }

    private void readWithShortMiddle(ManagedLedgerImpl ledger, ManagedCursorImpl cursor, List<StoredEntry> log,
                                     Layout layout, MiddleReply middleReply, int prefixSize,
                                     Predicate<Position> skip, List<StoredEntry> expected) throws Exception {
        Gate first = new Gate(layout.first());
        Gate second = new Gate(layout.second());
        Gate third = new Gate(layout.third());
        Gate remainder = new Gate(new Range(layout.second().start() + prefixSize, layout.second().end()));
        Gate secondRetry = new Gate(layout.second());
        Gate thirdRetry = new Gate(layout.third());
        List<Gate> allGates = List.of(first, second, third, remainder, secondRetry, thirdRetry);
        Map<Long, Gate> gates = new HashMap<>();
        for (Gate gate : List.of(first, second, third, remainder)) {
            gates.put((long) gate.range.start(), gate);
        }
        Map<Long, Gate> retries = middleReply == MiddleReply.EMPTY_BEFORE_TAIL
                ? Map.of((long) layout.second().start(), secondRetry, (long) layout.third().start(), thirdRetry)
                : Map.of();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            Gate gate = gates.get(firstEntry);
            if (gate != null && gate.requested.isDone()) {
                gate = retries.get(firstEntry);
            }
            if (gate == null || lastEntry != gate.range.end() - 1) {
                entries.close();
                return CompletableFuture.failedFuture(new AssertionError(
                        "Unexpected storage range [" + firstEntry + ", " + lastEntry + "]"));
            }
            return gate.hold(entries);
        });
        try (ReadProbe initial = new ReadProbe()) {
            initial.start(cursor, ENTRY_COUNT, log.get(layout.guard() - 1).position(), skip);
            first.awaitRequest();
            second.awaitRequest();
            third.awaitRequest();
            first.serveAndAwaitConversion(ledger);
            third.serveAndAwaitConversion(ledger);
            assertPending(cursor, log, initial);

            switch (middleReply) {
                case EMPTY_AT_TAIL -> second.servePrefix(0);
                case EMPTY_BEFORE_TAIL -> {
                    second.servePrefix(0);
                    secondRetry.awaitRequest();
                    thirdRetry.awaitRequest();
                    assertThat(initial.calls.get()).as("internal continuation keeps the original callback").isZero();
                    assertThat(cursor.getPendingReadOpsCount()).isOne();
                    assertThat(cursor.getReadPosition()).as("read head resumes after the first range")
                            .isEqualTo(log.get(layout.first().end()).position());
                    thirdRetry.serveAndAwaitConversion(ledger);
                    secondRetry.serve();
                }
                case SHORT_THEN_COMPLETE, SHORT_THEN_EMPTY -> {
                    second.servePrefix(prefixSize);
                    remainder.awaitRequest();
                    assertThat(second.converted).as("partial storage result stays owned until its continuation")
                            .isNotDone();
                    assertPending(cursor, log, initial);
                    if (middleReply == MiddleReply.SHORT_THEN_COMPLETE) {
                        remainder.serve();
                    } else {
                        remainder.servePrefix(0);
                    }
                }
                default -> throw new AssertionError(middleReply);
            }
            initial.assertEntries(expected);
            awaitExecutor(ledger);
            assertThat(initial.calls.get()).as("initial read completed once").isOne();
            assertThat(cursor.getPendingReadOpsCount()).isZero();
            assertThat(first.closed.get()).as("first storage response closed once").isOne();
            assertThat(second.closed.get()).as("middle storage response closed once").isOne();
            assertThat(third.closed.get()).as("last storage response closed once").isOne();
            if (middleReply == MiddleReply.SHORT_THEN_COMPLETE || middleReply == MiddleReply.SHORT_THEN_EMPTY) {
                assertThat(remainder.closed.get()).as("physical continuation response closed once").isOne();
            }
        } finally {
            bkc.setReadHandleInterceptor(null);
            allGates.forEach(Gate::serve);
        }
    }

    private int runInitialRead(ManagedLedgerImpl ledger, ManagedCursorImpl cursor, InflightReadsLimiter limiter,
                               List<StoredEntry> log, Layout layout, Schedule schedule, BitSet acknowledged,
                               BitSet skipped, Predicate<Position> skip) throws Exception {
        Gate first = new Gate(layout.first());
        Gate second = new Gate(layout.second());
        Gate third = new Gate(layout.third());
        Map<Long, Gate> gates = Map.of((long) layout.first().start(), first,
                (long) layout.second().start(), second, (long) layout.third().start(), third);
        try (ReadProbe reservation = new ReadProbe(); ReadProbe initial = new ReadProbe()) {
            if (schedule == Schedule.QUEUED_FIRST) {
                int start = layout.guard() + 1;
                int end = start + HELD_ENTRIES;
                cursor.seek(log.get(start).position());
                reservation.start(cursor, HELD_ENTRIES, log.get(end - 1).position(), null);
                reservation.assertEntries(log.subList(start, end));
                long remaining = QUOTA - HELD_ENTRIES * layout.permitsPerEntry();
                assertThat(limiter.getRemainingBytes()).as("permits held by the prior read").isEqualTo(remaining);
                assertThat(remaining).as("second range could fit by itself")
                        .isGreaterThanOrEqualTo(layout.cost(layout.second()));
                assertThat(remaining).as("first range must queue").isLessThan(layout.cost(layout.first()));
                cursor.rewind();
            }
            bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
                Gate gate = gates.get(firstEntry);
                if (gate == null || lastEntry != gate.range.end() - 1) {
                    entries.close();
                    return CompletableFuture.failedFuture(new AssertionError(
                            "Unexpected storage range [" + firstEntry + ", " + lastEntry + "]"));
                }
                return gate.hold(entries);
            });

            initial.start(cursor, ENTRY_COUNT, log.get(layout.guard() - 1).position(), skip);
            if (schedule == Schedule.QUEUED_FIRST) {
                assertPending(cursor, log, initial);
                assertThat(first.requested).as("first range behind the held permits").isNotDone();
                assertThat(second.requested).as("later range must not overtake a queued first range").isNotDone();
                reservation.close();
            }
            first.awaitRequest();
            assertPending(cursor, log, initial);

            CompletableFuture<Void> persistedAck = CompletableFuture.completedFuture(null);
            long heldByFirst = layout.cost(layout.first());
            if (schedule.underPressure()) {
                assertThat(limiter.getRemainingBytes()).as("only first range holds permits")
                        .isEqualTo(QUOTA - heldByFirst);
                assertThat(second.requested).as("throttled range reaches no storage reader").isNotDone();
                assertThat(third.requested).as("submission stops at the throttled range").isNotDone();
            } else {
                second.awaitRequest();
                third.awaitRequest();
                long heldByOthers = layout.cost(layout.second()) + layout.cost(layout.third());
                assertThat(limiter.getRemainingBytes()).as("all three ranges hold permits")
                        .isEqualTo(QUOTA - heldByFirst - heldByOthers);
                if (schedule == Schedule.LATER_FAILURE) {
                    second.fail(BKException.create(BKException.Code.NoSuchEntryException));
                    Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                            assertThat(limiter.getRemainingBytes()).as("failed range returned its permits")
                                    .isEqualTo(QUOTA - heldByFirst - layout.cost(layout.third())));
                    awaitExecutor(ledger);

                    int ackDuringRead = layout.first().end() - 2;
                    Position position = log.get(ackDuringRead).position();
                    persistedAck = deleteWhileReading(cursor, position);
                    assertThat(cursor.isMessageDeleted(position)).as("ACK is visible before storage replies").isTrue();
                    acknowledged.set(ackDuringRead);
                    third.serveAndAwaitConversion(ledger);
                } else {
                    third.serveAndAwaitConversion(ledger);
                    second.serveAndAwaitConversion(ledger);
                }
                assertPending(cursor, log, initial);
            }
            first.serve();
            int end = schedule == Schedule.REVERSED_SUCCESS ? layout.guard() : layout.first().end();
            List<StoredEntry> expected = eligible(log, acknowledged, skipped, 0, end);
            initial.assertEntries(expected);
            persistedAck.get(5, TimeUnit.SECONDS);
            awaitExecutor(ledger);
            assertThat(initial.calls.get()).as("initial callback count").isOne();
            assertThat(cursor.getPendingReadOpsCount()).as("completed initial read").isZero();
            long heldByReply = schedule == Schedule.REVERSED_SUCCESS
                    ? heldByFirst + layout.cost(layout.second()) + layout.cost(layout.third()) : heldByFirst;
            assertThat(limiter.getRemainingBytes()).as("permits held while the caller owns entries")
                    .isEqualTo(QUOTA - heldByReply);
            if (schedule.underPressure()) {
                assertThat(second.requested).as("second range was rejected before issuing storage reads").isNotDone();
                assertThat(third.requested).as("third range stayed unsubmitted").isNotDone();
            }
            return expected.size();
        } finally {
            bkc.setReadHandleInterceptor(null);
            first.serve();
            second.serve();
            third.serve();
        }
    }

    private static CompletableFuture<Void> deleteWhileReading(ManagedCursorImpl cursor, Position position) {
        // The ACK updates the in-memory cursor immediately. Its persistence may wait for the pending read.
        CompletableFuture<Void> persisted = new CompletableFuture<>();
        cursor.asyncDelete(position, new DeleteCallback() {
            @Override
            public void deleteComplete(Object context) {
                persisted.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object context) {
                persisted.completeExceptionally(exception);
            }
        }, null);
        return persisted;
    }

    private static void assertPending(ManagedCursorImpl cursor, List<StoredEntry> log, ReadProbe probe) {
        assertThat(probe.reply).as("earliest range is still held").isNotDone();
        assertThat(probe.calls.get()).as("callback while earlier range is held").isZero();
        assertThat(cursor.getReadPosition()).as("read head before the earliest range is released")
                .isEqualTo(log.getFirst().position());
        assertThat(cursor.getPendingReadOpsCount()).as("pending logical read").isOne();
    }

    private static void assertNextRead(ManagedCursorImpl cursor, List<StoredEntry> log, int bound,
                                       Predicate<Position> skip, List<StoredEntry> expected) throws Exception {
        try (ReadProbe probe = new ReadProbe()) {
            probe.start(cursor, ENTRY_COUNT, log.get(bound).position(), skip);
            probe.assertEntries(expected);
            assertThat(probe.calls.get()).as("continuation callback count").isOne();
            assertThat(cursor.getPendingReadOpsCount()).as("continuation pending reads").isZero();
        }
    }

    private static List<StoredEntry> append(ManagedLedgerImpl ledger, Random random, int payloadSize) throws Exception {
        return append(ledger, random, payloadSize, ENTRY_COUNT);
    }

    private static List<StoredEntry> append(ManagedLedgerImpl ledger, Random random, int payloadSize, int count)
            throws Exception {
        List<StoredEntry> log = new ArrayList<>(count);
        for (int id = 0; id < count; id++) {
            log.add(appendEntry(ledger, random, payloadSize, id));
        }
        return log;
    }

    private static StoredEntry appendEntry(ManagedLedgerImpl ledger, Random random, int payloadSize, int id)
            throws Exception {
        byte[] data = new byte[payloadSize];
        random.nextBytes(data);
        ByteBuffer.wrap(data).putInt(id);
        return new StoredEntry(ledger.addEntry(data), data);
    }

    private static List<StoredEntry> eligible(List<StoredEntry> log, BitSet acknowledged, BitSet skipped,
                                              int start, int end) {
        List<StoredEntry> result = new ArrayList<>();
        for (int index = start; index < end; index++) {
            if (!acknowledged.get(index) && !skipped.get(index)) {
                result.add(log.get(index));
            }
        }
        return result;
    }

    private static void awaitExecutor(ManagedLedgerImpl ledger) throws Exception {
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
    }

    enum Schedule {
        LATER_THROTTLED, QUEUED_FIRST, LATER_FAILURE, REVERSED_SUCCESS;

        boolean underPressure() {
            return this == LATER_THROTTLED || this == QUEUED_FIRST;
        }
    }

    enum MiddleReply {
        EMPTY_AT_TAIL, EMPTY_BEFORE_TAIL, SHORT_THEN_COMPLETE, SHORT_THEN_EMPTY
    }

    private record StoredEntry(Position position, byte[] payload) {
    }

    private record Range(int start, int end) {
    }

    private record Layout(Range first, Range second, Range third, int guard, int payloadSize) {
        static Layout generate(Random random, boolean underPressure) {
            Range first = new Range(0, random.nextInt(10, 12));
            int next = first.end() + random.nextInt(10, 20);
            Range second = new Range(next, next + random.nextInt(4, 6));
            next = second.end() + random.nextInt(10, 20);
            Range third = new Range(next, next + random.nextInt(3, 5));
            int guard = third.end() + random.nextInt(5, 17);
            int payloadSize = underPressure ? random.nextInt(256, 277) : random.nextInt(64, 97);
            return new Layout(first, second, third, guard, payloadSize);
        }

        BitSet acknowledged() {
            BitSet result = new BitSet();
            result.set(first.end(), second.start());
            return result;
        }

        BitSet skipped() {
            BitSet result = new BitSet();
            result.set(SHORT_HOLE);
            result.set(second.end(), third.start());
            result.set(third.end(), guard);
            return result;
        }

        long permitsPerEntry() {
            return payloadSize + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        }

        long cost(Range range) {
            return (range.end() - range.start()) * permitsPerEntry();
        }
    }

    private record StorageResponse(int count, Throwable failure) {
    }

    private static final class Gate {
        private final Range range;
        private final CompletableFuture<Void> requested = new CompletableFuture<>();
        private final CompletableFuture<StorageResponse> response = new CompletableFuture<>();
        private final CompletableFuture<Void> converted = new CompletableFuture<>();
        private final AtomicInteger closed = new AtomicInteger();

        Gate(Range range) {
            this.range = range;
        }

        CompletableFuture<LedgerEntries> hold(LedgerEntries entries) {
            if (!requested.complete(null)) {
                entries.close();
                return CompletableFuture.failedFuture(new AssertionError("Duplicate storage read for " + range));
            }
            return response.thenCompose(reply -> {
                if (reply.failure() != null) {
                    entries.close();
                    return CompletableFuture.failedFuture(reply.failure());
                }
                return CompletableFuture.completedFuture(new PrefixLedgerEntries(entries, reply.count(), () -> {
                    closed.incrementAndGet();
                    converted.complete(null);
                }));
            });
        }

        void awaitRequest() throws Exception {
            requested.get(5, TimeUnit.SECONDS);
        }

        void serve() {
            servePrefix(Integer.MAX_VALUE);
        }

        void servePrefix(int count) {
            response.complete(new StorageResponse(count, null));
        }

        void serveAndAwaitConversion(ManagedLedgerImpl ledger) throws Exception {
            serve();
            converted.get(5, TimeUnit.SECONDS);
            // Conversion closes the BookKeeper result and schedules the range callback on the ledger executor.
            awaitExecutor(ledger);
            awaitExecutor(ledger);
        }

        void fail(Throwable failure) {
            response.complete(new StorageResponse(0, failure));
        }
    }

    private record ReadReply(List<Entry> entries, Object context) {
    }

    private static final class ReadProbe implements ReadEntriesCallback, AutoCloseable {
        private final CompletableFuture<ReadReply> reply = new CompletableFuture<>();
        private final AtomicInteger calls = new AtomicInteger();
        private final AtomicBoolean closed = new AtomicBoolean();

        void start(ManagedCursorImpl cursor, int maxEntries, Position bound, Predicate<Position> skip) {
            cursor.asyncReadEntriesWithSkip(maxEntries, NO_MAX_SIZE_LIMIT, this, this, bound, skip);
        }

        void assertEntries(List<StoredEntry> expected) throws Exception {
            ReadReply result = reply.get(5, TimeUnit.SECONDS);
            assertThat(result.context()).as("caller context").isSameAs(this);
            assertThat(result.entries()).as("delivered entries").hasSameSizeAs(expected);
            for (int i = 0; i < expected.size(); i++) {
                Entry actual = result.entries().get(i);
                StoredEntry entry = expected.get(i);
                assertThat(actual.getPosition()).as("position at result index %s", i).isEqualTo(entry.position());
                assertThat(actual.getData()).as("payload at %s", entry.position()).isEqualTo(entry.payload());
            }
        }

        @Override
        public void readEntriesComplete(List<Entry> entries, Object context) {
            calls.incrementAndGet();
            if (!reply.complete(new ReadReply(entries, context))) {
                entries.forEach(Entry::release);
            }
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object context) {
            calls.incrementAndGet();
            reply.completeExceptionally(exception);
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                reply.thenAccept(result -> result.entries().forEach(Entry::release));
            }
        }
    }
}
