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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import io.opentelemetry.api.OpenTelemetry;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.IntSupplier;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@CustomLog
public class PendingReadsManagerTest  {

    static final Object CTX = "foo";
    static final Object CTX2 = "far";
    static final long LEDGER_ID = 123414L;
    private final Map<Pair<Long, Long>, AtomicInteger> entryRangeReadCount = new ConcurrentHashMap<>();
    OrderedExecutor executorPool;
    ThreadBoundExecutor orderedExecutor;

    PendingReadsManagerTest() {
    }

    @BeforeClass(alwaysRun = true)
    void before() {
        executorPool = OrderedExecutor.newBuilder().numThreads(1).name("test").build();
        orderedExecutor = (ThreadBoundExecutor) executorPool.chooseThread();
    }

    @AfterClass(alwaysRun = true)
    void after() {
        if (executorPool != null) {
            executorPool.shutdown();
            executorPool = null;
            orderedExecutor = null;
        }
    }


    RangeEntryCacheImpl rangeEntryCache;
    PendingReadsManager pendingReadsManager;
    InflightReadsLimiter inflighReadsLimiter;
    ReadHandle lh;
    ManagedLedgerImpl ml;

    @BeforeMethod(alwaysRun = true)
    void setupMocks() {
        rangeEntryCache = mock(RangeEntryCacheImpl.class);
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setReadEntryTimeoutSeconds(10000);
        when(rangeEntryCache.getName()).thenReturn("my-topic");
        when(rangeEntryCache.getManagedLedgerConfig()).thenReturn(config);
        inflighReadsLimiter = new InflightReadsLimiter(0, 0, 0,
                mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        when(rangeEntryCache.getPendingReadsLimiter()).thenReturn(inflighReadsLimiter);
        pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        doAnswer(new Answer() {
            @Override
            public Object answer(InvocationOnMock invocationOnMock) throws Throwable {
                log.info().attr("invocation", invocationOnMock).log("rangeEntryCache asyncReadEntry0");
                ReadHandle rh = invocationOnMock.getArgument(0);
                long startEntry = invocationOnMock.getArgument(1);
                long endEntry = invocationOnMock.getArgument(2);
                long maxSizeBytes = invocationOnMock.getArgument(3);
                IntSupplier expectedReadCount = invocationOnMock.getArgument(4);
                AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(5);
                Object ctx = invocationOnMock.getArgument(6);
                pendingReadsManager.readEntries(lh, startEntry, endEntry, maxSizeBytes, expectedReadCount, callback,
                        ctx);
                return null;
            }
        }).when(rangeEntryCache).asyncReadEntry0(any(), anyLong(), anyLong(), anyLong(),
                any(), any(), any(), anyBoolean());

        lh = mock(ReadHandle.class);
        when(lh.getId()).thenReturn(LEDGER_ID);
        ml = mock(ManagedLedgerImpl.class);
        when(ml.getExecutor()).thenReturn(orderedExecutor);
        when(rangeEntryCache.getManagedLedger()).thenReturn(ml);
        entryRangeReadCount.clear();
    }


    @Data
    @EqualsAndHashCode(callSuper = false)
    private static class CapturingReadEntriesCallback extends CompletableFuture<Void>
            implements AsyncCallbacks.ReadEntriesCallback  {
        List<Position> entries;
        Object ctx;
        Throwable error;

        @Override
        public synchronized void readEntriesComplete(List<Entry> entries, Object ctx) {
            try {
                this.entries = capturePositions(entries);
                this.ctx = ctx;
                this.error = null;
                complete(null);
            } catch (Throwable t) {
                completeExceptionally(t);
            }
        }

        private static List<Position> capturePositions(List<Entry> entries) {
            try {
                return entries.stream().map(Entry::getPosition).collect(Collectors.toList());
            } finally {
                for (Entry entry : entries) {
                    if (entry != null) {
                        entry.release();
                    }
                }
            }
        }

        @Override
        public synchronized void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            this.entries = null;
            this.ctx = ctx;
            this.error = exception;
            this.completeExceptionally(exception);
        }

    }

    private static List<EntryImpl> buildList(long start, long end) {
        List<EntryImpl> result = new ArrayList<>();
        for (long i = start; i <= end; i++) {
            long entryId = i;
            EntryImpl entry = EntryImpl.create(LEDGER_ID, entryId, "data".getBytes(StandardCharsets.UTF_8));
            result.add(entry);
        }
        return result;
    }


    private void verifyRange(List<Position> entries, long firstEntry, long endEntry) {
        assertEquals(entries.size(), endEntry - firstEntry + 1, "Entries in [" + firstEntry + ", " + endEntry + "]");
        for (int i = 0; i < entries.size(); i++) {
            Position position = entries.get(i);
            assertEquals(position.getLedgerId(), LEDGER_ID, "Ledger at index " + i);
            assertEquals(position.getEntryId(), firstEntry + i, "Entry at index " + i);
        }
    }

    private static class PreparedReadFromStorage extends CompletableFuture<List<EntryImpl>> {
        final long firstEntry;
        final long endEntry;
        final IntSupplier expectedReadCount;

        public PreparedReadFromStorage(long firstEntry, long endEntry, IntSupplier expectedReadCount) {
            this.firstEntry = firstEntry;
            this.endEntry = endEntry;
            this.expectedReadCount = expectedReadCount;
        }

        @Override
        public String toString() {
            return "PreparedReadFromStorage(" + firstEntry + "," + endEntry + "," + expectedReadCount + ")";
        }

        public void storageReadCompleted() {
            this.complete(buildList(firstEntry, endEntry));
        }
    }

    private PreparedReadFromStorage prepareReadFromStorage(ReadHandle lh, RangeEntryCacheImpl rangeEntryCache,
                                                           long firstEntry, long endEntry,
                                                           IntSupplier expectedReadCount) {
        PreparedReadFromStorage read = new PreparedReadFromStorage(firstEntry, endEntry, expectedReadCount);
        log.info().attr("firstEntry", firstEntry).attr("endEntry", endEntry)
                .attr("expectedReadCount", expectedReadCount).log("prepareReadFromStorage");
        when(rangeEntryCache.readFromStorage(eq(lh), eq(firstEntry), eq(endEntry), anyLong(),
                argThat(expectedReadCountArg -> expectedReadCountArg.getAsInt()
                        == expectedReadCount.getAsInt()))).thenAnswer(
                (invocationOnMock -> {
                    log.info().attr("firstEntry", firstEntry).attr("endEntry", endEntry)
                            .attr("expectedReadCount", expectedReadCount).log("readFromStorage");
                    entryRangeReadCount.computeIfAbsent(Pair.of(firstEntry, endEntry), __ -> new AtomicInteger(0))
                            .getAndIncrement();
                    return read;
                })
        );
        return read;
    }

    @Test
    public void simpleRead() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;
        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        // complete the read
        read1.storageReadCompleted();

        // wait for the callback to complete
        callback.get(10, TimeUnit.SECONDS);
        assertSame(callback.getCtx(), CTX);

        // verify
        verifyRange(callback.entries, firstEntry, endEntry);
    }


    @Test
    public void simpleConcurrentReadPerfectMatch() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;
        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback2,
                CTX2);

        // complete the read from BK
        // only one read completes 2 callbacks
        read1.storageReadCompleted();

        callback.get(10, TimeUnit.SECONDS);
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntry, endEntry);
        assertEquals(entryRangeReadCount.get(Pair.of(firstEntry, endEntry)).get(), 1);

        int pos = 0;
        for (long entry = firstEntry; entry <= endEntry; entry++) {
            assertTrue(callback.entries.get(pos).compareTo(callback2.entries.get(pos)) == 0);
            pos++;
        }

    }

    @Test
    public void singleEntryReadsShareAnIncludingReadAndNotEachOther() throws Exception {
        IntSupplier expectedReadCount = () -> 0;
        PreparedReadFromStorage range = prepareReadFromStorage(lh, rangeEntryCache, 100, 199, expectedReadCount);
        PreparedReadFromStorage single1 = prepareReadFromStorage(lh, rangeEntryCache, 300, 300, expectedReadCount);
        PreparedReadFromStorage single2 = prepareReadFromStorage(lh, rangeEntryCache, 305, 305, expectedReadCount);

        CapturingReadEntriesCallback rangeCallback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, 100, 199, NO_MAX_SIZE_LIMIT, expectedReadCount, rangeCallback, CTX);
        // as a dispatcher's replay reads single entries: one inside the pending range read, two outside of it
        CapturingReadEntriesCallback included = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, 150, 150, NO_MAX_SIZE_LIMIT, expectedReadCount, included, CTX2);
        CapturingReadEntriesCallback separate1 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, 300, 300, NO_MAX_SIZE_LIMIT, expectedReadCount, separate1, CTX);
        CapturingReadEntriesCallback separate2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, 305, 305, NO_MAX_SIZE_LIMIT, expectedReadCount, separate2, CTX);

        range.storageReadCompleted();
        single1.storageReadCompleted();
        single2.storageReadCompleted();

        for (CapturingReadEntriesCallback callback : List.of(rangeCallback, included, separate1, separate2)) {
            callback.get(10, TimeUnit.SECONDS);
        }
        verifyRange(rangeCallback.entries, 100, 199);
        // the included single entry came from the range read
        verifyRange(included.entries, 150, 150);
        assertNull(entryRangeReadCount.get(Pair.of(150L, 150L)));
        verifyRange(separate1.entries, 300, 300);
        verifyRange(separate2.entries, 305, 305);
    }

    @Test
    public void simpleConcurrentReadIncluding() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;

        long firstEntrySecondRead = firstEntry + 10;
        long endEntrySecondRead = endEntry - 10;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);


        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntrySecondRead, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        // complete the read from BK
        // only one read completes 2 callbacks
        read1.storageReadCompleted();

        callback.get(10, TimeUnit.SECONDS);
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntrySecondRead, endEntrySecondRead);

        int pos = 0;
        for (long entry = firstEntry; entry <= endEntry; entry++) {
            if (entry >= firstEntrySecondRead && entry <= endEntrySecondRead) {
                int posInSecondList = (int) (pos - (firstEntrySecondRead - firstEntry));
                assertTrue(callback.entries.get(pos).compareTo(callback2.entries.get(posInSecondList)) == 0);
            }
            pos++;
        }

    }

    @Test
    public void simpleConcurrentReadMissingLeft() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;

        long firstEntrySecondRead = firstEntry - 10;
        long endEntrySecondRead = endEntry;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PreparedReadFromStorage readForLeft =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntrySecondRead, firstEntry - 1, expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntrySecondRead, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        // complete the read from BK
        read1.storageReadCompleted();
        // the first read can move forward
        callback.get(10, TimeUnit.SECONDS);

        readForLeft.storageReadCompleted();
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntrySecondRead, endEntrySecondRead);

    }

    @Test
    public void concurrentReadMissingLeftWithSparseLeftLegReleasesAllEntriesOnFailure() throws Exception {
        // The left leg of an overlapped read is a nested read through the cache, which can
        // deliver a sparse list still carrying null slots. When a sibling leg fails, the
        // fallback release of the collected legs must skip the null slots and still release
        // the entries after them — a plain release loop would stop at the null slot and leak
        // every entry behind it.
        long firstEntry = 100;
        long endEntry = 199;
        long firstEntrySecondRead = firstEntry - 10;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        List<EntryImpl> leftEntries = new ArrayList<>();
        List<Entry> sparseLeftAnswer = new ArrayList<>();
        for (long entryId = firstEntrySecondRead; entryId < firstEntry; entryId++) {
            if (entryId == firstEntrySecondRead + 1) {
                // the slot the nested read left unfilled carries no entry at all
                sparseLeftAnswer.add(null);
            } else {
                EntryImpl entry = EntryImpl.create(LEDGER_ID, entryId, "data".getBytes(StandardCharsets.UTF_8));
                leftEntries.add(entry);
                sparseLeftAnswer.add(entry);
            }
        }
        doAnswer(invocation -> {
            AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(5);
            Object ctx = invocation.getArgument(6);
            callback.readEntriesComplete(sparseLeftAnswer, ctx);
            return null;
        }).when(rangeEntryCache).asyncReadEntry0(any(), eq(firstEntrySecondRead), eq(firstEntry - 1),
                anyLong(), any(), any(), any(), anyBoolean());

        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntry, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        // the storage read of the overlapped pending read fails: the second read fails and
        // releases the legs it collected
        read1.completeExceptionally(new ManagedLedgerException("Injected test failure"));

        await().untilAsserted(() -> assertTrue(callback2.isCompletedExceptionally(),
                "the overlapped read must fail"));
        await().untilAsserted(() -> {
            for (EntryImpl entry : leftEntries) {
                assertEquals(entry.refCnt(), 0, "the sparse left leg's entries must all be released");
            }
        });
    }

    @Test
    public void readsThatJoinedReadFailedByLostEntryAreReadOnTheirOwn() throws Exception {
        IntSupplier expectedReadCount = () -> 0;
        PreparedReadFromStorage range = prepareReadFromStorage(lh, rangeEntryCache, 100, 199, expectedReadCount);
        PreparedReadFromStorage single = prepareReadFromStorage(lh, rangeEntryCache, 150, 150, expectedReadCount);
        PreparedReadFromStorage lost = prepareReadFromStorage(lh, rangeEntryCache, 120, 120, expectedReadCount);
        PreparedReadFromStorage overlap = prepareReadFromStorage(lh, rangeEntryCache, 180, 199, expectedReadCount);
        PreparedReadFromStorage right = prepareReadFromStorage(lh, rangeEntryCache, 200, 209, expectedReadCount);

        CapturingReadEntriesCallback rangeCallback = readEntries(100, 199, expectedReadCount);
        CapturingReadEntriesCallback sameRangeCallback = readEntries(100, 199, expectedReadCount);
        CapturingReadEntriesCallback singleCallback = readEntries(150, 150, expectedReadCount);
        CapturingReadEntriesCallback lostCallback = readEntries(120, 120, expectedReadCount);
        CapturingReadEntriesCallback overlapCallback = readEntries(180, 209, expectedReadCount);

        range.completeExceptionally(BKException.create(BKException.Code.NoSuchEntryException));
        single.storageReadCompleted();
        lost.completeExceptionally(BKException.create(BKException.Code.NoSuchEntryException));
        overlap.storageReadCompleted();
        right.storageReadCompleted();

        // The reads that don't ask for the lost entry get their entries, each one once
        singleCallback.get(10, TimeUnit.SECONDS);
        verifyRange(singleCallback.entries, 150, 150);
        overlapCallback.get(10, TimeUnit.SECONDS);
        assertEquals(overlapCallback.entries.size(), 30);
        verifyRange(overlapCallback.entries, 180, 209);
        // The others fail, and those of the whole range aren't read again
        for (CapturingReadEntriesCallback callback : List.of(rangeCallback, sameRangeCallback, lostCallback)) {
            assertThatThrownBy(() -> callback.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(NonRecoverableLedgerException.class);
        }
        assertEquals(entryRangeReadCount.get(Pair.of(100L, 199L)).get(), 1);
    }

    @Test
    public void readsThatJoinedReadFailedForAnotherReasonFail() throws Exception {
        IntSupplier expectedReadCount = () -> 0;
        PreparedReadFromStorage range = prepareReadFromStorage(lh, rangeEntryCache, 100, 199, expectedReadCount);
        CapturingReadEntriesCallback rangeCallback = readEntries(100, 199, expectedReadCount);
        CapturingReadEntriesCallback singleCallback = readEntries(150, 150, expectedReadCount);

        range.completeExceptionally(BKException.create(BKException.Code.BookieHandleNotAvailableException));

        for (CapturingReadEntriesCallback callback : List.of(rangeCallback, singleCallback)) {
            assertThatThrownBy(() -> callback.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.class);
        }
        assertNull(entryRangeReadCount.get(Pair.of(150L, 150L)));
    }

    private CapturingReadEntriesCallback readEntries(long firstEntry, long lastEntry, IntSupplier expectedReadCount) {
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, lastEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback,
                CTX);
        return callback;
    }

    @Test
    public void simpleConcurrentReadMissingRight() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;

        long firstEntrySecondRead = firstEntry;
        long endEntrySecondRead = endEntry + 10;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PreparedReadFromStorage readForRight =
                prepareReadFromStorage(lh, rangeEntryCache, endEntry + 1, endEntrySecondRead, expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntrySecondRead, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        // complete the read from BK
        read1.storageReadCompleted();
        // the first read can move forward
        callback.get(10, TimeUnit.SECONDS);

        readForRight.storageReadCompleted();
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntrySecondRead, endEntrySecondRead);

    }

    @Test
    public void simpleConcurrentReadMissingBoth() throws Exception {

        long firstEntry = 100;
        long endEntry = 199;

        long firstEntrySecondRead = firstEntry - 10;
        long endEntrySecondRead = endEntry + 10;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PreparedReadFromStorage readForLeft =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntrySecondRead, firstEntry - 1, expectedReadCount);

        PreparedReadFromStorage readForRight =
                prepareReadFromStorage(lh, rangeEntryCache, endEntry + 1, endEntrySecondRead, expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntrySecondRead, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        // complete the read from BK
        read1.storageReadCompleted();
        // the first read can move forward
        callback.get(10, TimeUnit.SECONDS);

        readForLeft.storageReadCompleted();
        readForRight.storageReadCompleted();
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntrySecondRead, endEntrySecondRead);

    }


    @Test
    public void simpleConcurrentReadNoMatch() throws Exception {
        long firstEntry = 100;
        long endEntry = 199;

        long firstEntrySecondRead = 1000;
        long endEntrySecondRead = 1099;

        IntSupplier expectedReadCount = () -> 0;

        PreparedReadFromStorage read1 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, endEntry, expectedReadCount);

        PreparedReadFromStorage read2 =
                prepareReadFromStorage(lh, rangeEntryCache, firstEntrySecondRead, endEntrySecondRead,
                        expectedReadCount);

        PendingReadsManager pendingReadsManager = new PendingReadsManager(rangeEntryCache);
        CapturingReadEntriesCallback callback = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntry, endEntry, NO_MAX_SIZE_LIMIT, expectedReadCount, callback, CTX);

        CapturingReadEntriesCallback callback2 = new CapturingReadEntriesCallback();
        pendingReadsManager.readEntries(lh, firstEntrySecondRead, endEntrySecondRead, NO_MAX_SIZE_LIMIT,
                expectedReadCount, callback2, CTX2);

        read1.storageReadCompleted();
        callback.get(10, TimeUnit.SECONDS);

        read2.storageReadCompleted();
        callback2.get(10, TimeUnit.SECONDS);

        assertSame(callback.getCtx(), CTX);
        assertSame(callback2.getCtx(), CTX2);

        verifyRange(callback.entries, firstEntry, endEntry);
        verifyRange(callback2.entries, firstEntrySecondRead, endEntrySecondRead);

    }

    @Test
    public void concurrentReadOnOverlappedEntryRanges() throws Exception {
        final var readFutures = new ArrayList<CapturingReadEntriesCallback>();
        final BiConsumer<Long, Long> readEntries = (firstEntry, lastEntry) -> {
            final var callback = new CapturingReadEntriesCallback();
            pendingReadsManager.readEntries(lh, firstEntry, lastEntry, NO_MAX_SIZE_LIMIT, () -> 0, callback, CTX);
            readFutures.add(callback);
        };
        final BiFunction<Long, Long, PreparedReadFromStorage> mockReadFromStorage = (firstEntry, lastEntry) ->
                prepareReadFromStorage(lh, rangeEntryCache, firstEntry, lastEntry, () -> 0);

        final var read0 = mockReadFromStorage.apply(10L, 70L);
        readEntries.accept(10L, 70L);
        final var read1 = mockReadFromStorage.apply(80L, 100L);
        readEntries.accept(80L, 100L);
        final var read2 = mockReadFromStorage.apply(71L, 79L);
        readEntries.accept(10L, 100L);

        read1.storageReadCompleted();
        readFutures.get(1).get(1, TimeUnit.SECONDS);
        verifyRange(readFutures.get(1).getEntries(), 80, 100);

        read0.storageReadCompleted();
        readFutures.get(0).get(1, TimeUnit.SECONDS);
        verifyRange(readFutures.get(0).getEntries(), 10, 70);

        read2.storageReadCompleted();
        readFutures.get(2).get(1, TimeUnit.SECONDS);
        verifyRange(readFutures.get(2).getEntries(), 10, 100);

        log.info().attr("entryRangeReadCount", entryRangeReadCount).log("Entry range read counts");
        final var keys = Set.of(Pair.of(10L, 70L), Pair.of(71L, 79L),
                Pair.of(80L, 100L));
        assertEquals(entryRangeReadCount.keySet(), keys);
        for (final var key : keys) {
            assertEquals(entryRangeReadCount.get(key).get(), 1);
        }
    }
}
