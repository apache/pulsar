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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import it.unimi.dsi.fastutil.longs.LongLongPair;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerBatchReadSkipFailureTest extends MockedBookKeeperTestCase {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @DataProvider(name = "skipFailureStages")
    public Object[][] skipFailureStages() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "skipFailureStages", timeOut = 30000)
    public void testSkipConditionFailureOnArrivalUnblocksQueuedReset(boolean failOnPrefix) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig())
                .setReadEntryTimeoutSeconds(60).setThrottleMarkDelete(0);
        @Cleanup
        ManagedLedger ledger = factory.open("skip-failure-on-arrival", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c", InitialPosition.Earliest);
        cursor.setInactive();
        Position first = ledger.addEntry("first".getBytes(UTF_8));
        Position skipped = ledger.addEntry("skip on scan".getBytes(UTF_8));
        ledger.addEntry("deliverable".getBytes(UTF_8));
        Position newlySkipped = ledger.addEntry("skip on arrival".getBytes(UTF_8));
        Position rejected = ledger.addEntry("throw on arrival".getBytes(UTF_8));
        Position last = ledger.addEntry("last".getBytes(UTF_8));
        cursor.markDelete(first);

        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        bkc.setReadHandleInterceptor((ledgerId, start, end, readEntries) -> releaseRead.thenApply(__ -> readEntries));
        RuntimeException cause = new IllegalStateException("skip condition failed on arrival");
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        try {
            // The initial scan leaves one range. Skipping another entry on arrival opens a gap
            // that the cursor has to check again when determining the contiguous prefix.
            AtomicBoolean checkedLastEntry = new AtomicBoolean();
            Predicate<Position> skip = position -> {
                if (!releaseRead.isDone()) {
                    return skipped.equals(position);
                }
                if (failOnPrefix ? checkedLastEntry.get() : rejected.equals(position)) {
                    throw cause;
                }
                if (last.equals(position)) {
                    checkedLastEntry.set(true);
                }
                return newlySkipped.equals(position);
            };
            var read = ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 5, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                    PositionFactory.LATEST, skip).thenAccept(entries -> entries.forEach(Entry::release));
            cursor.asyncResetCursor(first, false, reset);
            await().atMost(TIMEOUT).until(() -> {
                synchronized (cursor.pendingMarkDeleteOps) {
                    return !cursor.pendingMarkDeleteOps.isEmpty() && cursor.pendingMarkDeleteOps.getLast().resetsCursor;
                }
            });
            releaseRead.complete(null);
            assertThatThrownBy(() -> read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).hasRootCause(cause);
            verify(reset, timeout(TIMEOUT.toMillis())).resetComplete(first);
            verifyNoMoreInteractions(reset);
            assertThat(cursor.getReadPosition()).isEqualTo(first);
            assertThat(cursor.getPendingReadOpsCount()).isZero();
        } finally {
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
        }
    }

    @DataProvider(name = "rangeCompletionOrders")
    public Object[][] rangeCompletionOrders() {
        return new Object[][] {{0, 1}, {1, 0}};
    }

    @Test(dataProvider = "rangeCompletionOrders")
    public void testFilterFailurePreservesExpectedReadCount(int first, int second) {
        List<LongLongPair> ranges = List.of(LongLongPair.of(0, 0), LongLongPair.of(10, 10));
        OpReadEntry read = mock(OpReadEntry.class);
        Object readCtx = new Object();
        IllegalStateException cause = new IllegalStateException("skip condition failed");
        var batch = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 2, read, PositionFactory.create(1, 10), readCtx, entryId -> {
                    if (entryId == 0) {
                        throw cause;
                    }
                    return false;
                }, List.of());
        batch.onRangeSubmitted();
        batch.onRangeSubmitted();
        batch.submissionFinished();

        // The second range shares its read count with the cached entry. Whether it arrives before
        // or after the first range fails, the reader never receives it.
        @Cleanup("release")
        EntryImpl cached = EntryImpl.create(1, 10, new byte[1], 1);
        List<EntryImpl> entries = List.of(EntryImpl.create(1, 0, new byte[1]), EntryImpl.create(cached));
        batch.readEntriesComplete(List.of(entries.get(first)), ranges.get(first));
        batch.readEntriesComplete(List.of(entries.get(second)), ranges.get(second));

        verify(read).readEntriesFailed(argThat(error -> error.getCause() == cause), same(readCtx));
        verifyNoMoreInteractions(read);
        assertThat(entries).allSatisfy(entry -> assertThat(entry.refCnt()).isZero());
        assertThat(cached.getReadCountHandler().getExpectedReadCount()).isOne();
    }

    @Test(dataProvider = "rangeCompletionOrders")
    public void testFailedFirstRangePreservesExpectedReadCount(int first, int second) {
        List<LongLongPair> ranges = List.of(LongLongPair.of(0, 0), LongLongPair.of(10, 10));
        OpReadEntry read = mock(OpReadEntry.class);
        Object readCtx = new Object();
        var batch = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 2, read, PositionFactory.create(1, 10), readCtx);
        batch.onRangeSubmitted();
        batch.onRangeSubmitted();
        batch.submissionFinished();

        // The second range is either late or discarded after the gap left by the failed first range.
        ManagedLedgerException failure = new ManagedLedgerException("first range failed");
        @Cleanup("release")
        EntryImpl cached = EntryImpl.create(1, 10, new byte[1], 1);
        EntryImpl copy = EntryImpl.create(cached);
        List<Runnable> callbacks = List.of(
                () -> batch.readEntriesFailed(failure, ranges.get(0)),
                () -> batch.readEntriesComplete(List.of(copy), ranges.get(1)));
        callbacks.get(first).run();
        callbacks.get(second).run();

        verify(read).readEntriesFailedGuarded(List.of(), failure, readCtx);
        verifyNoMoreInteractions(read);
        assertThat(copy.refCnt()).isZero();
        assertThat(cached.getReadCountHandler().getExpectedReadCount()).isOne();
    }
}
