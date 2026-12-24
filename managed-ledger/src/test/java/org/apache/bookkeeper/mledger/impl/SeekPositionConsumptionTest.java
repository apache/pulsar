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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class SeekPositionConsumptionTest extends MockedBookKeeperTestCase {
    private static final Predicate<Entry> REACHED = entry -> entry.getData()[0] >= 100;

    @Test
    public void unwrittenResumePositionIncludesTheNextAppend() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-then-append");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        Position resume = resumeAfter(ledger, last);

        assertThat(resume).isEqualTo(last.getNext());
        assertThat(ledger.isValidPosition(resume)).isTrue();
        assertPointReadFails(ledger, resume);
        cursor.seek(resume);
        assertThat(readOne(cursor)).isEmpty();
        var waiting = read(cursor, true);
        assertThat(waiting).isNotDone();
        Position first = ledger.addEntry(new byte[]{95});
        assertThat(first).isEqualTo(resume);
        assertThat(waiting.get(5, TimeUnit.SECONDS)).containsExactly(first);
        Position target = ledger.addEntry(new byte[]{100});
        assertThat(readAt(ledger, resume).get(5, TimeUnit.SECONDS)).isEqualTo(first);
        // Advancing the inclusive position again would skip the first append.
        assertThat(ledger.getNextValidPosition(resume)).isEqualTo(target);
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(resume), REACHED)
                .get(5, TimeUnit.SECONDS)).isEqualTo(new SeekResult.Matched(target, Range.closed(first, target)));
    }

    @Test
    public void staleResumePositionWorksForSequentialReadsAndSearchAfterRollover() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-then-roll");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        Position resume = resumeAfter(ledger, last);
        roll(ledger, last);
        Position first = ledger.addEntry(new byte[]{95});
        Position target = ledger.addEntry(new byte[]{100});

        assertThat(ledger.isValidPosition(resume)).isFalse();
        cursor.seek(resume);
        assertThat(cursor.getReadPosition()).isEqualTo(resume);
        assertThat(readOne(cursor)).containsExactly(first);
        assertThat(readOne(cursor)).containsExactly(target);
        cursor.resetCursor(resume);
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        assertThat(readOne(cursor)).containsExactly(first);
        assertPointReadFails(ledger, resume);
        assertThat(readAt(ledger, first).get(5, TimeUnit.SECONDS)).isEqualTo(first);
        Range<Position> effectiveRange = Range.closed(first, target);
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(resume), entry -> true)
                .get(5, TimeUnit.SECONDS)).isEqualTo(new SeekResult.Matched(first, effectiveRange));
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(resume), REACHED)
                .get(5, TimeUnit.SECONDS)).isEqualTo(new SeekResult.Matched(target, effectiveRange));
        assertThat(resumeAfter(ledger, last)).isEqualTo(first);
    }

    @Test
    public void appendAndRolloverDuringAnEmptyReadMustNotSkipTheResumeEntry() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-append-during-read");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        Position resume = resumeAfter(ledger, last);
        cursor.seek(resume);

        // Interleave the append and rollover after the read samples the old confirmed position.
        Thread reader = Thread.currentThread();
        Position sampled = spy(last);
        doAnswer(invocation -> {
            if (Thread.currentThread() == reader && ledger.lastConfirmedEntry == sampled) {
                ledger.lastConfirmedEntry = last;
                Position appended = ledger.addEntry(new byte[]{100});
                assertThat(appended).isEqualTo(resume);
                roll(ledger, appended);
            }
            return last.getEntryId();
        }).when(sampled).getEntryId();
        ledger.lastConfirmedEntry = sampled;
        List<Position> entries = readOne(cursor);
        Position next = ledger.addEntry(new byte[]{110});
        assertThat(next.getLedgerId()).isGreaterThan(last.getLedgerId());
        assertThat(entries.isEmpty() ? readOne(cursor) : entries).containsExactly(resume);
        assertThat(readOne(cursor)).containsExactly(next);
    }

    @Test
    public void emptyReadDuringRolloverCannotSkipTheFirstAppend() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-publishing-successor");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        var previous = ledger.getCurrentLedger();
        roll(ledger, last);
        var next = ledger.getCurrentLedger();
        Position resume = resumeAfter(ledger, last);
        assertThat(resume).isEqualTo(PositionFactory.create(next.getId(), 0));
        cursor.seek(resume);
        try {
            // Reproduce the interval between adding the ledger to the map and publishing its write handle.
            ledger.currentLedger = previous;
            assertThat(readOne(cursor)).isEmpty();
            assertThat(cursor.getReadPosition()).isEqualTo(resume);
        } finally {
            ledger.currentLedger = next;
        }
        Position first = ledger.addEntry(new byte[]{100});
        assertThat(readOne(cursor)).containsExactly(first);
    }

    @Test
    public void emptySuccessorCanBeAwaitedBeforeItsFirstWrite() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-roll-empty");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        Position stale = resumeAfter(ledger, last);
        roll(ledger, last);
        Position resolved = resumeAfter(ledger, last);
        assertThat(resolved).isEqualTo(PositionFactory.create(ledger.getLedgersInfo().lastKey(), 0));
        assertPointReadFails(ledger, stale);
        assertPointReadFails(ledger, resolved);
        cursor.seek(stale);
        assertThat(readOne(cursor)).isEmpty();
        cursor.seek(resolved);
        var waiting = read(cursor, true);
        assertThat(waiting).isNotDone();
        Position first = ledger.addEntry(new byte[]{100});
        assertThat(first).isEqualTo(resolved);
        assertThat(waiting.get(5, TimeUnit.SECONDS)).containsExactly(first);
    }

    @Test
    public void resolvingTheSuccessorAvoidsReopeningAnUnavailablePreviousLedger() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-unavailable-previous");
        Position last = source.addEntry(new byte[]{90});
        Position stale = resumeAfter(source, last);
        roll(source, last);
        Position first = source.addEntry(new byte[]{95});
        Position resolved = resumeAfter(source, last);
        assertThat(resolved).isEqualTo(first);

        // The old ledger becomes unavailable after both searches have finished.
        ManagedLedgerImpl ledger = spy(source);
        ManagedLedgerException unavailable = new ManagedLedgerException("Cannot open previous ledger");
        doReturn(CompletableFuture.failedFuture(unavailable)).when(ledger).getLedgerHandle(last.getLedgerId());
        @Cleanup
        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        cursor.seek(stale);
        assertThat(read(cursor, false)).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .extracting(FutureUtil::unwrapCompletionException).isSameAs(unavailable);
        cursor.seek(resolved);
        assertThat(readOne(cursor)).containsExactly(first);
    }

    @Test
    public void nonDurableCursorStartsAfterItsArgument() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-non-durable");
        Position last = ledger.addEntry(new byte[]{90});
        Position stale = resumeAfter(ledger, last);
        roll(ledger, last);
        Position first = ledger.addEntry(new byte[]{100});
        Position second = ledger.addEntry(new byte[]{101});
        Position resolved = resumeAfter(ledger, last);
        @Cleanup
        ManagedCursor exclusive = ledger.newNonDurableCursor(resolved);
        assertThat(readOne(exclusive)).containsExactly(second);
        @Cleanup
        ManagedCursor inclusive = ledger.newNonDurableCursor(ledger.getPreviousPosition(resolved));
        assertThat(readOne(inclusive)).containsExactly(first);
        @Cleanup
        ManagedCursor fromPreviousLedger = ledger.newNonDurableCursor(stale);
        assertThat(readOne(fromPreviousLedger)).containsExactly(first);
    }

    @Test
    public void trimAfterSearchDoesNotPreventResumingAtTheFirstRetainedEntry() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-trimmed");
        Position last = ledger.addEntry(new byte[]{90});
        Position resume = resumeAfter(ledger, last);
        roll(ledger, last);
        ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(last.getLedgerId());
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("after-trim");
        Position first = ledger.addEntry(new byte[]{100});
        cursor.seek(resume, true);
        assertThat(readAt(ledger, resume)).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.LedgerNotExistException.class);
        assertThat(readOne(cursor)).containsExactly(first);
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(resume), REACHED)
                .get(5, TimeUnit.SECONDS)).isEqualTo(new SeekResult.Matched(first, Range.singleton(first)));
    }

    @Test
    public void waitingReadSurvivesRollover() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-wait-before-roll");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        cursor.seek(resumeAfter(ledger, last));
        var waiting = read(cursor, true);
        assertThat(waiting).isNotDone();
        roll(ledger, last);
        Position first = ledger.addEntry(new byte[]{95});
        assertThat(waiting.get(5, TimeUnit.SECONDS)).containsExactly(first);
    }

    @Test
    public void seekingToAStalePositionRespectsMarkDelete() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-after-ack");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        Position resume = resumeAfter(ledger, last);
        roll(ledger, last);
        Position first = ledger.addEntry(new byte[]{95});
        Position second = ledger.addEntry(new byte[]{100});
        cursor.markDelete(first);
        cursor.seek(resume);
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(readOne(cursor)).containsExactly(second);
    }

    @Test
    public void terminatedLedgerHasNoFutureEntryAtTheResumePosition() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-at-end");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position last = ledger.addEntry(new byte[]{90});
        ledger.terminate();
        Position resume = resumeAfter(ledger, last);
        cursor.seek(resume);
        assertThat(readOne(cursor)).isEmpty();
        assertThat(read(cursor, true)).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(ManagedLedgerException.NoMoreEntriesToReadException.class);
        assertPointReadFails(ledger, resume);
    }

    @Test(timeOut = 30000)
    public void seekExcludesTheFirstUnconfirmedAppendAfterRollover() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-pending-append");
        Position tail = ledger.addEntry(new byte[]{90});
        roll(ledger, tail);
        Position next = PositionFactory.create(ledger.getCurrentLedger().getId(), 0);
        CompletableFuture<Void> response = bkc.addEntryResponseGate();
        var append = cachedExecutor.submit(() -> ledger.addEntry(new byte[]{100}));
        try {
            Awaitility.await().until(() -> response.getNumberOfDependents() > 0);
            assertThat(ledger.getCurrentLedger().getLastAddConfirmed()).isZero();
            assertThat(ledger.getLastConfirmedEntry()).isEqualTo(tail);
            List<Position> probes = new ArrayList<>();
            Predicate<Entry> reached = entry -> {
                probes.add(PositionFactory.create(entry.getPosition()));
                return REACHED.test(entry);
            };
            assertThat(ledger.asyncFindSeekPosition(Range.atLeast(next), reached).get(5, TimeUnit.SECONDS))
                    .isEqualTo(new SeekResult.Empty());
            assertThat(probes).isEmpty();
            assertThat(ledger.asyncFindSeekPosition(Range.all(), reached).get(5, TimeUnit.SECONDS))
                    .isEqualTo(new SeekResult.Exhausted(next, Range.singleton(tail)));
            assertThat(probes).containsExactly(tail);
        } finally {
            response.complete(null);
        }
        assertThat(append.get(5, TimeUnit.SECONDS)).isEqualTo(next);
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(next), REACHED).get(5, TimeUnit.SECONDS))
                .isEqualTo(new SeekResult.Matched(next, Range.singleton(next)));
    }

    @Test(timeOut = 20000)
    public void continuingAfterAnEmptyPollPreservesTheExclusiveUpperBound() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-bounded-poll");
        Position first = ledger.addEntry(new byte[]{90});
        Position next = first.getNext();
        Position end = next.getNext();
        List<Position> probes = new ArrayList<>();
        Predicate<Entry> reached = entry -> {
            probes.add(PositionFactory.create(entry.getPosition()));
            return REACHED.test(entry);
        };
        assertThat(ledger.asyncFindSeekPosition(Range.closedOpen(first, end), reached).get(5, TimeUnit.SECONDS))
                .isEqualTo(new SeekResult.Exhausted(next, Range.singleton(first)));
        probes.clear();
        Range<Position> rest = Range.closedOpen(next, end);
        assertThat(ledger.asyncFindSeekPosition(rest, reached).get(5, TimeUnit.SECONDS))
                .isEqualTo(new SeekResult.Empty());
        assertThat(probes).isEmpty();
        assertThat(ledger.addEntry(new byte[]{95})).isEqualTo(next);
        assertThat(ledger.addEntry(new byte[]{100})).isEqualTo(end);
        assertThat(ledger.asyncFindSeekPosition(rest, reached).get(5, TimeUnit.SECONDS))
                .isEqualTo(new SeekResult.Exhausted(end, Range.singleton(next)));
        assertThat(probes).containsExactly(next);
        assertThat(ledger.asyncFindSeekPosition(Range.atLeast(next), reached).get(5, TimeUnit.SECONDS))
                .isEqualTo(new SeekResult.Matched(end, Range.closed(next, end)));
    }

    @Test(timeOut = 20000)
    public void individualAckAffectsConsumptionButDoesNotHideThePhysicalMatch() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-individual-ack");
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[]{90});
        ledger.addEntry(new byte[]{95});
        Position match = ledger.addEntry(new byte[]{100});
        Position after = ledger.addEntry(new byte[]{105});
        cursor.delete(match);
        Position mark = cursor.getMarkDeletedPosition();
        assertThat(mark).isLessThan(first);
        assertThat(cursor.isMessageDeleted(match)).isTrue();
        SeekResult result = ledger.asyncFindSeekPosition(Range.all(), REACHED).get(5, TimeUnit.SECONDS);
        assertThat(result).isEqualTo(new SeekResult.Matched(match, Range.closed(first, after)));
        assertThat(readAt(ledger, match).get(5, TimeUnit.SECONDS)).isEqualTo(match);
        cursor.seek(result.seekPosition().orElseThrow());
        assertThat(readOne(cursor)).containsExactly(after);
        assertThat(cursor.isMessageDeleted(match)).isTrue();
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(mark);
    }

    private ManagedLedgerImpl open(String name) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        config.setAutoSkipNonRecoverableData(false);
        return (ManagedLedgerImpl) factory.open(name, config);
    }

    private static void roll(ManagedLedgerImpl ledger, Position last) {
        int original = ledger.getConfig().getMaxEntriesPerLedger();
        try {
            ledger.getConfig().setMaxEntriesPerLedger(1);
            ledger.rollCurrentLedgerIfFull();
        } finally {
            ledger.getConfig().setMaxEntriesPerLedger(original);
        }
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                ledger.getLedgersInfo().lastKey() > last.getLedgerId()
                        && ledger.getState() == ManagedLedgerImpl.State.LedgerOpened);
    }

    private static Position resumeAfter(ManagedLedgerImpl ledger, Position last) throws Exception {
        SeekResult result = ledger.asyncFindSeekPosition(Range.atMost(last), REACHED).get(5, TimeUnit.SECONDS);
        assertThat(result).isInstanceOfSatisfying(SeekResult.Exhausted.class,
                exhausted -> assertThat(exhausted.effectiveRange()).isEqualTo(Range.singleton(last)));
        return result.seekPosition().orElseThrow();
    }

    private static void assertPointReadFails(ManagedLedgerImpl ledger, Position position) {
        assertThat(readAt(ledger, position)).failsWithin(5, TimeUnit.SECONDS).withThrowableThat()
                .extracting(FutureUtil::unwrapCompletionException).isInstanceOf(ManagedLedgerException.class);
    }

    private static CompletableFuture<Position> readAt(ManagedLedgerImpl ledger, Position position) {
        CompletableFuture<Position> result = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                Position actual = entry.getPosition();
                entry.release();
                result.complete(actual);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }

    private static List<Position> readOne(ManagedCursor cursor) throws Exception {
        return read(cursor, false).get(5, TimeUnit.SECONDS);
    }

    private static CompletableFuture<List<Position>> read(ManagedCursor cursor, boolean wait) {
        var read = wait
                ? ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 1, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                        PositionFactory.LATEST, null)
                : ManagedLedgerUtils.readEntries(cursor, 1, PositionFactory.LATEST);
        return read.thenApply(entries -> {
            try {
                return entries.stream().map(Entry::getPosition).toList();
            } finally {
                entries.forEach(Entry::release);
            }
        });
    }
}
