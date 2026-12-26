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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException.Stage;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.RangeChangedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SeekPositionFailureTest extends MockedBookKeeperTestCase {

    @Test
    public void failedProbeKeepsItsPositionAndRetryRangeAfterRecycling() {
        PositionRecyclable lower = PositionRecyclable.get(3, 0);
        PositionRecyclable probe = PositionRecyclable.get(3, 2);
        PositionRecyclable upper = PositionRecyclable.get(3, 5);
        var cause = new IllegalStateException("Read failed");
        FindPositionException failure;
        try {
            failure = new FindPositionException(Stage.READ, probe, Range.closed(lower, upper), cause);
        } finally {
            lower.recycle();
            probe.recycle();
            upper.recycle();
        }

        assertProbeFailure(failure, Stage.READ, PositionFactory.create(3, 2),
                Range.closed(PositionFactory.create(3, 0), PositionFactory.create(3, 5)), cause);
    }

    @Test
    public void rangeChangeKeepsTheRequestedBoundsAfterRecycling() {
        PositionRecyclable lower = PositionRecyclable.get(3, 0);
        PositionRecyclable upper = PositionRecyclable.get(4, 5);
        RangeChangedException bounded;
        RangeChangedException from;
        RangeChangedException until;
        try {
            bounded = new RangeChangedException(Range.openClosed(lower, upper), null);
            from = new RangeChangedException(Range.atLeast(lower), null);
            until = new RangeChangedException(Range.lessThan(upper), null);
        } finally {
            lower.recycle();
            upper.recycle();
        }

        Position first = PositionFactory.create(3, 0);
        Position last = PositionFactory.create(4, 5);
        assertThat(bounded.getRange()).isEqualTo(Range.openClosed(first, last));
        assertThat(from.getRange()).isEqualTo(Range.atLeast(first));
        assertThat(until.getRange()).isEqualTo(Range.lessThan(last));
    }

    @Test
    public void failedReadCanBeRetriedWithoutSkippingTheFailedPosition() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setAutoSkipNonRecoverableData(true);
        @Cleanup
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open("seek-read-failure", config);
        Position first = source.addEntry(new byte[]{0});
        Position target = source.addEntry(new byte[]{1});
        Position last = source.addEntry(new byte[]{2});

        ManagedLedgerImpl ledger = spy(source);
        // Whichever position is selected first, the target requires at least two probes.
        AtomicInteger reads = new AtomicInteger();
        AtomicReference<Position> failedAt = new AtomicReference<>();
        NonRecoverableLedgerException error = new NonRecoverableLedgerException("unavailable entry");
        doAnswer(invocation -> {
            if (reads.incrementAndGet() == 2) {
                failedAt.set(invocation.getArgument(0));
                ReadEntryCallback callback = invocation.getArgument(1);
                callback.readEntryFailed(error, invocation.getArgument(2));
                throw new IllegalStateException("thrown after failure callback");
            }
            return invocation.callRealMethod();
        }).when(ledger).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());

        AtomicReference<Position> evaluated = new AtomicReference<>();
        Predicate<Entry> atOrAfterTarget = entry -> {
            evaluated.set(entry.getPosition());
            return entry.getPosition().compareTo(target) >= 0;
        };
        FindPositionException failure = failureOf(ledger.asyncFindSeekPosition(Range.all(), atOrAfterTarget),
                FindPositionException.class);
        assertThat(failure.getStage()).isEqualTo(Stage.READ);
        assertThat(failure.getCause()).isSameAs(error);
        assertThat(failure.getFailedAt()).isEqualTo(failedAt.get());
        assertThat(reads.get()).as("no automatic skipping or retry").isEqualTo(2);
        Range<Position> expected = first.equals(evaluated.get())
                ? Range.closed(target, last) : Range.closed(first, evaluated.get());
        assertThat(failure.getRemaining()).isEqualTo(expected);
        assertResult(ledger.asyncFindSeekPosition(failure.getRemaining(), atOrAfterTarget),
                new SeekResult.Matched(target, expected));
    }

    @Test
    public void evaluationFailureKeepsTheKnownMatchInTheRetryRange() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-missing-index");
        ledger.addEntry(new byte[]{1});
        Position missing = ledger.addEntry(new byte[]{0});
        Position target = ledger.addEntry(new byte[]{3});

        IllegalArgumentException missingIndex = new IllegalArgumentException("missing index");
        FindPositionException failure = failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> {
            int index = entry.getData()[0];
            if (index == 0) {
                throw missingIndex;
            }
            return index >= 3;
        }), FindPositionException.class);
        assertThat(failure.getStage()).isEqualTo(Stage.EVALUATE);
        assertThat(failure.getCause()).isSameAs(missingIndex);
        assertThat(failure.getFailedAt()).isEqualTo(missing);
        assertThat(failure.getRemaining()).isEqualTo(Range.closed(missing, target));

        // Supply the missing index on retry without changing any earlier classification.
        assertResult(ledger.asyncFindSeekPosition(failure.getRemaining(), entry -> {
            int index = entry.matchesPosition(missing) ? 2 : entry.getData()[0];
            return index >= 3;
        }), new SeekResult.Matched(target, failure.getRemaining()));
    }

    @Test
    public void retryReportsTheSmallerEffectiveRangeAfterTruncation() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = openWithRollover("seek-trim-before-retry");
        ledger.addEntry(new byte[]{1});
        Position missing = ledger.addEntry(new byte[]{2});
        Position retained = ledger.addEntry(new byte[]{3});
        assertThat(retained.getLedgerId()).isNotEqualTo(missing.getLedgerId());
        Predicate<Entry> reached = entry -> {
            if (entry.matchesPosition(missing)) {
                throw new IllegalArgumentException("missing metadata");
            }
            return entry.getData()[0] >= 2;
        };
        FindPositionException failure = failureOf(ledger.asyncFindSeekPosition(Range.all(), reached),
                FindPositionException.class);
        assertThat(failure.getRemaining()).isEqualTo(Range.closed(missing, retained));

        // A fresh search can succeed even though the failed entry is no longer available.
        ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(missing.getLedgerId());
        assertResult(ledger.asyncFindSeekPosition(failure.getRemaining(), reached),
                new SeekResult.Matched(retained, Range.singleton(retained)));
    }

    @Test
    public void repeatedFailureKeepsTheLastCandidateUntilItCanBeEvaluated() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = open("seek-repeated-failure");
        ledger.addEntry(new byte[]{0});
        Position last = ledger.addEntry(new byte[]{1});
        Predicate<Entry> broken = entry -> {
            if (entry.matchesPosition(last)) {
                throw new IllegalStateException("invalid metadata");
            }
            return false;
        };
        FindPositionException first = failureOf(ledger.asyncFindSeekPosition(Range.all(), broken),
                FindPositionException.class);
        assertThat(first.getRemaining()).isEqualTo(Range.singleton(last));
        FindPositionException second = failureOf(ledger.asyncFindSeekPosition(first.getRemaining(), broken),
                FindPositionException.class);
        assertThat(second.getFailedAt()).isEqualTo(last);
        assertThat(second.getRemaining()).isEqualTo(first.getRemaining());
        assertResult(ledger.asyncFindSeekPosition(second.getRemaining(), entry -> false),
                new SeekResult.Exhausted(last.getNext(), second.getRemaining()));
    }

    @Test
    public void shiftedProbeAndFailedHandleOpenPreserveTheRetryRange() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-indexed");
        List<Position> entries = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            entries.add(source.addEntry(new byte[]{(byte) i}));
        }
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Position> opening = new CompletableFuture<>();
        CompletableFuture<long[]> handle = new CompletableFuture<>();
        doAnswer(invocation -> {
            Position position = invocation.getArgument(0);
            if (position.equals(entries.get(6))) {
                // The probe moves from 6 to 5. The first undecided position must then be 6, not 7.
                return CompletableFuture.completedFuture(new long[]{5, -1});
            }
            opening.complete(position);
            // The real index lookup chains a transformation on the read handle future.
            return handle.thenApply(ids -> ids);
        }).when(ledger).getIndexedEntryIdsAround(any());
        Predicate<Entry> atOrAfterTarget = entry -> entry.getEntryId() >= 6;
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), atOrAfterTarget);
        Position probe = opening.get(5, TimeUnit.SECONDS);
        IllegalStateException error = new IllegalStateException("cannot open read handle");
        handle.completeExceptionally(error);

        FindPositionException failure = failureOf(result, FindPositionException.class);
        assertThat(failure.getStage()).isEqualTo(Stage.READ);
        assertThat(failure.getFailedAt()).isEqualTo(probe);
        assertThat(failure.getCause()).isSameAs(error);
        assertThat(failure.getRemaining()).isEqualTo(Range.closed(entries.get(6), entries.get(11)));
        assertResult(source.asyncFindSeekPosition(failure.getRemaining(), atOrAfterTarget),
                new SeekResult.Matched(entries.get(6), failure.getRemaining()));
    }

    @Test
    public void callerTimeoutDuringHandleOpenStopsFurtherProbes() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-open-timeout");
        List<Position> entries = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            entries.add(source.addEntry(new byte[]{(byte) i}));
        }
        ManagedLedgerImpl ledger = spy(source);
        var first = holdRead(ledger, entries.get(0));
        var last = holdRead(ledger, entries.get(7));
        CompletableFuture<long[]> handle = new CompletableFuture<>();
        doReturn(handle).when(ledger).getIndexedEntryIdsAround(any());

        CompletableFuture<SeekResult> search = ledger.asyncFindSeekPosition(Range.all(),
                entry -> entry.getEntryId() >= 4);
        // Deliver both probes on this thread so the continuation is installed before the timeout.
        first.get(5, TimeUnit.SECONDS).accept(entryAt(entries.get(0)));
        last.get(5, TimeUnit.SECONDS).accept(entryAt(entries.get(7)));
        Position pending = entries.get(4);
        verify(ledger).getIndexedEntryIdsAround(pending);
        failureOf(search.orTimeout(0, TimeUnit.SECONDS), TimeoutException.class);
        assertThat(handle.complete(null)).as("shared handle open remains active").isTrue();
        verify(ledger, never()).asyncReadEntry(eq(pending), any(ReadEntryCallback.class), any());
    }

    @Test
    public void predicateFailureReleasesEntryAndPreservesCause() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-predicate-failure");
        Position position = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, position);
        IllegalArgumentException error = new IllegalArgumentException("invalid metadata");
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), entry -> {
            throw new CompletionException(error);
        });
        Consumer<Entry> complete = read.get(5, TimeUnit.SECONDS);
        EntryImpl entry = entryAt(position);
        ByteBuf data = entry.getDataBuffer();
        EntryReadCountHandler count = entry.getReadCountHandler();
        complete.accept(entry);

        FindPositionException failure = failureOf(result, FindPositionException.class);
        assertThat(failure.getStage()).isEqualTo(Stage.EVALUATE);
        assertThat(failure.getFailedAt()).isEqualTo(position);
        assertThat(failure.getRemaining()).isEqualTo(Range.singleton(position));
        assertThat(failure.getCause()).isSameAs(error);
        assertThat(data.refCnt()).isZero();
        assertThat(count.getExpectedReadCount()).isOne();
    }

    @Test
    public void successfulReadSurvivesDuplicateDeliveryAndSubmissionFailure() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-duplicate-read");
        Position position = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        EntryImpl first = entryAt(position);
        EntryImpl duplicate = entryAt(position);
        ByteBuf firstData = first.getDataBuffer();
        ByteBuf duplicateData = duplicate.getDataBuffer();
        EntryReadCountHandler count = duplicate.getReadCountHandler();
        doAnswer(invocation -> {
            ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryComplete(first, invocation.getArgument(2));
            callback.readEntryComplete(duplicate, invocation.getArgument(2));
            throw new IllegalStateException("thrown after success callback");
        }).when(ledger).asyncReadEntry(eq(position), any(ReadEntryCallback.class), any());

        AtomicInteger evaluations = new AtomicInteger();
        assertResult(ledger.asyncFindSeekPosition(Range.all(), entry -> {
            evaluations.incrementAndGet();
            return true;
        }), new SeekResult.Matched(position, Range.singleton(position)));
        assertThat(evaluations.get()).isOne();
        assertThat(firstData.refCnt()).isZero();
        assertThat(duplicateData.refCnt()).isZero();
        assertThat(count.getExpectedReadCount()).as("the duplicate is discarded").isOne();
    }

    @Test
    public void wrongEntryFailsTheReadAndIsDiscarded() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-wrong-entry");
        Position position = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, position);
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), entry -> true);
        EntryImpl wrong = entryAt(position.getNext());
        ByteBuf data = wrong.getDataBuffer();
        read.get(5, TimeUnit.SECONDS).accept(wrong);

        FindPositionException failure = failureOf(result, FindPositionException.class);
        assertThat(failure.getStage()).isEqualTo(Stage.READ);
        assertThat(failure.getFailedAt()).isEqualTo(position);
        assertThat(data.refCnt()).isZero();
    }

    @Test
    public void closeTakesPrecedenceOverAnEmptyRange() throws Exception {
        ManagedLedgerImpl ledger = open("seek-closed");
        ledger.close();
        failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> true),
                ManagedLedgerAlreadyClosedException.class);
    }

    @Test
    public void fencingDuringReadSubmissionPreservesTheConcurrentFailure() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-fenced");
        Position first = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        IllegalStateException error = new IllegalStateException("read submission failed");
        doAnswer(invocation -> {
            ledger.setFenced();
            throw error;
        }).when(ledger).asyncReadEntry(eq(first), any(ReadEntryCallback.class), any());

        ManagedLedgerFencedException failure = failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> true),
                ManagedLedgerFencedException.class);
        assertThat(failure.getSuppressed()).hasSize(1);
        assertProbeFailure(failure.getSuppressed()[0], Stage.READ, first, Range.singleton(first), error);
    }

    @Test
    public void fencingTakesPrecedenceOverReleasedReadHandles() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-fenced-handles");
        Position first = source.addEntry(new byte[]{1});
        source.addEntry(new byte[]{2});
        Position last = source.addEntry(new byte[]{3});
        assertThat(last.getLedgerId()).isNotEqualTo(first.getLedgerId());

        ManagedLedgerImpl ledger = spy(source);
        doAnswer(invocation -> {
            ledger.setFenced();
            ledger.asyncClose(mock(CloseCallback.class), null);
            return invocation.callRealMethod();
        }).when(ledger).getLedgerHandle(first.getLedgerId());

        var search = ledger.asyncFindSeekPosition(Range.singleton(first), entry -> true);
        ManagedLedgerFencedException failure = failureOf(search, ManagedLedgerFencedException.class);
        assertThat(failure.getSuppressed()).hasSize(1);
        assertThat(failure.getSuppressed()[0]).isInstanceOf(ManagedLedgerAlreadyClosedException.class);
    }

    @Test
    public void cancellationDiscardsLateEntryWithoutEvaluatingIt() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-cancel");
        Position position = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, position);
        AtomicBoolean evaluated = new AtomicBoolean();
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), entry -> {
            evaluated.set(true);
            return true;
        });
        Consumer<Entry> complete = read.get(5, TimeUnit.SECONDS);
        assertThat(result.cancel(false)).isTrue();
        EntryImpl entry = entryAt(position);
        ByteBuf data = entry.getDataBuffer();
        EntryReadCountHandler count = entry.getReadCountHandler();
        complete.accept(entry);

        assertThat(result).isCancelled();
        assertThat(evaluated.get()).isFalse();
        assertThat(data.refCnt()).isZero();
        assertThat(count.getExpectedReadCount()).as("discarding must not count as a read").isOne();
    }

    @Test
    public void deletionTakesPrecedenceOverTrimDuringCapture() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-delete-capture");
        Position first = source.addEntry(new byte[]{1});
        source.addEntry(new byte[]{2});
        Position last = source.addEntry(new byte[]{3});
        assertThat(last.getLedgerId()).isNotEqualTo(first.getLedgerId());
        ManagedLedgerImpl ledger = spy(source);
        var metadata = new ConcurrentSkipListMap<>(source.getLedgersInfo());
        doReturn(metadata).when(ledger).getLedgersInfo();
        doAnswer(invocation -> {
            Position confirmed = (Position) invocation.callRealMethod();
            // asyncDelete fences before truncating the prefix.
            ledger.setFencedForDeletion();
            metadata.remove(first.getLedgerId());
            return confirmed;
        }).when(ledger).getLastConfirmedEntry();

        failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> true), ManagedLedgerFencedException.class);
        verify(ledger, never()).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());
    }

    @Test
    public void deletionDuringValidationPreservesTheFailedProbe() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-delete-validation");
        Position first = source.addEntry(new byte[]{1});
        source.addEntry(new byte[]{2});
        Position last = source.addEntry(new byte[]{3});
        assertThat(last.getLedgerId()).isNotEqualTo(first.getLedgerId());
        ManagedLedgerImpl ledger = spy(source);
        var metadata = new ConcurrentSkipListMap<>(source.getLedgersInfo());
        doReturn(metadata).when(ledger).getLedgersInfo();
        AtomicBoolean evaluated = new AtomicBoolean();
        doAnswer(invocation -> {
            Position confirmed = (Position) invocation.callRealMethod();
            if (evaluated.get()) {
                ledger.setFencedForDeletion();
                metadata.remove(first.getLedgerId());
            }
            return confirmed;
        }).when(ledger).getLastConfirmedEntry();
        IllegalArgumentException error = new IllegalArgumentException("missing index");
        ManagedLedgerFencedException failure = failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> {
            evaluated.set(true);
            throw error;
        }), ManagedLedgerFencedException.class);
        assertThat(failure.getSuppressed()).hasSize(1);
        assertProbeFailure(failure.getSuppressed()[0], Stage.EVALUATE, first, Range.closed(first, last), error);
    }

    @Test
    public void captureCannotSkipAMatchDuringTrimRollback() throws Exception {
        checkTrimRollback(false);
    }

    @Test
    public void successorCannotSkipALedgerDuringTrimRollback() throws Exception {
        checkTrimRollback(true);
    }

    private void checkTrimRollback(boolean resume) throws Exception {
        MetaStore store = mock(MetaStore.class);
        var failure = new IllegalStateException("synchronous trim submission failure");
        doThrow(failure).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());
        @Cleanup
        ManagedLedgerImpl ledger = spy(new ManagedLedgerImpl(
                factory, bkc, store, defaultConfig(), factory.scheduledExecutor, "seek-trim-rollback"));
        Position first = PositionFactory.create(3, 0);
        Position target = PositionFactory.create(4, 0);
        Position last = PositionFactory.create(5, 0);
        var middle = spy(new LedgerInfo().setLedgerId(4).setEntries(1));
        ledger.ledgers.put(3L, new LedgerInfo().setLedgerId(3).setEntries(1));
        ledger.ledgers.put(4L, middle);
        ledger.ledgers.put(5L, new LedgerInfo().setLedgerId(5).setEntries(1));
        ledger.lastConfirmedEntry = last;
        doAnswer(invocation -> {
            assertThat(Thread.holdsLock(ledger)).as("read under the ledger monitor").isFalse();
            ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryComplete(entryAt(invocation.getArgument(0)), invocation.getArgument(2));
            return null;
        }).when(ledger).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());

        Predicate<Entry> reached = entry -> {
            assertThat(Thread.holdsLock(ledger)).as("predicate under the ledger monitor").isFalse();
            return entry.getPosition().compareTo(target) >= 0;
        };
        FutureTask<CompletableFuture<SeekResult>> seek;
        SeekResult expected;
        if (resume) {
            // Capture before trimming, then finish the last probe during rollback.
            var read = holdRead(ledger, first);
            var search = ledger.asyncFindSeekPosition(Range.singleton(first), reached);
            var complete = read.get(5, TimeUnit.SECONDS);
            seek = new FutureTask<>(() -> {
                complete.accept(entryAt(first));
                return search;
            });
            expected = new SeekResult.Exhausted(target, Range.singleton(first));
        } else {
            seek = new FutureTask<>(() -> ledger.asyncFindSeekPosition(Range.all(), reached));
            expected = new SeekResult.Matched(target, Range.closed(first, last));
        }

        // Pause the real rollback after restoring ledger 3, just before putting ledger 4 back.
        doAnswer(invocation -> {
            if (Thread.holdsLock(ledger) && ledger.ledgers.containsKey(3L) && !ledger.ledgers.containsKey(4L)) {
                Thread worker = new Thread(seek);
                worker.start();
                Awaitility.await().atMost(5, TimeUnit.SECONDS)
                        .until(() -> seek.isDone() || worker.getState() == Thread.State.BLOCKED);
            }
            return invocation.callRealMethod();
        }).when(middle).getLedgerId();
        var trim = new CompletableFuture<Void>();
        ledger.internalTrimLedgers(true, trim);
        assertThat(failureOf(trim, IllegalStateException.class)).isSameAs(failure);
        assertResult(seek.get(5, TimeUnit.SECONDS), expected);
    }

    @Test
    public void trimDuringCaptureCannotSilentlyShortenOrEmptyTheRange() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-trim-capture");
        Position first = source.addEntry(new byte[]{1});
        Position second = source.addEntry(new byte[]{2});
        Position last = source.addEntry(new byte[]{3});
        assertThat(last.getLedgerId()).isNotEqualTo(first.getLedgerId());

        for (Position end : List.of(second, last)) {
            ManagedLedgerImpl ledger = trimDuringCapture(source, first);
            Range<Position> range = Range.closed(first, end);
            RangeChangedException failure = failureOf(ledger.asyncFindSeekPosition(range, entry -> true),
                    RangeChangedException.class);
            assertThat(failure.getRange()).isEqualTo(range);
            verify(ledger, never()).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());
        }
    }

    @Test
    public void trimWhileLocatingTheLowerBoundCannotSkipCandidates() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-trim-lower-bound");
        Position first = source.addEntry(new byte[]{1});
        Position end = source.addEntry(new byte[]{2});
        Position next = source.addEntry(new byte[]{3});
        assertThat(next.getLedgerId()).isNotEqualTo(end.getLedgerId());

        for (Range<Position> range : List.of(Range.closed(first, end), Range.atLeast(first),
                Range.greaterThan(end), Range.open(first, end))) {
            ManagedLedgerImpl ledger = spy(source);
            var metadata = spy(new ConcurrentSkipListMap<>(source.getLedgersInfo()));
            doReturn(metadata).when(ledger).getLedgersInfo();
            // Trim the sealed ledger after the search has located it but before it checks its entry count.
            doAnswer(invocation -> {
                metadata.remove(first.getLedgerId());
                return invocation.callRealMethod();
            }).when(metadata).higherKey(first.getLedgerId());

            var search = ledger.asyncFindSeekPosition(range, entry -> true);
            assertThat(metadata).doesNotContainKey(first.getLedgerId()).containsKey(next.getLedgerId());
            if (range.contains(first)) {
                assertThat(failureOf(search, RangeChangedException.class).getRange()).isEqualTo(range);
                verify(ledger, never()).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());
            } else if (range.contains(next)) {
                assertResult(search, new SeekResult.Matched(next, Range.singleton(next)));
            } else {
                // The open interval between adjacent entries was empty before trimming.
                assertResult(search, new SeekResult.Empty());
                verify(ledger, never()).asyncReadEntry(any(Position.class), any(ReadEntryCallback.class), any());
            }
        }
    }

    @Test
    public void trimDuringCaptureOnlyInvalidatesLedgersThatCanContribute() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-excluded-ledger");
        Position first = source.addEntry(new byte[]{1});
        Position end = source.addEntry(new byte[]{2});
        Position next = source.addEntry(new byte[]{3});
        assertThat(next.getLedgerId()).isNotEqualTo(end.getLedgerId());

        // An exclusive lower bound at the end of a closed ledger excludes the whole ledger.
        Range<Position> after = Range.greaterThan(end);
        ManagedLedgerImpl ledger = trimDuringCapture(source, end);
        var match = new SeekResult.Matched(next, Range.singleton(next));
        assertResult(ledger.asyncFindSeekPosition(after, entry -> true), match);
        assertResult(trimDuringCapture(source, end).asyncFindSeekPosition(Range.atLeast(end.getNext()), entry -> true),
                match);
        assertResult(trimDuringCapture(source, end).asyncFindSeekPosition(Range.lessThan(first), entry -> true),
                new SeekResult.Empty());

        ManagedLedgerImpl emptySuffix = trimDuringCapture(source, end);
        assertResult(emptySuffix.asyncFindSeekPosition(Range.greaterThan(next), entry -> true), new SeekResult.Empty());
        assertThat(emptySuffix.getLedgersInfo()).doesNotContainKey(first.getLedgerId()).containsKey(next.getLedgerId());

        // Including the last entry of the first ledger must still fail.
        failureOf(trimDuringCapture(source, end).asyncFindSeekPosition(Range.atLeast(end), entry -> true),
                RangeChangedException.class);

        // Roll again so that the second ledger can also be trimmed.
        source.addEntry(new byte[]{4});
        Position tail = source.addEntry(new byte[]{5});
        assertThat(tail.getLedgerId()).isGreaterThan(next.getLedgerId());
        failureOf(trimDuringCapture(source, next).asyncFindSeekPosition(after, entry -> true),
                RangeChangedException.class);
    }

    @Test
    public void captureCapsTheOldLedgerEvenIfItClosesWithMoreEntries() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-rollover-capture");
        Position first = source.addEntry(new byte[]{1});
        Position second = source.addEntry(new byte[]{2});
        Position third = source.addEntry(new byte[]{3});
        assertThat(third.getLedgerId()).isNotEqualTo(first.getLedgerId());
        ManagedLedgerImpl ledger = spy(source);
        // The metadata visible to the scan already describes the closed ledger and its successor.
        doReturn(first, third).when(ledger).getLastConfirmedEntry();
        assertResult(ledger.asyncFindSeekPosition(Range.all(), entry -> false),
                new SeekResult.Exhausted(second, Range.singleton(first)));
        verify(ledger, never()).asyncReadEntry(eq(second), any(ReadEntryCallback.class), any());
        verify(ledger, never()).asyncReadEntry(eq(third), any(ReadEntryCallback.class), any());
    }

    @Test
    public void appendDoesNotExtendAnInFlightSearch() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-append");
        Position initial = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, initial);
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), entry -> false);
        Consumer<Entry> complete = read.get(5, TimeUnit.SECONDS);
        Position appended = ledger.addEntry(new byte[]{2});
        complete.accept(entryAt(initial));
        assertResult(result, new SeekResult.Exhausted(appended, Range.singleton(initial)));
    }

    @Test
    public void rolloverResolvesTheSuccessorWithoutProbingTheNewLedger() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-rollover");
        Position initial = source.addEntry(new byte[]{1});
        @Cleanup
        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, initial);
        CompletableFuture<SeekResult> result = ledger.asyncFindSeekPosition(Range.all(), entry -> false);
        Consumer<Entry> complete = read.get(5, TimeUnit.SECONDS);

        // Close the old ledger at the captured tail while its only probe is still pending.
        ledger.getConfig().setMaxEntriesPerLedger(1);
        ledger.rollCurrentLedgerIfFull();
        ledger.getConfig().setMaxEntriesPerLedger(2);
        Position appended = ledger.addEntry(new byte[]{2});
        assertThat(appended.getLedgerId()).isNotEqualTo(initial.getLedgerId());
        assertThat(appended.getEntryId()).isZero();
        complete.accept(entryAt(initial));

        assertResult(result, new SeekResult.Exhausted(appended, Range.singleton(initial)));
        verify(ledger, never()).asyncReadEntry(eq(appended), any(ReadEntryCallback.class), any());
    }

    @Test
    public void successorCannotSkipAnAppendJustBeforeRollover() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = openWithRollover("seek-append-before-rollover");
        Position first = ledger.addEntry(new byte[]{1});
        var captured = new SeekPositionRange(ledger, Range.all());
        Position appended = ledger.addEntry(new byte[]{2});
        Position rolled = ledger.addEntry(new byte[]{3});
        assertThat(appended).isEqualTo(first.getNext());
        assertThat(rolled.getLedgerId()).isNotEqualTo(first.getLedgerId());
        assertThat(captured.successor(ledger)).isEqualTo(appended);
    }

    @Test
    public void resumeAcrossReplacementOfAnEmptyLedger() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = openWithRollover("seek-replace-empty");
        Position start = ledger.addEntry(new byte[]{1});
        Position last = ledger.addEntry(new byte[]{2});
        var captured = new SeekPositionRange(ledger, Range.all());
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                ledger.getState() == ManagedLedgerImpl.State.LedgerOpened
                        && ledger.getCurrentLedger().getId() > last.getLedgerId());
        var empty = ledger.getCurrentLedger();
        empty.close();
        // Hold off publication of the replacement while the empty ledger is no longer in the map.
        synchronized (ledger) {
            ledger.ledgerClosed(empty);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(empty.getId());
            assertThat(captured.successor(ledger)).isEqualTo(last.getNext());
        }
        Position first = ledger.addEntry(new byte[]{3});
        assertThat(first.getLedgerId()).isGreaterThan(empty.getId());
        assertThat(captured.successor(ledger)).isEqualTo(first);
        assertResult(ledger.asyncFindSeekPosition(Range.atMost(last), entry -> false),
                new SeekResult.Exhausted(first, Range.closed(start, last)));
    }

    @Test
    public void trimDuringFailedReadPreservesCauseAndAllowsFreshSearch() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-trim-read-failure");
        Position first = source.addEntry(new byte[]{1});
        Position removed = source.addEntry(new byte[]{2});
        Position retained = source.addEntry(new byte[]{3});
        ManagedLedgerImpl ledger = spy(source);
        var metadata = new ConcurrentSkipListMap<>(source.getLedgersInfo());
        doReturn(metadata).when(ledger).getLedgersInfo();
        NonRecoverableLedgerException missing = new NonRecoverableLedgerException("ledger removed");
        doAnswer(invocation -> {
            metadata.remove(removed.getLedgerId());
            ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryFailed(missing, invocation.getArgument(2));
            return null;
        }).when(ledger).asyncReadEntry(eq(removed), any(ReadEntryCallback.class), any());

        Range<Position> requested = Range.greaterThan(first);
        Predicate<Entry> reached = entry -> entry.getData()[0] >= 2;
        RangeChangedException failure = failureOf(ledger.asyncFindSeekPosition(requested, reached),
                RangeChangedException.class);
        assertProbeFailure(failure.getCause(), Stage.READ, removed, Range.closed(removed, retained), missing);
        assertThat(failure.getRange()).isEqualTo(requested);
        assertResult(ledger.asyncFindSeekPosition(failure.getRange(), reached),
                new SeekResult.Matched(retained, Range.singleton(retained)));
    }

    @Test
    public void trimDuringEvaluationPreservesTheFailedProbeAndKnownMatch() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-trim-evaluation");
        Position first = source.addEntry(new byte[]{1});
        Position failed = source.addEntry(new byte[]{2});
        Position match = source.addEntry(new byte[]{3});
        ManagedLedgerImpl ledger = spy(source);
        var metadata = new ConcurrentSkipListMap<>(source.getLedgersInfo());
        doReturn(metadata).when(ledger).getLedgersInfo();
        IllegalArgumentException error = new IllegalArgumentException("missing index");
        RangeChangedException changed = failureOf(ledger.asyncFindSeekPosition(Range.all(), entry -> {
            if (entry.matchesPosition(failed)) {
                metadata.remove(first.getLedgerId());
                throw error;
            }
            return entry.matchesPosition(match);
        }), RangeChangedException.class);
        assertThat(changed.getRange()).isEqualTo(Range.all());
        assertProbeFailure(changed.getCause(), Stage.EVALUATE, failed, Range.closed(failed, match), error);
    }

    @Test
    public void trimDuringSuccessorResolutionInvalidatesTheResult() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-trim-successor");
        source.addEntry(new byte[]{1});
        Position last = source.addEntry(new byte[]{2});
        Position next = source.addEntry(new byte[]{3});
        assertThat(next.getLedgerId()).isGreaterThan(last.getLedgerId());
        ManagedLedgerImpl ledger = spy(source);
        var metadata = spy(new ConcurrentSkipListMap<>(source.getLedgersInfo()));
        doReturn(metadata).when(ledger).getLedgersInfo();
        doAnswer(invocation -> {
            metadata.remove(last.getLedgerId());
            return invocation.callRealMethod();
        }).when(metadata).higherKey(last.getLedgerId());
        Range<Position> requested = Range.atMost(last);
        RangeChangedException failure = failureOf(ledger.asyncFindSeekPosition(requested, entry -> false),
                RangeChangedException.class);
        assertThat(failure.getRange()).isEqualTo(requested);
        assertThat(metadata).doesNotContainKey(last.getLedgerId()).containsKey(next.getLedgerId());
    }

    @Test
    public void truncateInvalidatesAnInFlightReadEvenIfItSucceeds() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-truncate");
        Position first = source.addEntry(new byte[]{1});
        source.addEntry(new byte[]{2});
        Position last = source.addEntry(new byte[]{3});
        assertThat(last.getLedgerId()).isNotEqualTo(first.getLedgerId());

        ManagedLedgerImpl ledger = spy(source);
        CompletableFuture<Consumer<Entry>> read = holdRead(ledger, first);
        PositionRecyclable endpoint = PositionRecyclable.get(first.getLedgerId(), first.getEntryId());
        CompletableFuture<SeekResult> result;
        try {
            result = ledger.asyncFindSeekPosition(Range.singleton(endpoint), entry -> true);
        } finally {
            endpoint.recycle();
        }
        Consumer<Entry> complete = read.get(5, TimeUnit.SECONDS);
        ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(first.getLedgerId());
        EntryImpl late = entryAt(first);
        ByteBuf data = late.getDataBuffer();
        CompletableFuture<Integer> refsAtCompletion = result.handle((value, error) -> data.refCnt());
        complete.accept(late);
        assertThat(failureOf(result, RangeChangedException.class).getRange()).isEqualTo(Range.singleton(first));
        assertThat(refsAtCompletion.get(5, TimeUnit.SECONDS)).isZero();
    }

    @DataProvider
    public Object[][] lookupOutcomes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "lookupOutcomes", timeOut = 20000)
    public void truncatingDuringIndexLookupInvalidatesTheOldProbe(boolean fail) throws Exception {
        @Cleanup
        ManagedLedgerImpl source = openWithRollover("seek-truncate-index-" + fail);
        List<Position> entries = appendSeven(source);
        Position last = entries.getLast();
        Position middle = entries.get(3);
        ManagedLedgerImpl ledger = spy(source);
        var handle = new CompletableFuture<long[]>();
        doReturn(handle).when(ledger).getIndexedEntryIdsAround(middle);
        var firstRead = holdRead(ledger, entries.getFirst());
        var lastRead = holdRead(ledger, last);
        Predicate<Entry> reached = entry -> entry.getPosition().equals(last);
        Range<Position> request = Range.atLeast(entries.getFirst());
        var result = ledger.asyncFindSeekPosition(request, reached);
        firstRead.get(5, TimeUnit.SECONDS).accept(entryAt(entries.getFirst()));
        lastRead.get(5, TimeUnit.SECONDS).accept(entryAt(last));
        verify(ledger).getIndexedEntryIdsAround(middle);
        assertThat(result).isNotDone();
        ledger.asyncTruncate().get(5, TimeUnit.SECONDS);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(middle.getLedgerId()).containsKey(last.getLedgerId());
        var error = new IllegalStateException("lookup failed");
        if (fail) {
            handle.completeExceptionally(error);
        } else {
            handle.complete(null);
        }
        var failure = failureOf(result, RangeChangedException.class);
        assertThat(failure.getRange()).isEqualTo(request);
        if (fail) {
            assertProbeFailure(failure.getCause(), Stage.READ, middle, Range.closed(entries.get(1), last), error);
        } else {
            assertThat(failure.getCause()).isNull();
        }
        verify(ledger, never()).asyncReadEntry(eq(middle), any(ReadEntryCallback.class), any());
        assertResult(source.asyncFindSeekPosition(request, reached),
                new SeekResult.Matched(last, Range.singleton(last)));
    }

    @Test(timeOut = 20000)
    public void cancellingDuringRegistrationCancelsOnlyThePrivateLookup() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-cancel-registration");
        List<Position> entries = appendSeven(source);
        ManagedLedgerImpl ledger = spy(source);
        var firstRead = holdRead(ledger, entries.getFirst());
        var lastRead = holdRead(ledger, entries.getLast());
        var result = ledger.asyncFindSeekPosition(Range.all(), e -> e.getPosition().equals(entries.getLast()));
        var owned = new CompletableFuture<CompletableFuture<long[]>>();
        var shared = new CompletableFuture<long[]>() {
            @Override
            public CompletableFuture<long[]> copy() {
                var copy = super.copy();
                owned.complete(copy);
                return copy;
            }
        };
        Position middle = entries.get(3);
        doAnswer(invocation -> {
            result.cancel(false);
            return shared;
        }).when(ledger).getIndexedEntryIdsAround(middle);
        firstRead.get(5, TimeUnit.SECONDS).accept(entryAt(entries.getFirst()));
        lastRead.get(5, TimeUnit.SECONDS).accept(entryAt(entries.getLast()));
        assertThat(result).isCancelled();
        assertThat(owned.get(5, TimeUnit.SECONDS)).isCancelled();
        assertThat(shared.complete(null)).isTrue();
        verify(ledger, never()).asyncReadEntry(eq(middle), any(ReadEntryCallback.class), any());
    }

    @Test(timeOut = 20000)
    public void closeDuringAnIndependentFailedMidpointReadPreservesContext() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-close-probe");
        List<Position> entries = appendSeven(source);
        ManagedLedgerImpl ledger = spy(source);
        Position middle = entries.get(3);
        var read = new CompletableFuture<ReadEntryCallback>();
        doAnswer(invocation -> {
            read.complete(invocation.getArgument(1));
            return null;
        }).when(ledger).asyncReadEntry(eq(middle), any(ReadEntryCallback.class), any());
        var result = ledger.asyncFindSeekPosition(Range.all(), e -> e.getPosition().equals(entries.getLast()));
        ReadEntryCallback callback = read.get(5, TimeUnit.SECONDS);
        ledger.close();
        var error = new ManagedLedgerException("read failed");
        callback.readEntryFailed(error, null);
        var failure = failureOf(result, ManagedLedgerAlreadyClosedException.class);
        assertThat(failure.getSuppressed()).hasSize(1);
        assertProbeFailure(failure.getSuppressed()[0], Stage.READ, middle,
                Range.closed(entries.get(1), entries.getLast()), error);
    }

    @DataProvider
    public Object[][] readErrors() {
        return new Object[][] {
                {new ManagedLedgerAlreadyClosedException("closed")}, {new ManagedLedgerFencedException()}
        };
    }

    @Test(dataProvider = "readErrors", timeOut = 20000)
    public void readLifecycleExceptionsPropagateWithoutWrapping(ManagedLedgerException error) throws Exception {
        @Cleanup
        ManagedLedgerImpl source = open("seek-read-" + error.getClass().getSimpleName());
        Position first = source.addEntry(new byte[]{1});
        ManagedLedgerImpl ledger = spy(source);
        doAnswer(invocation -> {
            ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryFailed(error, invocation.getArgument(2));
            return null;
        }).when(ledger).asyncReadEntry(eq(first), any(ReadEntryCallback.class), any());
        AtomicInteger calls = new AtomicInteger();
        var result = ledger.asyncFindSeekPosition(Range.all(), entry -> calls.incrementAndGet() > 0);
        assertThat(failureOf(result, ManagedLedgerException.class)).isSameAs(error);
        assertThat(calls.get()).isZero();
    }

    private static List<Position> appendSeven(ManagedLedgerImpl ledger) throws Exception {
        List<Position> entries = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            entries.add(ledger.addEntry(new byte[]{(byte) i}));
        }
        return entries;
    }

    private ManagedLedgerImpl open(String name) throws Exception {
        return (ManagedLedgerImpl) factory.open(name, initManagedLedgerConfig(defaultConfig()));
    }

    private static ManagedLedgerImpl trimDuringCapture(ManagedLedgerImpl source, Position through) {
        ManagedLedgerImpl ledger = spy(source);
        var metadata = new ConcurrentSkipListMap<>(source.getLedgersInfo());
        doReturn(metadata).when(ledger).getLedgersInfo();
        // Remove the prefix between sampling the confirmed tail and iterating the live map.
        doAnswer(invocation -> {
            Position confirmed = (Position) invocation.callRealMethod();
            metadata.headMap(through.getLedgerId(), true).clear();
            return confirmed;
        }).when(ledger).getLastConfirmedEntry();
        return ledger;
    }

    private ManagedLedgerImpl openWithRollover(String name) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        return (ManagedLedgerImpl) factory.open(name, config);
    }

    private static EntryImpl entryAt(Position position) {
        return EntryImpl.create(position.getLedgerId(), position.getEntryId(), new byte[]{1}, 1);
    }

    private static CompletableFuture<Consumer<Entry>> holdRead(ManagedLedgerImpl ledger, Position position) {
        CompletableFuture<Consumer<Entry>> read = new CompletableFuture<>();
        doAnswer(invocation -> {
            ReadEntryCallback callback = invocation.getArgument(1);
            Object context = invocation.getArgument(2);
            read.complete(entry -> callback.readEntryComplete(entry, context));
            return null;
        }).when(ledger).asyncReadEntry(eq(position), any(ReadEntryCallback.class), any());
        return read;
    }

    private static void assertProbeFailure(Throwable error, Stage stage, Position failedAt,
                                           Range<Position> remaining, Throwable cause) {
        assertThat(error).isInstanceOfSatisfying(FindPositionException.class, failure -> {
            assertThat(failure.getStage()).isEqualTo(stage);
            assertThat(failure.getFailedAt()).isEqualTo(failedAt);
            assertThat(failure.getRemaining()).isEqualTo(remaining);
            assertThat(failure.getCause()).isSameAs(cause);
        });
    }

    private static void assertResult(CompletableFuture<SeekResult> future, SeekResult expected) throws Exception {
        assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo(expected);
    }

    private static <T extends Throwable> T failureOf(CompletableFuture<?> result, Class<T> type) throws Exception {
        Throwable failure = result.handle((value, error) -> error).get(5, TimeUnit.SECONDS);
        Throwable cause = FutureUtil.unwrapCompletionException(failure);
        assertThat(cause).isInstanceOf(type);
        return type.cast(cause);
    }
}
