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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ConcurrentWaitCallbackException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NonRecoverableLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.TooManyRequestsException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorReadGenerationTest extends MockedBookKeeperTestCase {
    private ManagedLedgerImpl ledger;
    private ManagedCursorImpl cursor;
    private Position first;
    private Position second;
    private Position third;
    private Position fourth;
    private CompletableFuture<Void> started;
    private CompletableFuture<Void> release;

    @Override
    protected void setUpTestCase() throws Exception {
        started = new CompletableFuture<>();
        release = new CompletableFuture<>();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(3).setThrottleMarkDelete(0);
        config.setReadAheadEnabled(false);
        config.setNewEntriesCheckDelayInMillis(0);
        ledger = (ManagedLedgerImpl) factory.open("read-generation", config);
        cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setInactive(); // Ensure initial reads go through BookKeeper.
        first = ledger.addEntry(new byte[] {1});
        second = ledger.addEntry(new byte[] {2});
        third = ledger.addEntry(new byte[] {3});
        fourth = ledger.addEntry(new byte[] {4});
    }

    @Override
    protected void cleanUpTestCase() {
        bkc.setReadHandleInterceptor(null);
        release.complete(null);
    }

    private void reopenLedger() throws Exception {
        var config = ledger.getConfig();
        ledger.close();
        ledger = (ManagedLedgerImpl) factory.open("read-generation", config);
        cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
    }

    // Hold just the requested storage read. Later reads can finish before it, even at the same position.
    private void holdReadAt(Position position) {
        bkc.setReadHandleInterceptor((id, from, to, entries) -> {
            if (id != position.getLedgerId() || from != position.getEntryId() || !started.complete(null)) {
                return CompletableFuture.completedFuture(entries);
            }
            return release.whenComplete((ignored, error) -> {
                if (error != null) {
                    entries.close();
                }
            }).thenApply(ignored -> entries);
        });
    }

    private static List<Position> positionsAndRelease(List<Entry> entries) {
        try {
            return entries.stream().map(Entry::getPosition).toList();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    private static CompletableFuture<List<Position>> read(ManagedCursor cursor, int count) {
        return ManagedLedgerUtils.readEntries(cursor, count, PositionFactory.LATEST)
                .thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
    }

    @Test(timeOut = 30000)
    public void testDeliveryAfterSeekAndCumulativeAck() throws Exception {
        cursor.seek(second);
        holdReadAt(second);
        var old = read(cursor, 1);
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(first);
        release.complete(null);
        var stale = old.get(5, TimeUnit.SECONDS);
        var delivered = read(cursor, 1).get(5, TimeUnit.SECONDS);
        cursor.markDelete(delivered.getFirst());
        // Reopening verifies the persisted cumulative ACK, including the first delivery after recovery.
        reopenLedger();
        var resumed = read(cursor, 1).get(5, TimeUnit.SECONDS);
        assertThat(List.of(stale, delivered, resumed)).as("old callback, next delivery, first delivery after reopening")
                .containsExactly(List.of(), List.of(first), List.of(second));
    }

    @Test(timeOut = 30000)
    public void testResetReleasesPendingWaitAndReadsFromResetPosition() throws Exception {
        cursor.seek(fourth.getNext());
        var waiting = waitForEntries();
        assertThat(cursor.hasPendingReadRequest()).isTrue();
        cursor.resetCursor(second);
        assertThat(waiting.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.hasPendingReadRequest()).isFalse();
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
    }

    @Test(timeOut = 30000)
    public void testNonDurableCompactionResetCompletesWaitWithoutChangingAcks() throws Exception {
        cursor = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.LATEST, "__compaction");
        Position acknowledged = cursor.getMarkDeletedPosition();
        var waiting = waitForEntries();
        assertThat(cursor.hasPendingReadRequest()).isTrue();

        cursor.resetCursor(second);
        assertThat(waiting.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.hasPendingReadRequest()).isFalse();
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(acknowledged);
    }

    @DataProvider
    public Object[][] seekTargets() {
        return new Object[][] {{0}, {1}, {3}};
    }

    @Test(dataProvider = "seekTargets", timeOut = 30000)
    public void testSeekInvalidatesReadEvenAtSamePosition(int targetIndex) throws Exception {
        Position target = List.of(first, second, third, fourth).get(targetIndex);
        cursor.seek(second);
        holdReadAt(second);
        var old = read(cursor, 1);
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(target);
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(target);
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(target);
    }

    @Test(timeOut = 30000)
    public void testReadRetriesNewlyConfirmedTail() throws Exception {
        Position tail = fourth.getNext();
        cursor.seek(tail);
        Position limit = spy(tail.getNext());
        // The first comparison admits the read. Confirm the tail when the bound is applied to the
        // already sampled last confirmed entry, before the cursor checks for more entries.
        doCallRealMethod().doAnswer(invocation -> {
            ledger.addEntry(new byte[] {5});
            return invocation.callRealMethod();
        }).doCallRealMethod().when(limit).getEntryId();

        var result = ManagedLedgerUtils.readEntries(cursor, 1, limit)
                .thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
        assertThat(result.get(5, TimeUnit.SECONDS)).containsExactly(tail);
        assertThat(cursor.getReadPosition()).isEqualTo(tail.getNext());
        assertThat(cursor.getPendingReadOpsCount()).isZero();
    }

    @Test(timeOut = 30000)
    public void testReadRetriesAtMostOnceWithoutProgress() throws Exception {
        Position tail = fourth.getNext();
        cursor.seek(tail);
        ManagedCursorImpl reader = spy(cursor);
        // Keep reporting data past the sampled tail. The final false bounds a broken retry loop.
        doReturn(true, true, false).when(reader).hasMoreEntries();

        assertThat(read(reader, 1).get(5, TimeUnit.SECONDS)).isEmpty();
        verify(reader, times(2)).advanceReadPosition(reader.readGeneration, tail);
        assertThat(reader.getReadPosition()).isEqualTo(tail);
        assertThat(reader.getPendingReadOpsCount()).isZero();
    }

    @Test(timeOut = 30000)
    public void testDelayedReadCannotStartAfterSeek() throws Exception {
        Object generation = cursor.getReadGeneration();
        cursor.seek(second);
        var delayed = cursor.readEntriesIfCurrent(generation, 1, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                PositionFactory.LATEST, true).thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
        assertThat(delayed.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
    }

    @Test(timeOut = 30000)
    public void testConcurrentReadInSameGenerationDoesNotDisturbInFlightRead() throws Exception {
        holdReadAt(first);
        var inFlight = read(cursor, 1);
        started.get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> read(cursor, 1).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ConcurrentWaitCallbackException.class);
        assertThat(cursor.getPendingReadOpsCount()).isEqualTo(1);
        release.complete(null);
        assertThat(inFlight.get(5, TimeUnit.SECONDS)).containsExactly(first);
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
    }

    @DataProvider
    public Object[][] compacted() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "compacted", timeOut = 30000)
    public void testReadAfterRewindCanFinishBeforeOldRead(boolean compacted) throws Exception {
        ManagedCursorImpl reader = compacted ? (ManagedCursorImpl) ledger.newNonDurableCursor(
                PositionFactory.EARLIEST, "compacted", InitialPosition.Earliest, true) : cursor;
        reader.setInactive();
        reader.seek(second);
        holdReadAt(second);
        var old = read(reader, 1);
        started.get(5, TimeUnit.SECONDS);
        assertThat(reader.cancelPendingReadRequest()).isFalse();
        reader.rewind();
        assertThat(read(reader, 1).get(5, TimeUnit.SECONDS)).containsExactly(first);
        // The position equals the old read's starting position again.
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reader.getPendingReadOpsCount()).isZero();
        assertThat(reader.getReadPosition()).isEqualTo(second);
        assertThat(read(reader, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
    }

    private void failCursorDeletion() {
        metadataStore.failConditional(new MetadataStoreException("delete failed"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.DELETE && path.endsWith("/cursor"));
        assertThatThrownBy(() -> ledger.deleteCursor(cursor.getName()))
                .isInstanceOf(ManagedLedgerException.MetaStoreException.class);
        assertThat(cursor.isClosed()).isFalse();
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionRestoresOnlyUndeliveredPrefix() throws Exception {
        // Leave the first delivery unacknowledged. Rewinding the entire cursor would repeat it.
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(first);
        holdReadAt(fourth);
        var old = read(cursor, 3);
        started.get(5, TimeUnit.SECONDS);
        failCursorDeletion();

        // The reopened cursor can deliver a new batch before the old storage operation completes.
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(read(cursor, 2).get(5, TimeUnit.SECONDS)).containsExactly(third, fourth);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionHonorsAckOfBufferedEntries() throws Exception {
        // Create the cursor ledger first so the next ACK queues behind the in-flight read.
        cursor.markDelete(first);
        holdReadAt(fourth);
        var old = read(cursor, 3);
        started.get(5, TimeUnit.SECONDS);
        var ack = ManagedLedgerUtils.markDelete(cursor, second, null);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
        assertThat(ack).isNotDone();
        failCursorDeletion();
        assertThatThrownBy(() -> ack.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.CursorAlreadyClosedException.class);
        assertThat(cursor.getReadPosition()).isEqualTo(third);
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(read(cursor, 2).get(5, TimeUnit.SECONDS)).containsExactly(third, fourth);
    }

    @Test(timeOut = 30000)
    public void testReadCompletesBeforeFailedDeletionReopensCursor() throws Exception {
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        var previous = cursor.changeStateToDeletingIfNotDeleted();
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.reopenAfterFailedDeletion(previous)).isTrue();
        assertThat(read(cursor, 4).get(5, TimeUnit.SECONDS)).containsExactly(first, second, third, fourth);
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionReleasesDisplacedWait() throws Exception {
        cursor.seek(fourth.getNext());
        var waiting = waitForEntries();
        assertThat(cursor.hasPendingReadRequest()).isTrue();
        failCursorDeletion();
        assertThatThrownBy(() -> waiting.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.CursorAlreadyClosedException.class);
        var replacement = waitForEntries();
        Position next = ledger.addEntry(new byte[] {5});
        assertThat(replacement.get(5, TimeUnit.SECONDS)).containsExactly(next);
    }

    @Test(timeOut = 30000)
    public void testRewindDiscardsPrefixFromPreviousLedger() throws Exception {
        assertThat(fourth.getLedgerId()).isNotEqualTo(third.getLedgerId());
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        cursor.rewind();
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(read(cursor, 4).get(5, TimeUnit.SECONDS)).containsExactly(first, second, third, fourth);
    }

    @Test(timeOut = 30000)
    public void testSeekDiscardsBufferedPrefixWhenNextLedgerReadFails() throws Exception {
        assertThat(fourth.getLedgerId()).isNotEqualTo(third.getLedgerId());
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(second);
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(second);

        // A failed continuation normally returns the buffered prefix. It now belongs to an obsolete read.
        release.completeExceptionally(BKException.create(BKException.Code.TooManyRequestsException));
        assertThatThrownBy(() -> old.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TooManyRequestsException.class);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(third);
        assertThat(read(cursor, 2).get(5, TimeUnit.SECONDS)).containsExactly(third, fourth);
    }

    @Test(timeOut = 30000)
    public void testStaleMissingLedgerDoesNotAutoAcknowledgeAnyCursor() throws Exception {
        ledger.getConfig().setAutoSkipNonRecoverableData(true);
        ManagedCursor other = ledger.openCursor("other", InitialPosition.Earliest);
        Position before = cursor.getMarkDeletedPosition();
        Position otherBefore = other.getMarkDeletedPosition();
        holdReadAt(first);
        var old = read(cursor, 1);
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(second);
        release.completeExceptionally(BKException.create(BKException.Code.NoSuchLedgerExistsException));
        assertThatThrownBy(() -> old.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(NonRecoverableLedgerException.class);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(before);
        assertThat(other.getMarkDeletedPosition()).isEqualTo(otherBefore);
        assertThat(other.isMessageDeleted(first)).isFalse();
    }

    @Test(timeOut = 30000)
    public void testLostLedgerSkipDoesNotAcknowledgeResetOrRecreatedSubscriptions() throws Exception {
        ManagedCursor reset = ledger.openCursor("reset", InitialPosition.Earliest);
        ManagedCursor original = ledger.openCursor("recreated", InitialPosition.Earliest);
        // The ledger snapshots the destinations before advancing the source. Change two subscriptions
        // at that boundary, leaving the original "cursor" subscription eligible to skip this ledger.
        OpReadEntry source = mock(OpReadEntry.class);
        doAnswer(invocation -> {
            reset.resetCursor(second);
            ledger.deleteCursor(original.getName());
            ledger.openCursor(original.getName(), InitialPosition.Earliest);
            return true;
        }).when(source).updateReadPosition(fourth);

        assertThat(ledger.skipNonRecoverableLedger(first.getLedgerId(), source, fourth)).isTrue();
        ManagedCursor replacement = ledger.openCursor(original.getName());
        assertThat(replacement).isNotSameAs(original);
        assertThat(cursor.isMessageDeleted(third)).as("unchanged subscription").isTrue();
        assertThat(reset.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(replacement.isMessageDeleted(first)).isFalse();

        reopenLedger();
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(fourth);
        assertThat(read(ledger.openCursor("reset"), 1).get(5, TimeUnit.SECONDS)).containsExactly(second);
        assertThat(read(ledger.openCursor("recreated"), 1).get(5, TimeUnit.SECONDS)).containsExactly(first);
    }

    @Test(timeOut = 30000)
    public void testConcurrentAckFiltersOnlyAcknowledgedEntries() throws Exception {
        holdReadAt(first);
        var read = ManagedLedgerUtils.readEntries(cursor, 2, second)
                .thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
        started.get(5, TimeUnit.SECONDS);
        var ack = ManagedLedgerUtils.markDelete(cursor, first, null);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
        release.complete(null);
        assertThat(read.get(5, TimeUnit.SECONDS)).containsExactly(second);
        ack.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getReadPosition()).isEqualTo(third);
    }

    @Test(timeOut = 30000)
    public void testAckOfBufferedPrefixWhileNextLedgerIsInFlight() throws Exception {
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        var ack = ManagedLedgerUtils.markDelete(cursor, first, null);
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).containsExactly(second, third, fourth);
        ack.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getReadPosition()).isEqualTo(fourth.getNext());
    }

    @Test(timeOut = 30000)
    public void testIndividualAckFiltersBufferedEntryBeforeDeliveryAndAfterRecovery() throws Exception {
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        DeleteCallback ack = mock(DeleteCallback.class);
        cursor.asyncDelete(second, ack, null);
        assertThat(cursor.isMessageDeleted(second)).isTrue();
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).containsExactly(first, third, fourth);
        verify(ack, timeout(5000)).deleteComplete(null);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        reopenLedger();
        assertThat(read(cursor, 3).get(5, TimeUnit.SECONDS)).containsExactly(first, third, fourth);
    }

    @Test(timeOut = 30000)
    public void testCloseDiscardsBufferedPrefixWithoutAcknowledgingIt() throws Exception {
        holdReadAt(fourth);
        var old = read(cursor, 4);
        started.get(5, TimeUnit.SECONDS);
        cursor.close();
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        reopenLedger();
        assertThat(read(cursor, 4).get(5, TimeUnit.SECONDS)).containsExactly(first, second, third, fourth);
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionDiscardsOldReplayAndAllowsRetry() throws Exception {
        holdReadAt(first);
        var old = replay(Set.of(first));
        started.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        failCursorDeletion();
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        // The dispatcher still owns the replay position. Retrying it must not skip the next ordinary entry.
        assertThat(cursor.isMessageDeleted(first)).isFalse();
        assertThat(replay(Set.of(first)).get(5, TimeUnit.SECONDS)).containsExactly(first);
        assertThat(read(cursor, 3).get(5, TimeUnit.SECONDS)).containsExactly(second, third, fourth);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
    }

    @Test(timeOut = 30000)
    public void testReplayReservesOnlyTheCurrentEntryOfAnInFlightRead() throws Exception {
        holdReadAt(first);
        var normal = ManagedLedgerUtils.readEntries(cursor, 2, second)
                .thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
        started.get(5, TimeUnit.SECONDS);
        // The cache may coalesce both requests into the same in-flight range. Check the reservation
        // synchronously, then release storage before awaiting either read.
        var replay = replay(Set.of(first));
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        release.complete(null);
        assertThat(replay.get(5, TimeUnit.SECONDS)).containsExactly(first);
        assertThat(normal.get(5, TimeUnit.SECONDS)).containsExactly(second);
        assertThat(cursor.getReadPosition()).isEqualTo(third);
    }

    @Test(timeOut = 30000)
    public void testScanAbortsWhenStorageMakesNoProgress() throws Exception {
        AtomicInteger reads = new AtomicInteger();
        LedgerEntries empty = mock(LedgerEntries.class);
        doReturn(Collections.emptyIterator()).when(empty).iterator();
        bkc.setReadHandleInterceptor((id, from, to, entries) -> {
            if (reads.incrementAndGet() > 2) {
                return CompletableFuture.completedFuture(entries);
            }
            entries.close();
            return CompletableFuture.completedFuture(empty);
        });
        List<Position> scanned = new ArrayList<>();
        var result = cursor.scan(Optional.of(first), entry -> scanned.add(entry.getPosition()), 2, 10, 10000);
        assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.ABORTED);
        assertThat(scanned).isEmpty();
        assertThat(reads.get()).isEqualTo(2);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        bkc.setReadHandleInterceptor(null);
        var retry = cursor.scan(Optional.of(first), entry -> scanned.add(entry.getPosition()), 2, 10, 10000);
        assertThat(retry.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(scanned).containsExactly(first, second, third, fourth);
    }

    @Test(timeOut = 30000)
    public void testScanDoesNotMoveAnActiveReader() throws Exception {
        holdReadAt(first);
        var normal = read(cursor, 1);
        started.get(5, TimeUnit.SECONDS);
        List<Position> scanned = new ArrayList<>();
        var result = cursor.scan(Optional.of(second), entry -> scanned.add(entry.getPosition()), 2, 10, 10000);
        assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(scanned).containsExactly(second, third, fourth);
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        release.complete(null);
        assertThat(normal.get(5, TimeUnit.SECONDS)).containsExactly(first);
    }

    @Test(timeOut = 30000)
    public void testScanSkipsMissingLedgerWithoutAcknowledgingIt() throws Exception {
        ledger.getConfig().setAutoSkipNonRecoverableData(true);
        ManagedCursor other = ledger.openCursor("other", InitialPosition.Earliest);
        Position before = cursor.getMarkDeletedPosition();
        Position otherBefore = other.getMarkDeletedPosition();
        holdReadAt(first);
        List<Position> scanned = new ArrayList<>();
        var scan = cursor.scan(Optional.of(first), entry -> scanned.add(entry.getPosition()), 2, 10, 10000);
        started.get(5, TimeUnit.SECONDS);
        release.completeExceptionally(BKException.create(BKException.Code.NoSuchLedgerExistsException));
        assertThat(scan.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(scanned).containsExactly(fourth);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(before);
        assertThat(other.getMarkDeletedPosition()).isEqualTo(otherBefore);
        assertThat(other.isMessageDeleted(first)).isFalse();
    }

    private CompletableFuture<List<Position>> waitForEntries() {
        return ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 1, ManagedLedgerUtils.NO_MAX_SIZE_LIMIT,
                PositionFactory.LATEST, null).thenApply(ManagedCursorReadGenerationTest::positionsAndRelease);
    }

    @Test(timeOut = 30000)
    public void testPlainReadCannotDisplaceRegisteredWait() throws Exception {
        cursor.seek(fourth.getNext());
        var waiting = waitForEntries();
        assertThat(cursor.hasPendingReadRequest()).isTrue();

        ReadEntriesCallback rejected = mock(ReadEntriesCallback.class);
        Object ctx = new Object();
        cursor.asyncReadEntries(1, rejected, ctx, PositionFactory.LATEST);
        verify(rejected, timeout(5000)).readEntriesFailed(isA(ConcurrentWaitCallbackException.class), same(ctx));
        assertThat(cursor.hasPendingReadRequest()).isTrue();
        Position next = ledger.addEntry(new byte[] {5});
        assertThat(waiting.get(5, TimeUnit.SECONDS)).containsExactly(next);
        assertThat(cursor.hasPendingReadRequest()).isFalse();

        var cancelled = waitForEntries();
        assertThat(cursor.cancelPendingReadRequest()).isTrue();
        Position last = ledger.addEntry(new byte[] {6});
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(last);
        assertThat(cancelled).isNotDone();
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        verifyNoMoreInteractions(rejected);
    }

    @Test(timeOut = 30000)
    public void testRewindCompletesOnlyCurrentWait() throws Exception {
        cursor.seek(fourth.getNext());
        var cancelled = waitForEntries();
        assertThat(cursor.cancelPendingReadRequest()).isTrue();
        var waiting = waitForEntries();
        assertThat(cursor.hasPendingReadRequest()).isTrue();
        cursor.rewind();
        assertThat(waiting.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.hasPendingReadRequest()).isFalse();
        assertThat(read(cursor, 1).get(5, TimeUnit.SECONDS)).containsExactly(first);
        assertThat(cancelled).isNotDone();
    }

    @Test(timeOut = 30000)
    public void testQueuedNotificationCannotClaimReplacementWait() throws Exception {
        cursor.seek(fourth.getNext());
        var old = waitForEntries();
        var registration = ManagedCursorImpl.WAITING_READ_OP_UPDATER.get(cursor);
        cursor.seek(fourth.getNext());
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        var replacement = waitForEntries();
        cursor.notifyEntriesAvailable(registration);
        // A stale publication dequeued after the replacement was registered can carry its
        // registration, but cannot wake it without a readable entry.
        cursor.notifyEntriesAvailable();
        assertThat(replacement).isNotDone();
        assertThat(cursor.hasPendingReadRequest()).isTrue();
        Position next = ledger.addEntry(new byte[] {5});
        assertThat(replacement.get(5, TimeUnit.SECONDS)).containsExactly(next);
    }

    @Test(timeOut = 30000)
    public void testReadOnlySkipInvalidatesRead() throws Exception {
        @Cleanup ReadOnlyCursorImpl reader = new ReadOnlyCursorImpl(bkc, ledger, first, "read-only");
        holdReadAt(first);
        var old = read(reader, 1);
        started.get(5, TimeUnit.SECONDS);
        reader.skipEntries(2);
        release.complete(null);
        assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(read(reader, 1).get(5, TimeUnit.SECONDS)).containsExactly(third);
    }

    private CompletableFuture<List<Position>> replay(Set<Position> positions) {
        var replay = new CompletableFuture<List<Position>>();
        cursor.asyncReplayEntries(positions, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                replay.complete(positionsAndRelease(entries));
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                replay.completeExceptionally(exception);
            }
        }, null, true);
        return replay;
    }

    @Test(timeOut = 30000)
    public void testSeekInvalidatesReplay() throws Exception {
        holdReadAt(first);
        var replay = replay(Set.of(first, second));
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(fourth);
        release.complete(null);
        assertThat(replay.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isEqualTo(fourth);
    }

    @Test(timeOut = 30000)
    public void testSeekAbortsScanBeforeInvokingPredicate() throws Exception {
        holdReadAt(first);
        var scan = cursor.scan(Optional.empty(), entry -> {
            throw new AssertionError("Predicate invoked with an entry from a stale read");
        }, 2, 4, 10000);
        started.get(5, TimeUnit.SECONDS);
        cursor.seek(fourth);
        release.complete(null);
        assertThat(scan.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.ABORTED);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(cursor.getReadPosition()).isEqualTo(fourth);
    }

    @Test(timeOut = 30000)
    public void testSeekFromScanPredicateAbortsRestOfBatch() throws Exception {
        ledger.entryCache.clear();
        List<EntryReadCountHandler> readCounts = new ArrayList<>();
        for (Position position : List.of(first, second, third)) {
            EntryImpl entry = EntryImpl.create(position.getLedgerId(), position.getEntryId(), new byte[] {1}, 1);
            try {
                assertThat(ledger.entryCache.insert(entry)).isTrue();
                readCounts.add(entry.getReadCountHandler());
            } finally {
                EntryImpl.releaseDiscarded(entry);
            }
        }
        List<Position> scanned = new ArrayList<>();
        var scan = cursor.scan(Optional.of(first), entry -> {
            scanned.add(entry.getPosition());
            cursor.seek(first);
            return true;
        }, 3, 10, 10000);
        assertThat(scan.get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.ABORTED);
        assertThat(scanned).containsExactly(first);
        assertThat(cursor.getPendingReadOpsCount()).isZero();
        assertThat(readCounts).extracting(EntryReadCountHandler::getExpectedReadCount).containsExactly(1, 1, 1);
        assertThat(read(cursor, 3).get(5, TimeUnit.SECONDS)).containsExactly(first, second, third);
        assertThat(readCounts).extracting(EntryReadCountHandler::getExpectedReadCount).containsExactly(0, 0, 0);
    }
}
