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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.FindPositionConstraint;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerTerminatedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerTerminationTest extends MockedBookKeeperTestCase {

    @Test(timeOut = 20000)
    public void synchronousCursorInitializationFailureDoesNotPoisonSameNameRetry() throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(
                "cursor-initialization-sync-failure", initManagedLedgerConfig(defaultConfig())));
        CursorInitializationProbe owner = new CursorInitializationProbe(false);
        CursorInitializationProbe joining = new CursorInitializationProbe(false);
        AtomicInteger positionCalls = new AtomicInteger();
        doAnswer(invocation -> {
            if (positionCalls.incrementAndGet() == 1) {
                // Join through the public API while the first initialization owns the published future.
                ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, joining, null);
                throw new IllegalStateException("injected first-position initialization failure");
            }
            return invocation.callRealMethod();
        }).when(ledger).getFirstPosition();

        Throwable escaped = null;
        try {
            ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, owner, null);
        } catch (Throwable error) {
            escaped = error;
        }
        CursorInitializationProbe retry = new CursorInitializationProbe(false);
        ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, retry, null);
        // Baseline leaves an incomplete future behind: this real same-name retry cannot complete.
        ManagedCursor cursor = retry.result.get(5, TimeUnit.SECONDS);
        assertTrue(escaped == null, "Initialization errors must use the failed callback: " + escaped);
        assertTrue(owner.result.isCompletedExceptionally());
        assertTrue(joining.result.isCompletedExceptionally());
        assertEquals(owner.completed.get(), 0);
        assertEquals(owner.failed.get(), 1);
        assertEquals(joining.completed.get(), 0);
        assertEquals(joining.failed.get(), 1);
        assertEquals(retry.completed.get(), 1);
        assertEquals(retry.failed.get(), 0);
        assertEquals(cursor.getName(), "same-name");
        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void successfulCursorCallbacksAreNotFailedAgainWhenObserversThrow() throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(
                "cursor-initialization-callback-failure", initManagedLedgerConfig(defaultConfig())));
        CursorInitializationProbe owner = new CursorInitializationProbe(true);
        CursorInitializationProbe joining = new CursorInitializationProbe(true);
        AtomicBoolean joined = new AtomicBoolean();
        doAnswer(invocation -> {
            if (joined.compareAndSet(false, true)) {
                ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, joining, null);
            }
            return invocation.callRealMethod();
        }).when(ledger).getFirstPosition();

        ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, owner, null);
        ManagedCursor cursor = owner.result.get(5, TimeUnit.SECONDS);
        assertEquals(joining.result.get(5, TimeUnit.SECONDS), cursor);
        assertEquals(owner.completed.get(), 1);
        assertEquals(owner.failed.get(), 0);
        assertEquals(joining.completed.get(), 1);
        assertEquals(joining.failed.get(), 0);
        CursorInitializationProbe cached = new CursorInitializationProbe(false);
        ledger.asyncOpenCursor("same-name", InitialPosition.Earliest, cached, null);
        assertEquals(cached.result.get(5, TimeUnit.SECONDS), cursor);
        cursor.close();
        ledger.close();
    }

    private static final class CursorInitializationProbe implements OpenCursorCallback {
        private final CompletableFuture<ManagedCursor> result = new CompletableFuture<>();
        private final AtomicInteger completed = new AtomicInteger();
        private final AtomicInteger failed = new AtomicInteger();
        private final boolean throwAfterSuccess;

        private CursorInitializationProbe(boolean throwAfterSuccess) {
            this.throwAfterSuccess = throwAfterSuccess;
        }

        @Override
        public void openCursorComplete(ManagedCursor cursor, Object ctx) {
            completed.incrementAndGet();
            result.complete(cursor);
            if (throwAfterSuccess) {
                throw new IllegalStateException("injected observer failure after successful initialization");
            }
        }

        @Override
        public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
            failed.incrementAndGet();
            result.completeExceptionally(exception);
        }
    }

    @Test(timeOut = 20000)
    public void earliestCursorOnReopenedTerminatedLedgerPreservesRetainedEntries() throws Exception {
        String name = "terminated-fresh-earliest-retained-entries";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        Position first = ledger.addEntry("entry-0".getBytes());
        Position last = ledger.addEntry("entry-1".getBytes());
        assertEquals(ledger.terminate(), last);
        ledger.close();

        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(name, config);
        assertFalse(reopened.getLedgersInfo().isEmpty());
        ManagedCursor cursor = reopened.openCursor("fresh-earliest", InitialPosition.Earliest);
        assertEquals(reopened.getFirstPosition(), PositionFactory.create(first.getLedgerId(), -1));
        List<Entry> entries = cursor.readEntries(10);
        try {
            assertEquals(entries.size(), 2);
            assertEquals(entries.get(0).getPosition(), first);
            assertEquals(entries.get(1).getPosition(), last);
            assertEquals(entries.get(0).getData(), "entry-0".getBytes());
            assertEquals(entries.get(1).getData(), "entry-1".getBytes());
        } finally {
            entries.forEach(Entry::release);
        }
        assertFalse(cursor.hasMoreEntries());
        try {
            cursor.readEntriesOrWait(1);
            fail("All retained entries must be replayed before terminal exhaustion");
        } catch (NoMoreEntriesToReadException expected) {
            // Exact retained entries were observed before the terminal signal.
        }
        cursor.close();
        reopened.close();
    }

    @Test(timeOut = 20000)
    public void skipIntoLastLedgerAfterReopeningTerminatedLedger() throws Exception {
        String name = "terminated-skip-into-last-ledger";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(3);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedger ledger = factory.open(name, config);
        Position firstInLastLedger;
        try {
            ledger.openCursor("c");
            for (int i = 0; i < 3; i++) {
                ledger.addEntry(new byte[1]);
            }
            firstInLastLedger = ledger.addEntry(new byte[10]);
            ledger.addEntry(new byte[10]);
            ledger.terminate();
        } finally {
            ledger.close();
        }

        ManagedLedgerInfo.LedgerInfo stored = factory.getManagedLedgerInfo(name).ledgers.getLast();
        assertThat(stored.ledgerId).isEqualTo(firstInLastLedger.getLedgerId());
        assertThat(stored.entries).isEqualTo(2);
        assertThat(stored.size).isEqualTo(20);

        @Cleanup
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(name, config);
        @Cleanup
        ManagedCursor cursor = reopened.openCursor("c");
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(5);
        cursor.skipEntries(4, IndividualDeletedEntries.Exclude);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(firstInLastLedger);
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(1);
        assertThat(reopened.getEstimatedBacklogSize(firstInLastLedger)).isEqualTo(10);
        assertThat(reopened.getCurrentLedgerEntries()).isEqualTo(2);
        assertThat(reopened.getCurrentLedgerSize()).isEqualTo(20);
    }

    @Test(timeOut = 20000)
    public void reopenAfterDroppingEmptyTerminalLedger() throws Exception {
        String name = "terminated-dropped-empty-tail";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(3);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        Position first;
        Position second;
        Position last;
        Position terminal;
        try {
            first = ledger.addEntry(new byte[1]);
            second = ledger.addEntry(new byte[2]);
            last = ledger.addEntry(new byte[3]);
            Awaitility.await().untilAsserted(() -> {
                assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.LedgerOpened);
                assertThat(ledger.getCurrentLedger().getId()).isGreaterThan(last.getLedgerId());
            });
            terminal = ledger.terminate();
            assertThat(terminal.getEntryId()).isEqualTo(-1);
        } finally {
            ledger.close();
        }
        bkc.deleteLedger(terminal.getLedgerId());

        // Recovery drops the lost ledger. A property update persists the shorter ledger list.
        ManagedLedger recovered = factory.open(name, config);
        try {
            recovered.setProperty("key", "value");
        } finally {
            recovered.close();
        }

        @Cleanup ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(name, config);
        assertThat(reopened.getLastConfirmedEntry()).isEqualTo(terminal);
        assertThat(reopened.getCurrentLedger()).isNull();
        assertThat(reopened.getCurrentLedgerEntries()).isZero();
        assertThat(reopened.getCurrentLedgerSize()).isZero();
        assertThat(reopened.getNumberOfEntries()).isEqualTo(3);
        assertThat(reopened.getTotalSize()).isEqualTo(6);
        @Cleanup ManagedCursor cursor = reopened.newNonDurableCursor(first);
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(reopened.getPositionAfterN(first, 3, PositionBound.startExcluded)).isEqualTo(last);
    }

    @DataProvider
    public Object[][] terminalLedgerOpenFailures() {
        return new Object[][] {
                {BKException.Code.NoSuchLedgerExistsException, false},
                {BKException.Code.LedgerRecoveryException, true}
        };
    }

    @Test(dataProvider = "terminalLedgerOpenFailures", timeOut = 20000)
    public void skipDoesNotAcknowledgeMissingTerminalLedger(int error, boolean forceRecovery) throws Exception {
        String name = "skip-missing-terminal-ledger";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1);
        ManagedLedger writer = factory.open(name, config);
        Position tail;
        Position first;
        Position last;
        try {
            writer.addEntry(new byte[1]);
            writer.addEntry(new byte[1]);
            tail = writer.addEntry(new byte[1]);
            first = writer.addEntry(new byte[1]);
            last = writer.addEntry(new byte[1]);
            assertThat(first.getLedgerId()).isGreaterThan(tail.getLedgerId());
            assertThat(writer.terminate()).isEqualTo(last);
        } finally {
            writer.close();
        }

        // Only this open fails. Recovery drops the ledger from the list but keeps the termination position.
        config.setLedgerForceRecovery(forceRecovery);
        bkc.failNow(error);
        ManagedLedgerImpl recovered = (ManagedLedgerImpl) factory.open(name, config);
        try {
            assertThat(recovered.ledgerExists(last.getLedgerId())).isFalse();
            assertThat(recovered.getLastConfirmedEntry()).isEqualTo(last);
            ManagedCursor cursor = recovered.openCursor("cursor", InitialPosition.Earliest);
            cursor.markDelete(tail);
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).isZero();
            cursor.skipEntries(1, IndividualDeletedEntries.Exclude);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(tail);
            assertThat(recovered.getPositionAfterN(tail, 0, PositionBound.startExcluded)).isEqualTo(tail);
            assertThat(recovered.getPositionAfterN(PositionFactory.LATEST, 1, PositionBound.startIncluded))
                    .isEqualTo(tail);
        } finally {
            recovered.close();
        }

        config.setLedgerForceRecovery(false);
        @Cleanup ManagedLedger reopened = factory.open(name, config);
        List<Entry> entries = reopened.openCursor("cursor").readEntries(5);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(first, last);
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test(timeOut = 20000)
    public void resetPastEndOfReopenedTerminatedLedgerDoesNotReplayLastLedger() throws Exception {
        String name = "terminated-reset-past-end";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1);
        ManagedLedger ledger = factory.open(name, config);
        Position last;
        try {
            for (int i = 0; i < 5; i++) {
                ledger.addEntry(new byte[] {(byte) i});
            }
            last = ledger.terminate();
        } finally {
            ledger.close();
        }

        @Cleanup
        ManagedLedger reopened = factory.open(name, config);
        @Cleanup
        ManagedCursor cursor = reopened.openCursor("cursor", InitialPosition.Earliest);
        // LAC + 1 is already a valid read position. Go further to exercise the end-of-ledger fallback.
        cursor.resetCursor(last.getPositionAfterEntries(2));

        assertThat(cursor.getReadPosition()).isEqualTo(last.getNext());
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(last);
        List<Entry> entries = cursor.readEntries(5);
        try {
            assertThat(entries).isEmpty();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @DataProvider
    public Object[][] failedFirstWriteCases() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "failedFirstWriteCases", timeOut = 30000)
    public void testCursorDuringFailedFirstWrite(boolean trim, boolean reset) throws Exception {
        String name = "failed-first-write-" + trim + "-" + reset;
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2);
        if (!trim) {
            config.setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1);
        }
        Position replacement;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            ledger.addEntry(new byte[] {0});
            Position tail = ledger.addEntry(new byte[] {1});
            Awaitility.await().until(() -> ledger.getCurrentLedger().getId() > tail.getLedgerId());
            long emptyLedger = ledger.getCurrentLedger().getId();
            cursor.markDelete(tail);
            Position boundary = PositionFactory.create(emptyLedger, -1);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(boundary);
            if (trim) {
                CompletableFuture<Void> trimmed = new CompletableFuture<>();
                ledger.trimConsumedLedgersInBackground(trimmed);
                trimmed.get(5, TimeUnit.SECONDS);
                Awaitility.await().until(() -> !bkc.getLedgers().contains(tail.getLedgerId()));
            }

            // The add has its own failure queue. Allow the failed handle to close, then hold the next create.
            bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            CompletableFuture<Void> createGate = bkc.promiseAfter(1);
            CompletableFuture<Position> retry;
            CompletableFuture<Void> responseGate;
            try {
                retry = addEntryAsync(ledger, "retry");
                Awaitility.await().until(() -> createGate.getNumberOfDependents() > 0
                        && !ledger.ledgerExists(emptyLedger));
                assertThat(retry).isNotDone();
                cursor.rewind();
                // The exact wait position can change, but rewind must not move behind the ACK boundary.
                assertThat(cursor.getReadPosition()).isGreaterThan(boundary);
                if (reset) {
                    cursor.resetCursor(PositionFactory.LATEST);
                }
                assertThat(cursor.getPersistentMarkDeletedPosition()).isIn(tail, boundary);
                assertThat(cursor.hasMoreEntries()).isFalse();
                assertThat(cursor.getNumberOfEntriesInBacklog(true)).isZero();
                responseGate = bkc.addEntryResponseGate();
            } finally {
                createGate.complete(null);
            }
            try {
                // The failed ledger is gone. The replacement has stored the entry but the managed
                // ledger has not confirmed it yet, so the old ACK boundary can still be ahead of LAC.
                Awaitility.await().until(() -> responseGate.getNumberOfDependents() > 0);
                assertThat(ledger.getCurrentLedger().getId()).isGreaterThan(emptyLedger);
                assertThat(retry).isNotDone();
                assertThat(cursor.getNumberOfEntriesInStorage()).isZero();
                assertThat(cursor.getEstimatedSizeSinceMarkDeletePosition()).isZero();
            } finally {
                responseGate.complete(null);
            }
            replacement = retry.get(5, TimeUnit.SECONDS);
            assertThat(replacement.getLedgerId()).isGreaterThan(emptyLedger);
            assertThat(ledger.isConfirmedEntry(boundary.getNext())).isFalse();
            assertThat(ledger.isConfirmedEntry(replacement)).isTrue();
            // Do not rewind again. The waiting cursor must deliver the retry on its own.
            assertOnlyRetriedEntry(cursor, replacement);
        } finally {
            ledger.close();
        }
        @Cleanup ManagedLedger reopened = factory.open(name, config);
        assertOnlyRetriedEntry(reopened.openCursor("cursor"), replacement);
    }

    private static void assertOnlyRetriedEntry(ManagedCursor cursor, Position expected) throws Exception {
        List<Entry> entries = cursor.readEntries(2);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(expected);
            assertThat(entries.get(0).getData()).isEqualTo("retry".getBytes());
            assertThat(cursor.hasMoreEntries()).isFalse();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @DataProvider(name = "reopenedEmptyTerminatedLedgers")
    public Object[][] reopenedEmptyTerminatedLedgers() {
        return new Object[][] {{true, false}, {false, false}, {true, true}, {false, true}};
    }

    @Test(timeOut = 20000, dataProvider = "reopenedEmptyTerminatedLedgers")
    public void openEarliestCursorOnReopenedEmptyTerminatedLedger(boolean durable, boolean ledgerLost)
            throws Exception {
        String name = "empty-terminated-fresh-earliest-" + durable + "-" + ledgerLost;
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        Position terminatedPosition;
        try {
            terminatedPosition = ledger.terminate();
        } finally {
            ledger.close();
        }
        assertEquals(terminatedPosition.getEntryId(), -1L);
        if (ledgerLost) {
            bkc.deleteLedger(terminatedPosition.getLedgerId());
        }

        @Cleanup
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(name, config);
        assertTrue(reopened.isTerminated());
        // Recovery creates no new ledger after termination, and discards the empty data ledger only if it is lost.
        if (ledgerLost) {
            assertThat(reopened.getLedgersInfo()).isEmpty();
        } else {
            assertThat(reopened.getLedgersInfo()).containsOnlyKeys(terminatedPosition.getLedgerId());
        }
        assertThat(reopened.getCurrentLedgerEntries()).isZero();
        assertThat(reopened.getCurrentLedgerSize()).isZero();
        assertThat(reopened.getPositionAfterN(PositionFactory.EARLIEST, 1, PositionBound.startIncluded))
                .isEqualTo(terminatedPosition);

        AtomicBoolean ledgerPredicateInvoked = new AtomicBoolean();
        CompletableFuture<Position> ledgerPosition = reopened.asyncFindPosition(entry -> {
            ledgerPredicateInvoked.set(true);
            entry.release();
            return true;
        });
        assertThat(ledgerPosition.get(5, TimeUnit.SECONDS))
                .isEqualTo(ledgerLost ? null : terminatedPosition.getNext());
        assertThat(ledgerPredicateInvoked.get()).as("the empty ledger has no entries to search").isFalse();

        @Cleanup
        ManagedCursor cursor = durable ? reopened.openCursor("fresh-earliest", InitialPosition.Earliest)
                : reopened.newNonDurableCursor(PositionFactory.EARLIEST, "fresh-earliest");
        assertEquals(cursor.isDurable(), durable);
        assertEquals(reopened.getFirstPosition(), terminatedPosition);
        assertEquals(cursor.getMarkDeletedPosition(), terminatedPosition);
        assertEquals(cursor.getReadPosition(), terminatedPosition.getNext());

        Object findContext = new Object();
        CompletableFuture<Position> foundPosition = new CompletableFuture<>();
        AtomicInteger callbackCount = new AtomicInteger();
        AtomicReference<Object> callbackContext = new AtomicReference<>();
        cursor.asyncFindNewestMatching(FindPositionConstraint.SearchAllAvailableEntries, entry -> {
            entry.release();
            throw new AssertionError("Searching an empty ledger must not read an entry");
        }, new FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                callbackCount.incrementAndGet();
                callbackContext.set(ctx);
                foundPosition.complete(position);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                        Object ctx) {
                callbackCount.incrementAndGet();
                foundPosition.completeExceptionally(exception);
            }
        }, findContext);
        assertThat(foundPosition.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(callbackContext.get()).isSameAs(findContext);
        assertThat(callbackCount.get()).isOne();

        assertFalse(cursor.hasMoreEntries());
        assertEquals(cursor.readEntries(1), Collections.emptyList());
        try {
            cursor.readEntriesOrWait(1);
            fail("A fully drained terminated ledger must signal end of topic");
        } catch (NoMoreEntriesToReadException expected) {
            // The fresh cursor must complete normally before reporting terminal exhaustion.
        }
    }

    @Test(timeOut = 20000)
    public void terminateSimple() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        Position p0 = ledger.addEntry("entry-0".getBytes());

        Position lastPosition = ledger.terminate();

        assertEquals(lastPosition, p0);

        try {
            ledger.addEntry("entry-1".getBytes());
        } catch (ManagedLedgerTerminatedException e) {
            // Expected
        }
    }

    @Test(timeOut = 20000)
    public void terminateReopen() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        Position p0 = ledger.addEntry("entry-0".getBytes());

        Position lastPosition = ledger.terminate();

        assertEquals(lastPosition, p0);

        ledger.close();

        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        try {
            ledger.addEntry("entry-1".getBytes());
            fail("Should have thrown exception");
        } catch (ManagedLedgerTerminatedException e) {
            // Expected
        }
    }

    @DataProvider(name = "terminationMetadataFailures")
    public Object[][] terminationMetadataFailures() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 20000, dataProvider = "terminationMetadataFailures")
    public void duplicateTerminateWaitsForDurableMetadata(boolean metadataFails) throws Exception {
        String ledgerName = "my_test_ledger";
        String mlPath = "/managed-ledgers/" + ledgerName;
        CompletableFuture<Void> updateGate = new CompletableFuture<>();
        AtomicBoolean interceptNextPut = new AtomicBoolean();
        CountDownLatch putIntercepted = new CountDownLatch(1);
        AtomicInteger putCount = new AtomicInteger();
        MetadataStoreException injectedFailure = new MetadataStoreException("termination metadata unavailable");
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(inv -> {
            putCount.incrementAndGet();
            if (!interceptNextPut.compareAndSet(true, false)) {
                return inv.callRealMethod();
            }
            String path = inv.getArgument(0);
            byte[] value = inv.getArgument(1);
            Optional<Long> expectedVersion = inv.getArgument(2);
            putIntercepted.countDown();
            return updateGate.thenCompose(ignore -> metadataFails
                    ? CompletableFuture.failedFuture(injectedFailure)
                    : metadataStore.put(path, value, expectedVersion));
        }).when(spyStore).put(eq(mlPath), any(byte[].class), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl spyStoreFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) spyStoreFactory.open(ledgerName, config);
        Position lastPosition = ledger.addEntry("entry-0".getBytes());
        int putsBeforeTerminate = putCount.get();
        interceptNextPut.set(true);

        CompletableFuture<Position> terminated = terminateAsync(ledger);
        CompletableFuture<Position> duplicate;
        try {
            assertThat(putIntercepted.await(5, TimeUnit.SECONDS)).isTrue();
            // Writes are rejected before the final metadata update is durable. A replayed terminate must still wait.
            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Terminated);
            assertThat(ledger.isTerminationComplete()).isFalse();
            duplicate = terminateAsync(ledger);
            assertThat(terminated.isDone()).isFalse();
            assertThat(duplicate.isDone())
                    .as("Duplicate terminate waits for the metadata persistence result").isFalse();
            assertThat(putCount.get()).isEqualTo(putsBeforeTerminate + 1);
            assertThat(spyStoreFactory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
        } finally {
            updateGate.complete(null);
        }

        if (metadataFails) {
            Throwable failure = terminated.handle((position, error) -> error).get(5, TimeUnit.SECONDS);
            assertThat(failure).isInstanceOf(ManagedLedgerException.class)
                    .hasRootCauseMessage(injectedFailure.getMessage());
            assertThat(duplicate.handle((position, error) -> error).get(5, TimeUnit.SECONDS)).isSameAs(failure);
            assertThat(spyStoreFactory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
            assertThat(ledger.isTerminationComplete()).isFalse();
            // A temporary metadata failure must not turn the next attempt into either a false success or a sticky
            // failure. It has to retry the durable write after storage recovers.
            assertThat(terminateAsync(ledger).get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(putCount.get()).isEqualTo(putsBeforeTerminate + 2);
        } else {
            assertThat(terminated.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(duplicate.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        }
        assertTerminatedAt(spyStoreFactory, ledger, lastPosition);
        assertThat(ledger.isTerminationComplete()).isTrue();

        int putsAfterTermination = putCount.get();
        assertThat(terminateAsync(ledger).get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        assertThat(putCount.get()).isEqualTo(putsAfterTermination);
        ledger.close();
        ManagedLedger reopened = spyStoreFactory.open(ledgerName, config);
        assertThat(reopened.isTerminationComplete()).isTrue();
        CompletableFuture<Position> recoveredTermination = terminateAsync(reopened);
        assertThat(recoveredTermination.isDone()).as("Recovered durable termination completes immediately").isTrue();
        assertThat(recoveredTermination.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        assertThat(putCount.get()).isEqualTo(putsAfterTermination);
    }

    @Test(timeOut = 20000)
    public void closedLedgerRejectsFirstTermination() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-before-terminate");
        ledger.close();

        assertThatThrownBy(() -> terminateAsync(ledger).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerAlreadyClosedException.class);
        assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed);
        assertThat(factory.getManagedLedgerInfo(ledger.getName()).terminatedPosition).isNull();
    }

    @Test(timeOut = 20000, dataProvider = "terminationMetadataFailures")
    public void duplicateTerminateAfterCloseSharesExistingAttempt(boolean metadataFails) throws Exception {
        String ledgerName = "duplicate-terminate-after-close";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl spyStoreFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) spyStoreFactory.open(ledgerName,
                initManagedLedgerConfig(defaultConfig()));
        Position lastPosition = ledger.addEntry(new byte[] {1});

        CompletableFuture<Void> updateStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseUpdate = new CompletableFuture<>();
        MetadataStoreException injectedFailure = new MetadataStoreException("termination metadata unavailable");
        AtomicInteger writes = new AtomicInteger();
        doAnswer(invocation -> {
            writes.incrementAndGet();
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            updateStarted.complete(null);
            return releaseUpdate.thenCompose(ignored -> metadataStore.put(ledgerPath, value, expectedVersion));
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        CompletableFuture<Position> termination = terminateAsync(ledger);
        CompletableFuture<Position> pendingDuplicate;
        try {
            updateStarted.get(5, TimeUnit.SECONDS);
            ledger.close();
            pendingDuplicate = terminateAsync(ledger);
            assertThat(pendingDuplicate).isNotDone();
            assertThatThrownBy(() -> ledger.asyncMigrate().get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerAlreadyClosedException.class);
        } finally {
            if (metadataFails) {
                releaseUpdate.completeExceptionally(injectedFailure);
            } else {
                releaseUpdate.complete(null);
            }
        }

        if (metadataFails) {
            Throwable failure = termination.handle((position, error) -> error).get(5, TimeUnit.SECONDS);
            assertThat(failure).isInstanceOf(ManagedLedgerException.class).hasRootCause(injectedFailure);
            assertThat(pendingDuplicate.handle((position, error) -> error).get(5, TimeUnit.SECONDS)).isSameAs(failure);
            assertThatThrownBy(() -> terminateAsync(ledger).get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerAlreadyClosedException.class);
            assertThat(spyStoreFactory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
        } else {
            assertThat(termination.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(pendingDuplicate.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
            assertThat(terminateAsync(ledger).get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        }
        assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed);
        assertThat(writes).hasValue(1);
    }

    @Test(timeOut = 20000)
    public void duplicateTerminateSharesLedgerCloseFailureAndRecoversOnRetry() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        Position lastPosition = ledger.addEntry("entry-0".getBytes());
        PulsarMockLedgerHandle writeHandle = bkc.getLedgerMap().get(lastPosition.getLedgerId());
        CompletableFuture<Void> closeGate = bkc.promiseAfter(0);
        CompletableFuture<Position> terminated = terminateAsync(ledger);
        CompletableFuture<Position> duplicate = terminateAsync(ledger);
        try {
            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.Terminated);
            assertThat(terminated.isDone()).isFalse();
            assertThat(duplicate.isDone()).as("Duplicate terminate waits for the ledger close result").isFalse();
            assertThat(factory.getManagedLedgerInfo(ledger.getName()).terminatedPosition).isNull();
        } finally {
            closeGate.completeExceptionally(new BKException.BKWriteException());
        }
        Throwable failure = terminated.handle((position, error) -> error).get(5, TimeUnit.SECONDS);
        assertThat(failure).isInstanceOf(ManagedLedgerException.class);
        assertThat(duplicate.handle((position, error) -> error).get(5, TimeUnit.SECONDS)).isSameAs(failure);
        assertThat(factory.getManagedLedgerInfo(ledger.getName()).terminatedPosition).isNull();

        // Like a BookKeeper write handle, the mock replays its failed close, so a retry has to recover the ledger
        // instead. A failure to recover it can be retried as well.
        bkc.failNow(BKException.Code.BookieHandleNotAvailableException);
        assertThat(terminateAsync(ledger).handle((position, error) -> error).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ManagedLedgerException.class);
        assertThat(factory.getManagedLedgerInfo(ledger.getName()).terminatedPosition).isNull();
        assertThat(terminateAsync(ledger).get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        assertThat(writeHandle.getAsyncCloseCount()).as("Retries recover the ledger instead of closing it again")
                .hasValue(1);
        assertTerminatedAt(factory, ledger, lastPosition);
        // The recovered handle replaced the write handle, whose close would still fail
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void terminateWithCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p0 = ledger.addEntry("entry-0".getBytes());
        Position p1 = ledger.addEntry("entry-1".getBytes());

        List<Entry> entries = c1.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(entries.get(0).getPosition(), p0);
        entries.forEach(Entry::release);

        Position lastPosition = ledger.terminate();
        assertEquals(lastPosition, p1);

        // Cursor can keep reading
        entries = c1.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(entries.get(0).getPosition(), p1);
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    public void terminateWithCursorReadOrWait() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p0 = ledger.addEntry("entry-0".getBytes());
        Position p1 = ledger.addEntry("entry-1".getBytes());
        assertFalse(ledger.isTerminated());

        Position lastPosition = ledger.terminate();
        assertTrue(ledger.isTerminated());
        assertEquals(lastPosition, p1);

        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 2);
        assertEquals(entries.get(0).getPosition(), p0);
        assertEquals(entries.get(1).getPosition(), p1);
        entries.forEach(Entry::release);

        // Normal read will just return no entries
        assertEquals(c1.readEntries(10), Collections.emptyList());

        // Read or wait will fail
        try {
            c1.readEntriesOrWait(10);
            fail("Should have thrown exception");
        } catch (NoMoreEntriesToReadException e) {
            // Expected
        }
    }

    @Test(timeOut = 20000)
    public void terminateWithNonDurableCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        Position p0 = ledger.addEntry("entry-0".getBytes());
        Position p1 = ledger.addEntry("entry-1".getBytes());
        assertFalse(ledger.isTerminated());

        Position lastPosition = ledger.terminate();
        assertTrue(ledger.isTerminated());
        assertEquals(lastPosition, p1);

        ManagedCursor c1 = ledger.newNonDurableCursor(PositionFactory.EARLIEST);

        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 2);
        assertEquals(entries.get(0).getPosition(), p0);
        assertEquals(entries.get(1).getPosition(), p1);
        entries.forEach(Entry::release);

        // Normal read will just return no entries
        assertEquals(c1.readEntries(10), Collections.emptyList());

        // Read or wait will fail
        try {
            c1.readEntriesOrWait(10);
            fail("Should have thrown exception");
        } catch (NoMoreEntriesToReadException e) {
            // Expected
        }
    }

    @Test(timeOut = 20000)
    public void terminateFailsLaterAddsAfterTheInFlightOnes() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        Position p0 = ledger.addEntry("entry-0".getBytes());

        // The entry is stored, and its add is in flight until the response arrives
        List<String> completionOrder = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> responseGate = bkc.addEntryResponseGate();
        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        add1.whenComplete((__, ___) -> completionOrder.add("entry-1"));
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.currentLedger.getLastAddConfirmed(), 1));

        CompletableFuture<Position> terminated = terminateAsync(ledger);
        CompletableFuture<Position> add2 = addEntryAsync(ledger, "entry-2");
        add2.whenComplete((__, ___) -> completionOrder.add("entry-2"));
        // The add that arrived after the terminate waits for the one in flight
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 2));
        assertFalse(add2.isDone());

        // ... and fails once that one succeeded
        responseGate.complete(null);
        Position p1 = add1.get();
        assertEquals(p1, PositionFactory.create(p0.getLedgerId(), 1));
        assertFailedWithTerminated(add2);
        assertEquals(completionOrder, List.of("entry-1", "entry-2"));
        assertEquals(terminated.get(), p1);
        assertTerminatedAt(factory, ledger, p1);
    }

    @Test(timeOut = 20000)
    public void terminateWhileCreatingLedger() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor c1 = ledger.openCursor("c1");

        // The first entry fills the ledger and triggers a rollover. The add and the close of the full ledger take the
        // first 2 steps of the mock BookKeeper client: hold the 3rd one, which is the creation of the next ledger
        CompletableFuture<Void> createLedgerGate = bkc.promiseAfter(2);
        Position p0 = ledger.addEntry("entry-0".getBytes());
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        // These adds are queued, waiting for the new ledger
        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        CompletableFuture<Position> add2 = addEntryAsync(ledger, "entry-2");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 2));

        assertEquals(ledger.terminate(), p0);

        // The ledger creation completes after the managed ledger was terminated
        createLedgerGate.complete(null);

        assertFailedWithTerminated(add1);
        assertFailedWithTerminated(add2);
        assertTerminatedAt(factory, ledger, p0);

        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 1);
        assertEquals(entries.get(0).getPosition(), p0);
        entries.forEach(Entry::release);
        assertEquals(c1.readEntries(10), Collections.emptyList());

        // The terminated state is what gets recovered
        ledger.close();
        ManagedLedger reopened = factory.open("my_test_ledger", config);
        assertTrue(reopened.isTerminated());
        assertEquals(reopened.getLastConfirmedEntry(), p0);
    }

    @Test(timeOut = 20000)
    public void terminateWhileCreatingLedgerFails() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Hold the creation of the next ledger, as in terminateWhileCreatingLedger()
        CompletableFuture<Void> createLedgerGate = bkc.promiseAfter(2);
        Position p0 = ledger.addEntry("entry-0".getBytes());
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

        assertEquals(ledger.terminate(), p0);

        // The ledger creation fails after the managed ledger was terminated
        createLedgerGate.completeExceptionally(new BKException.BKNotEnoughBookiesException());

        assertFailedWithTerminated(add1);
        assertTerminatedAt(factory, ledger, p0);
    }

    @Test(timeOut = 20000)
    public void terminateWhileCreatingLedgerTimesOut() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        config.setMetadataOperationsTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Hold the creation of the next ledger, as in terminateWhileCreatingLedger()
        CompletableFuture<Void> createLedgerGate = bkc.promiseAfter(2);
        Position p0 = ledger.addEntry("entry-0".getBytes());
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

        assertEquals(ledger.terminate(), p0);

        // The ledger creation times out after the managed ledger was terminated
        assertFailedWithTerminated(add1);
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Terminated);

        // ... and the ledger still gets created later on. Hold its deletion, which is the next step of the mock
        // BookKeeper client, to observe that the ledger was created
        CompletableFuture<Void> deleteLedgerGate = bkc.promiseAfter(0);
        createLedgerGate.complete(null);
        Awaitility.await().untilAsserted(() -> assertEquals(bkc.getLedgers().size(), 2));

        deleteLedgerGate.complete(null);
        assertTerminatedAt(factory, ledger, p0);
    }

    @Test(timeOut = 20000)
    public void terminateWhileLedgersListUpdateIsDeferred() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Another metadata operation is in progress: after the rollover, the new ledger is created but the update of
        // the ledgers list keeps being deferred
        assertTrue(ledger.metadataMutex.tryLock());
        Position p0 = ledger.addEntry("entry-0".getBytes());
        Awaitility.await().untilAsserted(
                () -> assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerCreateOp, 0));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

        // The terminate closes the current ledger, then its own metadata update is deferred as well
        CompletableFuture<Position> terminated = terminateAsync(ledger);
        Awaitility.await().untilAsserted(
                () -> assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerCloseOp, 0));
        assertFalse(terminated.isDone());

        // The deferred updates get their turn after the managed ledger was terminated
        ledger.metadataMutex.unlock();

        assertEquals(terminated.get(), p0);
        assertFailedWithTerminated(add1);
        assertTerminatedAt(factory, ledger, p0);
    }

    @DataProvider(name = "ledgersListUpdateFails")
    public Object[][] ledgersListUpdateFails() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 20000, dataProvider = "ledgersListUpdateFails")
    @SuppressWarnings("unchecked")
    public void terminateWhileUpdatingLedgersList(boolean updateFails) throws Exception {
        String mlPath = "/managed-ledgers/my_test_ledger";

        // Holds the response of a ledgers list update, which either is applied right away or fails. The spy does not
        // block, since the update is triggered while holding the managed ledger monitor
        CompletableFuture<Void> updateResponseGate = new CompletableFuture<>();
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);
        CountDownLatch putIntercepted = new CountDownLatch(1);
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(inv -> {
            if (!interceptNextPut.compareAndSet(true, false)) {
                return inv.callRealMethod();
            }
            putIntercepted.countDown();
            CompletableFuture<Stat> response = updateFails
                    ? CompletableFuture.failedFuture(new MetadataStoreException("injected failure"))
                    : (CompletableFuture<Stat>) inv.callRealMethod();
            return updateResponseGate.thenCompose(ignore -> response);
        }).when(spyStore).put(eq(mlPath), any(byte[].class), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl spyStoreFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) spyStoreFactory.open("my_test_ledger", config);

        // The first entry fills the ledger and triggers a rollover: the new ledger is created and the update of the
        // ledgers list is sent to the metadata store, though the response is still in flight
        interceptNextPut.set(true);
        Position p0 = ledger.addEntry("entry-0".getBytes());
        assertTrue(putIntercepted.await(10, TimeUnit.SECONDS));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

        // Terminate, holding its ledger close, which is the next step of the mock BookKeeper client
        CompletableFuture<Void> closeLedgerGate = bkc.promiseAfter(0);
        CompletableFuture<Position> terminated = terminateAsync(ledger);
        assertTrue(ledger.isTerminated());

        // The response of the ledgers list update arrives after the managed ledger was terminated
        updateResponseGate.complete(null);
        assertFailedWithTerminated(add1);

        closeLedgerGate.complete(null);
        assertEquals(terminated.get(), p0);
        assertTerminatedAt(spyStoreFactory, ledger, p0);
    }

    @DataProvider(name = "ledgersListUpdateAppliedFirst")
    public Object[][] ledgersListUpdateAppliedFirst() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * The terminate gets to its own metadata update while the update of the ledgers list is still in flight, with the
     * same expected version: it has to wait for that update to complete, in whichever order the two would otherwise
     * be applied.
     */
    @Test(timeOut = 20000, dataProvider = "ledgersListUpdateAppliedFirst")
    @SuppressWarnings("unchecked")
    public void terminateWhileLedgersListUpdateIsInFlight(boolean ledgersListUpdateAppliedFirst) throws Exception {
        String mlPath = "/managed-ledgers/my_test_ledger";

        // Holds the update of the ledgers list: either it is applied right away and its response is held, or it is not
        // applied until released. The spy does not block, since the update is triggered while holding the managed
        // ledger monitor
        CompletableFuture<Void> updateGate = new CompletableFuture<>();
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);
        CountDownLatch putIntercepted = new CountDownLatch(1);
        AtomicInteger putCount = new AtomicInteger();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(inv -> {
            putCount.incrementAndGet();
            if (!interceptNextPut.compareAndSet(true, false)) {
                return inv.callRealMethod();
            }
            putIntercepted.countDown();
            if (ledgersListUpdateAppliedFirst) {
                CompletableFuture<Stat> response = (CompletableFuture<Stat>) inv.callRealMethod();
                return updateGate.thenCompose(ignore -> response);
            }
            String path = inv.getArgument(0);
            byte[] value = inv.getArgument(1);
            Optional<Long> expectedVersion = inv.getArgument(2);
            return updateGate.thenCompose(ignore -> metadataStore.put(path, value, expectedVersion));
        }).when(spyStore).put(eq(mlPath), any(byte[].class), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl spyStoreFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) spyStoreFactory.open("my_test_ledger", config);

        // The first entry fills the ledger and triggers a rollover: the new ledger is created and the update of the
        // ledgers list is in flight
        interceptNextPut.set(true);
        Position p0 = ledger.addEntry("entry-0".getBytes());
        assertTrue(putIntercepted.await(10, TimeUnit.SECONDS));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);
        int putsBeforeTerminate = putCount.get();

        CompletableFuture<Position> add1 = addEntryAsync(ledger, "entry-1");
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

        // The terminate closes the current ledger and gets to its own metadata update, which has to wait for the update
        // of the ledgers list to complete
        CompletableFuture<Position> terminated = terminateAsync(ledger);
        Awaitility.await().untilAsserted(
                () -> assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerCloseOp, 0));
        assertFalse(terminated.isDone());
        assertEquals(putCount.get(), putsBeforeTerminate);

        updateGate.complete(null);
        assertEquals(terminated.get(), p0);
        assertFailedWithTerminated(add1);
        assertTerminatedAt(spyStoreFactory, ledger, p0);
    }

    private static CompletableFuture<Position> terminateAsync(ManagedLedger ledger) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        ledger.asyncTerminate(new TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                future.complete(lastCommittedPosition);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private static CompletableFuture<Position> addEntryAsync(ManagedLedger ledger, String data) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        ledger.asyncAddEntry(data.getBytes(), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private static void assertFailedWithTerminated(CompletableFuture<Position> add) throws Exception {
        try {
            Position position = add.get();
            fail("Add should have failed, it was written at " + position);
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerTerminatedException, "Unexpected failure: " + e.getCause());
        }
    }

    /**
     * Asserts that the managed ledger stayed terminated at the given position, after a ledger rollover that was in
     * progress during the terminate: nothing was written past that position, in memory, in the metadata store or in
     * BookKeeper, where the ledger created by the rollover must not be leaked.
     */
    private void assertTerminatedAt(ManagedLedgerFactoryImpl factory, ManagedLedgerImpl ledger, Position lastPosition)
            throws Exception {
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Terminated);
        assertEquals(ledger.getPendingAddEntriesCount(), 0);
        assertEquals(ledger.getLastConfirmedEntry(), lastPosition);
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        ManagedLedgerInfo info = factory.getManagedLedgerInfo(ledger.getName());
        assertEquals(info.ledgers.size(), 1);
        assertEquals(info.ledgers.get(0).ledgerId, lastPosition.getLedgerId());
        assertEquals(info.terminatedPosition.ledgerId, lastPosition.getLedgerId());
        assertEquals(info.terminatedPosition.entryId, lastPosition.getEntryId());

        Awaitility.await().untilAsserted(() -> assertEquals(bkc.getLedgers(), Set.of(lastPosition.getLedgerId())));

        try {
            ledger.addEntry("entry-after-terminate".getBytes());
            fail("Should have thrown exception");
        } catch (ManagedLedgerTerminatedException e) {
            // Expected
        }
    }

    @Test(timeOut = 20000)
    public void deleteReopenedTerminatedLedgerWithEmptyLastLedger() throws Exception {
        String name = "delete-reopened-terminated-empty-ledger";
        ManagedLedger ledger = factory.open(name);
        ledger.terminate();
        ledger.close();
        assertThat(bkc.getLedgers()).hasSize(1);

        ledger = factory.open(name);
        assertTrue(ledger.isTerminated());
        ledger.delete();

        assertThat(bkc.getLedgers()).as("ledgers left after the delete").isEmpty();
    }

    @Test(timeOut = 20000)
    public void metadataUpdateOfReopenedTerminatedLedgerKeepsEmptyLastLedger() throws Exception {
        String name = "update-reopened-terminated-empty-ledger";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        ManagedLedger ledger = factory.open(name, config);
        Position entry = ledger.addEntry("entry-0".getBytes());
        ledger.close();

        // Opening the managed ledger creates a new ledger, which is still empty when the termination closes it.
        ledger = factory.open(name, config);
        Position terminated = ledger.terminate();
        assertThat(terminated.getLedgerId()).isGreaterThan(entry.getLedgerId());
        assertThat(terminated.getEntryId()).isEqualTo(-1);
        ledger.close();

        // The property update stores the ledger list of the reopened managed ledger.
        ledger = factory.open(name, config);
        ledger.setProperty("key", "value");
        ledger.close();

        // Deletes the ledgers of the stored list.
        factory.delete(name);

        assertThat(bkc.getLedgers()).as("ledgers left after the delete").isEmpty();
    }
}
