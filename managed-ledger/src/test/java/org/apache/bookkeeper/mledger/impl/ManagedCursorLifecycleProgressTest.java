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
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Bounded progress coverage for ordinary cursor lifecycle, position and container read APIs.
 * A passing run does not prove absence of deadlocks or performance regressions.
 */
public class ManagedCursorLifecycleProgressTest extends MockedBookKeeperTestCase {
    private static final int ROUNDS = 80;

    @DataProvider(name = "cacheEvictionModes")
    public Object[][] cacheEvictionModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testDelayedActiveReadNotificationAfterSeek(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open("delayed-active-read", config);
        Position first = original.addEntry(new byte[]{1});
        Position second = original.addEntry(new byte[]{2});
        Position third = original.addEntry(new byte[]{3});
        // Build the spy after publication so a cache miss sees the same LAC as the real ledger.
        @Cleanup ManagedLedgerImpl ledger = spy(original);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor", InitialPosition.Earliest);

        for (Position target : List.of(third, first)) {
            cursor.seek(first);
            // Defer just the notification from read completion until the later seek has been published.
            clearInvocations(ledger);
            doNothing().doCallRealMethod().when(ledger).onCursorReadPositionUpdated(cursor, second);
            cursor.readEntries(1).forEach(Entry::release);
            verify(ledger).onCursorReadPositionUpdated(cursor, second);
            assertThat(cursor.getReadPosition()).isEqualTo(second);
            cursor.seek(target);
            ledger.onCursorReadPositionUpdated(cursor, second);
            assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(target);
        }
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testDelayedNotificationsAfterReopeningCursor(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reopened-cursor", config);
        ManagedCursorImpl old = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry(new byte[]{1});
        ledger.addEntry(new byte[]{2});
        old.seek(first);
        ledger.deleteCursor(old.getName());
        old.setActive();
        assertThat(old.isActive()).isFalse();
        ManagedCursorImpl reopened = (ManagedCursorImpl) ledger.openCursor(old.getName());
        Position current = reopened.getReadPosition();
        assertThat(current).isNotEqualTo(first);

        ledger.onCursorReadPositionUpdated(old, first);
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(current);
        ledger.onCursorMarkDeletePositionUpdated(old, first);
        assertThat(ledger.getCursors().getSlowestCursorPosition()).isEqualTo(reopened.getMarkDeletedPosition());
        assertThat(ledger.isCursorActive(old)).isFalse();
        ledger.deactivateCursor(old);
        assertThat(ledger.isCursorActive(reopened)).isTrue();
        if (expectedReadCount) {
            assertThat(ledger.getNumberOfCursorsAtSamePositionOrBefore(old)).isZero();
            assertThat(ledger.getNumberOfCursorsAtSamePositionOrBefore(reopened)).isOne();
        }
    }

    @Test(timeOut = 30000)
    public void testQueuedCacheEvictionHonorsRewind() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(false);
        config.setCacheEvictionByMarkDeletedPosition(false);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("rewind-before-eviction", config);
        ManagedCursor cursor = ledger.openCursor("cursor");
        Position first = ledger.addEntry(new byte[]{1});
        Position second = ledger.addEntry(new byte[]{2});
        assertThat(ledger.entryCache.getSize()).isEqualTo(2);
        // Run both moves on the eviction executor so the queued eviction can only run after the rewind.
        ledger.getExecutor().submit(() -> {
            cursor.seek(second);
            cursor.rewind();
        }).get(5, TimeUnit.SECONDS);
        ledger.waitForPendingCacheEvictions();
        assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(first);
        assertThat(ledger.entryCache.getSize()).isEqualTo(2);
    }

    @Test(timeOut = 30000)
    public void testPersistedResetCompletesWhenCacheNotificationFails() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reset-cache-notification", defaultConfig()));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        cursor.markDelete(first);
        clearInvocations(ledger);
        doThrow(new RejectedExecutionException()).when(ledger).onCursorReadPositionUpdated(cursor, first);

        assertResetCompletes(cursor, first);
        verify(ledger).onCursorReadPositionUpdated(cursor, first);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(ledger.getPreviousPosition(first));
        assertResetCompletes(cursor, second);
    }

    @Test(timeOut = 30000)
    public void testResetReportsRejectedSubmission() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reset-submission", defaultConfig()));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ThreadBoundExecutor rejecting = mock(ThreadBoundExecutor.class);
        doThrow(new RejectedExecutionException()).when(rejecting).execute(any(Runnable.class));
        doReturn(rejecting, ledger.getExecutor()).when(ledger).getExecutor();
        ResetCursorCallback rejected = mock(ResetCursorCallback.class);
        cursor.asyncResetCursor(first, false, rejected);
        verify(rejected).resetFailed(any(ManagedLedgerException.class), eq(first));
        assertResetCompletes(cursor, first);
        verifyNoMoreInteractions(rejected);
    }

    @Test(timeOut = 30000)
    public void testResetReportsPositionLookupFailure() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reset-lookup", defaultConfig()));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        cursor.markDelete(first);
        doThrow(new IllegalStateException("position lookup failed")).doCallRealMethod()
                .when(ledger).getPreviousPosition(first);
        ResetCursorCallback failed = mock(ResetCursorCallback.class);
        cursor.asyncResetCursor(first, false, failed);
        verify(failed, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertResetCompletes(cursor, first);
        verifyNoMoreInteractions(failed);
    }

    @Test(timeOut = 30000)
    public void testResetReportsFailureApplyingPersistedPosition() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reset-alignment", defaultConfig()));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        cursor.markDelete(first);
        Position previous = ledger.getPreviousPosition(first);
        doThrow(new IllegalArgumentException("position comparison failed")).doCallRealMethod()
                .when(ledger).comparePositions(first, previous);
        ResetCursorCallback failed = mock(ResetCursorCallback.class);
        cursor.asyncResetCursor(first, false, failed);
        verify(failed, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
        assertResetCompletes(cursor, first);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(previous);
        verifyNoMoreInteractions(failed);
    }

    @Test(timeOut = 30000)
    public void testResetCompletesWhenMarkDeleteNotificationFails() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reset-mark-notification", defaultConfig()));
        ManagedCursorImpl durable = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        durable.markDelete(first);
        Position previous = ledger.getPreviousPosition(first);
        ManagedCursorImpl nonDurable = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.LATEST);
        for (ManagedCursorImpl cursor : List.of(durable, nonDurable)) {
            // Publishing the initial cursor ledger may have notified the same position.
            clearInvocations(ledger);
            doThrow(new RejectedExecutionException()).when(ledger).onCursorMarkDeletePositionUpdated(cursor, previous);
            assertResetCompletes(cursor, first);
            verify(ledger).onCursorMarkDeletePositionUpdated(cursor, previous);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(previous);
            if (cursor.isDurable()) {
                // A leaked pending write would keep this switch and the next reset waiting forever.
                cursor.startCreatingNewMetadataLedger();
            }
            assertResetCompletes(cursor, second);
        }
    }

    private static void assertResetCompletes(ManagedCursorImpl cursor, Position target) {
        ResetCursorCallback callback = mock(ResetCursorCallback.class);
        cursor.asyncResetCursor(target, false, callback);
        verify(callback, timeout(5000)).resetComplete(target);
        verifyNoMoreInteractions(callback);
        assertThat(cursor.getReadPosition()).isEqualTo(target);
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testLifecycleCompletesAlongsidePositionUpdatesAndContainerReads(boolean expectedReadCount)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setCacheEvictionByMarkDeletedPosition(false);
        config.setReadAheadEnabled(false);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cursor-lifecycle-progress", config);
        List<ManagedCursorImpl> cursors = new ArrayList<>();
        for (int index = 0; index < 3; index++) {
            cursors.add((ManagedCursorImpl) ledger.openCursor("cursor-" + index));
        }
        List<Position> positions = new ArrayList<>();
        for (int index = 0; index < 4; index++) {
            positions.add(ledger.addEntry(new byte[]{(byte) index}));
        }
        ActiveManagedCursorContainer activeCursors = ledger.getActiveCursors();
        CountDownLatch ready = new CountDownLatch(5);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService callers = Executors.newFixedThreadPool(5,
                new DefaultThreadFactory("cursor-lifecycle-progress", true));
        List<Future<Void>> futures = new ArrayList<>();
        try {
            futures.add(callers.submit(startTogether(ready, start, () -> {
                for (int round = 0; round < ROUNDS; round++) {
                    for (ManagedCursorImpl cursor : cursors) {
                        cursor.setActive();
                        cursor.setInactive();
                    }
                }
            })));
            futures.add(callers.submit(startTogether(ready, start, () -> {
                for (int round = 0; round < ROUNDS; round++) {
                    for (int index = cursors.size() - 1; index >= 0; index--) {
                        cursors.get(index).setInactive();
                        cursors.get(index).setActive();
                    }
                }
            })));
            futures.add(callers.submit(startTogether(ready, start, () -> {
                for (int round = 0; round < ROUNDS; round++) {
                    cursors.get(2).setAlwaysInactive();
                    cursors.get(2).setActive();
                }
            })));
            futures.add(callers.submit(startTogether(ready, start, () -> {
                for (int round = 0; round < ROUNDS; round++) {
                    for (int index = 0; index < cursors.size(); index++) {
                        cursors.get(index).seek(positions.get((round + index) % positions.size()));
                    }
                }
            })));
            futures.add(callers.submit(startTogether(ready, start, () -> {
                for (int round = 0; round < ROUNDS * 2; round++) {
                    activeCursors.size();
                    activeCursors.isEmpty();
                    activeCursors.getSlowestCursorPosition();
                    assertThat(activeCursors.toString()).startsWith("[").endsWith("]");
                    for (ManagedCursor cursor : activeCursors) {
                        assertThat(cursor).isNotNull();
                        assertThat(cursor.getName()).startsWith("cursor-");
                    }
                    for (ManagedCursorImpl cursor : cursors) {
                        assertThat(cursor.toString()).contains(cursor.getName());
                        if (expectedReadCount) {
                            activeCursors.getNumberOfCursorsAtSamePositionOrBefore(cursor);
                            activeCursors.getNumberOfCursorsAtPositionOrBefore(cursor, positions.get(3));
                        }
                    }
                }
            })));
            assertThat(ready.await(3, TimeUnit.SECONDS)).as("all ordinary API callers are ready").isTrue();
            start.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            for (Future<Void> future : futures) {
                future.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } finally {
            start.countDown();
            futures.forEach(future -> future.cancel(true));
            callers.shutdownNow();
            assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).as("all lifecycle callers stopped").isTrue();
        }

        // Check the concurrent histories before applying a deterministic final lifecycle state.
        for (ManagedCursorImpl cursor : cursors) {
            assertThat(cursor.isActive()).as("activity flag and membership agree for %s", cursor.getName())
                    .isEqualTo(ledger.isCursorActive(cursor));
        }
        cursors.get(2).setActive();
        assertThat(cursors.get(2).isActive()).as("permanently inactive cursor cannot be reactivated").isFalse();
        assertThat(ledger.isCursorActive(cursors.get(2))).isFalse();
        for (int index = 0; index < 2; index++) {
            ManagedCursorImpl cursor = cursors.get(index);
            cursor.setInactive();
            cursor.seek(positions.get(index + 1));
            cursor.setActive();
            assertThat(cursor.isActive()).isTrue();
            assertThat(ledger.isCursorActive(cursor)).isTrue();
        }
        assertThat(activeCursors.size()).isEqualTo(2);
        assertThat(activeCursors.getSlowestCursorPosition()).isEqualTo(positions.get(1));
        assertThat(activeCursors).containsExactlyInAnyOrder(cursors.get(0), cursors.get(1));
        if (expectedReadCount) {
            assertThat(activeCursors.getNumberOfCursorsAtSamePositionOrBefore(cursors.get(0))).isEqualTo(1);
            assertThat(activeCursors.getNumberOfCursorsAtSamePositionOrBefore(cursors.get(1))).isEqualTo(2);
            assertThat(activeCursors.getNumberOfCursorsAtSamePositionOrBefore(cursors.get(2))).isZero();
        }
        ledger.close();
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testResetKeepsActiveCursorTrackingAfterConfigChange(boolean expectedReadCount) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reset-after-config-change", config);
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            cursor.setActive();
            Position first = ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            cursor.markDelete(first);

            ManagedLedgerConfig changed = defaultConfig();
            changed.setCacheEvictionByExpectedReadCount(!expectedReadCount);
            ledger.setConfig(changed);
            for (Position target : List.of(first, second)) {
                cursor.resetCursor(target);
                assertThat(cursor.getReadPosition()).isEqualTo(target);
                assertThat(ledger.getActiveCursors().getSlowestCursorPosition()).isEqualTo(target);
                assertThat(cursor.getNumberOfCursorsAtSamePositionOrBefore())
                        .isEqualTo(expectedReadCount ? 1 : EntryImpl.NO_EXPECTED_READ_COUNT);
            }
        } finally {
            ledger.close();
        }
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testAddAndReadAheadKeepCacheEvictionModeAfterConfigChange(boolean expectedReadCount) throws Exception {
        // Keep TTL eviction from masking eviction by cursor position.
        factory.updateCacheEvictionTimeThreshold(TimeUnit.MINUTES.toNanos(1));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cache-after-config-change",
                readAheadConfig(expectedReadCount));
        try {
            ManagedCursorImpl reader = (ManagedCursorImpl) ledger.openCursor("reader");
            ManagedCursor other = ledger.openCursor("other");
            ledger.setConfig(readAheadConfig(!expectedReadCount));

            Position first = ledger.addEntry(new byte[]{1});
            Position second = ledger.addEntry(new byte[]{2});
            Position third = ledger.addEntry(new byte[]{3});
            assertThat(ledger.entryCache.hasEntry(first)).isTrue();
            List<Entry> entries = reader.readEntries(1);
            try {
                assertThat(entries).singleElement().extracting(Entry::hasExpectedReads).isEqualTo(expectedReadCount);
            } finally {
                entries.forEach(Entry::release);
            }
            other.seek(second);
            ledger.waitForPendingCacheEvictions();
            assertThat(ledger.entryCache.hasEntry(first)).as("retained after both cursors pass the first entry")
                    .isEqualTo(expectedReadCount);

            // Both cursors have backlog. Only position-based eviction needs to enable caching for backlog reads.
            ledger.checkCursorsToCacheEntries();
            assertThat(reader.isCacheReadEntry()).isEqualTo(!expectedReadCount);
            ledger.entryCache.clear();
            assertThat(ledger.entryCache.hasEntry(third)).isFalse();
            reader.readEntries(1).forEach(Entry::release);
            assertThat(reader.getReadPosition()).isEqualTo(third);
            await().untilAsserted(() -> {
                assertThat(ledger.entryCache.hasEntry(third)).as("read ahead").isTrue();
                assertThat(reader.isReadAheadInProgress()).isFalse();
            });
        } finally {
            ledger.close();
        }
    }

    private static ManagedLedgerConfig readAheadConfig(boolean expectedReadCount) {
        ManagedLedgerConfig config = defaultConfig();
        config.setCacheEvictionByExpectedReadCount(expectedReadCount);
        config.setReadAheadEnabled(true);
        config.setMinimumBacklogCursorsForCaching(1);
        config.setMinimumBacklogEntriesForCaching(1);
        return config;
    }

    private static Callable<Void> startTogether(CountDownLatch ready, CountDownLatch start, Runnable operation) {
        return () -> {
            ready.countDown();
            if (!start.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("ordinary API callers were not started");
            }
            operation.run();
            return null;
        };
    }
}
