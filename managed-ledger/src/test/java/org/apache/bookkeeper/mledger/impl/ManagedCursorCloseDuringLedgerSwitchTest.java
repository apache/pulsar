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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.MLDataFormats.ManagedCursorInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorCloseDuringLedgerSwitchTest extends MockedBookKeeperTestCase {

    @DataProvider
    public static Object[][] droppedAckScenarios() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "droppedAckScenarios", timeOut = 30000)
    public void testAckDroppedByFailedLedgerSwitchIsPersistedLater(boolean individualAck, boolean cleanClose)
            throws Exception {
        String ledgerName = "ack-dropped-by-failed-cursor-ledger-switch";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursor cursor = ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        ledger.addEntry("last".getBytes());
        Map<String, Long> firstProperties = Map.of("version", 1L);
        Map<String, Long> expectedProperties = individualAck ? firstProperties : Map.of("version", 2L);
        cursor.markDelete(first, firstProperties);
        ledger.close();

        // The first acknowledgment after a reload waits for a new cursor ledger. Reject its publication once.
        ManagedLedger reloaded = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reloadedCursor = (ManagedCursorImpl) reloaded.openCursor("cursor");
        failNextCursorPut(ledgerName, "cursor");
        assertThatThrownBy(() -> {
            if (individualAck) {
                reloadedCursor.delete(acknowledged);
            } else {
                reloadedCursor.markDelete(acknowledged, expectedProperties);
            }
        }).isInstanceOf(MetaStoreException.class);
        assertThat(reloadedCursor.getMarkDeletedPosition()).isEqualTo(acknowledged);
        assertThat(reloadedCursor.getPersistentMarkDeletedPosition()).isEqualTo(first);

        if (cleanClose) {
            reloaded.close();
        } else {
            reloadedCursor.flush();
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> acknowledged.equals(reloadedCursor.getPersistentMarkDeletedPosition()));
        }
        assertRecoveredCursor(ledgerName, "cursor", acknowledged, expectedProperties);
    }

    @Test(timeOut = 30000)
    public void testResetDroppedWithAckIsNotPersistedLater() throws Exception {
        String ledgerName = "reset-dropped-with-ack";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        ledger.addEntry("between".getBytes());
        Position resetReadPosition = ledger.addEntry("reset-read-position".getBytes());

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
        CompletableFuture<Void> resetFuture = resetCursor(cursor, resetReadPosition);
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 2);
        failNextCursorPut(ledgerName, "cursor");
        createGate.complete(null);
        assertThat(markDeleteFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        assertThat(resetFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();

        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> acknowledged.equals(cursor.getPersistentMarkDeletedPosition()));
        assertRecoveredCursor(ledgerName, "cursor", acknowledged, Map.of());
    }

    @Test(timeOut = 30000)
    public void testDroppedCompactionAckKeepsPreviousCompactedLedger() throws Exception {
        String ledgerName = "compaction-ack-dropped-by-failed-switch";
        String cursorName = "__compaction";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursor cursor = ledger.openCursor(cursorName);
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Map<String, Long> previousCompactedLedger = Map.of("CompactedTopicLedger", 1L);
        cursor.markDelete(first, previousCompactedLedger);
        ledger.close();

        // The compactor deletes the new compacted ledger when its acknowledgment fails.
        ManagedLedger reloaded = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reloadedCursor = (ManagedCursorImpl) reloaded.openCursor(cursorName);
        failNextCursorPut(ledgerName, cursorName);
        assertThatThrownBy(() -> reloadedCursor.markDelete(second, Map.of("CompactedTopicLedger", 2L)))
                .isInstanceOf(MetaStoreException.class);

        reloadedCursor.flush();
        reloaded.close();
        assertRecoveredCursor(ledgerName, cursorName, first, previousCompactedLedger);
    }

    @DataProvider
    public Object[][] metadataFallbackSucceeds() {
        return new Object[][]{{true}, {false}};
    }

    @Test(timeOut = 30000, dataProvider = "metadataFallbackSucceeds")
    public void testCloseWaitsForMetadataFallbackAfterLedgerWriteFailure(boolean fallbackSucceeds) throws Exception {
        String ledgerName = "close-during-cursor-metadata-fallback-after-write-failure-" + fallbackSucceeds;
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        // The fallback write commits or fails right away, but its response is held.
        CompletableFuture<Void> responseGate = new CompletableFuture<>();
        CountDownLatch metadataWriteFinished = new CountDownLatch(1);
        AtomicBoolean interceptNextCursorPut = new AtomicBoolean();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextCursorPut.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            CompletableFuture<Stat> write = fallbackSucceeds
                    ? metadataStore.put(cursorPath, value, expectedVersion)
                    : CompletableFuture.failedFuture(new MetadataStoreException("injected cursor metadata failure"));
            return write.handle((stat, error) -> {
                metadataWriteFinished.countDown();
                return responseGate.thenCompose(__ -> write);
            }).thenCompose(response -> response);
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            Position first = ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            Position third = ledger.addEntry("third".getBytes());
            Position fourth = ledger.addEntry("fourth".getBytes());
            markDelete(cursor, first).get(10, TimeUnit.SECONDS);
            Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Open);

            // Takes the only limiter permit, fails in the cursor ledger and falls back to the metadata store.
            cursor.setThrottleMarkDelete(0.001);
            interceptNextCursorPut.set(true);
            bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
            CompletableFuture<Void> fallbackMarkDelete = markDelete(cursor, second);
            assertThat(metadataWriteFinished.await(10, TimeUnit.SECONDS)).isTrue();
            // This acknowledgement is throttled: it is reported as successful, but only the close persists it.
            delete(cursor, fourth).get(10, TimeUnit.SECONDS);

            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(completesWithinOneSecond(closeFuture))
                    .as("close must wait for the metadata store write")
                    .isFalse();
            responseGate.complete(null);

            closeFuture.get(10, TimeUnit.SECONDS);
            assertThat(fallbackMarkDelete.handle((ignored, error) -> error == null).get(10, TimeUnit.SECONDS))
                    .isEqualTo(fallbackSucceeds);
            ledger.close();

            ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
            ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor(cursorName);
            List<Entry> entries = reopenedCursor.readEntries(10);
            try {
                assertThat(entries.stream().map(Entry::getPosition).toList())
                        .as("the acknowledged entries must not be replayed after recovery")
                        .containsExactly(third);
            } finally {
                entries.forEach(Entry::release);
                reopenedLedger.close();
            }
        } finally {
            responseGate.complete(null);
            gatedFactory.shutdown();
        }
    }

    @DataProvider
    public Object[][] positionInMetadataStore() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "positionInMetadataStore", timeOut = 30000)
    public void testCloseAfterFailedLedgerSwitchKeepsIndividualAcks(boolean positionInMetadataStore)
            throws Exception {
        String ledgerName = "close-after-failed-cursor-ledger-switch-" + positionInMetadataStore;
        ManagedLedgerConfig config = defaultConfig().setMaxUnackedRangesToPersistInMetadataStore(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position next = ledger.addEntry("next".getBytes());
        Position caughtUp = ledger.addEntry("caught-up".getBytes());
        markDelete(cursor, first).get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Open);
        long oldCursorLedgerId = cursor.getCursorLedger();

        // Only the next mark-delete is persisted right away. The later ACKs stay in memory until the close.
        cursor.setThrottleMarkDelete(0.001);
        // Acknowledgments queued behind a switch don't take the permit, so take it before the switch.
        markDelete(cursor, positionInMetadataStore ? next : caughtUp).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        cursor.startCreatingNewMetadataLedger();
        // A mark-delete queued behind the failed switch is stored in the metadata store instead.
        CompletableFuture<Void> queuedMarkDelete = positionInMetadataStore
                ? markDelete(cursor, caughtUp) : CompletableFuture.completedFuture(null);
        createGate.completeExceptionally(BKException.create(BKException.Code.NotEnoughBookiesException));
        queuedMarkDelete.get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.NoLedger);
        long referencedLedgerId = positionInMetadataStore ? -1 : oldCursorLedgerId;
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(referencedLedgerId);

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            positions.add(ledger.addEntry(new byte[1]));
        }
        for (int i : new int[] {1, 3, 5}) {
            delete(cursor, positions.get(i)).get(10, TimeUnit.SECONDS);
        }
        close(cursor).get(10, TimeUnit.SECONDS);
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(referencedLedgerId);
        ledger.close();

        ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("cursor");
        List<Entry> entries = reopenedCursor.readEntries(100);
        try {
            assertThat(entries).extracting(Entry::getPosition)
                    .containsExactly(positions.get(0), positions.get(2), positions.get(4));
        } finally {
            entries.forEach(Entry::release);
        }
        if (positionInMetadataStore) {
            // Nothing references the old cursor ledger anymore, so the close deletes it.
            Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(oldCursorLedgerId));
        }
        reopenedLedger.close();
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionAfterAbandonedLedgerSwitchReopensCursor() throws Exception {
        String ledgerName = "failed-delete-after-abandoned-cursor-ledger-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        markDelete(cursor, first).get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Open);

        // Hold a write to the old cursor ledger, so that the switch waits for it.
        CompletableFuture<Void> oldLedgerWriteGate = bkc.addEntryResponseGate();
        CompletableFuture<Void> oldLedgerWrite = markDelete(cursor, second);
        Awaitility.await().until(() -> second.equals(cursor.inProgressMarkDeletePersistPosition));
        cursor.startCreatingNewMetadataLedger();
        cursor.getAndSetState(ManagedCursorImpl.State.Deleting);
        oldLedgerWriteGate.complete(null);
        oldLedgerWrite.get(10, TimeUnit.SECONDS);
        assertThat(cursor.reopenAfterFailedDeletion(ManagedCursorImpl.State.SwitchingLedger)).isTrue();

        // The abandoned switch must not block the cursor
        markDelete(cursor, third).get(10, TimeUnit.SECONDS);
        assertThat(cursor.getState()).isEqualTo("Open");
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testFailedDeletionKeepsLedgerSwitchInProgress() throws Exception {
        String ledgerName = "failed-delete-during-cursor-ledger-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());

        // Hold the add that initializes the new cursor ledger. The cursor stays in SwitchingLedger until released.
        CompletableFuture<Void> releaseLedgerSwitch = bkc.addEntryResponseGate();
        try {
            CompletableFuture<Void> failedMarkDelete = markDelete(cursor, first);
            Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);

            metadataStore.failConditional(new MetadataStoreException("injected cursor removal failure"),
                    (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.DELETE
                            && path.equals("/managed-ledgers/" + ledgerName + "/cursor"));
            assertThatThrownBy(() -> ledger.deleteCursor("cursor"))
                    .isInstanceOf(MetaStoreException.class);
            assertThat(failedMarkDelete).isCompletedExceptionally();
            assertThat(cursor.getState()).isEqualTo("SwitchingLedger");

            // The switch in progress serves the next mark-delete, without a second switch
            CompletableFuture<Void> queuedMarkDelete = markDelete(cursor, second);
            assertThat(queuedMarkDelete).isNotDone();
            releaseLedgerSwitch.complete(null);
            queuedMarkDelete.get(10, TimeUnit.SECONDS);
        } finally {
            releaseLedgerSwitch.complete(null);
        }
        assertThat(cursor.getState()).isEqualTo("Open");
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(cursor.getCursorLedger());
        ledger.close();
    }

    private CompletableFuture<Void> delete(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncDelete(position, new AsyncCallbacks.DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Void> markDelete(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncMarkDelete(position, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Void> close(ManagedCursorImpl cursor) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncClose(new AsyncCallbacks.CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Void> resetCursor(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncResetCursor(position, false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        });
        return future;
    }

    private ManagedCursorInfo readCursorInfo(ManagedLedgerImpl ledger, ManagedCursorImpl cursor) throws Exception {
        CompletableFuture<ManagedCursorInfo> future = new CompletableFuture<>();
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), cursor.getName(),
                new MetaStoreCallback<ManagedCursorInfo>() {
                    @Override
                    public void operationComplete(ManagedCursorInfo result, Stat stat) {
                        future.complete(result);
                    }

                    @Override
                    public void operationFailed(MetaStoreException exception) {
                        future.completeExceptionally(exception);
                    }
                });
        return future.get(10, TimeUnit.SECONDS);
    }

    private void failNextCursorPut(String ledgerName, String cursorName) {
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        metadataStore.failConditional(new MetadataStoreException("injected cursor metadata failure"),
                (operation, path) -> operation == OperationType.PUT && path.equals(cursorPath));
    }

    // Recovers with another factory, so that a ledger that is still open cannot save its state first.
    private void assertRecoveredCursor(String ledgerName, String cursorName, Position position,
            Map<String, Long> properties) throws Exception {
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        try {
            ManagedCursor recovered = recoveryFactory.open(ledgerName, defaultConfig()).openCursor(cursorName);
            assertThat(recovered.getMarkDeletedPosition()).isEqualTo(position);
            assertThat(recovered.getProperties()).isEqualTo(properties);
        } finally {
            recoveryFactory.shutdown();
        }
    }

    private boolean completesWithinOneSecond(CompletableFuture<Void> future) throws Exception {
        try {
            future.get(1, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException expected) {
            return false;
        }
    }
}
