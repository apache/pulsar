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
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.Position;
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
