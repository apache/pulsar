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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorCloseDuringLedgerSwitchTest extends MockedBookKeeperTestCase {

    @Test(timeOut = 30000)
    public void testCloseWaitsForLedgerSwitchAndQueuedMarkDelete() throws Exception {
        String ledgerName = "close-during-cursor-ledger-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        ledger.addEntry("first".getBytes());
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());

        // Hold the add that initializes the new cursor ledger. The cursor stays in SwitchingLedger until released.
        CompletableFuture<Void> releaseLedgerSwitch = bkc.addEntryResponseGate();
        CompletableFuture<Void> releaseQueuedMarkDelete = bkc.addEntryResponseGate();
        CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);

        CompletableFuture<Void> closeFuture = close(cursor);

        boolean closeCompletedDuringSwitch;
        boolean closeCompletedWithQueuedMarkDelete;
        try {
            closeCompletedDuringSwitch = completesWithinOneSecond(closeFuture);
            releaseLedgerSwitch.complete(null);
            closeCompletedWithQueuedMarkDelete = completesWithinOneSecond(closeFuture);
        } finally {
            releaseLedgerSwitch.complete(null);
            releaseQueuedMarkDelete.complete(null);
        }

        assertThat(closeCompletedDuringSwitch)
                .as("close must wait for the cursor-ledger switch")
                .isFalse();
        assertThat(closeCompletedWithQueuedMarkDelete)
                .as("close must wait for the mark-delete queued behind the switch")
                .isFalse();
        markDeleteFuture.get(10, TimeUnit.SECONDS);
        closeFuture.get(10, TimeUnit.SECONDS);

        ManagedCursorInfo cursorInfo = readCursorInfo(ledger, cursor);
        assertThat(cursorInfo.getMarkDeleteLedgerId()).isEqualTo(acknowledged.getLedgerId());
        assertThat(cursorInfo.getMarkDeleteEntryId()).isEqualTo(acknowledged.getEntryId());
        assertThat(cursorInfo.getCursorsLedgerId()).isEqualTo(-1);
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testCloseAfterLostPublicationResponseWritesFinalAckToNewLedger() throws Exception {
        String ledgerName = "close-after-lost-cursor-ledger-publication";
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        ManagedLedgerConfig config = defaultConfig();

        // Drop the metadata-write response for the rollover publication only, after it commits, and hold
        // the verification read that follows it.
        AtomicBoolean interceptNextPublish = new AtomicBoolean();
        AtomicBoolean holdVerificationRead = new AtomicBoolean();
        CountDownLatch verificationReadStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseVerificationRead = new CompletableFuture<>();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextPublish.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            Set<Option> options = invocation.getArgument(3);
            holdVerificationRead.set(true);
            return metadataStore.put(cursorPath, value, expectedVersion, options)
                    .thenCompose(stat -> CompletableFuture.<Optional<Stat>>failedFuture(
                            new MetaStoreException("injected lost cursor publication response")));
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any(),
                org.mockito.ArgumentMatchers.<Set<Option>>any());
        doAnswer(invocation -> {
            if (!holdVerificationRead.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            verificationReadStarted.countDown();
            return releaseVerificationRead.thenCompose(ignored -> metadataStore.get(cursorPath));
        }).when(gatedStore).get(eq(cursorPath));

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            ledger.addEntry("third".getBytes());
            Position fourth = ledger.addEntry("fourth".getBytes());

            // A non-contiguous individual ACK forces the ACK ranges onto a cursor ledger.
            delete(cursor, second).get(10, TimeUnit.SECONDS);

            interceptNextPublish.set(true);
            cursor.startCreatingNewMetadataLedger();
            assertThat(verificationReadStarted.await(10, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> secondAck = delete(cursor, fourth);
            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(completesWithinOneSecond(closeFuture))
                    .as("close must wait for the ledger-switch verification")
                    .isFalse();

            releaseVerificationRead.complete(null);
            closeFuture.get(10, TimeUnit.SECONDS);
            secondAck.get(10, TimeUnit.SECONDS);
            ledger.close();

            ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
            ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor(cursorName);
            List<Entry> entries = reopenedCursor.readEntries(10);
            try {
                assertThat(entries.stream().map(Entry::getPosition).toList())
                        .as("the individually-acknowledged entry must not be replayed after recovery")
                        .doesNotContain(fourth);
            } finally {
                entries.forEach(Entry::release);
                reopenedLedger.close();
            }
        } finally {
            releaseVerificationRead.complete(null);
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 30000)
    public void testCloseAfterCompetingPublicationKeepsCompetingCheckpoint() throws Exception {
        String ledgerName = "close-after-competing-cursor-ledger-publication";
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        ManagedLedgerConfig config = defaultConfig();

        // Fail the rollover publication with BadVersion after a competing write from another owner
        // advances the node, and hold the verification read that follows it.
        AtomicBoolean interceptNextPublish = new AtomicBoolean();
        AtomicBoolean holdVerificationRead = new AtomicBoolean();
        CountDownLatch verificationReadStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseVerificationRead = new CompletableFuture<>();
        AtomicLong competingMarkDeleteEntryId = new AtomicLong();
        AtomicLong competingCursorsLedgerId = new AtomicLong();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextPublish.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            Set<Option> options = invocation.getArgument(3);
            ManagedCursorInfo attempted = new ManagedCursorInfo();
            attempted.parseFrom(value);
            // Another owner advances the node first, so this publication conflicts and the
            // read-back finds the competing checkpoint instead of this cursor's bytes.
            ManagedCursorInfo competing = new ManagedCursorInfo();
            competing.parseFrom(value);
            competing.setMarkDeleteEntryId(attempted.getMarkDeleteEntryId() + 1000);
            competing.setCursorsLedgerId(attempted.getCursorsLedgerId() + 1000);
            competingMarkDeleteEntryId.set(competing.getMarkDeleteEntryId());
            competingCursorsLedgerId.set(competing.getCursorsLedgerId());
            holdVerificationRead.set(true);
            return metadataStore.put(cursorPath, competing.toByteArray(), expectedVersion, options)
                    .thenCompose(stat -> CompletableFuture.<Stat>failedFuture(
                            new MetadataStoreException.BadVersionException(
                                    "injected competing cursor publication")));
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any(),
                org.mockito.ArgumentMatchers.<Set<Option>>any());
        doAnswer(invocation -> {
            if (!holdVerificationRead.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            verificationReadStarted.countDown();
            return releaseVerificationRead.thenCompose(ignored -> metadataStore.get(cursorPath));
        }).when(gatedStore).get(eq(cursorPath));

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            // Brokers open managed ledgers with an ownership checker; without one the
            // reconciliation would fail fast on BadVersion instead of reaching the guard.
            ManagedLedgerImpl ledger = openLedgerWithOwnershipChecker(gatedFactory, ledgerName, config);
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            ledger.addEntry("third".getBytes());

            // A non-contiguous individual ACK forces the ACK ranges onto a cursor ledger.
            delete(cursor, second).get(10, TimeUnit.SECONDS);

            interceptNextPublish.set(true);
            cursor.startCreatingNewMetadataLedger();
            assertThat(verificationReadStarted.await(10, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(completesWithinOneSecond(closeFuture))
                    .as("close must wait for the ledger-switch verification")
                    .isFalse();

            releaseVerificationRead.complete(null);
            assertThat(closeFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS))
                    .as("close must fail its final write against the competing checkpoint")
                    .isNotNull();

            ManagedCursorInfo nodeInfo = readCursorInfo(ledger, cursor);
            assertThat(nodeInfo.getMarkDeleteEntryId())
                    .as("the competing checkpoint must survive the close")
                    .isEqualTo(competingMarkDeleteEntryId.get());
            assertThat(nodeInfo.getCursorsLedgerId())
                    .as("the competing checkpoint must survive the close")
                    .isEqualTo(competingCursorsLedgerId.get());
            ledger.close();
        } finally {
            releaseVerificationRead.complete(null);
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 30000)
    public void testClosePersistsCompletedThrottledAckAfterLedgerCreationFailure() throws Exception {
        String ledgerName = "close-after-cursor-ledger-create-failure";
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.001);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        CompletableFuture<Void> firstMarkDelete = markDelete(cursor, first);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);

        // The first call consumes the limiter permit. This acknowledgement completes in memory while creation waits.
        markDelete(cursor, acknowledged).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> closeFuture = close(cursor);
        createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));

        closeFuture.get(10, TimeUnit.SECONDS);
        assertThat(firstMarkDelete.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), acknowledged);
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testDeferredAckRemainsPendingFlushAfterLedgerCreationFailure() throws Exception {
        String ledgerName = "flush-during-cursor-ledger-switch";
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;

        // Fail the cursor metadata-store writes while the flag is set, so a ledger switch cannot persist the
        // position in the metadata store and must fail with a MetaStoreException instead.
        AtomicBoolean failCursorPut = new AtomicBoolean();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!failCursorPut.get()) {
                return invocation.callRealMethod();
            }
            return CompletableFuture.failedFuture(new MetadataStoreException("injected cursor metadata failure"));
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any(),
                org.mockito.ArgumentMatchers.<Set<Option>>any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            // Throttle mark-deletes so that acknowledgements are deferred and the cursor becomes dirty. The
            // 5 second permit interval leaves ample time between the two acknowledgements below.
            ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.2);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            Position first = ledger.addEntry("first".getBytes());
            Position acknowledged = ledger.addEntry("acknowledged".getBytes());

            // Hold the creation of the new cursor ledger so the cursor stays in SwitchingLedger.
            CompletableFuture<Void> createGate = bkc.promiseAfter(0);
            CompletableFuture<Void> firstMarkDelete = markDelete(cursor, first);
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);

            // The first acknowledgement consumed the only rate-limit permit; this one is throttled: it is
            // reported as successful, but recorded only in lastMarkDeleteEntry, and the cursor is dirty.
            markDelete(cursor, acknowledged).get(10, TimeUnit.SECONDS);
            assertThat(cursor.isDirty()).isTrue();

            // The periodic flushCursors() keeps calling flush() while the switch is in progress: flush()
            // clears the dirty flag, and once the rate limit allows it, the deferred position is queued
            // behind the switch.
            Awaitility.await().atMost(15, TimeUnit.SECONDS).until(() -> {
                cursor.flush();
                return cursor.pendingMarkDeleteOps.size() == 2;
            });
            assertThat(cursor.isDirty()).as("flush() cleared the dirty flag").isFalse();

            // Fail the write to the new ledger and the metadata-store fallback, so the switch fails with a
            // MetaStoreException and the queued mark-deletes are drained.
            failCursorPut.set(true);
            bkc.addEntryFailAfter(0, BKException.Code.WriteException);
            createGate.complete(null);

            // The mark-delete queued during the switch fails together with the switch.
            assertThat(firstMarkDelete.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS))
                    .as("the mark-delete queued during the switch must fail with the ledger creation failure")
                    .isNotNull();
            failCursorPut.set(false);

            // The deferred position is still ahead of the persisted position: the next flush() must retry it,
            // so the cursor must become dirty again.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(cursor.isDirty())
                            .as("the deferred position must still be pending flush after the failed ledger switch")
                            .isTrue());
            ledger.close();
        } finally {
            gatedFactory.shutdown();
        }
    }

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
    public void testClosePersistsAckDroppedWhileClosing() throws Exception {
        String ledgerName = "close-with-ack-dropped-by-failed-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);
        CompletableFuture<Void> closeFuture = close(cursor);
        createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));

        assertThat(markDeleteFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        closeFuture.get(10, TimeUnit.SECONDS);
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), acknowledged);
        ledger.close();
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

        // A compactor of an older version deletes the new compacted ledger when its acknowledgment fails.
        ManagedLedger reloaded = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reloadedCursor = (ManagedCursorImpl) reloaded.openCursor(cursorName);
        failNextCursorPut(ledgerName, cursorName);
        assertThatThrownBy(() -> reloadedCursor.markDelete(second, Map.of("CompactedTopicLedger", 2L)))
                .isInstanceOf(MetaStoreException.class);

        reloadedCursor.flush();
        reloaded.close();
        assertRecoveredCursor(ledgerName, cursorName, first, previousCompactedLedger);
    }

    @Test(timeOut = 30000)
    public void testCloseWaitsForMetadataFallbackAfterLedgerCreationFailure() throws Exception {
        String ledgerName = "close-during-cursor-metadata-fallback";
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        CompletableFuture<Void> metadataGate = new CompletableFuture<>();
        CountDownLatch metadataWriteStarted = new CountDownLatch(1);
        AtomicBoolean interceptNextCursorPut = new AtomicBoolean();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextCursorPut.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            Set<Option> options = invocation.getArgument(3);
            metadataWriteStarted.countDown();
            return metadataGate.thenCompose(__ -> metadataStore.put(cursorPath, value, expectedVersion, options));
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any(),
                org.mockito.ArgumentMatchers.<Set<Option>>any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            Position acknowledged = ledger.addEntry("acknowledged".getBytes());
            CompletableFuture<Void> createGate = bkc.promiseAfter(0);
            interceptNextCursorPut.set(true);
            CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
            Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);
            createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
            assertThat(metadataWriteStarted.await(10, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(completesWithinOneSecond(closeFuture)).isFalse();
            metadataGate.complete(null);

            markDeleteFuture.get(10, TimeUnit.SECONDS);
            closeFuture.get(10, TimeUnit.SECONDS);
            assertCursorInfoPosition(readCursorInfo(ledger, cursor), acknowledged);
            ledger.close();
        } finally {
            metadataGate.complete(null);
            gatedFactory.shutdown();
        }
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
            Set<Option> options = invocation.getArgument(3);
            CompletableFuture<Stat> write = fallbackSucceeds
                    ? metadataStore.put(cursorPath, value, expectedVersion, options)
                    : CompletableFuture.failedFuture(new MetadataStoreException("injected cursor metadata failure"));
            return write.handle((stat, error) -> {
                metadataWriteFinished.countDown();
                return responseGate.thenCompose(__ -> write);
            }).thenCompose(response -> response);
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any(),
                org.mockito.ArgumentMatchers.<Set<Option>>any());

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

    @Test(timeOut = 30000)
    public void testClosePersistsFinalPositionAfterQueuedMarkDeleteFailure() throws Exception {
        String ledgerName = "close-after-queued-mark-delete-failure";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());

        CompletableFuture<Void> releaseLedgerSwitch = bkc.addEntryResponseGate();
        bkc.addEntryFailAfter(1, BKException.Code.WriteException);
        CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);
        CompletableFuture<Void> closeFuture = close(cursor);
        releaseLedgerSwitch.complete(null);

        assertThat(markDeleteFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        closeFuture.get(10, TimeUnit.SECONDS);
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), acknowledged);
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testCloseWaitsForReplacementSwitchStartedByFailureCallback() throws Exception {
        String ledgerName = "close-during-reentrant-cursor-ledger-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());

        CompletableFuture<Void> firstCreateGate = bkc.promiseAfter(0);
        CompletableFuture<Void> secondCreateGate = bkc.promiseAfter(1);
        CompletableFuture<Void> firstMarkDelete = new CompletableFuture<>();
        CompletableFuture<Void> retriedMarkDelete = new CompletableFuture<>();
        CompletableFuture<Void> retrySubmitted = new CompletableFuture<>();
        cursor.asyncMarkDelete(first, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                firstMarkDelete.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                firstMarkDelete.completeExceptionally(exception);
                cursor.asyncMarkDelete(acknowledged, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                        retriedMarkDelete.complete(null);
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        retriedMarkDelete.completeExceptionally(exception);
                    }
                }, null);
                retrySubmitted.complete(null);
            }
        }, null);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);

        firstCreateGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        retrySubmitted.get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> closeFuture = close(cursor);

        boolean closeCompletedBeforeReplacementSwitch;
        try {
            closeCompletedBeforeReplacementSwitch = completesWithinOneSecond(closeFuture);
        } finally {
            secondCreateGate.complete(null);
        }

        assertThat(closeCompletedBeforeReplacementSwitch)
                .as("close must wait for the replacement cursor-ledger switch")
                .isFalse();
        assertThat(firstMarkDelete.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        retriedMarkDelete.get(10, TimeUnit.SECONDS);
        closeFuture.get(10, TimeUnit.SECONDS);
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), acknowledged);
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testCloseDoesNotPersistFailedForwardReset() throws Exception {
        String ledgerName = "close-after-failed-forward-reset";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        ledger.addEntry("between".getBytes());
        Position resetReadPosition = ledger.addEntry("reset-read-position".getBytes());
        markDelete(cursor, acknowledged).get(10, TimeUnit.SECONDS);

        CompletableFuture<Void> releaseLedgerSwitch = bkc.addEntryResponseGate();
        bkc.addEntryFailAfter(1, BKException.Code.WriteException);
        cursor.startCreatingNewMetadataLedger();
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);
        CompletableFuture<Void> resetFuture = resetCursor(cursor, resetReadPosition);
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);
        CompletableFuture<Void> closeFuture = close(cursor);
        releaseLedgerSwitch.complete(null);

        assertThat(resetFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        closeFuture.get(10, TimeUnit.SECONDS);
        ledger.close();

        ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("cursor");
        assertThat(reopenedCursor.getMarkDeletedPosition()).isEqualTo(acknowledged);
        reopenedLedger.close();
    }

    @Test(timeOut = 30000)
    public void testClosePersistsSuccessfulForwardResetWhileWriteIsInProgress() throws Exception {
        String ledgerName = "close-during-successful-forward-reset";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        Position expectedMarkDeletePosition = ledger.addEntry("between".getBytes());
        Position resetReadPosition = ledger.addEntry("reset-read-position".getBytes());
        markDelete(cursor, acknowledged).get(10, TimeUnit.SECONDS);

        CompletableFuture<Void> resetWriteGate = bkc.addEntryResponseGate();
        CompletableFuture<Void> resetFuture = resetCursor(cursor, resetReadPosition);
        Awaitility.await().until(() -> expectedMarkDeletePosition.equals(cursor.inProgressMarkDeletePersistPosition));

        CompletableFuture<Void> closeFuture = close(cursor);
        closeFuture.get(10, TimeUnit.SECONDS);
        resetWriteGate.complete(null);
        resetFuture.get(10, TimeUnit.SECONDS);
        ledger.close();

        ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("cursor");
        assertThat(reopenedCursor.getMarkDeletedPosition()).isEqualTo(expectedMarkDeletePosition);
        reopenedLedger.close();
    }

    @Test(timeOut = 30000)
    public void testCloseSettlesWhenCursorLedgerCreationTimesOutAndCompletesLate() throws Exception {
        String ledgerName = "close-after-cursor-ledger-create-timeout";
        ManagedLedgerConfig config = defaultConfig().setMetadataOperationsTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        Set<Long> ledgersBeforeCreate = new HashSet<>(bkc.getLedgers());

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        CompletableFuture<Void> markDeleteFuture = markDelete(cursor, acknowledged);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.SwitchingLedger);
        CompletableFuture<Void> closeFuture = close(cursor);

        closeFuture.get(10, TimeUnit.SECONDS);
        assertThat(markDeleteFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        CompletableFuture<Void> deleteGate = bkc.promiseAfter(0);
        createGate.complete(null);
        try {
            Awaitility.await().until(() -> bkc.getLedgers().size() > ledgersBeforeCreate.size());
        } finally {
            deleteGate.complete(null);
        }
        Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(
                ledgersBeforeCreate));
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(-1);
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testDeletingCursorDoesNotStartDeferredLedgerCreation() throws Exception {
        String ledgerName = "delete-during-deferred-cursor-ledger-switch";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        markDelete(cursor, first).get(10, TimeUnit.SECONDS);
        Set<Long> ledgersBeforeSwitch = new HashSet<>(bkc.getLedgers());

        CompletableFuture<Void> oldLedgerWriteGate = bkc.addEntryResponseGate();
        CompletableFuture<Void> oldLedgerWrite = markDelete(cursor, second);
        Awaitility.await().until(() -> second.equals(cursor.inProgressMarkDeletePersistPosition));
        cursor.startCreatingNewMetadataLedger();
        // Let the deletion fail in the callback of the queued mark-delete, before the abandoned switch is completed
        CompletableFuture<Boolean> reopened = markDelete(cursor, third).handle((ignored, error) -> error != null
                && cursor.reopenAfterFailedDeletion(ManagedCursorImpl.State.SwitchingLedger));
        cursor.getAndSetState(ManagedCursorImpl.State.Deleting);
        oldLedgerWriteGate.complete(null);

        oldLedgerWrite.get(10, TimeUnit.SECONDS);
        assertThat(reopened.get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(ledgersBeforeSwitch);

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
        Position caughtUp = ledger.addEntry("caught-up".getBytes());
        markDelete(cursor, first).get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Open);
        long oldCursorLedgerId = cursor.getCursorLedger();

        // Only the next mark-delete is persisted right away. The later ACKs stay in memory until the close.
        cursor.setThrottleMarkDelete(0.001);
        if (!positionInMetadataStore) {
            markDelete(cursor, caughtUp).get(10, TimeUnit.SECONDS);
        }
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

    private ManagedLedgerImpl openLedgerWithOwnershipChecker(ManagedLedgerFactoryImpl factory, String ledgerName,
            ManagedLedgerConfig config) throws Exception {
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        factory.asyncOpen(ledgerName, config, new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object context) {
                opened.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException error, Object context) {
                opened.completeExceptionally(error);
            }
        }, () -> CompletableFuture.completedFuture(true), null);
        return (ManagedLedgerImpl) opened.get(5, TimeUnit.SECONDS);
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

    private void assertCursorInfoPosition(ManagedCursorInfo info, Position position) {
        assertThat(info.getMarkDeleteLedgerId()).isEqualTo(position.getLedgerId());
        assertThat(info.getMarkDeleteEntryId()).isEqualTo(position.getEntryId());
        assertThat(info.getCursorsLedgerId()).isEqualTo(-1);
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
