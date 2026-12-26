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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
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

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testCloseAfterCompetingPublicationKeepsCompetingCheckpoint(boolean resetFallback) throws Exception {
        String ledgerName = "close-after-competing-cursor-ledger-publication";
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        ManagedLedgerConfig config = defaultConfig();

        // Fail the metadata write with BadVersion after a competing write from another owner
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
            ManagedLedgerImpl ledger = openWithOwnershipCheck(gatedFactory, ledgerName, config,
                    () -> CompletableFuture.completedFuture(true));
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            Position third = ledger.addEntry("third".getBytes());

            // A non-contiguous individual ACK forces the ACK ranges onto a cursor ledger.
            delete(cursor, second).get(10, TimeUnit.SECONDS);

            interceptNextPublish.set(true);
            CompletableFuture<Void> reset = null;
            if (resetFallback) {
                bkc.addEntryFailAfter(0, BKException.Code.WriteException);
                reset = resetCursor(cursor, third);
            } else {
                cursor.startCreatingNewMetadataLedger();
            }
            assertThat(verificationReadStarted.await(10, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(closeFuture).isNotDone();

            releaseVerificationRead.complete(null);
            assertThat(closeFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS))
                    .as("close must fail its final write against the competing checkpoint")
                    .isNotNull();

            if (reset != null) {
                assertThat(reset.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
            }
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
    public void testFlushRetriesAckAfterCursorLedgerCreationFailure() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("retry-ack-after-create-failure",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);

        // The second ACK falls back to the metadata store, leaving the cursor without a writable ledger.
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        cursor.markDelete(second);
        assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);

        // The cursor still has unread messages, so a failed ledger creation cannot use the same fallback.
        Map<String, Long> properties = Map.of("ack", 3L);
        bkc.failNow(BKException.Code.NoBookieAvailableException);
        assertThatThrownBy(() -> cursor.markDelete(third, properties)).isInstanceOf(ManagedLedgerException.class);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);

        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third));
        assertThat(cursor.getProperties()).isEqualTo(properties);
        ledger.close();
    }

    private enum IndividualAck {
        NONE, THROTTLED, PERSISTED
    }

    @DataProvider
    public Object[][] retryAfterQueuedReset() {
        return new Object[][] {
                {false, IndividualAck.NONE}, {true, IndividualAck.NONE},
                {false, IndividualAck.THROTTLED}, {true, IndividualAck.THROTTLED},
                {false, IndividualAck.PERSISTED}, {true, IndividualAck.PERSISTED}
        };
    }

    @Test(dataProvider = "retryAfterQueuedReset", timeOut = 30000)
    public void testFlushRetriesThrottledAckAfterQueuedResetFails(boolean interleaveAck, IndividualAck individualAck)
            throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("retry-flush-after-reset",
                defaultConfig().setThrottleMarkDelete(individualAck == IndividualAck.PERSISTED ? 0 : 0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        Map<String, Long> properties = Map.of("ack", 2L);
        Map<String, Long> laterProperties = Map.of("ack", 3L);
        cursor.markDelete(first, Map.of("ack", 1L));
        if (individualAck == IndividualAck.PERSISTED) {
            cursor.setThrottleMarkDelete(0.001);
            cursor.delete(fourth);
            assertThat(cursor.isDirty()).isFalse();
        }
        cursor.markDelete(second, properties);
        if (individualAck == IndividualAck.THROTTLED) {
            cursor.delete(fourth);
        }
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
        assertThat(cursor.isMessageDeleted(fourth)).isEqualTo(individualAck != IndividualAck.NONE);
        assertThat(cursor.isDirty()).isTrue();
        // Acknowledging third bridges the gap and removes fourth from the live individual ACK ranges.
        Position advanced = individualAck == IndividualAck.NONE ? third : fourth;

        // The reset takes precedence over the queued flush, but cannot fall back while messages are unread.
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        try {
            cursor.startCreatingNewMetadataLedger();
            cursor.setThrottleMarkDelete(0);
            cursor.flush();
            assertThat(cursor.isDirty()).isFalse();
            if (interleaveAck) {
                cursor.asyncMarkDelete(third, laterProperties, ack, third);
                assertThat(cursor.getMarkDeletedPosition()).isEqualTo(advanced);
            }
            cursor.asyncResetCursor(second, false, reset);
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps).hasSize(interleaveAck ? 3 : 2);
                assertThat(cursor.pendingMarkDeleteOps.getLast().resetsCursor).isTrue();
            }
        } finally {
            createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        }
        verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        if (interleaveAck) {
            verify(ack, timeout(5000)).markDeleteFailed(any(ManagedLedgerException.class), eq(third));
        }
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.isDirty()).isTrue();
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(cursor.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(second));

        // Recover before close can write the in-memory state. The failed ACK need not have rolled back,
        // but it must not prevent the already successful second ACK from reaching storage.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        Position durable = recovered.getMarkDeletedPosition();
        assertThat(durable).isEqualTo(cursor.getPersistentMarkDeletedPosition());
        assertThat(recovered.isMessageDeleted(fourth)).isEqualTo(individualAck != IndividualAck.NONE);
        if (interleaveAck && advanced.equals(durable)) {
            assertThat(recovered.getProperties()).isEqualTo(laterProperties);
        } else {
            assertThat(durable).isEqualTo(second);
            assertThat(recovered.getProperties()).isEqualTo(properties);
        }
        if (!interleaveAck) {
            assertThat(cursor.getProperties()).isEqualTo(properties);
        }
        verifyNoMoreInteractions(reset, ack);
    }

    private enum RangeLimitCase {
        QUEUED, THROTTLED, SUCCESSIVE_RANGES
    }

    @DataProvider
    public Object[][] rangeLimitCases() {
        return new Object[][] {
                {RangeLimitCase.QUEUED}, {RangeLimitCase.THROTTLED}, {RangeLimitCase.SUCCESSIVE_RANGES}
        };
    }

    @Test(dataProvider = "rangeLimitCases", timeOut = 30000)
    public void testRetryAfterFailedResetPreservesIndividualAckAtRangeLimit(RangeLimitCase scenario) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("failed-reset-single-range",
                defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(1));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        cursor.markDelete(first);
        cursor.setThrottleMarkDelete(0.001);
        if (scenario == RangeLimitCase.SUCCESSIVE_RANGES) {
            // This range is still needed by the old checkpoint, but already covered by the retry position.
            Position gap = ledger.addEntry("gap".getBytes());
            Position oldAck = ledger.addEntry("previous".getBytes());
            cursor.delete(oldAck);
            cursor.markDelete(gap);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(oldAck);
        }
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.delete(fourth);
        if (scenario == RangeLimitCase.QUEUED) {
            cursor.markDelete(first);
        } else {
            cursor.delete(second);
        }
        assertThat(cursor.isDirty()).isTrue();

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        AsyncCallbacks.DeleteCallback individual = mock(AsyncCallbacks.DeleteCallback.class);
        MarkDeleteCallback cumulative = mock(MarkDeleteCallback.class);
        try {
            cursor.startCreatingNewMetadataLedger();
            cursor.setThrottleMarkDelete(0);
            cursor.flush();
            if (scenario == RangeLimitCase.QUEUED) {
                cursor.asyncDelete(second, individual, second);
            }
            cursor.asyncMarkDelete(third, cumulative, third);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(fourth);
            cursor.internalResetCursor(second, reset);
        } finally {
            createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        }
        verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        if (scenario == RangeLimitCase.QUEUED) {
            verify(individual, timeout(5000)).deleteFailed(any(ManagedLedgerException.class), eq(second));
        }
        verify(cumulative, timeout(5000)).markDeleteFailed(any(ManagedLedgerException.class), eq(third));
        verifyNoMoreInteractions(reset, individual, cumulative);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.isDirty()).isTrue();

        cursor.flush();
        // The retry may write the same position again. Wait for the replacement ledger and its queued write.
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.Open);
            assertThat(cursor.inProgressMarkDeletePersistPosition).isNull();
        });
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition())
                .isGreaterThanOrEqualTo(scenario == RangeLimitCase.QUEUED ? first : second);
        assertThat(recovered.isMessageDeleted(fourth)).isTrue();
    }

    @Test(timeOut = 30000)
    public void testFailedResetKeepsPropertiesAcrossQueuedIndividualAck() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("failed-reset-queued-properties",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first, Map.of("ack", 1L));

        Map<String, Long> properties = Map.of("ack", 2L);
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        CompletableFuture<Void> cumulative;
        CompletableFuture<Void> individual;
        try {
            cursor.startCreatingNewMetadataLedger();
            cumulative = ManagedLedgerUtils.markDelete(cursor, second, properties);
            cursor.internalResetCursor(second, reset);
            individual = delete(cursor, third);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        } finally {
            createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        }
        verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        assertThat(cumulative).isCompletedExceptionally();
        assertThat(individual.handle((__, error) -> error).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ManagedLedgerException.class);

        // The reset splits the pending writes. Its failure must preserve the properties from before it.
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                third.equals(cursor.getPersistentMarkDeletedPosition()));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(recovered.getProperties()).isEqualTo(properties);
    }

    @Test(timeOut = 30000)
    public void testQueuedWriteKeepsNewerThrottledPropertiesAtSamePosition() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("queued-before-property-change",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        cursor.markDelete(first, Map.of("ack", 1L));
        cursor.setThrottleMarkDelete(0.001);
        MarkDeleteCallback queued = mock(MarkDeleteCallback.class);
        Map<String, Long> latest = Map.of("ack", 3L);
        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(first, Map.of("ack", 2L), queued, first);
            cursor.markDelete(first, latest);
            assertThat(cursor.isDirty()).isTrue();
            assertThat(cursor.getProperties()).isEqualTo(latest);
        } finally {
            cursor.readOperationCompleted();
        }
        verify(queued, timeout(5000)).markDeleteComplete(first);
        verifyNoMoreInteractions(queued);
        assertThat(cursor.getProperties()).isEqualTo(latest);
        ledger.close();
        @Cleanup
        ManagedLedger reopened = factory.open(ledger.getName(), ledger.getConfig());
        assertThat(reopened.openCursor(cursor.getName()).getProperties()).isEqualTo(latest);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testMetadataFallbackKeepsIndividualAcksCoveredByThrottledAdvances(boolean oneRange) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(
                oneRange ? 1 : 2);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("fallback-after-throttled-advances", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("fourth".getBytes());
        Position fifth = ledger.addEntry("fifth".getBytes());
        Position sixth = ledger.addEntry("sixth".getBytes());
        cursor.markDelete(first);
        cursor.delete(oneRange ? List.of(third) : List.of(third, sixth));

        cursor.setThrottleMarkDelete(0.001);
        CompletableFuture<Void> writeGate = bkc.promiseAfter(0);
        CompletableFuture<Void> write;
        try {
            write = markDelete(cursor, first);
            cursor.markDelete(second);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
            if (oneRange) {
                cursor.delete(sixth);
            }
            cursor.markDelete(fifth);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(sixth);
            assertThat(cursor.isDirty()).isTrue();
            assertThat(write.isDone()).isFalse();
        } finally {
            writeGate.completeExceptionally(BKException.create(BKException.Code.WriteException));
        }
        write.get(5, TimeUnit.SECONDS);
        assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);

        // Recover from the fallback before flush or close can repair it.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.isMessageDeleted(third)).isTrue();
        assertThat(recovered.isMessageDeleted(sixth)).isEqualTo(!oneRange);
    }

    @Test(timeOut = 30000)
    public void testQueuedWritePreservesIndividualAckCoveredByThrottledCheckpoint() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("queued-before-throttle",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("fifth".getBytes());
        Position sixth = ledger.addEntry("sixth".getBytes());
        cursor.markDelete(first);
        cursor.delete(third);
        cursor.delete(sixth);
        cursor.setThrottleMarkDelete(0.001);
        MarkDeleteCallback queued = mock(MarkDeleteCallback.class);
        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(first, queued, first);
            cursor.markDelete(second);
            cursor.markDelete(fourth, Map.of("ack", 4L));
            assertThat(cursor.isDirty()).isTrue();
        } finally {
            cursor.readOperationCompleted();
        }
        verify(queued, timeout(5000)).markDeleteComplete(first);
        verifyNoMoreInteractions(queued);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        assertThat(recovered.isMessageDeleted(third)).isTrue();
        assertThat(recovered.isMessageDeleted(sixth)).isTrue();
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 4L));
    }

    @Test(timeOut = 30000)
    public void testFlushRetriesIndividualAckAfterCursorPublicationFailure() throws Exception {
        String name = "individual-ack-after-publication-failure";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position gap = ledger.addEntry("gap".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        cursor.markDelete(first, Map.of("ack", 1L));

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        try {
            cursor.startCreatingNewMetadataLedger();
            cursor.asyncDelete(third, ack, third);
            assertThat(cursor.isMessageDeleted(third)).isTrue();
            assertThat(cursor.isDirty()).isFalse();
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps).hasSize(1);
            }
            failNextCursorPut(name, cursor.getName());
        } finally {
            createGate.complete(null);
        }

        verify(ack, timeout(5000)).deleteFailed(any(MetaStoreException.class), eq(third));
        assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                cursor.state != ManagedCursorImpl.State.SwitchingLedger
                        && cursor.inProgressMarkDeletePersistPosition == null);

        // Closing the original cursor could persist the missing ACK and hide the failed retry.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(name, ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 1L));
        assertThat(recovered.isMessageDeleted(gap)).isFalse();
        assertThat(recovered.isMessageDeleted(third)).isTrue();
        verifyNoMoreInteractions(ack);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testDeferredAckRemainsPendingFlushAfterLedgerCreationFailure(boolean queuedAck) throws Exception {
        String ledgerName = "flush-during-cursor-ledger-switch";
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName,
                defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        if (!queuedAck) {
            cursor.markDelete(first);
        }
        Position beforeSwitch = cursor.getPersistentMarkDeletedPosition();

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        MarkDeleteCallback queued = mock(MarkDeleteCallback.class);
        try {
            if (queuedAck) {
                cursor.asyncMarkDelete(first, queued, first);
            } else {
                cursor.startCreatingNewMetadataLedger();
            }
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.SwitchingLedger);

            // The first ACK consumed the only permit. The second succeeds before reaching storage.
            cursor.markDelete(acknowledged);
            assertThat(cursor.isDirty()).isTrue();
            cursor.setThrottleMarkDelete(0);
            cursor.flush();

            // A throttled ACK leaves the queued write at its original position. The flush joins the
            // batch at the accepted checkpoint and retries it if publishing the new ledger fails.
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps).hasSize(queuedAck ? 2 : 1);
                if (queuedAck) {
                    assertThat(cursor.pendingMarkDeleteOps.getFirst().newPosition).isEqualTo(first);
                }
                assertThat(cursor.pendingMarkDeleteOps.getLast().newPosition).isEqualTo(acknowledged);
            }
            assertThat(cursor.isDirty()).isFalse();
            failNextCursorPut(ledgerName, cursor.getName());
        } finally {
            createGate.complete(null);
        }

        if (queuedAck) {
            verify(queued, timeout(5000)).markDeleteFailed(any(MetaStoreException.class), eq(first));
            verifyNoMoreInteractions(queued);
        }
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
            assertThat(cursor.isDirty()).isTrue();
        });
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(beforeSwitch);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(acknowledged));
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
    public void testCloseFailsResetQueuedBehindRead() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-before-read", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setInactive(); // Read from storage instead of the entry cache.
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        cursor.markDelete(first);

        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);
            ledger.close();
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));

            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            verifyNoMoreInteractions(reset);
            assertCursorInfoPosition(readCursorInfo(ledger, cursor), first);
        } finally {
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testDeleteFailsResetQueuedBehindRead(boolean failDelete) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("delete-before-read", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setInactive();
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        cursor.markDelete(first);

        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);
            if (failDelete) {
                failNextCursorDeletion(ledger, cursor);
                assertThatThrownBy(() -> ledger.deleteCursor(cursor.getName())).isInstanceOf(MetaStoreException.class);
            } else {
                ledger.deleteCursor(cursor.getName());
            }
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));

            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            if (failDelete) {
                ledger.deleteCursor(cursor.getName());
            }
            verifyNoMoreInteractions(reset);
        } finally {
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
    }

    @Test(timeOut = 30000)
    public void testRetriedDeleteWaitsForNewCursorPropertyWrite() throws Exception {
        String name = "retry-delete-after-property-write";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ml.open(name, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
        failNextCursorDeletion(ledger, cursor);

        // A failed delete reopens the same cursor. The retry must wait for the new PUT as well.
        for (int attempt = 0; attempt < 2; attempt++) {
            CountDownLatch started = new CountDownLatch(1);
            CompletableFuture<Void> release = new CompletableFuture<>();
            holdNextCursorPut(store, metadataStore, path, started, release);
            CompletableFuture<Void> write;
            try {
                write = cursor.putCursorProperty("attempt", Integer.toString(attempt));
                assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
                ledger.asyncDeleteCursor(cursor.getName(), delete, attempt);
                verify(store, times(attempt)).delete(eq(path), any());
            } finally {
                release.complete(null);
            }
            write.get(5, TimeUnit.SECONDS);
            if (attempt == 0) {
                verify(delete, timeout(5000)).deleteCursorFailed(any(MetaStoreException.class), eq(attempt));
            } else {
                verify(delete, timeout(5000)).deleteCursorComplete(attempt);
            }
        }
        verifyNoMoreInteractions(delete);
    }

    private void failNextCursorDeletion(ManagedLedgerImpl ledger, ManagedCursorImpl cursor) {
        String cursorPath = "/managed-ledgers/" + ledger.getName() + "/" + cursor.getName();
        metadataStore.failConditional(new MetadataStoreException("injected cursor deletion failure"),
                (op, path) -> op == OperationType.DELETE && path.equals(cursorPath));
    }

    private ManagedLedgerFactoryImpl factoryWithDelayedDelete(String ledgerName, CompletableFuture<Void> releaseDelete)
            throws Exception {
        String cursorPath = "/managed-ledgers/" + ledgerName + "/cursor";
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> releaseDelete.thenCompose(__ -> metadataStore.delete(cursorPath, Optional.empty())))
                .when(gatedStore).delete(eq(cursorPath), any());
        return new ManagedLedgerFactoryImpl(gatedStore, bkc);
    }

    @Test(timeOut = 30000)
    public void testResetFailsWhenReadFinishesDuringDeletion() throws Exception {
        String ledgerName = "read-before-delete-completes";
        CompletableFuture<Void> releaseDelete = new CompletableFuture<>();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        ManagedLedgerFactoryImpl gatedFactory = factoryWithDelayedDelete(ledgerName, releaseDelete);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            cursor.setInactive();
            Position first = ledger.addEntry("first".getBytes());
            ledger.addEntry("second".getBytes());
            cursor.markDelete(first);

            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);
            DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
            ledger.asyncDeleteCursor(cursor.getName(), delete, first);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.Deleting);
            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);

            releaseDelete.complete(null);
            verify(delete, timeout(5000)).deleteCursorComplete(first);
            ledger.close();
            verifyNoMoreInteractions(reset, delete);
        } finally {
            releaseRead.complete(null);
            releaseDelete.complete(null);
            bkc.setReadHandleInterceptor(null);
            gatedFactory.shutdown();
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testWriteWhenDeleteStartsDuringMetadataFallback(boolean isReset) throws Exception {
        String name = "delete-during-fallback";
        CompletableFuture<Void> releaseDelete = new CompletableFuture<>();
        ManagedLedgerFactoryImpl gatedFactory = factoryWithDelayedDelete(name, releaseDelete);
        try {
            ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) gatedFactory.open(name, defaultConfig()));
            DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
            ResetCursorCallback reset = mock(ResetCursorCallback.class);
            MarkDeleteCallback ack = mock(MarkDeleteCallback.class);

            // Install the hook before sharing the spy with the cursor or its asynchronous callbacks.
            doAnswer(invocation -> {
                boolean eligible = (boolean) invocation.callRealMethod();
                if (eligible) {
                    ledger.asyncDeleteCursor("cursor", delete, invocation.getArgument(0));
                }
                return eligible;
            }).when(ledger).isNoMessagesAfterPos(any(Position.class));
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            Position last = ledger.addEntry("last".getBytes());
            assertThat(cursor.cursorLedger).isNull();
            // The first creation fails, then delete starts during the fallback decision.
            bkc.failNow(BKException.Code.NoBookieAvailableException);
            if (isReset) {
                cursor.asyncResetCursor(PositionFactory.LATEST, false, reset);
                verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), any());
            } else {
                CompletableFuture<Boolean> callbackHeldLock = new CompletableFuture<>();
                doAnswer(invocation -> {
                    callbackHeldLock.complete(Thread.holdsLock(cursor.pendingMarkDeleteOps));
                    return null;
                }).when(ack).markDeleteFailed(any(ManagedLedgerException.class), eq(last));
                cursor.asyncMarkDelete(last, ack, last);
                assertThat(callbackHeldLock.get(5, TimeUnit.SECONDS)).isFalse();
                verify(ack).markDeleteFailed(any(ManagedLedgerException.class), eq(last));
            }
            Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Deleting);
            releaseDelete.complete(null);
            verify(delete, timeout(5000)).deleteCursorComplete(last);

            // Deletion won before submission. No checkpoint should be left in progress.
            assertThat(cursor.inProgressMarkDeletePersistPosition).isNull();
            ledger.close();
            verifyNoMoreInteractions(reset, ack, delete);
        } finally {
            releaseDelete.complete(null);
            gatedFactory.shutdown();
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testConcurrentDeletesAfterThrowingQueuedAck(boolean failDelete) throws Exception {
        String name = "throwing-ack-during-delete";
        CompletableFuture<Void> releaseDelete = new CompletableFuture<>();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        ManagedLedgerFactoryImpl gatedFactory = factoryWithDelayedDelete(name, releaseDelete);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(name,
                    defaultConfig().setThrottleMarkDelete(0));
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            cursor.setInactive();
            Position first = ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            ledger.addEntry("third".getBytes());
            cursor.markDelete(first);

            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
            doThrow(new AssertionError("queued ack")).when(ack).markDeleteFailed(any(), eq(second));
            cursor.asyncMarkDelete(second, ack, second);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);
            DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
            ledger.asyncDeleteCursor(cursor.getName(), delete, 1);
            ledger.asyncDeleteCursor(cursor.getName(), delete, 2);
            if (failDelete) {
                releaseDelete.completeExceptionally(new MetadataStoreException("cursor deletion failed"));
                verify(delete, timeout(5000)).deleteCursorFailed(any(MetaStoreException.class), eq(1));
                verify(delete, timeout(5000)).deleteCursorFailed(any(MetaStoreException.class), eq(2));
            } else {
                releaseDelete.complete(null);
                verify(delete, timeout(5000)).deleteCursorComplete(1);
                verify(delete, timeout(5000)).deleteCursorComplete(2);
            }
            verify(ack).markDeleteFailed(any(ManagedLedgerException.class), eq(second));
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            ledger.close();
            verifyNoMoreInteractions(ack, reset, delete);
        } finally {
            releaseDelete.complete(null);
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
            gatedFactory.shutdown();
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testResetQueuedBehindReadAfterCursorLedgerWriteFailure(boolean failCreate) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("write-failure-before-read",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setInactive();
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("third".getBytes());
        cursor.markDelete(first);

        CompletableFuture<Void> writeGate = bkc.promiseAfter(0);
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            CompletableFuture<Void> write = markDelete(cursor, second);
            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);

            // The older ACK succeeds through the metadata store, leaving the cursor without a writable ledger.
            writeGate.completeExceptionally(BKException.create(BKException.Code.WriteException));
            write.get(5, TimeUnit.SECONDS);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);

            CompletableFuture<Boolean> callbackHeldLock = new CompletableFuture<>();
            if (failCreate) {
                // There are messages after the reset position, so the failed switch cannot use the metadata store.
                bkc.failNow(BKException.Code.NoBookieAvailableException);
                doAnswer(invocation -> {
                    callbackHeldLock.complete(Thread.holdsLock(cursor.pendingMarkDeleteOps));
                    return null;
                }).when(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
            }
            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            if (failCreate) {
                assertThat(callbackHeldLock.get(5, TimeUnit.SECONDS)).isFalse();
                verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
                assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);
                resetCursor(cursor, first).get(5, TimeUnit.SECONDS);
            } else {
                verify(reset, timeout(5000)).resetComplete(first);
            }
            assertThat(cursor.getReadPosition()).isEqualTo(first);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(ledger.getPreviousPosition(first));
            ledger.close();
            verifyNoMoreInteractions(reset);
        } finally {
            writeGate.complete(null);
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
        }
    }

    @Test(timeOut = 30000)
    public void testResetAfterThrowingSingleAckOnMetadataFallback() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("throwing-ack-on-fallback",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        cursor.markDelete(first);

        MarkDeleteCallback ack = ackWithStoppedExecutor();
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        cursor.asyncMarkDelete(second, ack, second);
        verify(ack, timeout(5000)).markDeleteComplete(second);

        // The first barrier waits for the success callback to return. The second waits for any spurious
        // failure callback the metadata store queued when the success callback threw.
        var executor = factory.getScheduledExecutor().chooseThread(ledger.getName());
        executor.submit(() -> null).get(5, TimeUnit.SECONDS);
        executor.submit(() -> null).get(5, TimeUnit.SECONDS);
        verifyNoMoreInteractions(ack);
        assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
        // Counting this write down twice would leave the switch waiting for a write that doesn't exist.
        resetCursor(cursor, first).get(5, TimeUnit.SECONDS);
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        ledger.close();
    }

    // A broker ACK callback can schedule a dispatcher read after its executor stops.
    private MarkDeleteCallback ackWithStoppedExecutor() {
        var executor = Executors.newSingleThreadExecutor();
        executor.shutdown();
        return spy(new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                executor.execute(() -> { });
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                executor.execute(() -> { });
            }
        });
    }

    private CompletableFuture<Void> holdRead(ManagedCursorImpl cursor, CompletableFuture<Void> releaseRead)
            throws Exception {
        CompletableFuture<Void> started = new CompletableFuture<>();
        bkc.setReadHandleInterceptor((id, first, last, entries) -> {
            started.complete(null);
            return releaseRead.thenApply(__ -> entries);
        });
        CompletableFuture<Void> read = ManagedLedgerUtils.readEntries(cursor, 1, PositionFactory.LATEST)
                .thenAccept(entries -> entries.forEach(Entry::release));
        started.get(5, TimeUnit.SECONDS);
        return read;
    }

    private ResetCursorCallback queueResetBehindRead(ManagedCursorImpl cursor, Position position) {
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        cursor.asyncResetCursor(position, false, reset);
        Awaitility.await().until(() -> {
            synchronized (cursor.pendingMarkDeleteOps) {
                return !cursor.pendingMarkDeleteOps.isEmpty() && cursor.pendingMarkDeleteOps.getLast().resetsCursor;
            }
        });
        return reset;
    }

    @DataProvider(name = "booleans")
    public Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testResetAfterThrowingMarkDeleteCallback(boolean failWrite) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reset-after-throwing-ack",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setInactive();
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("third".getBytes());
        cursor.markDelete(first);

        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            // The read keeps the ACK and reset in one batch, with the throwing callback first.
            CompletableFuture<Void> read = holdRead(cursor, releaseRead);
            MarkDeleteCallback ack = ackWithStoppedExecutor();
            cursor.asyncMarkDelete(second, ack, second);
            ResetCursorCallback reset = queueResetBehindRead(cursor, first);
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps).hasSize(2);
            }

            if (failWrite) {
                bkc.addEntryFailAfter(0, BKException.Code.WriteException);
                metadataStore.failConditional(new MetadataStoreException("injected reset fallback failure"),
                        (op, path) -> op == OperationType.PUT
                                && path.equals("/managed-ledgers/" + ledger.getName() + "/" + cursor.getName()));
            }
            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            if (failWrite) {
                verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
                verify(ack).markDeleteFailed(any(ManagedLedgerException.class), eq(second));
            } else {
                verify(reset, timeout(5000)).resetComplete(first);
                verify(ack).markDeleteComplete(second);
                assertThat(cursor.getReadPosition()).isEqualTo(first);
            }

            // A subsequent reset must be admitted even when the previous batch failed.
            resetCursor(cursor, second).get(5, TimeUnit.SECONDS);
            assertThat(cursor.getReadPosition()).isEqualTo(second);
            verifyNoMoreInteractions(ack, reset);
        } finally {
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
    }

    @Test(timeOut = 30000)
    public void testFailedResetAlignmentRevokesPendingReadUntilCheckpointReapplied() throws Exception {
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open("reset-alignment",
                defaultConfig().setThrottleMarkDelete(0));
        Position first = original.addEntry("first".getBytes());
        original.addEntry("second".getBytes());
        // Spy after publishing so the spy sees the same last confirmed entry as the cache.
        ManagedLedgerImpl ledger = spy(original);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor", InitialPosition.Earliest);
        cursor.setInactive();
        ledger.entryCache.clear();
        cursor.markDelete(first);
        Position previous = ledger.getPreviousPosition(first);
        CompletableFuture<Void> releaseReset = bkc.addEntryResponseGate();
        CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        try {
            var reset = resetCursor(cursor, first);
            Awaitility.await().until(() -> previous.equals(cursor.inProgressMarkDeletePersistPosition));
            var read = holdRead(cursor, releaseRead);
            doThrow(new IllegalStateException("alignment failed")).doCallRealMethod()
                    .when(ledger).comparePositions(first, previous);
            releaseReset.complete(null);
            assertThatThrownBy(() -> reset.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(ManagedLedgerException.class);
            releaseRead.complete(null);
            read.get(5, TimeUnit.SECONDS);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(previous);
            assertThatThrownBy(() -> cursor.readEntries(1)).isInstanceOf(ManagedLedgerException.class);
            resetCursor(cursor, first).get(5, TimeUnit.SECONDS);
            assertThat(cursor.getReadPosition()).isEqualTo(first);
            assertThat(cursor.getNumberOfEntriesInBacklog(false)).isEqualTo(2);
            List<Entry> next = cursor.readEntries(1);
            try {
                assertThat(next).extracting(Entry::getPosition).containsExactly(first);
            } finally {
                next.forEach(Entry::release);
            }
        } finally {
            releaseReset.complete(null);
            releaseRead.complete(null);
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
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
    public void testCloseDuringRewindUsesResetAcknowledgments() throws Exception {
        String name = "close-during-rewind";
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.001);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        cursor.markDelete(first);
        cursor.delete(third);
        cursor.markDelete(second);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(cursor.getLastIndividualDeletedRange()).isNull();

        // The third entry is retained for retries of older checkpoints. A rewind must discard it.
        Position target = AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[]{6L});
        CompletableFuture<Void> gate = bkc.addEntryResponseGate();
        CompletableFuture<Void> reset = resetCursor(cursor, target);
        CompletableFuture<Void> closing;
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> first.equals(cursor.inProgressMarkDeletePersistPosition));
            closing = close(cursor);
            assertThat(closing).isNotDone();
        } finally {
            gate.complete(null);
        }
        CompletableFuture.allOf(reset, closing).get(5, TimeUnit.SECONDS);
        ledger.close();

        @Cleanup
        ManagedLedger reopened = factory.open(name, config);
        ManagedCursor recovered = reopened.openCursor("cursor");
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.isMessageDeleted(third)).isFalse();
        assertThat(recovered.getBatchPositionAckSet(second)).containsExactly(6L);
    }

    @Test(timeOut = 30000)
    public void testFlushAdmittedAfterRewindCannotRestoreOldPosition() throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "flush-after-rewind",
                defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        cursor.markDelete(first);
        cursor.markDelete(third);
        assertThat(cursor.isDirty()).isTrue();
        cursor.setThrottleMarkDelete(0);

        // Complete a rewind between validation of the dirty position and admission to the queue.
        AtomicBoolean rewound = new AtomicBoolean();
        doAnswer(invocation -> {
            cursor.resetCursor(second);
            rewound.set(true);
            return invocation.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(third), any(), any(), any(), isNull());
        cursor.flush();

        assertThat(rewound).isTrue();
        assertThat(cursor.lastMarkDeleteEntry.newPosition).isEqualTo(first);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testCloseWaitsForDirectForwardReset(boolean failWrite) throws Exception {
        String ledgerName = "close-during-direct-forward-reset";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position acknowledged = ledger.addEntry("acknowledged".getBytes());
        Position expectedMarkDeletePosition = ledger.addEntry("between".getBytes());
        Position resetReadPosition = ledger.addEntry("reset-read-position".getBytes());
        markDelete(cursor, acknowledged).get(10, TimeUnit.SECONDS);

        CompletableFuture<Void> resetWriteGate = bkc.promiseAfter(0);
        CompletableFuture<Void> resetFuture = resetCursor(cursor, resetReadPosition);
        CompletableFuture<Void> closeFuture;
        try {
            Awaitility.await().until(() -> expectedMarkDeletePosition.equals(
                    cursor.inProgressMarkDeletePersistPosition));
            closeFuture = close(cursor);
            assertThat(closeFuture).isNotDone();
        } finally {
            if (failWrite) {
                resetWriteGate.completeExceptionally(BKException.create(BKException.Code.WriteException));
            } else {
                resetWriteGate.complete(null);
            }
        }
        if (failWrite) {
            assertThat(resetFuture.handle((ignored, error) -> error).get(10, TimeUnit.SECONDS)).isNotNull();
        } else {
            resetFuture.get(10, TimeUnit.SECONDS);
        }
        closeFuture.get(10, TimeUnit.SECONDS);
        ledger.close();

        ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("cursor");
        assertThat(reopenedCursor.getMarkDeletedPosition())
                .isEqualTo(failWrite ? acknowledged : expectedMarkDeletePosition);
        reopenedLedger.close();
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testQueuedResetFailsWhenDeleteReturnsAfterShutdown(boolean cursorMissing) throws Exception {
        String name = "late-cursor-deletion";
        String path = "/managed-ledgers/" + name + "/cursor";
        CompletableFuture<Void> deleteResponse = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(invocation -> deleteResponse).when(store).delete(eq(path), any());
        ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(store, bkc);
        CompletableFuture<Void> creation = null;
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) ml.open(name, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            Position target = ledger.addEntry("first".getBytes());
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);

            // Hold creation so only the late delete response can settle the queued reset.
            creation = bkc.promiseAfter(0);
            DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
            ResetCursorCallback reset = mock(ResetCursorCallback.class);
            cursor.asyncResetCursor(target, false, reset);
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.SwitchingLedger);
            ledger.asyncDeleteCursor(cursor.getName(), delete, target);
            verify(store, timeout(5000)).delete(eq(path), any());
            ml.setShutdownLedgerCloseTimeoutMillis(100);
            ml.shutdown();

            if (cursorMissing) {
                deleteResponse.completeExceptionally(new MetadataStoreException.NotFoundException());
            } else {
                deleteResponse.complete(null);
            }
            verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(target));
            verify(delete, timeout(5000)).deleteCursorComplete(target);
            verifyNoMoreInteractions(reset, delete);
        } finally {
            deleteResponse.complete(null);
            if (creation != null) {
                creation.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
            }
            if (!ml.getScheduledExecutor().isShutdown()) {
                ml.shutdown();
            }
        }
    }

    @Test(timeOut = 30000)
    public void testCloseDuringDeleteAfterCursorLedgerWorkerShutdown() throws Exception {
        @Cleanup("shutdownNow")
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("cursor-worker").build();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = factoryWithWorker(worker);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ml.open("late-seed-after-delete", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Set<Long> before = new HashSet<>(bkc.getLedgers());
        CompletableFuture<Void> seed = bkc.addEntryResponseGate();
        CompletableFuture<Void> closing;
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        try {
            cursor.asyncResetCursor(first, false, reset);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> bkc.getLedgerMap().values().stream()
                    .anyMatch(lh -> !before.contains(lh.getId()) && lh.getLength() > 0));
            closing = close(cursor);
            ledger.deleteCursor(cursor.getName());
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
            worker.shutdown();
        } finally {
            seed.complete(null);
        }
        closing.get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() ->
                assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(before));
        verifyNoMoreInteractions(reset);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testCursorDeletionFinishesBeforeLedgerPublication(boolean deleteFails) throws Exception {
        String name = "delete-before-publication";
        FaultInjectionMetadataStore store = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(store, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore metaStore, String ledgerName,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return super.createManagedLedger(bk, spy(metaStore), ledgerName, config, ownershipChecker);
            }
        };
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ml.open(name, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Set<Long> before = new HashSet<>(bkc.getLedgers());
        // During shutdown the DELETE callback can run as soon as the PUT releases it, before the
        // successful PUT callback installs the ledger. Deliver the DELETE result inline to fix that order.
        doAnswer(invocation -> {
            MetaStoreCallback<Void> callback = invocation.getArgument(2);
            if (deleteFails) {
                callback.operationFailed(new MetaStoreException("delete failed"));
            } else {
                callback.operationComplete(null, null);
            }
            return null;
        }).doCallRealMethod().when(ledger.getStore()).asyncRemoveCursor(eq(name), eq("cursor"), any());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        holdNextCursorPut(store, metadataStore, "/managed-ledgers/" + name + "/cursor", started, release);
        DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        CompletableFuture<Void> closing;
        try {
            cursor.asyncResetCursor(first, false, reset);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            closing = close(cursor);
            ledger.asyncDeleteCursor(cursor.getName(), delete, first);
        } finally {
            release.complete(null);
        }
        closing.get(5, TimeUnit.SECONDS);
        verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
        if (deleteFails) {
            verify(delete).deleteCursorFailed(any(MetaStoreException.class), eq(first));
            long referenced = readCursorInfo(ledger, cursor).getCursorsLedgerId();
            assertThat(cursor.getCursorLedger()).isEqualTo(referenced);
            assertThat(bkc.getLedgers()).contains(referenced);
            ledger.deleteCursor(cursor.getName());
        } else {
            verify(delete).deleteCursorComplete(first);
            assertThat(cursor.getCursorLedger()).isEqualTo(-1);
        }
        Awaitility.await().untilAsserted(() ->
                assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(before));
        verifyNoMoreInteractions(reset, delete);
    }

    @Test(timeOut = 30000)
    public void testCursorPublicationReturnsAfterFactoryShutdown() throws Exception {
        String name = "late-publication";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(store, bkc);
        CompletableFuture<Void> release = new CompletableFuture<>();
        try {
            ManagedLedger ledger = ml.open(name, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            Position target = ledger.addEntry("first".getBytes());
            ledger.addEntry("second".getBytes());

            // Delay only the response. Both the write and the subsequent verification read use the real store.
            CompletableFuture<Void> written = new CompletableFuture<>();
            doAnswer(invocation -> {
                byte[] data = invocation.getArgument(1);
                Optional<Long> version = invocation.getArgument(2);
                Set<Option> options = invocation.getArgument(3);
                return metadataStore.put(path, data, version, options).thenCompose(stat -> {
                    written.complete(null);
                    return release.thenApply(__ -> stat);
                });
            }).when(store).put(eq(path), any(byte[].class), any(), anySet());

            ResetCursorCallback reset = mock(ResetCursorCallback.class);
            cursor.asyncResetCursor(target, false, reset);
            written.get(5, TimeUnit.SECONDS);
            ml.setShutdownLedgerCloseTimeoutMillis(100);
            ml.shutdown();
            release.complete(null);

            verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(target));
            verifyNoMoreInteractions(reset);
        } finally {
            release.complete(null);
            if (!ml.getScheduledExecutor().isShutdown()) {
                ml.shutdown();
            }
        }
    }

    @Test(timeOut = 30000)
    public void testResetSubmittedAfterWorkerShutdown() throws Exception {
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("cursor-worker").build();
        PulsarMockBookKeeper client = new PulsarMockBookKeeper(worker);
        try {
            ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(metadataStore, client);
            ManagedCursorImpl cursor;
            Position first;
            try {
                ManagedLedger ledger = ml.open("reset-after-shutdown", defaultConfig());
                cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
                first = ledger.addEntry("first".getBytes());
            } finally {
                ml.shutdown();
            }
            worker.shutdown();

            ResetCursorCallback reset = mock(ResetCursorCallback.class);
            cursor.asyncResetCursor(first, false, reset);
            verify(reset).resetFailed(any(ManagedLedgerException.class), eq(first));
            verifyNoMoreInteractions(reset);
        } finally {
            client.shutdown();
            worker.shutdownNow();
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testResetWhenExecutorRejectsCursorLedgerCreationResult(boolean creationTimesOut) throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("reject-cursor-create", defaultConfig()));
        ThreadBoundExecutor executor = ledger.getExecutor();
        ThreadBoundExecutor rejecting = mock(ThreadBoundExecutor.class);
        doThrow(new RejectedExecutionException()).when(rejecting).execute(any(Runnable.class));
        AtomicBoolean rejectNext = new AtomicBoolean();
        doAnswer(invocation -> rejectNext.getAndSet(false) ? rejecting : executor).when(ledger).getExecutor();
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Set<Long> ledgersBeforeCreate = new HashSet<>(bkc.getLedgers());
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        try {
            // Admit the reset and start ledger creation before rejecting just the worker's completion task.
            cursor.asyncResetCursor(first, false, reset);
            CompletableFuture.runAsync(() -> { }, executor).get(5, TimeUnit.SECONDS);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.SwitchingLedger);
            rejectNext.set(true);
            if (creationTimesOut) {
                createGate.completeExceptionally(BKException.create(BKException.Code.TimeoutException));
            } else {
                createGate.complete(null);
            }

            verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
            verify(rejecting).execute(any(Runnable.class));
            if (!creationTimesOut) {
                ArgumentCaptor<LedgerHandle> created = ArgumentCaptor.forClass(LedgerHandle.class);
                verify(ledger).checkAndCompleteLedgerOpTask(eq(BKException.Code.OK), created.capture(), any());
                Awaitility.await().untilAsserted(() -> {
                    assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(ledgersBeforeCreate);
                    assertThat(created.getValue().getLedgerMetadata().isClosed()).isTrue();
                });
            }
            resetCursor(cursor, second).get(5, TimeUnit.SECONDS);
            assertThat(cursor.getReadPosition()).isEqualTo(second);
            verifyNoMoreInteractions(reset);
        } finally {
            createGate.complete(null);
            ledger.deleteCursor(cursor.getName());
            ledger.close();
        }
    }

    private ManagedLedgerFactoryImpl factoryWithWorker(OrderedExecutor worker) throws Exception {
        // Stop the managed ledger's worker independently of the mock BookKeeper delivering the create result.
        BookKeeper client = spy(bkc);
        doReturn(worker).when(client).getMainWorkerPool();
        ManagedLedgerFactoryImpl ml = new ManagedLedgerFactoryImpl(metadataStore, client);
        ml.setShutdownLedgerCloseTimeoutMillis(200);
        return ml;
    }

    private enum ResetOutcome {
        LEDGER, METADATA, FAILURE
    }

    @DataProvider
    public Object[][] delayedAcks() {
        return new Object[][] {
                {false, false, ResetOutcome.LEDGER}, {false, true, ResetOutcome.LEDGER},
                {true, false, ResetOutcome.LEDGER}, {true, true, ResetOutcome.LEDGER},
                {false, false, ResetOutcome.METADATA}, {false, true, ResetOutcome.METADATA},
                {true, false, ResetOutcome.METADATA}, {true, true, ResetOutcome.METADATA},
                {false, false, ResetOutcome.FAILURE}, {false, true, ResetOutcome.FAILURE},
                {true, false, ResetOutcome.FAILURE}, {true, true, ResetOutcome.FAILURE}
        };
    }

    @Test(dataProvider = "delayedAcks", timeOut = 30000)
    public void testDelayedAckDuringReset(boolean cumulative, boolean pendingRead, ResetOutcome outcome)
            throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("delayed-ack-before-reset",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(third);
        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        MarkDeleteCallback mark = mock(MarkDeleteCallback.class);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        CompletableFuture<Void> resetGate = bkc.promiseAfter(0);
        boolean readStarted = false;
        try {
            CompletableFuture<Void> submitted;
            synchronized (cursor.pendingMarkDeleteOps) {
                // Let the ACK compute its position but submit the reset before the ACK can publish it.
                submitted = CompletableFuture.runAsync(() -> {
                    if (cumulative) {
                        cursor.asyncMarkDelete(fourth, mark, fourth);
                    } else {
                        cursor.asyncDelete(fourth, ack, fourth);
                    }
                }, cachedExecutor);
                Awaitility.await().atMost(5, TimeUnit.SECONDS)
                        .until(() -> fourth.equals(cursor.getMarkDeletedPosition()));
                cursor.internalResetCursor(second, reset);
                assertThat(cursor.lastMarkDeleteEntry.resetsCursor).isTrue();
                if (pendingRead) {
                    cursor.readOperationStarted();
                    readStarted = true;
                }
            }
            submitted.get(5, TimeUnit.SECONDS);
            if (outcome == ResetOutcome.FAILURE) {
                metadataStore.failConditional(new MetadataStoreException("injected reset fallback failure"),
                        (op, path) -> op == OperationType.PUT
                                && path.equals("/managed-ledgers/" + ledger.getName() + "/" + cursor.getName()));
            }
            if (outcome == ResetOutcome.LEDGER) {
                resetGate.complete(null);
            } else {
                resetGate.completeExceptionally(BKException.create(BKException.Code.WriteException));
            }
            if (outcome == ResetOutcome.FAILURE) {
                verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
            } else {
                verify(reset, timeout(5000)).resetComplete(second);
            }
        } finally {
            resetGate.complete(null);
            if (readStarted) {
                cursor.readOperationCompleted();
            }
        }
        if (cumulative) {
            verify(mark, timeout(5000)).markDeleteComplete(fourth);
        } else {
            verify(ack, timeout(5000)).deleteComplete(fourth);
        }
        verifyNoMoreInteractions(reset, ack, mark);
        if (outcome == ResetOutcome.METADATA) {
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
        }
        Position expected = outcome == ResetOutcome.FAILURE ? fourth : first;
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(expected);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(expected);

        // Check the stored checkpoint before close can mask an obsolete write.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig())
                .openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(expected);
        assertThat(recovered.isMessageDeleted(fourth)).isEqualTo(outcome == ResetOutcome.FAILURE);
    }

    @Test(timeOut = 30000)
    public void testCompactionAckWaitsForPersistenceDespiteThrottling() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("compaction-ack-throttle", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("__compaction");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first, Map.of("CompactedTopicLedger", 111L));

        long previousEntry = cursor.getCursorLedgerLastEntry();
        CompletableFuture<Void> gate = bkc.addEntryResponseGate();
        CompletableFuture<Void> ack;
        try {
            ack = ManagedLedgerUtils.markDelete(cursor, second, Map.of("CompactedTopicLedger", 222L));
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ack.isDone() || cursor.getCursorLedgerLastEntry() > previousEntry);
            assertThat(ack).as("the compactor can delete the previous ledger on success").isNotDone();
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        } finally {
            gate.complete(null);
        }
        ack.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);
    }

    @DataProvider
    public Object[][] compactionSeeks() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "compactionSeeks", timeOut = 30000)
    public void testCompactionSeekBeforeAckAdmission(boolean pendingRead, boolean throttled) throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("compaction-seek-before-ack",
                defaultConfig().setThrottleMarkDelete(throttled ? 0.001 : 0)));
        doAnswer(inv -> spy((ManagedCursorImpl) inv.callRealMethod())).when(ledger)
                .createCursor(any(), eq("__compaction"));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("__compaction");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("unread".getBytes());
        Map<String, Long> prior = Map.of("CompactedTopicLedger", 111L);
        Map<String, Long> next = Map.of("CompactedTopicLedger", 222L);
        cursor.markDelete(first, prior);

        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        // Seek after the ACK advances the live position, before its new ledger ID reaches the queue.
        doAnswer(inv -> {
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            assertThat(cursor.getProperties()).isEqualTo(prior);
            cursor.internalResetCursor(first, reset);
            if (!pendingRead) {
                verify(reset, timeout(5000)).resetComplete(first);
            }
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), eq(next), any(), any(), isNull());
        if (pendingRead) {
            cursor.readOperationStarted();
        }
        CompletableFuture<Void> ack;
        try {
            ack = ManagedLedgerUtils.markDelete(cursor, second, next);
            if (pendingRead) {
                assertThat(ack).isNotDone();
                verifyNoMoreInteractions(reset);
            }
        } finally {
            if (pendingRead) {
                cursor.readOperationCompleted();
            }
        }
        ack.get(5, TimeUnit.SECONDS);
        verify(reset, timeout(5000)).resetComplete(first);
        verifyNoMoreInteractions(reset);
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(second);
        assertThat(recovered.getProperties()).isEqualTo(next);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testFailedResetKeepsNewerAckProperties(boolean throttled) throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "failed-reset-ack-properties",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);

        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        CountDownLatch computed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(inv -> {
            computed.countDown();
            assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());
        if (throttled) {
            cursor.setThrottleMarkDelete(0.001);
        }
        CompletableFuture<Void> lower = CompletableFuture.runAsync(
                () -> cursor.asyncMarkDelete(second, Map.of("ack", 2L), ack, second), cachedExecutor);
        Map<String, Long> accepted = Map.of("ack", 3L);
        CompletableFuture<Void> gate = null;
        try {
            assertThat(computed.await(5, TimeUnit.SECONDS)).isTrue();
            cursor.markDelete(third, accepted);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(throttled ? first : third);
            assertThat(cursor.getProperties()).isEqualTo(accepted);
            cursor.setThrottleMarkDelete(0);

            // Both ACKs passed validation. Queue the lower one first while the reset is writing.
            gate = bkc.promiseAfter(0);
            doAnswer(inv -> {
                cursor.internalResetCursor(second, reset);
                assertThat(cursor.lastMarkDeleteEntry.resetsCursor).isTrue();
                release.countDown();
                lower.get(5, TimeUnit.SECONDS);
                return inv.callRealMethod();
            }).when(cursor).internalAsyncMarkDelete(eq(fourth), isNull(), eq(ack), any(), isNull());
            cursor.asyncMarkDelete(fourth, null, ack, fourth);
            verifyNoMoreInteractions(ack, reset);
            metadataStore.failConditional(new MetadataStoreException("reset metadata failure"),
                    (op, path) -> op == OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledger.getName() + "/" + cursor.getName()));
        } finally {
            release.countDown();
            if (gate != null) {
                gate.completeExceptionally(BKException.create(BKException.Code.WriteException));
            }
        }
        verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        verify(ack, timeout(5000)).markDeleteComplete(second);
        verify(ack, timeout(5000)).markDeleteComplete(fourth);
        verifyNoMoreInteractions(ack, reset);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(fourth);
        assertThat(recovered.getProperties()).isEqualTo(accepted);
    }

    @Test(timeOut = 30000)
    public void testIndividualAckCannotRestorePositionWhileResetIsBeingPersisted() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ack-before-reset-alignment",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        cursor.markDelete(third);
        CompletableFuture<Void> resetGate = bkc.addEntryResponseGate();
        CompletableFuture<Void> reset = resetCursor(cursor, second);
        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> first.equals(cursor.inProgressMarkDeletePersistPosition)
                            && cursor.lastMarkDeleteEntry.resetsCursor);
            // A write based on the old third entry must not advance the reset checkpoint to fourth.
            cursor.readOperationStarted();
            try {
                cursor.asyncDelete(fourth, ack, fourth);
                resetGate.complete(null);
                reset.get(5, TimeUnit.SECONDS);
            } finally {
                cursor.readOperationCompleted();
            }
        } finally {
            resetGate.complete(null);
        }
        verify(ack, timeout(5000)).deleteFailed(any(ManagedLedgerException.CursorResetInProgressException.class),
                eq(fourth));
        verifyNoMoreInteractions(ack);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.getReadPosition()).isEqualTo(second);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testIndividualAckDuringResetMetadataFallback(boolean stopWorker) throws Exception {
        @Cleanup("shutdownNow")
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("reset-worker").build();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = factoryWithWorker(worker);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2).setThrottleMarkDelete(0);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        // Schedule the trim across ledgers without letting a data-ledger deletion consume the creation gate.
        config.setRetentionTime(1, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(5);
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) ml.open("individual-ack-during-reset", config));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        Position fifth = ledger.addEntry("fifth".getBytes());
        cursor.markDelete(first);
        assertThat(ledger.getCursors().getSlowestCursorPosition().getLedgerId()).isLessThan(third.getLedgerId());

        // The reset has aligned the cursor but has not yet notified its caller. Leave the fourth entry unread
        // so the individual ACK cannot fall back to the metadata store if its ledger creation fails.
        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        AtomicBoolean trimRejected = new AtomicBoolean();
        doAnswer(invocation -> {
            cursor.asyncDelete(fifth, ack, fifth);
            if (stopWorker) {
                worker.shutdown();
            }
            try {
                return invocation.callRealMethod();
            } catch (RejectedExecutionException rejected) {
                trimRejected.set(true);
                throw rejected;
            }
        }).doCallRealMethod().when(ledger).onCursorMarkDeletePositionUpdated(cursor, third);

        // Fail the reset write and hold the next ledger creation until the reset has completed.
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        try {
            cursor.asyncResetCursor(fourth, false, reset);
            verify(reset, timeout(5000)).resetComplete(fourth);
            assertThat(trimRejected.get()).isEqualTo(stopWorker);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.SwitchingLedger);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third);
            assertCursorInfoPosition(readCursorInfo(ledger, cursor), third);
        } finally {
            createGate.complete(null);
        }
        if (stopWorker) {
            verify(ack, timeout(5000)).deleteFailed(any(ManagedLedgerException.class), eq(fifth));
        } else {
            verify(ack, timeout(5000)).deleteComplete(fifth);
        }
        verifyNoMoreInteractions(reset, ack);
    }

    @Test(timeOut = 30000)
    public void testCloseBetweenAckValidationAndAdmission() throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "close-before-admission",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);

        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        AsyncCallbacks.CloseCallback close = mock(AsyncCallbacks.CloseCallback.class);
        // Hold the ledger switch so close has started but cannot finish before ACK admission.
        doAnswer(inv -> {
            cursor.startCreatingNewMetadataLedger();
            cursor.asyncClose(close, first);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());
        CompletableFuture<Void> gate = bkc.addEntryResponseGate();
        try {
            cursor.asyncMarkDelete(second, ack, second);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.Closing);
            verify(ack).markDeleteFailed(any(ManagedLedgerException.CursorAlreadyClosedException.class), eq(second));
        } finally {
            gate.complete(null);
        }
        verify(close, timeout(5000)).closeComplete(first);
        verifyNoMoreInteractions(ack, close);
    }

    @Test(timeOut = 30000)
    public void testQueuedAcksShareTheOutcomeOfAHigherWrite() throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "join-higher-write",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        AtomicBoolean callbackHeldLock = new AtomicBoolean();
        doAnswer(inv -> {
            if (Thread.holdsLock(cursor.pendingMarkDeleteOps)) {
                callbackHeldLock.set(true);
            }
            return null;
        }).when(ack).markDeleteComplete(any());
        // Admit two already validated ACKs behind a read, after the higher write has started.
        doAnswer(inv -> {
            cursor.asyncMarkDelete(third, ack, third);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());
        doAnswer(inv -> {
            cursor.asyncMarkDelete(fourth, ack, fourth);
            cursor.readOperationStarted();
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(third), any(), eq(ack), any(), isNull());

        CompletableFuture<Void> gate = bkc.addEntryResponseGate();
        try {
            cursor.asyncMarkDelete(second, ack, second);
            cursor.readOperationCompleted();
            verifyNoMoreInteractions(ack);
        } finally {
            gate.complete(null);
        }
        verify(ack, timeout(5000)).markDeleteComplete(fourth);
        verify(ack, timeout(5000)).markDeleteComplete(third);
        verify(ack, timeout(5000)).markDeleteComplete(second);
        verifyNoMoreInteractions(ack);
        assertThat(callbackHeldLock).isFalse();
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(fourth);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void testCloseAfterSkippingCoveredAckOnLedgerCreationFailure(boolean stopWorker) throws Exception {
        @Cleanup("shutdownNow")
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("ack-worker").build();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = factoryWithWorker(worker);
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(ml, "skip-covered-ack",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);

        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        CompletableFuture<Boolean> callbackHeldLock = new CompletableFuture<>();
        doAnswer(invocation -> {
            callbackHeldLock.complete(Thread.holdsLock(cursor.pendingMarkDeleteOps));
            return null;
        }).when(ack).markDeleteComplete(second);
        // The older ACK passed validation. Persist the newer ACK and start switching ledgers before the
        // older ACK enters the queue, so draining the queue must skip its already covered position.
        doAnswer(invocation -> {
            cursor.markDelete(third, Map.of("ack", 3L));
            cursor.startCreatingNewMetadataLedger();
            return invocation.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());

        CompletableFuture<Void> createGate = bkc.promiseAfter(1);
        try {
            cursor.asyncMarkDelete(second, Map.of("ack", 2L), ack, second);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third);
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps).hasSize(1);
            }
            if (stopWorker) {
                worker.shutdown();
            }
        } finally {
            createGate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        }
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.state == ManagedCursorImpl.State.NoLedger);
        AsyncCallbacks.CloseCallback close = mock(AsyncCallbacks.CloseCallback.class);
        cursor.asyncClose(close, third);
        verify(ack, timeout(5000)).markDeleteComplete(second);
        assertThat(callbackHeldLock.get(5, TimeUnit.SECONDS)).isFalse();
        verify(close, timeout(5000)).closeComplete(third);
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), third);
        verifyNoMoreInteractions(ack, close);
    }

    @DataProvider
    public static Object[][] cacheEvictionModes() {
        return new Object[][] {{true, false}, {false, false}, {false, true}};
    }

    @Test(dataProvider = "cacheEvictionModes", timeOut = 30000)
    public void testLatestResetPersistsAcrossLedgersAfterWorkerShutdown(boolean evictByReadCount,
                                                                       boolean evictByMarkDelete) throws Exception {
        @Cleanup("shutdownNow")
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("reset-worker").build();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl ml = factoryWithWorker(worker);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2);
        config.setCacheEvictionByExpectedReadCount(evictByReadCount);
        config.setCacheEvictionByMarkDeletedPosition(evictByMarkDelete);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ml.open("latest-after-worker-shutdown", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        cursor.setActive();
        ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        Position last = ledger.addEntry("last".getBytes());
        assertThat(ledger.getCursors().getSlowestCursorPosition().getLedgerId()).isLessThan(last.getLedgerId());
        if (!evictByReadCount) {
            assertThat(ledger.entryCache.getSize()).isPositive();
        }

        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        try {
            cursor.asyncResetCursor(PositionFactory.LATEST, false, reset);
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.SwitchingLedger);
            worker.shutdown();
        } finally {
            createGate.completeExceptionally(BKException.create(BKException.Code.TimeoutException));
        }
        // A rejected trim must not turn the committed metadata fallback into a failed reset.
        verify(reset, timeout(5000)).resetComplete(last.getNext());
        assertCursorInfoPosition(readCursorInfo(ledger, cursor), last);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(last);
        assertThat(ledger.getCursors().getSlowestCursorPosition()).isEqualTo(last);
        assertThat(cursor.getReadPosition()).isEqualTo(last.getNext());
        verifyNoMoreInteractions(reset);
    }

    @Test(timeOut = 30000)
    public void testResetWhenCursorLedgerTimeoutRegistrationIsRejected() throws Exception {
        OrderedScheduler scheduler = spy(factory.getScheduledExecutor());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl testFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduler, name, ownershipChecker);
            }
        };
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) testFactory.open("reset-rejected-timeout", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Set<Long> originalLedgers = new HashSet<>(bkc.getLedgers());
        doThrow(new RejectedExecutionException()).doCallRealMethod()
                .when(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        try {
            cursor.asyncResetCursor(first, false, reset);
            verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
            assertThat(cursor.state).isEqualTo(ManagedCursorImpl.State.NoLedger);
            assertLateLedgerDeleted(createGate, originalLedgers);
            resetCursor(cursor, first).get(5, TimeUnit.SECONDS);
            verifyNoMoreInteractions(reset);
        } finally {
            createGate.complete(null);
            ledger.deleteCursor(cursor.getName());
        }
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
        assertLateLedgerDeleted(createGate, ledgersBeforeCreate);
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(-1);
        ledger.close();
    }

    private void assertLateLedgerDeleted(CompletableFuture<Void> createGate, Set<Long> ledgersBeforeCreate) {
        // Observe the late ledger before allowing cleanup so a never-completed creation cannot pass.
        CompletableFuture<Void> cleanupGate = bkc.promiseAfter(0);
        LedgerHandle created;
        createGate.complete(null);
        try {
            Awaitility.await().until(() -> bkc.getLedgers().size() > ledgersBeforeCreate.size());
            created = bkc.getLedgerMap().values().stream()
                    .filter(handle -> !ledgersBeforeCreate.contains(handle.getId())).findFirst().orElseThrow();
        } finally {
            cleanupGate.complete(null);
        }
        Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers()).containsExactlyInAnyOrderElementsOf(
                ledgersBeforeCreate));
        assertThat(created.getLedgerMetadata().isClosed()).isTrue();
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

    static ManagedLedgerImpl openWithOwnershipCheck(ManagedLedgerFactoryImpl factory, String ledgerName,
            ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) throws Exception {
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
        }, ownershipChecker, null);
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

    static CompletableFuture<Void> markDelete(ManagedCursor cursor, Position position) {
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

    static CompletableFuture<Void> close(ManagedCursor cursor) {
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

    static CompletableFuture<Void> resetCursor(ManagedCursor cursor, Position position) {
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

    static ManagedCursorInfo readCursorInfo(ManagedLedgerImpl ledger, ManagedCursor cursor) throws Exception {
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

    // Intercept just the next write. A cursor recreated under the same path must be free to write immediately.
    static void holdNextCursorPut(FaultInjectionMetadataStore store, FaultInjectionMetadataStore metadataStore,
                                  String path, CountDownLatch started, CompletableFuture<Void> release) {
        doAnswer(inv -> {
            Set<Option> options = inv.getArgument(3);
            started.countDown();
            return release.thenCompose(__ -> metadataStore.put(path, inv.getArgument(1), inv.getArgument(2), options));
        }).doCallRealMethod().when(store).put(eq(path), any(byte[].class), any(), anySet());
    }

    static ManagedLedgerImpl openLedgerWithCursorSpy(ManagedLedgerFactoryImpl factory, String name,
                                                     ManagedLedgerConfig config) throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(name, config));
        doAnswer(inv -> spy((ManagedCursorImpl) inv.callRealMethod())).when(ledger).createCursor(any(), eq("cursor"));
        return ledger;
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
