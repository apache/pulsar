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
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorCheckpointTest extends MockedBookKeeperTestCase {

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        // Only the explicit flushes in these tests may repair a checkpoint before recovery.
        config.setCursorPositionFlushSeconds(3600);
    }

    @Test(timeOut = 30000)
    public void closeAfterNameReuseMustLeaveReplacementUntouched() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("tenant/review/persistent/reopen",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl old = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        old.markDelete(first);
        long lac = old.cursorLedger.getLastAddConfirmed();
        CompletableFuture<Void> gate = bkc.addEntryResponseGate();
        CompletableFuture<Void> reset = resetCursor(old, third);
        CompletableFuture<Void> closing;
        ManagedCursorImpl replacement;
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> old.cursorLedger.getLastAddConfirmed() > lac);
            closing = close(old);
            ledger.deleteCursor(old.getName());
            replacement = (ManagedCursorImpl) ledger.openCursor("cursor");
            replacement.putCursorProperty("marker", "new").get(5, TimeUnit.SECONDS);
            assertThat(replacement.getMarkDeletedPosition()).isEqualTo(fourth);
            assertThat(readCursorInfo(ledger, replacement).getMarkDeleteEntryId()).isEqualTo(fourth.getEntryId());
        } finally {
            gate.complete(null);
        }
        reset.get(5, TimeUnit.SECONDS);
        closing.get(5, TimeUnit.SECONDS);
        assertThat(ledger.getCursors().getSlowestCursorPosition()).isEqualTo(fourth);
        assertThat(replacement.getCursorProperties()).isEqualTo(Map.of("marker", "new"));
        ManagedCursorInfo info = readCursorInfo(ledger, replacement);
        assertThat(info.getMarkDeleteLedgerId()).isEqualTo(fourth.getLedgerId());
        assertThat(info.getMarkDeleteEntryId()).as("replacement position").isEqualTo(fourth.getEntryId());
        assertThat(info.getCursorPropertiesCount()).isEqualTo(1);
        assertThat(info.getCursorPropertyAt(0).getName()).isEqualTo("marker");
        assertThat(info.getCursorPropertyAt(0).getValue()).isEqualTo("new");
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void concurrentDeletesWaitForSubmittedCloseWrite(boolean failWrite) throws Exception {
        String name = "tenant/review/persistent/delete-during-close";
        String path = "/managed-ledgers/" + name + "/cursor";
        AtomicBoolean interceptClose = new AtomicBoolean();
        CountDownLatch putStarted = new CountDownLatch(1);
        CompletableFuture<Void> releasePut = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptClose.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> version = invocation.getArgument(2);
            Set<Option> options = invocation.getArgument(3);
            putStarted.countDown();
            return releasePut.thenCompose(__ -> metadataStore.put(path, value, version, options));
        }).when(store).put(eq(path), any(byte[].class), any(), anySet());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position last = ledger.addEntry("unread".getBytes());
        DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
        try {
            interceptClose.set(true);
            CompletableFuture<Void> closing = close(cursor);
            assertThat(putStarted.await(5, TimeUnit.SECONDS)).isTrue();
            ledger.asyncDeleteCursor(cursor.getName(), delete, 1);
            ledger.asyncDeleteCursor(cursor.getName(), delete, 2);
            verify(store, never()).delete(eq(path), any());
            verifyNoInteractions(delete);
            assertThat(closing).isNotDone();

            if (failWrite) {
                releasePut.completeExceptionally(new MetadataStoreException("close write failed"));
                assertThat(closing.handle((__, error) -> error).get(5, TimeUnit.SECONDS))
                        .isInstanceOf(MetaStoreException.class);
            } else {
                releasePut.complete(null);
                closing.get(5, TimeUnit.SECONDS);
            }
            verify(delete, timeout(5000)).deleteCursorComplete(1);
            verify(delete, timeout(5000)).deleteCursorComplete(2);
            verifyNoMoreInteractions(delete);
            verify(store).delete(eq(path), any());

            ManagedCursorImpl replacement = (ManagedCursorImpl) ledger.openCursor(cursor.getName());
            assertThat(replacement).isNotSameAs(cursor);
            assertThat(replacement.getMarkDeletedPosition()).isEqualTo(last);
            ManagedCursorInfo info = readCursorInfo(ledger, replacement);
            assertThat(info.getMarkDeleteLedgerId()).isEqualTo(last.getLedgerId());
            assertThat(info.getMarkDeleteEntryId()).isEqualTo(last.getEntryId());
        } finally {
            releasePut.complete(null);
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void flushCannotOverwriteQueuedPropertiesAtSamePosition(boolean throttle) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("tenant/review/persistent/flush",
                defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first, Map.of("ack", 1L));
        cursor.markDelete(first, Map.of("ack", 2L));
        assertThat(cursor.isDirty()).isTrue();
        cursor.setThrottleMarkDelete(0);
        if (throttle) {
            // The queued ACK will consume the only permit before flush.
            cursor.setThrottleMarkDelete(0.001);
        }
        MarkDeleteCallback latest = mock(MarkDeleteCallback.class);
        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(first, Map.of("ack", 3L), latest, first);
            cursor.flush();
        } finally {
            cursor.readOperationCompleted();
        }
        verify(latest, timeout(5000)).markDeleteComplete(first);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 3L));
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void olderFallbackPreservesBatchIndexes(boolean packed) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setPersistIndividualAckAsLongArray(packed);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("tenant/review/persistent/batch", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        cursor.markDelete(first);
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[] {6L}));
        cursor.delete(fourth);
        ledger.addEntry("fifth".getBytes());
        Position sixth = ledger.addEntry("sixth".getBytes());
        cursor.delete(sixth);
        assertThat(cursor.getBatchPositionAckSet(second)).containsExactly(6L);
        PositionInfo stored = new PositionInfo();
        long index = cursor.cursorLedger.getLastAddConfirmed();
        stored.parseFrom(cursor.cursorLedger.readEntries(index, index).nextElement().getEntry());
        assertThat(stored.getIndividualDeletedMessageRangesCount()).isEqualTo(packed ? 1 : 0);
        assertThat(stored.getIndividualDeletedMessagesCount()).isEqualTo(packed ? 0 : 2);
        assertThat(stored.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(1);
        assertThat(stored.getBatchedEntryDeletionIndexInfoAt(0).getDeleteSetAt(0)).isEqualTo(6L);
        cursor.setThrottleMarkDelete(0.001);
        CompletableFuture<Void> gate = bkc.promiseAfter(0);
        CompletableFuture<Void> write;
        try {
            write = markDelete(cursor, first);
            cursor.delete(second);
            assertThat(cursor.isDirty()).isTrue();
            assertThat(write).isNotDone();
        } finally {
            gate.completeExceptionally(BKException.create(BKException.Code.WriteException));
        }
        write.get(5, TimeUnit.SECONDS);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.isMessageDeleted(fourth)).isTrue();
        assertThat(recovered.isMessageDeleted(sixth)).isTrue();
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.getBatchPositionAckSet(second)).as("durable partial batch ACK").containsExactly(6L);
    }

    @Test(timeOut = 30000)
    public void failedQueuedResetMustNotLoseAcknowledgedBatchIndexes() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("batch-before-failed-reset", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("batch".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[] {6L}));
        assertThat(cursor.getBatchPositionAckSet(second)).containsExactly(6L);

        CompletableFuture<Void> gate = bkc.promiseAfter(0);
        ResetCursorCallback reset = mock(ResetCursorCallback.class);
        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        try {
            cursor.startCreatingNewMetadataLedger();
            cursor.asyncDelete(second, ack, second);
            cursor.internalResetCursor(second, reset);
        } finally {
            gate.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        }
        verify(reset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        verify(ack, timeout(5000)).deleteFailed(any(ManagedLedgerException.class), eq(second));
        assertThat(cursor.isDirty()).isTrue();
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.state == ManagedCursorImpl.State.Open
                && cursor.inProgressMarkDeletePersistPosition == null);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        if (!recovered.isMessageDeleted(second)) {
            assertThat(recovered.getBatchPositionAckSet(second)).as("previously persisted indexes").containsExactly(6L);
        }
    }

    @Test(timeOut = 30000)
    public void closeMustRetainBatchIndexesWhenWholeEntryAckIsWaitingForRead() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(1);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-with-pending-batch", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("batch".getBytes());
        ledger.addEntry("unread".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        cursor.markDelete(first);
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[] {6L}));
        cursor.delete(fourth);

        AsyncCallbacks.DeleteCallback ack = mock(AsyncCallbacks.DeleteCallback.class);
        cursor.readOperationStarted();
        try {
            cursor.asyncDelete(second, ack, second);
            close(cursor).get(5, TimeUnit.SECONDS);
            verify(ack).deleteFailed(any(ManagedLedgerException.class), eq(second));
        } finally {
            cursor.readOperationCompleted();
        }
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.isMessageDeleted(fourth)).isTrue();
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.getBatchPositionAckSet(second)).containsExactly(6L);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void delayedLowerAckCannotSupersedeQueuedHigherAck(boolean individual) throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("delayed-lower-ack",
                defaultConfig().setThrottleMarkDelete(0)));
        doAnswer(inv -> spy((ManagedCursorImpl) inv.callRealMethod())).when(ledger).createCursor(any(), eq("cursor"));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        doAnswer(inv -> {
            cursor.asyncMarkDelete(third, Map.of("ack", 3L), ack, third);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());

        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(second, Map.of("ack", 2L), ack, second);
            if (individual) {
                cursor.asyncDelete(fourth, mock(AsyncCallbacks.DeleteCallback.class), fourth);
            }
        } finally {
            cursor.readOperationCompleted();
        }
        verify(ack, timeout(5000)).markDeleteComplete(third);
        verify(ack, timeout(5000)).markDeleteComplete(second);
        verifyNoMoreInteractions(ack);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(individual ? fourth : third);
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 3L));
    }

    @Test(timeOut = 30000)
    public void twoResetsMustNotHideTheCurrentAck() throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("tenant/review/persistent/two-resets",
                defaultConfig().setThrottleMarkDelete(0)));
        doAnswer(inv -> spy((ManagedCursorImpl) inv.callRealMethod())).when(ledger).createCursor(any(), eq("cursor"));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);

        MarkDeleteCallback oldAck = mock(MarkDeleteCallback.class);
        MarkDeleteCallback currentAck = mock(MarkDeleteCallback.class);
        ResetCursorCallback secondReset = mock(ResetCursorCallback.class);
        CountDownLatch oldComputed = new CountDownLatch(1);
        CountDownLatch releaseOld = new CountDownLatch(1);
        doAnswer(inv -> {
            oldComputed.countDown();
            assertThat(releaseOld.await(10, TimeUnit.SECONDS)).isTrue();
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(fourth), any(), eq(oldAck), any(), isNull());
        CompletableFuture<Void> old = CompletableFuture.runAsync(
                () -> cursor.asyncMarkDelete(fourth, oldAck, fourth), cachedExecutor);
        CompletableFuture<Void> gate = null;
        try {
            assertThat(oldComputed.await(5, TimeUnit.SECONDS)).isTrue();
            cursor.resetCursor(second);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
            gate = bkc.promiseAfter(0);
            doAnswer(inv -> {
                cursor.internalResetCursor(second, secondReset);
                return inv.callRealMethod();
            }).when(cursor).internalAsyncMarkDelete(eq(third), any(), eq(currentAck), any(), isNull());
            cursor.asyncMarkDelete(third, currentAck, third);
            releaseOld.countDown();
            old.get(5, TimeUnit.SECONDS);
            metadataStore.failConditional(new MetadataStoreException("second reset metadata failure"),
                    (op, path) -> op == OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledger.getName() + "/" + cursor.getName()));
        } finally {
            releaseOld.countDown();
            if (gate != null) {
                gate.completeExceptionally(BKException.create(BKException.Code.WriteException));
            }
        }
        verify(secondReset, timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(second));
        verify(currentAck, timeout(5000)).markDeleteComplete(third);
        verify(oldAck, timeout(5000)).markDeleteComplete(fourth);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).as("newer ACK reported success").isEqualTo(third);
    }

    @Test(timeOut = 30000)
    public void fallbackPreservesMiddleCheckpointAfterThirdAdvance() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(1);
        config.setPersistIndividualAckAsLongArray(false);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("tenant/review/persistent/ranges", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        Position fifth = ledger.addEntry("fifth".getBytes());
        Position sixth = ledger.addEntry("sixth".getBytes());
        Position seventh = ledger.addEntry("seventh".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.setThrottleMarkDelete(0.001);
        cursor.delete(third);
        cursor.markDelete(second);
        cursor.delete(fifth);
        long oldLedger = cursor.getCursorLedger();
        cursor.startCreatingNewMetadataLedger();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.state == ManagedCursorImpl.State.Open
                && cursor.getCursorLedger() != oldLedger && !bkc.getLedgers().contains(oldLedger));
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        PositionInfo seed = new PositionInfo();
        seed.parseFrom(cursor.cursorLedger.readEntries(0, 0).nextElement().getEntry());
        assertThat(seed.getEntryId()).isEqualTo(third.getEntryId());
        assertThat(seed.getIndividualDeletedMessagesCount()).isEqualTo(1);
        assertThat(seed.getIndividualDeletedMessageAt(0).getUpperEndpoint().getEntryId()).isEqualTo(fifth.getEntryId());
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.001);
        CompletableFuture<Void> gate = bkc.promiseAfter(0);
        CompletableFuture<Void> write;
        try {
            write = markDelete(cursor, third);
            cursor.markDelete(fourth);
            cursor.delete(seventh);
            cursor.markDelete(sixth);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(seventh);
            assertThat(write).isNotDone();
        } finally {
            gate.completeExceptionally(BKException.create(BKException.Code.WriteException));
        }
        write.get(5, TimeUnit.SECONDS);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(recovered.isMessageDeleted(fifth)).as("P5 was part of the published seed").isTrue();
    }

    @Test(timeOut = 30000)
    public void failedSeedMustNotPublishAnEmptyLedger() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("failed-seed", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first, Map.of("ack", 1L));
        long previous = cursor.getCursorLedger();
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        cursor.startCreatingNewMetadataLedger();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> cursor.state != ManagedCursorImpl.State.SwitchingLedger);
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId()).isEqualTo(previous);
        assertThat(bkc.getLedgers()).contains(previous);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 1L));
    }

    @Test(timeOut = 30000)
    public void throwingOwnershipCheckCannotStrandResetOrClose() throws Exception {
        CountDownLatch checking = new CountDownLatch(1);
        AtomicBoolean reject = new AtomicBoolean();
        String name = "tenant/review/persistent/ownership";
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        factory.asyncOpen(name, defaultConfig().setThrottleMarkDelete(0), new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                opened.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException failure, Object ctx) {
                opened.completeExceptionally(failure);
            }
        }, () -> {
            if (reject.compareAndSet(true, false)) {
                checking.countDown();
                throw new RejectedExecutionException("ownership checker stopped");
            }
            return CompletableFuture.completedFuture(true);
        }, null);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) opened.get(5, TimeUnit.SECONDS);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        cursor.markDelete(first);
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("conflict"),
                (op, path) -> op == OperationType.PUT && path.equals("/managed-ledgers/" + name + "/cursor"));
        reject.set(true);
        CompletableFuture<Void> reset = resetCursor(cursor, third);
        assertThat(checking.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> closing = close(cursor);
        try {
            CompletableFuture.allOf(closing.handle((v, t) -> t), reset.handle((v, t) -> t))
                    .get(5, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            throw new AssertionError("reset done=" + reset.isDone() + ", close done=" + closing.isDone(), timeout);
        }
        assertThat(reset).isCompletedExceptionally();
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
}
