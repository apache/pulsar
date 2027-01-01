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

import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.close;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.holdNextCursorPut;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.markDelete;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.openLedgerWithCursorSpy;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.readCursorInfo;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorRecheckTest extends MockedBookKeeperTestCase {

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        // Only the explicit flushes in these tests may repair a checkpoint before recovery.
        config.setCursorPositionFlushSeconds(3600);
    }

    private enum OwnerChange {
        CLOSE, FENCE, SHUTDOWN
    }

    @DataProvider
    public Object[][] ownerChanges() {
        return new Object[][] {{OwnerChange.CLOSE}, {OwnerChange.FENCE}, {OwnerChange.SHUTDOWN}};
    }

    @Test(dataProvider = "ownerChanges", timeOut = 30000)
    public void delayedPropertyReplyMustNotRemoveReplacementAfterLedgerReopen(OwnerChange change) throws Exception {
        String name = "tenant/review/persistent/delete-after-reopen";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        CountDownLatch committed = new CountDownLatch(1);
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerImpl oldLedger = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
            ManagedCursorImpl old = (ManagedCursorImpl) oldLedger.openCursor("cursor");
            CompletableFuture<Void> deleted = new CompletableFuture<>();
            // Commit the PUT before unloading. Only its response is delayed.
            doAnswer(inv -> {
                Set<Option> options = inv.getArgument(3);
                return metadataStore.put(path, inv.getArgument(1), inv.getArgument(2), options).thenCompose(stat -> {
                    committed.countDown();
                    return releaseReply.thenApply(__ -> stat);
                });
            }).doCallRealMethod().when(store).put(eq(path), any(byte[].class), any(), anySet());
            CompletableFuture<Void> write = old.putCursorProperty("marker", "old");
            assertThat(committed.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(write).isNotDone();
            oldLedger.asyncDeleteCursor("cursor", new DeleteCursorCallback() {
                @Override
                public void deleteCursorComplete(Object ctx) {
                    deleted.complete(null);
                }

                @Override
                public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                    deleted.completeExceptionally(exception);
                }
            }, null);
            if (change == OwnerChange.FENCE) {
                // A new owner can open the ledger immediately, before the old PUT returns.
                oldLedger.setFenced();
            } else if (change == OwnerChange.SHUTDOWN) {
                gatedFactory.setShutdownLedgerCloseTimeoutMillis(100);
                gatedFactory.shutdown();
            } else {
                closeLedgerWhileReplyIsHeld(oldLedger, releaseReply);
            }

            var owner = change == OwnerChange.SHUTDOWN ? factory : gatedFactory;
            ManagedLedgerImpl reopened = (ManagedLedgerImpl) owner.open(name, defaultConfig());
            assertThat(reopened).isNotSameAs(oldLedger);
            reopened.openCursor("cursor");
            reopened.deleteCursor("cursor");
            ManagedCursorImpl replacement = (ManagedCursorImpl) reopened.openCursor("cursor");
            replacement.putCursorProperty("marker", "new").get(5, TimeUnit.SECONDS);
            assertThat(readCursorInfo(reopened, replacement).getCursorPropertyAt(0).getValue()).isEqualTo("new");

            releaseReply.complete(null);
            write.handle((__, error) -> error).get(5, TimeUnit.SECONDS);
            Throwable failure = deleted.handle((__, error) -> error).get(5, TimeUnit.SECONDS);
            assertThat(metadataStore.get(path).get(5, TimeUnit.SECONDS))
                    .as("metadata of the replacement cursor after the old delete finished").isPresent();
            assertThat(readCursorInfo(reopened, replacement).getCursorPropertyAt(0).getValue()).isEqualTo("new");
            if (change == OwnerChange.SHUTDOWN) {
                assertThat(failure).isInstanceOf(MetaStoreException.class);
            } else if (change == OwnerChange.FENCE) {
                assertThat(failure).isInstanceOf(ManagedLedgerFencedException.class);
            } else {
                assertThat(failure).isNull();
            }
        } finally {
            releaseReply.complete(null);
            if (!gatedFactory.getScheduledExecutor().isShutdown()) {
                gatedFactory.shutdown();
            }
        }
    }

    @Test(timeOut = 30000)
    public void concurrentCursorClosesMustShareTheWriteFailure() throws Exception {
        String name = "tenant/review/persistent/overlapping-close";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        CompletableFuture<Stat> closeWrite = new CompletableFuture<>();
        CountDownLatch started = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            return closeWrite;
        }).when(store).put(eq(path), any(byte[].class), any(), anySet());
        try {
            CompletableFuture<Void> first = close(cursor);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> second = close(cursor);
            assertThat(first).isNotDone();
            boolean earlyCompletion = second.isDone();
            closeWrite.completeExceptionally(new MetadataStoreException("close PUT failed"));
            Throwable failure = first.handle((__, error) -> error).get(5, TimeUnit.SECONDS);
            Throwable joined = second.handle((__, error) -> error).get(5, TimeUnit.SECONDS);
            assertThat(failure).isInstanceOf(MetaStoreException.class);
            assertThat(earlyCompletion).as("second close completed before the pending PUT").isFalse();
            assertThat(joined).isInstanceOf(MetaStoreException.class);
        } finally {
            closeWrite.completeExceptionally(new MetadataStoreException("release close PUT"));
        }
    }

    @Test(timeOut = 30000)
    public void openingDuringDeleteMustNotReturnTheDeletingCursor() throws Exception {
        String name = "tenant/review/persistent/open-during-delete";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        CompletableFuture<Void> releaseDelete = new CompletableFuture<>();
        CountDownLatch deleteStarted = new CountDownLatch(1);
        doAnswer(invocation -> {
            Optional<Long> version = invocation.getArgument(1);
            deleteStarted.countDown();
            return releaseDelete.thenCompose(__ -> metadataStore.delete(path, version));
        }).when(store).delete(eq(path), any());

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
        ManagedCursorImpl old = (ManagedCursorImpl) ledger.openCursor("cursor");
        DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
        CompletableFuture<ManagedCursor> opened;
        try {
            ledger.asyncDeleteCursor("cursor", delete, null);
            assertThat(deleteStarted.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(old.state).isEqualTo(ManagedCursorImpl.State.Deleting);
            opened = ManagedLedgerUtils.openCursor(ledger, "cursor");
        } finally {
            releaseDelete.complete(null);
        }
        verify(delete, timeout(5000)).deleteCursorComplete(null);
        // Either rejecting the open or waiting for a new cursor is safe.
        ManagedCursor result = opened.handle((cursor, error) -> cursor).get(5, TimeUnit.SECONDS);
        if (result != null) {
            assertThat(result).isNotSameAs(old);
            assertThat(ledger.getCursors().get("cursor")).isSameAs(result);
        } else {
            assertThat(opened).isCompletedExceptionally();
        }
    }

    @Test(timeOut = 30000)
    public void delayedCloseWriteMustNotOverwriteRecreatedCursorAcrossLedgerClose() throws Exception {
        String name = "tenant/review/persistent/close-reopen";
        String path = "/managed-ledgers/" + name + "/cursor";
        FaultInjectionMetadataStore store = spy(metadataStore);
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl oldLedger = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
        ManagedCursorImpl old = (ManagedCursorImpl) oldLedger.openCursor("cursor");
        oldLedger.addEntry("unread".getBytes());
        try {
            holdNextCursorPut(store, metadataStore, path, started, release);
            CompletableFuture<Void> closing = close(old);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            closeLedgerWhileReplyIsHeld(oldLedger, release);

            ManagedLedgerImpl reopened = (ManagedLedgerImpl) gatedFactory.open(name, defaultConfig());
            reopened.openCursor("cursor");
            reopened.deleteCursor("cursor");
            Position latest = reopened.addEntry("new entry".getBytes());
            ManagedCursorImpl replacement = (ManagedCursorImpl) reopened.openCursor("cursor");
            ManagedCursorInfo before = readCursorInfo(reopened, replacement);
            assertThat(before.getMarkDeleteLedgerId()).isEqualTo(latest.getLedgerId());
            assertThat(before.getMarkDeleteEntryId()).isEqualTo(latest.getEntryId());

            release.complete(null);
            closing.handle((__, error) -> error).get(5, TimeUnit.SECONDS);
            ManagedCursorInfo after = readCursorInfo(reopened, replacement);
            assertThat(after.getMarkDeleteLedgerId()).as("replacement ledger id").isEqualTo(latest.getLedgerId());
            assertThat(after.getMarkDeleteEntryId()).as("replacement entry id").isEqualTo(latest.getEntryId());
        } finally {
            release.complete(null);
        }
    }

    // A fixed implementation may legitimately wait for the outstanding write during unload.
    private static void closeLedgerWhileReplyIsHeld(ManagedLedgerImpl ledger, CompletableFuture<Void> release)
            throws Exception {
        Futures.CloseFuture closing = new Futures.CloseFuture();
        ledger.asyncClose(closing, null);
        try {
            closing.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException waitingForWrite) {
            release.complete(null);
            closing.get(5, TimeUnit.SECONDS);
        }
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void lateAckMustNotReplaceNewerCheckpoint(boolean switchLedger) throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "late-ack-checkpoint",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.setThrottleMarkDelete(0.001);
        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        Map<String, Long> newer = Map.of("ack", 3L);
        long previous = cursor.getCursorLedger();
        // The lower ACK took the permit, but the throttled ACK reached the checkpoint first.
        doAnswer(inv -> {
            cursor.asyncMarkDelete(third, newer, ack, third);
            if (switchLedger) {
                cursor.startCreatingNewMetadataLedger();
            }
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());

        // Release the queued ACK either on publication of the new ledger or on read completion.
        CompletableFuture<Void> seedReply = switchLedger ? bkc.addEntryResponseGate()
                : CompletableFuture.completedFuture(null);
        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(second, Map.of("ack", 2L), ack, second);
            verify(ack).markDeleteComplete(third);
            verifyNoMoreInteractions(ack);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        } finally {
            cursor.readOperationCompleted();
            seedReply.complete(null);
        }
        verify(ack, timeout(5000)).markDeleteComplete(second);
        verifyNoMoreInteractions(ack);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third);
        if (switchLedger) {
            assertThat(cursor.getCursorLedger()).isNotEqualTo(previous);
            assertThat(cursor.cursorLedger.getLastAddConfirmed()).as("only the seed was written").isZero();
        }
        // Recover before flush or close can repair a stale checkpoint.
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(recovered.getProperties()).isEqualTo(newer);
    }

    @Test(timeOut = 30000)
    public void lateAckMustNotMaskThrottledProperties() throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "delayed-lower-ack",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("fourth".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.setThrottleMarkDelete(0.001);
        MarkDeleteCallback ack = mock(MarkDeleteCallback.class);
        doAnswer(inv -> {
            cursor.asyncMarkDelete(third, Map.of("ack", 3L), ack, third);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), eq(ack), any(), isNull());

        cursor.readOperationStarted();
        try {
            cursor.asyncMarkDelete(second, Map.of("ack", 2L), ack, second);
            verify(ack).markDeleteComplete(third);
            assertThat(cursor.getProperties()).isEqualTo(Map.of("ack", 3L));
            cursor.setThrottleMarkDelete(0);
            cursor.asyncMarkDelete(fourth, null, ack, fourth);
        } finally {
            cursor.readOperationCompleted();
        }
        verify(ack, timeout(5000)).markDeleteComplete(fourth);
        verify(ack, timeout(5000)).markDeleteComplete(second);
        verifyNoMoreInteractions(ack);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.inProgressMarkDeletePersistPosition == null);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(fourth);
        assertThat(recovered.getProperties()).isEqualTo(Map.of("ack", 3L));
    }

    @Test(timeOut = 30000)
    public void lowerAckCannotSucceedBasedOnlyOnAnUnfinishedHigherWrite() throws Exception {
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "in-progress-ack",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        MarkDeleteCallback higher = mock(MarkDeleteCallback.class);
        doAnswer(inv -> {
            cursor.asyncMarkDelete(third, higher, third);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(second), any(), any(), any(), isNull());
        CompletableFuture<Void> gate = bkc.promiseAfter(0);
        CompletableFuture<Void> lower;
        try {
            lower = markDelete(cursor, second);
            assertThat(cursor.inProgressMarkDeletePersistPosition).isEqualTo(third);
            metadataStore.failConditional(new MetadataStoreException("fail fallback"),
                    (op, path) -> op == OperationType.PUT && path.equals("/managed-ledgers/in-progress-ack/cursor"));
        } finally {
            gate.completeExceptionally(BKException.create(BKException.Code.WriteException));
        }
        verify(higher, timeout(5000)).markDeleteFailed(any(ManagedLedgerException.class), eq(third));
        if (lower.handle((v, error) -> error).get(5, TimeUnit.SECONDS) == null) {
            @Cleanup("shutdown")
            ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
            ManagedCursor recovered = recovery.open(ledger.getName(), ledger.getConfig()).openCursor(cursor.getName());
            assertThat(recovered.getMarkDeletedPosition()).as("P2 reported success").isGreaterThanOrEqualTo(second);
        }
    }

    private enum PendingAck {
        CUMULATIVE, GAP_FIRST, BATCH_FIRST, MERGED_INDEXES, NEW_PARTIAL_FIRST, NEW_PARTIAL_LAST, SEPARATE_CALLS
    }

    @DataProvider
    public Object[][] pendingAcks() {
        return new Object[][] {
                {PendingAck.CUMULATIVE, true}, {PendingAck.GAP_FIRST, true}, {PendingAck.BATCH_FIRST, true},
                {PendingAck.GAP_FIRST, false}, {PendingAck.BATCH_FIRST, false}, {PendingAck.MERGED_INDEXES, false},
                {PendingAck.NEW_PARTIAL_FIRST, true}, {PendingAck.NEW_PARTIAL_LAST, true},
                {PendingAck.SEPARATE_CALLS, true}
        };
    }

    @Test(dataProvider = "pendingAcks", timeOut = 30000)
    public void fullyAcknowledgedBatchMustNotDisplaceAnotherDurableBitmapOnClose(PendingAck ack, boolean packed)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(1);
        config.setPersistIndividualAckAsLongArray(packed);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxBatchDeletedIndexToPersist(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "tenant/review/persistent/batch-range-overlap-on-close", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("gap".getBytes());
        Position third = ledger.addEntry("whole batch".getBytes());
        ledger.addEntry("gap".getBytes());
        Position fifth = ledger.addEntry("partial batch".getBytes());
        cursor.markDelete(first);
        Position partialThird = AckSetStateUtil.createPositionWithAckSet(third.getLedgerId(), third.getEntryId(),
                new long[] {4L});
        boolean newPartial = ack == PendingAck.NEW_PARTIAL_FIRST || ack == PendingAck.NEW_PARTIAL_LAST
                || ack == PendingAck.SEPARATE_CALLS;
        if (!newPartial) {
            cursor.delete(partialThird);
            cursor.delete(third);
        }
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(fifth.getLedgerId(), fifth.getEntryId(),
                new long[] {6L}));
        cursor.markDelete(first);
        long index = cursor.cursorLedger.getLastAddConfirmed();
        PositionInfo stored = new PositionInfo();
        stored.parseFrom(cursor.cursorLedger.readEntries(index, index).nextElement().getEntry());
        assertThat(stored.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(1);
        assertThat(stored.getBatchedEntryDeletionIndexInfoAt(0).getPosition().getEntryId())
                .isEqualTo(fifth.getEntryId());
        assertThat(stored.getBatchedEntryDeletionIndexInfoAt(0).getDeleteSetAt(0)).isEqualTo(6L);

        // Only the first range fits at close. The fifth batch still needs its previous bitmap.
        cursor.readOperationStarted();
        try {
            DeleteCallback deleted = mock(DeleteCallback.class);
            if (ack == PendingAck.CUMULATIVE) {
                assertThat(markDelete(cursor, third)).isNotDone();
            } else {
                List<Position> positions = switch (ack) {
                    case GAP_FIRST -> List.of(second, fifth);
                    case BATCH_FIRST -> List.of(fifth, second);
                    case NEW_PARTIAL_FIRST -> List.of(partialThird, third, fifth);
                    case NEW_PARTIAL_LAST -> List.of(fifth, partialThird, third);
                    case SEPARATE_CALLS -> {
                        // A partial ACK accepted after the last write never occupied a persisted slot.
                        cursor.delete(partialThird);
                        yield List.of(third, fifth);
                    }
                    case MERGED_INDEXES -> List.of(AckSetStateUtil.createPositionWithAckSet(
                            fifth.getLedgerId(), fifth.getEntryId(), new long[] {1L}));
                    default -> throw new AssertionError(ack);
                };
                cursor.asyncDelete(positions, deleted, null);
                verifyNoInteractions(deleted);
                assertThat(cursor.getBatchPositionAckSet(fifth)).isNull();
            }
            assertThat(cursor.isCursorDataFullyPersistable())
                    .isEqualTo(!newPartial && ack != PendingAck.MERGED_INDEXES);
            close(cursor).get(5, TimeUnit.SECONDS);
            if (ack != PendingAck.CUMULATIVE) {
                verify(deleted).deleteFailed(any(CursorAlreadyClosedException.class), isNull());
                verifyNoMoreInteractions(deleted);
            }
        } finally {
            cursor.readOperationCompleted();
        }
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.isMessageDeleted(third)).isTrue();
        assertThat(recovered.isMessageDeleted(fifth)).isFalse();
        assertThat(recovered.getBatchPositionAckSet(fifth)).as("previously durable fifth batch").containsExactly(6L);
        assertThat(recovered.getBatchPositionAckSet(third)).isNull();
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void closeMustRetainUnflushedBatchAckCoveredByQueuedMarkDelete(boolean previousBitmap) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("unflushed-batch-on-close", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position gap = ledger.addEntry("gap".getBytes());
        Position batch = ledger.addEntry("batch".getBytes());
        Position unread = ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        if (previousBitmap) {
            cursor.delete(AckSetStateUtil.createPositionWithAckSet(batch.getLedgerId(), batch.getEntryId(),
                    new long[] {6L}));
            cursor.markDelete(first);
        }
        long checkpoint = cursor.cursorLedger.getLastAddConfirmed();
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(batch.getLedgerId(), batch.getEntryId(),
                new long[] {4L}));
        assertThat(cursor.getBatchPositionAckSet(batch)).containsExactly(4L);
        assertThat(cursor.cursorLedger.getLastAddConfirmed()).isEqualTo(checkpoint);

        // The cumulative ACK only advanced the live cursor. Close still owes the earlier partial ACK.
        cursor.readOperationStarted();
        try {
            CompletableFuture<Void> queued = markDelete(cursor, batch);
            assertThat(queued).isNotDone();
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(batch);
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
            assertThat(cursor.getBatchPositionAckSet(batch)).isNull();
            assertThat(cursor.getDeletedBatchIndexesAsLongArray(batch.getLedgerId(), batch.getEntryId())).isNull();
            if (previousBitmap) {
                // Late duplicates for a covered entry must not erase the bitmap needed on close.
                cursor.delete(AckSetStateUtil.createPositionWithAckSet(batch.getLedgerId(), batch.getEntryId(),
                        new long[] {6L}));
                cursor.delete(batch);
            }
            close(cursor).get(5, TimeUnit.SECONDS);
            assertThat(queued).isCompletedExceptionally();
            assertThatThrownBy(queued::join).hasCauseInstanceOf(CursorAlreadyClosedException.class);
        } finally {
            cursor.readOperationCompleted();
        }
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.isMessageDeleted(gap)).isFalse();
        assertThat(recovered.isMessageDeleted(batch)).isFalse();
        assertThat(recovered.isMessageDeleted(unread)).isFalse();
        assertThat(recovered.getBatchPositionAckSet(batch)).containsExactly(4L);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void firstLedgerSeedAfterRecoveryMustRetainPreviousAcks(boolean useMetadataStore) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0)
                .setMaxUnackedRangesToPersistInMetadataStore(useMetadataStore ? 10 : -1)
                .setPersistIndividualAckAsLongArray(false);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("seed-after-recovery", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("gap".getBytes());
        Position third = ledger.addEntry("individual".getBytes());
        Position fourth = ledger.addEntry("batch".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.delete(third);
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(fourth.getLedgerId(), fourth.getEntryId(),
                new long[] {6L}));
        ledger.close();
        assertThat(readCursorInfo(ledger, cursor).getCursorsLedgerId() == -1L).isEqualTo(useMetadataStore);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursorImpl reopened = (ManagedCursorImpl) recovery.open(ledger.getName(), config).openCursor("cursor");
        // The first ACK consumes both entries before the replacement ledger is seeded at P1.
        reopened.markDelete(fourth);
        PositionInfo seed = new PositionInfo();
        seed.parseFrom(reopened.cursorLedger.readEntries(0, 0).nextElement().getEntry());
        assertThat(seed.getEntryId()).isEqualTo(first.getEntryId());
        assertThat(seed.getIndividualDeletedMessagesCount()).isEqualTo(1);
        assertThat(seed.getIndividualDeletedMessageAt(0).getUpperEndpoint().getEntryId()).isEqualTo(third.getEntryId());
        assertThat(seed.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(1);
        var batch = seed.getBatchedEntryDeletionIndexInfoAt(0);
        assertThat(batch.getPosition().getEntryId()).isEqualTo(fourth.getEntryId());
        assertThat(batch.getDeleteSetAt(0)).isEqualTo(6L);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void closeDuringLateAckMustUseOnlyTheSelectedResetState(boolean failReset) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ledger = openLedgerWithCursorSpy(factory, "late-after-reset", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("reset target".getBytes());
        Position third = ledger.addEntry("individual".getBytes());
        Position fourth = ledger.addEntry("gap".getBytes());
        Position fifth = ledger.addEntry("batch".getBytes());
        ledger.addEntry("unread".getBytes());
        cursor.markDelete(first);
        cursor.delete(third);
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(fifth.getLedgerId(), fifth.getEntryId(),
                new long[] {6L}));
        Position reset = AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[] {4L});
        if (failReset) {
            bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
            metadataStore.failConditional(new MetadataStoreException("reset fallback failed"),
                    (op, path) -> op == OperationType.PUT && path.equals("/managed-ledgers/late-after-reset/cursor"));
            assertThatThrownBy(() -> cursor.resetCursor(reset)).isInstanceOf(InvalidCursorPositionException.class);
        } else {
            cursor.resetCursor(reset);
        }

        // The cumulative ACK has consumed the live ranges and bitmaps but has not entered the write queue.
        doAnswer(inv -> {
            close(cursor).get(5, TimeUnit.SECONDS);
            return inv.callRealMethod();
        }).when(cursor).internalAsyncMarkDelete(eq(fifth), any(), any(), any(), isNull());
        assertThat(markDelete(cursor, fifth).handle((v, error) -> error).get(5, TimeUnit.SECONDS))
                .isInstanceOf(CursorAlreadyClosedException.class);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(first);
        assertThat(recovered.isMessageDeleted(second)).isFalse();
        assertThat(recovered.isMessageDeleted(third)).isEqualTo(failReset);
        assertThat(recovered.isMessageDeleted(fourth)).isFalse();
        assertThat(recovered.isMessageDeleted(fifth)).isFalse();
        if (failReset) {
            assertThat(recovered.getBatchPositionAckSet(second)).isNull();
            assertThat(recovered.getBatchPositionAckSet(fifth)).containsExactly(6L);
        } else {
            assertThat(recovered.getBatchPositionAckSet(second)).containsExactly(4L);
            assertThat(recovered.getBatchPositionAckSet(fifth)).isNull();
        }
    }

    @Test(timeOut = 30000)
    public void laterDeleteCanDisplaceAnUnwrittenRangeOnClose() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0).setMaxUnackedRangesToPersist(1);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxBatchDeletedIndexToPersist(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "tenant/review/persistent/displaced-batch-range", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        ledger.addEntry("gap".getBytes());
        Position third = ledger.addEntry("earlier range".getBytes());
        ledger.addEntry("gap".getBytes());
        Position fifth = ledger.addEntry("partial".getBytes());
        ledger.addEntry("gap".getBytes());
        Position seventh = ledger.addEntry("whole".getBytes());
        cursor.markDelete(first);
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(seventh.getLedgerId(), seventh.getEntryId(),
                new long[] {4L}));
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(fifth.getLedgerId(), fifth.getEntryId(),
                new long[] {6L}));
        cursor.markDelete(first);
        DeleteCallback ack = mock(DeleteCallback.class);
        CompletableFuture<Void> write = bkc.promiseAfter(0);
        // This write includes the seventh entry's range and the fifth entry's partial bitmap.
        cursor.asyncDelete(seventh, ack, seventh);
        cursor.readOperationStarted();
        try {
            // P5 fits until P3 takes the only range slot. Neither queued write has been submitted.
            cursor.asyncDelete(fifth, ack, fifth);
            cursor.asyncDelete(third, ack, third);
            verifyNoInteractions(ack);
            write.complete(null);
            verify(ack, timeout(5000)).deleteComplete(seventh);
            close(cursor).get(5, TimeUnit.SECONDS);
        } finally {
            write.complete(null);
            cursor.readOperationCompleted();
        }
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recovery.open(ledger.getName(), config).openCursor(cursor.getName());
        assertThat(recovered.isMessageDeleted(third)).isTrue();
        assertThat(recovered.getBatchPositionAckSet(fifth)).containsExactly(6L);
    }

    @Test(dataProvider = "booleans", timeOut = 30000)
    public void durableAdvanceRetiresOnlyCoveredBatchIndexes(boolean switchLedger) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxBatchDeletedIndexToPersist(2);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("retire-covered-batches", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position covered = ledger.addEntry("covered".getBytes());
        Position live = ledger.addEntry("live".getBytes());
        cursor.setThrottleMarkDelete(0.001);
        cursor.markDelete(first);
        for (Position batch : List.of(covered, live)) {
            cursor.delete(AckSetStateUtil.createPositionWithAckSet(batch.getLedgerId(), batch.getEntryId(),
                    new long[] {6L}));
        }
        cursor.markDelete(covered);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.getBatchDeletedIndexes()).containsOnlyKeys(covered, live);
        @Cleanup
        ManagedCursorImpl copy = (ManagedCursorImpl) cursor.duplicateNonDurableCursor("copy");
        assertThat(copy.getBatchDeletedIndexes()).containsOnlyKeys(live);

        if (switchLedger) {
            cursor.startCreatingNewMetadataLedger();
        } else {
            cursor.setThrottleMarkDelete(0);
            cursor.flush();
        }
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.state == ManagedCursorImpl.State.Open
                && covered.equals(cursor.getPersistentMarkDeletedPosition()));
        assertThat(cursor.getBatchDeletedIndexes()).containsOnlyKeys(live);
        assertThat(cursor.getBatchPositionAckSet(live)).containsExactly(6L);
    }

    @Test(timeOut = 30000)
    public void throttledCumulativeBatchAckMustNotCountCoveredIndexesAgainstLimit() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.001);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxBatchDeletedIndexToPersist(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("throttled-batch-capacity", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("old batch".getBytes());
        Position third = ledger.addEntry("third".getBytes());
        Position fourth = ledger.addEntry("new batch".getBytes());
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(second.getLedgerId(), second.getEntryId(),
                new long[] {6L}));
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.getBatchPositionAckSet(second)).containsExactly(6L);
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(fourth.getLedgerId(), fourth.getEntryId(),
                new long[] {6L}));
        assertThat(cursor.isDirty()).isTrue();
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.isMessageDeleted(second)).isTrue();
        assertThat(cursor.getBatchPositionAckSet(fourth)).containsExactly(6L);
        assertThat(cursor.getBatchDeletedIndexes()).containsOnlyKeys(fourth);
        assertThat(cursor.isCursorDataFullyPersistable()).as("only the fourth batch needs an index").isTrue();
        assertThat(cursor.getBatchPositionAckSet(second)).isNull();
        assertThat(cursor.getDeletedBatchIndexesAsLongArray(second)).isNull();
    }
}
