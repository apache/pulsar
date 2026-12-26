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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.InvalidCursorPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl.VoidCallback;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.BatchedEntryDeletionIndexInfo;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.mockito.ArgumentMatchers;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Verifies that a completed reset persists the acknowledgment state it exposes in memory. */
@Test(timeOut = 30000)
public class ManagedCursorResetDurabilityTest extends MockedBookKeeperTestCase {

    /** Changes the reply to the next write of the cursor node, which commits only if the function runs the write. */
    private final AtomicReference<Function<Supplier<CompletableFuture<Stat>>, CompletableFuture<Stat>>> nextReply =
            new AtomicReference<>();

    @DataProvider(name = "successfulResetCases")
    public Object[][] successfulResetCases() {
        return new Object[][] {{false, false}, {true, true}};
    }

    @DataProvider(name = "batchIndexPersistenceSettings")
    public Object[][] batchIndexPersistenceSettings() {
        return new Object[][] {{true, 0}, {false, 10000}};
    }

    @DataProvider(name = "errorsOfCommittedWrites")
    public Object[][] errorsOfCommittedWrites() {
        return new Object[][] {
                {new MetadataStoreException("reply lost")},
                // A client that retries after a lost reply conflicts with its own write.
                {new MetadataStoreException.BadVersionException("retried after the reply was lost")}};
    }

    @DataProvider(name = "failedReplies")
    public Object[][] failedReplies() {
        return new Object[][] {
                {new MetadataStoreException("write rejected"), false},
                {new MetadataStoreException.BadVersionException("conflict"), false},
                {new MetadataStoreException("reply lost"), true}};
    }

    @Test(dataProvider = "successfulResetCases")
    public void testResetPersistsAcknowledgmentState(boolean persistAsLongArray,
            boolean requestedBatchAcknowledgment) throws Exception {
        ManagedLedgerConfig config = defaultConfig()
                .setThrottleMarkDelete(0)
                .setPersistIndividualAckAsLongArray(persistAsLongArray);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "reset-success-" + persistAsLongArray + "-" + requestedBatchAcknowledgment, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 6);
        Position resetPosition = positions.get(2);
        Position individuallyAcknowledged = positions.get(3);
        Position laterBatch = positions.get(4);
        cursor.markDelete(positions.get(0));
        cursor.delete(individuallyAcknowledged);
        cursor.delete(withAckSet(resetPosition, 4L));
        cursor.delete(withAckSet(laterBatch, 2L));

        cursor.resetCursor(requestedBatchAcknowledgment ? withAckSet(resetPosition, 6L) : resetPosition);

        PositionInfo persisted = lastPersistedCursorPosition(cursor);
        assertThat(persisted.getLedgerId()).isEqualTo(positions.get(1).getLedgerId());
        assertThat(persisted.getEntryId()).isEqualTo(positions.get(1).getEntryId());
        assertThat(persisted.getIndividualDeletedMessagesCount()).isZero();
        assertThat(persisted.getIndividualDeletedMessageRangesCount()).isZero();
        assertThat(persisted.getBatchedEntryDeletionIndexInfosCount())
                .isEqualTo(requestedBatchAcknowledgment ? 1 : 0);
        if (requestedBatchAcknowledgment) {
            assertBatchAck(persisted.getBatchedEntryDeletionIndexInfoAt(0), resetPosition, 6L);
        }

        recoverPersistedCursor(cursor);

        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(positions.get(1));
        assertThat(cursor.getReadPosition()).isEqualTo(resetPosition);
        assertThat(cursor.isMessageDeleted(individuallyAcknowledged)).isFalse();
        assertThat(cursor.getBatchPositionAckSet(laterBatch)).isNull();
        if (requestedBatchAcknowledgment) {
            assertThat(cursor.getBatchPositionAckSet(resetPosition)).containsExactly(6L);
        } else {
            assertThat(cursor.getBatchPositionAckSet(resetPosition)).isNull();
        }
    }

    @Test
    public void testResetPublishesCheckpointWhenOverrideRunsAlignmentDirectly() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "reset-direct-alignment-override", defaultConfig().setThrottleMarkDelete(0));
        List<Position> positions = addEntries(ledger, 4);
        NonDurableCursorImpl cursor = new NonDurableCursorImpl(
                bkc, ledger, "non-durable", null, CommandSubscribe.InitialPosition.Latest, false) {
            @Override
            protected void internalAsyncMarkDelete(Position newPosition, Map<String, Long> properties,
                    MarkDeleteCallback callback, Object ctx, Runnable alignAcknowledgeStatusAfterPersisted) {
                alignAcknowledgeStatusAfterPersisted.run();
                callback.markDeleteComplete(ctx);
            }
        };
        assertThat(cursor.lastMarkDeleteEntry.newPosition).isEqualTo(positions.get(3));

        cursor.resetCursor(positions.get(2));

        Position expectedMarkDelete = positions.get(1);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(expectedMarkDelete);
        assertThat(cursor.lastMarkDeleteEntry.newPosition).isEqualTo(expectedMarkDelete);
    }

    @Test
    public void testResetPersistsAcknowledgmentsWhenOverrideWrapsAlignment() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl wrappingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            protected void internalAsyncMarkDelete(Position position, Map<String, Long> properties,
                                    MarkDeleteCallback callback, Object ctx, Runnable alignment) {
                                Runnable wrapped = alignment == null ? null : alignment::run;
                                super.internalAsyncMarkDelete(position, properties, callback, ctx, wrapped);
                            }
                        };
                    }
                };
            }
        };
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) wrappingFactory.open("reset-wrapped-alignment", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 5);
        Position resetPosition = positions.get(2);
        cursor.markDelete(positions.get(0));
        cursor.delete(positions.get(4));
        cursor.delete(withAckSet(resetPosition, 4L));

        cursor.resetCursor(withAckSet(resetPosition, 6L));

        PositionInfo persisted = lastPersistedCursorPosition(cursor);
        assertThat(persisted.getIndividualDeletedMessagesCount()).isZero();
        assertThat(persisted.getIndividualDeletedMessageRangesCount()).isZero();
        assertThat(persisted.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(1);
        assertThat(persisted.getBatchedEntryDeletionIndexInfoAt(0).getDeleteSetAt(0)).isEqualTo(6L);
    }

    @Test
    public void testResetPersistsAcknowledgmentsThroughMetadataStoreFallback() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reset-metadata-store-fallback", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 6);
        Position resetPosition = positions.get(2);
        Position laterBatch = positions.get(4);
        cursor.markDelete(positions.get(0));
        cursor.delete(positions.get(3));
        cursor.delete(withAckSet(resetPosition, 4L));
        cursor.delete(withAckSet(laterBatch, 2L));

        bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
        long[] resetAckSet = {6L};
        cursor.resetCursor(withAckSet(resetPosition, resetAckSet));

        ManagedCursorInfo persisted = storedCursorInfo(ledger);
        assertThat(persisted.getCursorsLedgerId()).as("the reset used the metadata-store fallback").isEqualTo(-1L);
        assertThat(persisted.getIndividualDeletedMessagesCount()).isZero();
        assertThat(persisted.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(1);
        assertBatchAck(persisted.getBatchedEntryDeletionIndexInfoAt(0), resetPosition, resetAckSet[0]);

        CompletableFuture<Void> recovered = new CompletableFuture<>();
        // Recover from the stored snapshot before close can replace it with the in-memory state.
        cursor.recover(recoveryCallback(recovered));
        recovered.get(5, TimeUnit.SECONDS);

        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(positions.get(1));
        assertThat(cursor.getReadPosition()).isEqualTo(resetPosition);
        assertThat(cursor.isMessageDeleted(positions.get(3))).isFalse();
        assertThat(cursor.getBatchPositionAckSet(laterBatch)).isNull();
        assertThat(cursor.getBatchPositionAckSet(resetPosition)).containsExactly(resetAckSet);
    }

    @Test
    public void testFailedResetPreservesAcknowledgmentsAndPositions() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0)
                .setPersistIndividualAckAsLongArray(false);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("reset-persistence-failure", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 6);
        // Keep the cumulative checkpoint the same, while attempting to replace its individual and batch ACKs.
        Position resetPosition = positions.get(1);
        Position laterBatch = positions.get(4);
        cursor.markDelete(positions.get(0));
        cursor.delete(positions.get(3));
        cursor.delete(withAckSet(resetPosition, 4L));
        cursor.delete(withAckSet(laterBatch, 2L));
        List<Entry> entries = cursor.readEntries(6);
        entries.forEach(Entry::release);
        Position previousMarkDelete = cursor.getMarkDeletedPosition();
        Position previousRead = cursor.getReadPosition();

        bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
        metadataStore.failConditional(new MetadataStoreException("reset metadata-store write failed"),
                (operation, path) -> operation == OperationType.PUT
                        && path.equals("/managed-ledgers/" + ledger.getName() + "/sub"));

        assertThatThrownBy(() -> cursor.resetCursor(withAckSet(resetPosition, 6L)))
                .isInstanceOf(InvalidCursorPositionException.class);

        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(previousMarkDelete);
        assertThat(cursor.getReadPosition()).isEqualTo(previousRead);
        assertThat(cursor.isMessageDeleted(positions.get(3))).isTrue();
        assertThat(cursor.getBatchPositionAckSet(resetPosition)).containsExactly(4L);
        assertThat(cursor.getBatchPositionAckSet(laterBatch)).containsExactly(2L);

        long failedLedger = cursor.getCursorLedger();
        cursor.markDelete(previousMarkDelete);

        // The queued mark-delete follows the seed entry in the replacement ledger.
        assertThat(cursor.getCursorLedger()).isNotEqualTo(failedLedger);
        PositionInfo seed = readCursorPosition(cursor.cursorLedger, 0);
        assertThat(seed.getLedgerId()).isEqualTo(previousMarkDelete.getLedgerId());
        assertThat(seed.getEntryId()).isEqualTo(previousMarkDelete.getEntryId());
        assertThat(seed.getIndividualDeletedMessagesCount()).isEqualTo(1);
        assertThat(seed.getBatchedEntryDeletionIndexInfosCount()).isEqualTo(2);
        assertBatchAck(seed.getBatchedEntryDeletionIndexInfoAt(0), resetPosition, 4L);
        assertBatchAck(seed.getBatchedEntryDeletionIndexInfoAt(1), laterBatch, 2L);
    }

    @Test(dataProvider = "errorsOfCommittedWrites")
    public void testResetSucceedsWhenCommittedMetadataStoreFallbackReportsError(MetadataStoreException error)
            throws Exception {
        String ledgerName = "reset-committed-fallback-" + error.getClass().getSimpleName();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl resettingFactory =
                new ManagedLedgerFactoryImpl(storeWithInjectedReplies(ledgerName), bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) resettingFactory.open(ledgerName,
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 10);
        cursor.markDelete(positions.get(0));

        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        nextReply.set(write -> write.get().thenCompose(stat -> CompletableFuture.failedFuture(error)));
        cursor.resetCursor(positions.get(6));

        assertThat(nextReply).as("the reset used the metadata-store fallback").hasValue(null);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(positions.get(5));
        assertThat(cursor.getReadPosition()).isEqualTo(positions.get(6));
        // Recover from the stored snapshot before the cursor writes again.
        ManagedCursorImpl recovered = (ManagedCursorImpl) factory.open(ledgerName).openCursor("sub");
        assertThat(recovered.getReadPosition()).as("read position after recovery").isEqualTo(positions.get(6));
        // The closing write succeeds only if the cursor knows the version of its committed write.
        cursor.close();
    }

    @Test(dataProvider = "errorsOfCommittedWrites")
    public void testResetSucceedsWhenPropertyUpdateFollowsCommittedMetadataStoreFallback(
            MetadataStoreException error) throws Exception {
        String ledgerName = "reset-fallback-property-update-" + error.getClass().getSimpleName();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl resettingFactory =
                new ManagedLedgerFactoryImpl(storeWithInjectedReplies(ledgerName), bkc);
        ManagedLedgerImpl ledger = openOwnedLedger(resettingFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 10);
        cursor.markDelete(positions.get(0));

        CompletableFuture<Void> committed = new CompletableFuture<>();
        CompletableFuture<Stat> delayedReply = new CompletableFuture<>();
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        nextReply.set(write -> write.get().thenCompose(stat -> {
            committed.complete(null);
            return delayedReply;
        }));
        CompletableFuture<Void> reset = asyncReset(cursor, positions.get(6));
        assertThat(committed).succeedsWithin(5, TimeUnit.SECONDS);
        // The first update conflicts with the reset and takes over its record. The second one replaces the
        // publication ID of that record.
        assertThat(cursor.putCursorProperty("k", "v")).failsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("k", "v")).succeedsWithin(5, TimeUnit.SECONDS);
        delayedReply.completeExceptionally(error);

        assertThat(reset).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(positions.get(5));
        assertThat(cursor.getReadPosition()).isEqualTo(positions.get(6));
        // Recover from the stored snapshot before the cursor writes again.
        ManagedCursorImpl recovered = (ManagedCursorImpl) factory.open(ledgerName).openCursor("sub");
        assertThat(recovered.getReadPosition()).as("read position after recovery").isEqualTo(positions.get(6));
        assertThat(recovered.getCursorProperties()).containsExactly(Map.entry("k", "v"));
        cursor.close();
    }

    @Test
    public void testResetFailsWhenOnlyPropertyUpdatesCommit() throws Exception {
        String ledgerName = "reset-rejected-fallback-property-update";
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl resettingFactory =
                new ManagedLedgerFactoryImpl(storeWithInjectedReplies(ledgerName), bkc);
        ManagedLedgerImpl ledger = openOwnedLedger(resettingFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 10);
        cursor.markDelete(positions.get(0));

        CompletableFuture<Void> rejected = new CompletableFuture<>();
        CompletableFuture<Stat> delayedReply = new CompletableFuture<>();
        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        nextReply.set(write -> {
            rejected.complete(null);
            return delayedReply;
        });
        CompletableFuture<Void> reset = asyncReset(cursor, positions.get(6));
        assertThat(rejected).succeedsWithin(5, TimeUnit.SECONDS);
        // Two updates move the node past the only version that the reset could have committed as.
        assertThat(cursor.putCursorProperty("k", "v1")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("k", "v2")).succeedsWithin(5, TimeUnit.SECONDS);
        delayedReply.completeExceptionally(new MetadataStoreException("write rejected"));

        // The node still has the old position.
        assertThat(reset).failsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(positions.get(0));
        ManagedCursorImpl recovered = (ManagedCursorImpl) factory.open(ledgerName).openCursor("sub");
        assertThat(recovered.getReadPosition()).as("read position after recovery").isEqualTo(positions.get(1));
    }

    @Test(dataProvider = "failedReplies")
    public void testFailedMetadataStoreFallbackCompletesOnceWhenCallbackThrows(MetadataStoreException error,
            boolean committed) throws Exception {
        String ledgerName = "fallback-throwing-callback-" + error.getClass().getSimpleName() + "-" + committed;
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl throwingFactory =
                new ManagedLedgerFactoryImpl(storeWithInjectedReplies(ledgerName), bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) throwingFactory.open(ledgerName,
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 3);
        cursor.markDelete(positions.get(0));
        List<Boolean> outcomes = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> completed = new CompletableFuture<>();

        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        nextReply.set(write -> committed
                ? write.get().thenCompose(stat -> CompletableFuture.failedFuture(error))
                : CompletableFuture.failedFuture(error));
        cursor.asyncMarkDelete(positions.get(1), new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                complete(true);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                complete(false);
            }

            private void complete(boolean success) {
                outcomes.add(success);
                completed.complete(null);
                throw new IllegalStateException("injected callback failure");
            }
        }, null);
        completed.get(5, TimeUnit.SECONDS);

        // Each completion decrements the pending mark-delete count, and the next cursor ledger opens only at zero.
        CompletableFuture<Void> next = new CompletableFuture<>();
        cursor.asyncMarkDelete(positions.get(2), new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                next.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                next.completeExceptionally(exception);
            }
        }, null);
        assertThat(next).succeedsWithin(5, TimeUnit.SECONDS);
        cursor.close();
        assertThat(outcomes).containsExactly(committed);
    }

    @Test
    public void testMetadataStoreFallbackCompletesOnceWhenCallbackThrows() throws Exception {
        String ledgerName = "fallback-throwing-callback";
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName,
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 3);
        cursor.markDelete(positions.get(0));
        AtomicInteger completions = new AtomicInteger();
        CompletableFuture<Void> completed = new CompletableFuture<>();

        bkc.addEntryFailAfter(0, BKException.Code.WriteException);
        cursor.asyncMarkDelete(positions.get(1), new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                completions.incrementAndGet();
                completed.complete(null);
                throw new IllegalStateException("injected callback failure");
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                // The metadata store may report the exception of markDeleteComplete as a failure of the write.
            }
        }, null);
        completed.get(5, TimeUnit.SECONDS);

        // A read-back after such a failure would complete the callback again. It takes up to three steps on the
        // metadata thread of the ledger, each queued by the one before, so drain the thread that many times.
        Executor metadataThread = factory.getScheduledExecutor().chooseThread(ledgerName);
        for (int step = 0; step < 3; step++) {
            CompletableFuture.runAsync(() -> { }, metadataThread).get(5, TimeUnit.SECONDS);
        }
        assertThat(completions).hasValue(1);
        assertThat(storedCursorInfo(ledger).getMarkDeleteEntryId()).as("the mark-delete used the fallback")
                .isEqualTo(positions.get(1).getEntryId());
    }

    @Test(dataProvider = "batchIndexPersistenceSettings")
    public void testResetHonorsBatchIndexPersistenceSettings(boolean batchIndexAckEnabled, int maxIndexes)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        config.setDeletionAtBatchIndexLevelEnabled(batchIndexAckEnabled);
        config.setMaxBatchDeletedIndexToPersist(maxIndexes);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "my-tenant/my-ns/persistent/reset-batch-settings-" + batchIndexAckEnabled, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 4);
        Position resetPosition = positions.get(1);

        cursor.resetCursor(withAckSet(resetPosition, 6L));

        if (batchIndexAckEnabled) {
            assertThat(cursor.getBatchPositionAckSet(resetPosition)).containsExactly(6L);
        } else {
            assertThat(cursor.getBatchPositionAckSet(resetPosition)).isNull();
        }
        PositionInfo persisted = lastPersistedCursorPosition(cursor);
        assertThat(persisted.getBatchedEntryDeletionIndexInfosCount())
                .as("a reset must respect the configured batch ACK persistence limit and feature switch")
                .isZero();
    }

    /** Returns a store that applies {@link #nextReply} to the writes of the cursor node. */
    private FaultInjectionMetadataStore storeWithInjectedReplies(String ledgerName) {
        nextReply.set(null);
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(invocation -> {
            Supplier<CompletableFuture<Stat>> write = () -> metadataStore.put(invocation.getArgument(0),
                    invocation.getArgument(1), invocation.<Optional<Long>>getArgument(2),
                    invocation.<Set<Option>>getArgument(3));
            Function<Supplier<CompletableFuture<Stat>>, CompletableFuture<Stat>> reply = nextReply.getAndSet(null);
            return reply == null ? write.get() : reply.apply(write);
        }).when(store).put(eq("/managed-ledgers/" + ledgerName + "/sub"), any(byte[].class), any(),
                ArgumentMatchers.<Set<Option>>any());
        return store;
    }

    /** Opens a ledger with an ownership checker, like a topic does. */
    private static ManagedLedgerImpl openOwnedLedger(ManagedLedgerFactoryImpl ledgerFactory, String ledgerName)
            throws Exception {
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        ledgerFactory.asyncOpen(ledgerName, defaultConfig().setThrottleMarkDelete(0), new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                opened.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                opened.completeExceptionally(exception);
            }
        }, () -> CompletableFuture.completedFuture(true), null);
        return (ManagedLedgerImpl) opened.get(5, TimeUnit.SECONDS);
    }

    private static CompletableFuture<Void> asyncReset(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> reset = new CompletableFuture<>();
        cursor.asyncResetCursor(position, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                reset.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                reset.completeExceptionally(exception);
            }
        });
        return reset;
    }

    private static void assertBatchAck(BatchedEntryDeletionIndexInfo info, Position position, long ackSet) {
        assertThat(info.getPosition().getLedgerId()).isEqualTo(position.getLedgerId());
        assertThat(info.getPosition().getEntryId()).isEqualTo(position.getEntryId());
        assertThat(info.getDeleteSetsCount()).isEqualTo(1);
        assertThat(info.getDeleteSetAt(0)).isEqualTo(ackSet);
    }

    private static Position withAckSet(Position position, long... ackSet) {
        return AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(), ackSet);
    }

    private static List<Position> addEntries(ManagedLedgerImpl ledger, int count) throws Exception {
        List<Position> positions = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        return positions;
    }

    private static void recoverPersistedCursor(ManagedCursorImpl cursor) throws Exception {
        Position markDelete = cursor.getMarkDeletedPosition();
        ManagedCursorInfo info = new ManagedCursorInfo()
                .setCursorsLedgerId(cursor.getCursorLedger())
                .setMarkDeleteLedgerId(markDelete.getLedgerId())
                .setMarkDeleteEntryId(markDelete.getEntryId());
        CompletableFuture<Void> recovered = new CompletableFuture<>();
        // Read the durable cursor ledger before close can rewrite the in-memory reset state.
        cursor.recoverFromLedger(info, recoveryCallback(recovered));
        recovered.get(5, TimeUnit.SECONDS);
    }

    private static VoidCallback recoveryCallback(CompletableFuture<Void> recovered) {
        return new VoidCallback() {
            @Override
            public void operationComplete() {
                recovered.complete(null);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                recovered.completeExceptionally(exception);
            }
        };
    }

    private static ManagedCursorInfo storedCursorInfo(ManagedLedgerImpl ledger) throws Exception {
        CompletableFuture<ManagedCursorInfo> result = new CompletableFuture<>();
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), "sub", new MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedCursorInfo info, Stat stat) {
                result.complete(info);
            }

            @Override
            public void operationFailed(MetaStoreException exception) {
                result.completeExceptionally(exception);
            }
        });
        return result.get(5, TimeUnit.SECONDS);
    }

    private static PositionInfo lastPersistedCursorPosition(ManagedCursorImpl cursor) throws Exception {
        LedgerHandle ledger = cursor.cursorLedger;
        return readCursorPosition(ledger, ledger.getLastAddConfirmed());
    }

    private static PositionInfo readCursorPosition(LedgerHandle ledger, long entryId) throws Exception {
        CompletableFuture<PositionInfo> result = new CompletableFuture<>();
        ledger.asyncReadEntries(entryId, entryId, (rc, lh, entries, ctx) -> {
            try {
                if (rc != BKException.Code.OK) {
                    throw BKException.create(rc);
                }
                PositionInfo positionInfo = new PositionInfo();
                positionInfo.parseFrom(entries.nextElement().getEntry());
                result.complete(positionInfo);
            } catch (Exception exception) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result.get(5, TimeUnit.SECONDS);
    }
}
