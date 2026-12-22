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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.createPositionWithAckSet;
import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.getAckSetArrayOrNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore.OpImage;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore.OpRecord;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link MetadataPendingAckStore} against the in-memory {@code MetadataStore}.
 * Most tests mock the subscription and handle to focus on the store's state machine and reconcile.
 * Recovery regressions also exercise the real {@link PendingAckHandleImpl} state machine.
 */
public class MetadataPendingAckStoreTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String SUB = "my-sub";

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private PersistentSubscription subscription;
    private ManagedCursor cursor;
    private PendingAckHandleImpl handle;
    private ExecutorService replayExecutor;
    private boolean legacyEntryBatched;
    private int legacyEntryBatchSize;

    @BeforeMethod
    public void setUp() throws Exception {
        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        subscription = mock(PersistentSubscription.class);
        when(subscription.getTopicName()).thenReturn(SEGMENT);
        when(subscription.getName()).thenReturn(SUB);
        cursor = mock(ManagedCursor.class);
        ManagedLedger ledger = mock(ManagedLedger.class);
        when(subscription.getCursor()).thenReturn(cursor);
        when(cursor.getManagedLedger()).thenReturn(ledger);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(100, 100));
        legacyEntryBatched = false;
        legacyEntryBatchSize = 4;
        doAnswer(invocation -> {
            Position position = invocation.getArgument(0);
            ReadEntryCallback callback = invocation.getArgument(1);
            callback.readEntryComplete(EntryImpl.create(position.getLedgerId(), position.getEntryId(),
                    legacyEntryBytes()), invocation.getArgument(2));
            return null;
        }).when(ledger).asyncReadEntry(any(), any(), any());
        handle = mock(PendingAckHandleImpl.class);
        when(handle.changeToReadyState()).thenReturn(true);
        replayExecutor = Executors.newSingleThreadExecutor();
        when(handle.commitTxn(any(), any(), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(handle.commitRecoveredTxn(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(handle.abortTxn(any(), any(), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (replayExecutor != null) {
            replayExecutor.shutdown();
            assertThat(replayExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void appendIndividualAck_writesTxnOpsAndTracksOpenTxn() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        List<MutablePair<Position, Integer>> positions = new ArrayList<>();
        positions.add(MutablePair.of(PositionFactory.create(1, 1), 1));
        positions.add(MutablePair.of(PositionFactory.create(1, 2), 1));
        ackStore.appendIndividualAck(txnId, positions).get();

        // Two ack op records on disk for this (segment, sub, txn).
        List<TxnOp> hits = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB,
                collectOps(hits)).get();
        assertThat(hits).hasSize(2);
        assertThat(hits).allMatch(o -> o.getKind() == TxnOpKind.ACK
                && SEGMENT.equals(o.getSegment())
                && SUB.equals(o.getSubscription())
                && !Boolean.TRUE.equals(o.getCumulative()));
    }

    @Test
    public void appendCumulativeAck_writesSingleRecordWithCumulativeTrue() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(5, 9)).get();

        List<TxnOp> hits = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(hits)).get();
        assertThat(hits).hasSize(1);
        assertThat(hits.get(0).getCumulative()).isTrue();
    }

    @Test
    public void closeAsync_waitsForTheAcksBeingAppended() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> appending = new CompletableFuture<>();
        doReturn(appending).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> ack = ackStore.appendIndividualAck(new TxnID(1, 1), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1)));
        CompletableFuture<Void> closed = ackStore.closeAsync();

        // The ack records of a deleted subscription are deleted once it is closed: none must land after that.
        assertThat(closed).as("close while an ack is being appended").isNotDone();
        assertThatThrownBy(() -> ackStore.appendIndividualAck(new TxnID(1, 2), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 6), 1))).get())
                .as("ack after the close")
                .hasCauseInstanceOf(IllegalStateException.class);

        appending.complete(null);
        closed.get(5, TimeUnit.SECONDS);
        ack.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void closeAsync_completesWhenAnAckBeingAppendedFails() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> appending = new CompletableFuture<>();
        doReturn(appending).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> ack = ackStore.appendIndividualAck(new TxnID(1, 1), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1)));
        CompletableFuture<Void> closed = ackStore.closeAsync();
        appending.completeExceptionally(new MetadataStoreException("append failed"));

        closed.get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> ack.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
    }

    @Test
    public void replayAsync_failsTheHandleWhenTheExecutorIsShutDown() throws Exception {
        replayExecutor.shutdownNow();
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);

        // Recovery includes restoring the ACKs on the pinned executor, so rejection must fail both futures.
        assertThatThrownBy(() -> ackStore.recoveryFuture().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RejectedExecutionException.class);
        Awaitility.await().atMost(Duration.ofSeconds(5)).ignoreExceptions().untilAsserted(() ->
                verify(handle).exceptionHandleFuture(any(RejectedExecutionException.class)));
        verify(handle, never()).completeHandleFuture();
    }

    @Test
    public void replayAsync_completesTheHandleWhenShutdownNowDiscardsTheQueuedHandOff() throws Exception {
        ExecutorProvider provider = new ExecutorProvider(1, "pending-ack-test");
        ExecutorService executor = provider.getExecutor();
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        try {
            blockUntilShutdown(executor);

            // Observe the submission itself. Recovery now completes only after the queued hand-off runs.
            CountDownLatch queued = new CountDownLatch(1);
            ExecutorService observed = mock(ExecutorService.class);
            doAnswer(invocation -> {
                executor.execute(invocation.getArgument(0));
                queued.countDown();
                return null;
            }).when(observed).execute(any());
            ackStore.replayAsync(handle, observed);
            assertThat(queued.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(ackStore.recoveryFuture()).isNotDone();
            verify(handle, never()).completeHandleFuture();
        } finally {
            provider.shutdownNow();
        }

        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(handle).completeHandleFuture();
    }

    private static void blockUntilShutdown(ExecutorService executor) throws InterruptedException {
        CountDownLatch blockerStarted = new CountDownLatch(1);
        executor.execute(() -> {
            blockerStarted.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(blockerStarted.await(5, TimeUnit.SECONDS)).isTrue();
    }

    @DataProvider
    public Object[][] recoveredAckTypes() {
        return new Object[][]{{AckType.Individual}, {AckType.Cumulative}};
    }

    @Test(dataProvider = "recoveredAckTypes")
    public void replayAsync_shutdownWithRecoveredCursorAckQueued(AckType type) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        TxnOp op = new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 1L, type == AckType.Cumulative);
        op.setBatchSize(1);
        txnStore.appendOp(TxnIds.toKey(txnId), op).get();
        commitHeader(txnId);
        when(cursor.getMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        PersistentSubscription sub = newRecoverySubscription();
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        CountDownLatch ackStarted = new CountDownLatch(1);
        when(sub.acknowledgeMessageAsync(anyList(), eq(type), any())).thenAnswer(invocation -> {
            ackStarted.countDown();
            return cursorAck;
        });
        MetadataPendingAckStore recovered = new MetadataPendingAckStore(sub, txnStore);
        ExecutorProvider provider = new ExecutorProvider(1, "pending-ack-test");
        ExecutorService executor = provider.getExecutor();
        PendingAckHandleImpl recovering = startRecovery(sub, recovered, executor);
        try {
            assertThat(ackStarted.await(5, TimeUnit.SECONDS)).isTrue();
            // Wait until the handle has registered its cursor callback, then queue it behind the blocker.
            blockUntilShutdown(executor);
            cursorAck.complete(null);
            assertThat(recovered.recoveryFuture()).isNotDone();
            provider.shutdownNow();

            // The queued callback must run. The next hand-off is rejected and must fail both futures.
            assertThatThrownBy(() -> recovered.recoveryFuture().get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(RejectedExecutionException.class);
            assertThatThrownBy(() -> recovering.pendingAckHandleFuture().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class);
        } finally {
            if (!provider.isShutdown()) {
                provider.shutdownNow();
            }
            recovering.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void appendCommitMarkAndAbortMark_areNoOps() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        // The TC drives commits/aborts via subscription events; SPI-level marks are intentional
        // no-ops on the metadata-driven store.
        ackStore.appendCommitMark(new TxnID(1, 1), null).get();
        ackStore.appendAbortMark(new TxnID(1, 1), null).get();
    }

    @Test
    public void commitEvent_callsHandleCommitTxn_andDeletesOpRecords() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();

        // TC flips header to COMMITTED + publishes the subscription event.
        commitHeader(txnId);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB,
                new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));

        // Op records cleaned up.
        Awaitility.await().untilAsserted(() -> {
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
    }

    @Test
    public void abortEvent_callsHandleAbortTxn_andDeletesOpRecords() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();

        abortHeader(txnId);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB,
                new TxnEvent(
                        TxnIds.toKey(txnId), TxnState.ABORTED)).get();

        Awaitility.await().untilAsserted(() ->
                verify(handle).abortTxn(eq(txnId), eq(null), eq(0L)));

        Awaitility.await().untilAsserted(() -> {
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
    }

    @Test
    public void applyIfTerminal_failsAndKeepsTheTxnTrackedWhenTheHandleRejectsTheApply() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get();
        commitHeader(txnId);

        // The handle's executor is shut down: commitTxn throws instead of returning a future.
        doThrow(new RejectedExecutionException("executor shut down"))
                .when(handle).commitTxn(any(), any(), anyLong());
        assertThatThrownBy(() -> ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RejectedExecutionException.class);

        // The failed apply is not left in progress: the next attempt applies the txn instead of waiting forever.
        doReturn(CompletableFuture.completedFuture(null)).when(handle).commitTxn(any(), any(), anyLong());
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        verify(handle, times(2)).commitTxn(eq(txnId), eq(Map.of()), eq(0L));
    }

    @Test
    public void applyIfTerminal_waitsForTheApplyInProgress() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get();
        commitHeader(txnId);

        // The handle is still applying the commit, for example when the reconcile started it.
        CompletableFuture<Void> handleApply = new CompletableFuture<>();
        doReturn(handleApply).when(handle).commitTxn(any(), any(), anyLong());

        CompletableFuture<Void> first = ackStore.applyIfTerminal(txnId);
        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        CompletableFuture<Void> second = ackStore.applyIfTerminal(txnId);

        // The second caller waits for the apply in progress instead of re-applying or returning at once.
        assertThat(second).isNotDone();
        assertThat(first).isNotDone();
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());

        handleApply.complete(null);
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());
    }

    @DataProvider
    public Object[][] legacySingleMessageEntryFormats() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "legacySingleMessageEntryFormats")
    public void recovery_rebuildsOpenTxnStateFromAckRecords(boolean explicitSingleMessageBatch) throws Exception {
        legacyEntryBatched = explicitSingleMessageBatch;
        legacyEntryBatchSize = 1;
        // Pre-populate: an OPEN txn with two acks on this (seg, sub), and a terminal txn with a
        // lingering ack that the store should drive to cleanup during recovery.
        TxnID openTxn = new TxnID(1, 1);
        TxnID committedTxn = new TxnID(1, 2);

        createOpenHeader(openTxn);
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 1L, false)).get();
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 2L, false)).get();

        txnStore.createHeader(TxnIds.toKey(committedTxn),
                new TxnHeader(TxnState.COMMITTED, Duration.ofMillis(5000),
                        Instant.ofEpochMilli(1000), Instant.ofEpochMilli(2000), null)).get();
        txnStore.appendOp(TxnIds.toKey(committedTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 3L, false)).get();

        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        // Terminal txn was discovered during recovery → commitTxn fired and its op record cleaned up.
        verify(handle, times(2)).handleIndividualAckRecover(eq(openTxn), any());
        verify(handle).handleIndividualAckRecover(eq(committedTxn), any());
        var order = inOrder(handle);
        order.verify(handle).commitRecoveredTxn(eq(committedTxn), any());
        order.verify(handle).changeToReadyState();
        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(committedTxn), eq(Map.of()), eq(0L)));
        Awaitility.await().untilAsserted(() -> {
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            // Only the open txn's two ack records remain.
            assertThat(remaining).hasSize(2);
            assertThat(remaining).allMatch(o ->
                    SEGMENT.equals(o.getSegment()) && SUB.equals(o.getSubscription()));
        });
    }

    @Test
    public void recovery_skipsALegacyBatchedAckAndRetainsItsOperation() throws Exception {
        legacyEntryBatched = true;
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        commitHeader(txnId);
        // Written by a broker that recorded neither the batch size nor the mask of a partial batch ACK.
        txnStore.appendOp(TxnIds.toKey(txnId),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 1L, false)).get();
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);

        // Recovery cannot tell which messages of the batch the ACK covered: it restores nothing for it, so they are
        // delivered again, rather than fail the subscription for good.
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(handle).changeToReadyState();
        verify(handle, never()).handleIndividualAckRecover(eq(txnId), anyList());
        // The record stays until the durable cursor covers its entry.
        List<TxnOp> remaining = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
        assertThat(remaining).hasSize(1);
        assertThat(txnStore.getHeader(TxnIds.toKey(txnId)).get()).isPresent();
    }

    @Test
    public void recovery_batchAckRestoresItsActualMaskBeforeReadiness() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataPendingAckStore writer = new MetadataPendingAckStore(subscription, txnStore);
        writer.replayAsync(handle, replayExecutor);
        writer.recoveryFuture().get(5, TimeUnit.SECONDS);
        writer.appendIndividualAck(txnId, Collections.singletonList(MutablePair.of(
                createPositionWithAckSet(7, 1, new long[]{14L}), 4))).get();
        writer.closeAsync().get();
        List<TxnOp> persisted = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(persisted)).get();
        assertThat(persisted).hasSize(1);
        assertThat(persisted.get(0).getBatchSize()).isEqualTo(4);
        assertThat(persisted.get(0).getAckSet()).containsExactly(14L);

        MetadataPendingAckStore recovered = new MetadataPendingAckStore(subscription, txnStore);
        recovered.replayAsync(handle, replayExecutor);
        recovered.recoveryFuture().get(5, TimeUnit.SECONDS);
        ArgumentCaptor<List<MutablePair<Position, Integer>>> positions = ArgumentCaptor.forClass(List.class);
        var ordered = inOrder(handle);
        // The writer's initial empty replay also transitioned to Ready.
        ordered.verify(handle).changeToReadyState();
        ordered.verify(handle).handleIndividualAckRecover(eq(txnId), positions.capture());
        ordered.verify(handle).changeToReadyState();
        assertThat(positions.getValue()).hasSize(1);
        assertThat(positions.getValue().get(0).getRight()).isEqualTo(4);
        assertThat(getAckSetArrayOrNull(positions.getValue().get(0).getLeft())).containsExactly(14L);
    }

    @Test
    public void recovery_appliesCommittedCumulativeAcksBeforeRestoringOpenTransaction() throws Exception {
        TxnID firstCommitted = new TxnID(1, 1);
        TxnID secondCommitted = new TxnID(1, 2);
        TxnID openTxn = new TxnID(1, 3);
        for (TxnID txnId : List.of(firstCommitted, secondCommitted, openTxn)) {
            createOpenHeader(txnId);
        }
        commitHeader(firstCommitted);
        commitHeader(secondCommitted);
        Map<TxnID, Long> entries = Map.of(firstCommitted, 5L, secondCommitted, 10L, openTxn, 12L);
        for (Map.Entry<TxnID, Long> entry : entries.entrySet()) {
            TxnOp op = new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, entry.getValue(), true);
            op.setBatchSize(1);
            txnStore.appendOp(TxnIds.toKey(entry.getKey()), op).get();
        }

        // The cursor image lost the volatile ACKs of both committed transactions. Keep its
        // persistent prefix behind them even while replay applies ACKs to the live cursor.
        AtomicReference<Position> markDeleted = new AtomicReference<>(PositionFactory.create(7, 0));
        when(cursor.getMarkDeletedPosition()).thenAnswer(invocation -> markDeleted.get());
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        PersistentSubscription recoveredSubscription = newRecoverySubscription();
        CompletableFuture<Void> firstCursorAck = new CompletableFuture<>();
        CompletableFuture<Void> cursorAckStarted = new CompletableFuture<>();
        AtomicInteger cursorAcks = new AtomicInteger();
        when(recoveredSubscription.acknowledgeMessageAsync(anyList(), eq(AckType.Cumulative), any()))
                .thenAnswer(invocation -> {
                    List<Position> positions = invocation.getArgument(0);
                    Position position = positions.get(0);
                    CompletableFuture<Void> persisted = cursorAcks.getAndIncrement() == 0
                            ? firstCursorAck : CompletableFuture.completedFuture(null);
                    cursorAckStarted.complete(null);
                    return persisted.thenRun(() -> markDeleted.updateAndGet(current ->
                            position.compareTo(current) > 0 ? position : current));
                });
        MetadataPendingAckStore recovered = new MetadataPendingAckStore(recoveredSubscription, txnStore);
        PendingAckHandleImpl recoveredHandle = startRecovery(recoveredSubscription, recovered, replayExecutor);
        try {
            cursorAckStarted.get(5, TimeUnit.SECONDS);
            assertThat(recoveredHandle.pendingAckHandleFuture()).as("cursor ACK is still outstanding").isNotDone();
            assertThat(recovered.recoveryFuture()).isNotDone();
            assertThat(recoveredHandle.getTransactionInPendingAckStats(openTxn).cumulativeAckPosition).isNull();
            firstCursorAck.complete(null);
            recoveredHandle.pendingAckHandleFuture().get(5, TimeUnit.SECONDS);
            recovered.recoveryFuture().get(5, TimeUnit.SECONDS);
            assertThat(markDeleted.get()).as("both committed cumulative ACKs must be applied")
                    .isEqualTo(PositionFactory.create(7, 10));
            assertThat(recoveredHandle.getTransactionInPendingAckStats(openTxn).cumulativeAckPosition)
                    .as("the later OPEN transaction must remain pending").isEqualTo("7:12");
        } finally {
            firstCursorAck.complete(null);
            recoveredHandle.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] uncoveredPersistedPrefixes() {
        return new Object[][]{{null}, {PositionFactory.create(3, 4)}};
    }

    @Test(dataProvider = "uncoveredPersistedPrefixes")
    public void committedPartialAckIsRetainedUntilDurableWholeEntryCoverage(Position persisted) throws Exception {
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(persisted);
        // A checkpoint may truncate individual ranges or batch masks; only the whole-entry prefix is trusted.
        when(cursor.isCursorDataFullyPersistable()).thenReturn(false);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(MutablePair.of(
                createPositionWithAckSet(3, 5, new long[]{14L}), 4))).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        List<TxnOp> remaining = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
        assertThat(remaining).hasSize(1);
        assertThat(remaining.get(0).getAckSet()).containsExactly(14L);
        assertThat(txnStore.getHeader(TxnIds.toKey(txnId)).get()).isPresent();

        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 5));
        Awaitility.await().untilAsserted(() -> {
            publishDecision(txnId);
            List<TxnOp> outstanding = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(outstanding)).get();
            assertThat(outstanding).as("durable entry coverage permits cleanup and subsequent header GC").isEmpty();
        });
    }

    @Test
    public void committedAckCleanupFailureRetainsOpsAndRetries() throws Exception {
        TxnMetadataStore failingCleanup = spy(txnStore);
        AtomicInteger cleanups = new AtomicInteger();
        doAnswer(invocation -> {
            if (cleanups.getAndIncrement() == 0) {
                return CompletableFuture.failedFuture(new MetadataStoreException("injected cleanup failure"));
            }
            return invocation.callRealMethod();
        }).when(failingCleanup).deleteOps(any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingCleanup);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().until(() -> cleanups.get() == 1);
        List<TxnOp> retained = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(retained)).get();
        assertThat(retained).hasSize(1);
        Awaitility.await().untilAsserted(() -> {
            publishDecision(txnId);
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
    }

    @Test
    public void committedAckCleanupDoesNotDeleteAReplacedOperationVersion() throws Exception {
        TxnMetadataStore racingCleanup = spy(txnStore);
        AtomicInteger cleanups = new AtomicInteger();
        doAnswer(invocation -> {
            List<OpRecord> captured = invocation.getArgument(0);
            if (cleanups.getAndIncrement() == 0) {
                OpRecord op = captured.get(0);
                Set<Option> options = Set.of(new Option.PartitionKey(op.txnId()),
                        new Option.SecondaryIndex(TxnPaths.IDX_OPS_BY_TXN, op.txnId()),
                        new Option.SecondaryIndex(TxnPaths.IDX_ACKS_BY_SEGMENT_SUBSCRIPTION,
                                TxnPaths.ackIndexKey(SEGMENT, SUB)));
                return store.get(op.path(), Set.of(new Option.PartitionKey(op.txnId())))
                        .thenCompose(value -> store.put(op.path(),
                        value.orElseThrow().getValue(), Optional.of(op.version()), options))
                        .thenCompose(ignored -> txnStore.deleteOps(captured));
            }
            return txnStore.deleteOps(captured);
        }).when(racingCleanup).deleteOps(any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, racingCleanup);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().until(() -> cleanups.get() == 1);
        List<TxnOp> retained = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(retained)).get();
        assertThat(retained).hasSize(1);
        Awaitility.await().untilAsserted(() -> {
            publishDecision(txnId);
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
    }

    @Test
    public void cursorResetMarksTerminalRecordsAndKeepsOpenOnes() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        TxnID committed = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));
        TxnID open = new TxnID(1, 2);
        createOpenHeader(open);
        ackStore.appendIndividualAck(open, Collections.singletonList(
                MutablePair.of(PositionFactory.create(200, 2), 1))).get();
        assertThat(ackOps()).hasSize(2);

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("records are marked in place, not deleted, while the reset is in progress")
                .hasSize(2).allSatisfy(op -> assertThat(op.getResetPending())
                        .isEqualTo(op.getEntryId() == 1L ? Boolean.TRUE : null));

        ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("only the OPEN transaction's ACK survives the persisted reset").singleElement()
                .satisfies(op -> assertThat(op.getEntryId()).isEqualTo(2L));
        assertThat(txnStore.getHeader(TxnIds.toKey(committed)).get()).isPresent();
    }

    @Test
    public void failedCursorResetUnmarksRecordsMarkedPartWay() throws Exception {
        TxnMetadataStore partialMark = spy(txnStore);
        AtomicBoolean failMarking = new AtomicBoolean(true);
        doAnswer(invocation -> {
            List<OpImage> replacements = invocation.getArgument(0);
            Consumer<OpImage> onReplaced = invocation.getArgument(2);
            if (replacements.size() < 2 || !failMarking.getAndSet(false)) {
                return invocation.callRealMethod();
            }
            // Mark one of the records, then fail: the reset is rejected part way through its preparation.
            return txnStore.replaceOps(replacements.subList(0, 1), invocation.getArgument(1), onReplaced)
                    .thenCompose(__ ->
                    CompletableFuture.<Void>failedFuture(new MetadataStoreException("injected marking failure")));
        }).when(partialMark).replaceOps(any(), anyBoolean(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, partialMark);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1), PositionFactory.create(200, 2));

        assertThatThrownBy(() -> ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(MetadataStoreException.class);
        assertThat(ackOps()).as("the preparation marked one record before it failed")
                .filteredOn(op -> Boolean.TRUE.equals(op.getResetPending())).hasSize(1);
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("the failed reset clears the mark it set").hasSize(2)
                .allSatisfy(op -> assertThat(op.getResetPending()).isNull());

        assertRecoveryReappliesCommittedAcks(txnId, 2);
    }

    @Test
    public void unpersistedCursorResetClearsTheMark() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isTrue());
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("the reset was not persisted, so its ACK must stay recoverable").singleElement()
                .satisfies(op -> assertThat(op.getResetPending()).isNull());

        assertRecoveryReappliesCommittedAcks(txnId, 1);
    }

    @Test
    public void persistedCursorResetDeletesMarkedRecords() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        commitRetainedAcks(ackStore, PositionFactory.create(200, 1));

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("a persisted reset leaves nothing to restore").isEmpty();
    }

    @Test
    public void gcSweepDuringAFailedResetKeepsTheCommittedOutcome() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        // The txn is past GC retention: a sweep now deletes its header unless an op record of it remains.
        sweepFinalizedHeader(txnId);
        assertThat(txnStore.getHeader(TxnIds.toKey(txnId)).get()).as("the reset keeps the record, so its header")
                .hasValueSatisfying(header -> assertThat(header.value().getState()).isEqualTo(TxnState.COMMITTED));
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);

        assertRecoveryReappliesCommittedAcks(txnId, 1);
    }

    @Test
    public void recoveryDiscardsRecordsMarkedByAnInterruptedReset() throws Exception {
        MetadataPendingAckStore interrupted = new MetadataPendingAckStore(subscription, txnStore);
        TxnID txnId = commitRetainedAcks(interrupted, PositionFactory.create(200, 1));
        interrupted.beforeCursorReset().get(5, TimeUnit.SECONDS);
        // The owner stops before the outcome of the reset is known.

        PendingAckHandleImpl recovering = newRecoveringHandle();
        MetadataPendingAckStore recovered = new MetadataPendingAckStore(subscription, txnStore);
        recovered.replayAsync(recovering, replayExecutor);
        recovered.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(recovering, never()).handleIndividualAckRecover(eq(txnId), anyList());
        verify(recovering, never()).commitRecoveredTxn(eq(txnId), any());
        Awaitility.await().untilAsserted(() -> assertThat(ackOps()).as("the marked record is deleted").isEmpty());
    }

    @Test
    public void failedUnmarkIsRetriedOnReconcile() throws Exception {
        TxnMetadataStore failingUnmark = spy(txnStore);
        AtomicBoolean failUnmark = new AtomicBoolean(true);
        doAnswer(invocation -> {
            List<OpImage> replacements = invocation.getArgument(0);
            boolean unmark = !replacements.isEmpty() && replacements.get(0).op().getResetPending() == null;
            if (unmark && failUnmark.getAndSet(false)) {
                return CompletableFuture.<Void>failedFuture(new MetadataStoreException("injected unmark failure"));
            }
            return invocation.callRealMethod();
        }).when(failingUnmark).replaceOps(any(), anyBoolean(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingUnmark);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(MetadataStoreException.class);
        assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isTrue());

        // The TC re-publishes the outcome while the record exists; the next reconcile clears the mark.
        Awaitility.await().untilAsserted(() -> {
            publishDecision(txnId);
            assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isNull());
        });
        assertRecoveryReappliesCommittedAcks(txnId, 1);
    }

    @Test
    public void nextResetWaitsForAnInFlightUnmark() throws Exception {
        TxnMetadataStore gated = spy(txnStore);
        CompletableFuture<Void> unmarkGate = new CompletableFuture<>();
        AtomicBoolean holdNextUnmark = new AtomicBoolean();
        doAnswer(invocation -> {
            List<OpImage> replacements = invocation.getArgument(0);
            boolean unmark = !replacements.isEmpty() && replacements.get(0).op().getResetPending() == null;
            if (unmark && holdNextUnmark.getAndSet(false)) {
                // The unmark of the failed reset stays in flight until the gate opens.
                return unmarkGate.thenCompose(__ -> txnStore.replaceOps(replacements, invocation.getArgument(1),
                        invocation.getArgument(2)));
            }
            return invocation.callRealMethod();
        }).when(gated).replaceOps(any(), anyBoolean(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, gated);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));
        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        holdNextUnmark.set(true);
        CompletableFuture<Void> failedReset = ackStore.afterCursorReset(false);

        CompletableFuture<Void> nextReset = ackStore.beforeCursorReset();
        verify(gated, after(300).times(1)).collectAckOpImagesForSegmentSubscription(SEGMENT, SUB);
        assertThat(nextReset).as("the next reset waits for the unmark in flight").isNotDone();
        unmarkGate.complete(null);
        failedReset.get(5, TimeUnit.SECONDS);
        nextReset.get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("the next reset marks the record the unmark cleared").singleElement()
                .satisfies(op -> assertThat(op.getResetPending()).isTrue());

        ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("the persisted reset deletes the record").isEmpty();
        PendingAckHandleImpl recovering = newRecoveringHandle();
        MetadataPendingAckStore recovered = new MetadataPendingAckStore(subscription, txnStore);
        recovered.replayAsync(recovering, replayExecutor);
        recovered.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(recovering, never()).handleIndividualAckRecover(eq(txnId), anyList());
    }

    @Test
    public void markingConflictFailsTheResetPreparation() throws Exception {
        TxnMetadataStore racing = spy(txnStore);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<List<OpImage>> read = (CompletableFuture<List<OpImage>>) invocation.callRealMethod();
            // Rewrite each record between the read and the marking, as an unmark landing then would.
            return read.thenCompose(images -> txnStore.replaceOps(images, true, rewritten -> { })
                    .thenApply(__ -> images));
        }).when(racing).collectAckOpImagesForSegmentSubscription(SEGMENT, SUB);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, racing);
        TxnID txnId = commitRetainedAcks(ackStore, PositionFactory.create(200, 1));

        assertThatThrownBy(() -> ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS))
                .as("a record rewritten since it was read is not counted as marked")
                .hasRootCauseInstanceOf(MetadataStoreException.BadVersionException.class);
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isNull());

        assertRecoveryReappliesCommittedAcks(txnId, 1);
    }

    @Test
    public void retainedCommittedAcksAreNotCommittedAgainByLaterEvents() throws Exception {
        TxnMetadataStore counting = spy(txnStore);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 4));
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, counting);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        String txnIdKey = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        // The cleanup found the record above the persisted mark-delete position and kept it.
        verify(counting, Mockito.timeout(5000)).listOpsByTxn(eq(txnIdKey), any());
        assertThat(ackOps()).hasSize(1);

        Mockito.clearInvocations(counting);
        // Every event wakes the store up: those of other transactions, and this one's, which the TC publishes again
        // on every GC sweep while the record exists.
        for (int i = 0; i < 3; i++) {
            publishDecision(txnId);
        }
        verify(counting, after(300).never()).getHeader(txnIdKey);
        verify(counting, never()).listOpsByTxn(eq(txnIdKey), any());
        verify(handle, times(1)).commitTxn(eq(txnId), any(), anyLong());

        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 5));
        Awaitility.await().untilAsserted(() -> {
            publishDecision(txnId);
            assertThat(ackOps()).as("the durable cursor covers the record now").isEmpty();
        });
        verify(handle, times(1)).commitTxn(eq(txnId), any(), anyLong());
    }

    @Test
    public void commitDuringACursorResetIsAppliedAfterTheReset() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(200, 1), 1))).get();

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).as("the transaction was OPEN when the reset read the records").singleElement()
                .satisfies(op -> assertThat(op.getResetPending()).isNull());
        commitHeader(txnId);
        publishDecision(txnId);
        // Applying the commit before the reset lands would let the reset discard the ACK while its unmarked record
        // survives, and recovery would reapply it after a restart: the message would be skipped.
        verify(handle, after(300).never()).commitTxn(any(), any(), anyLong());

        ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        assertThat(ackOps()).as("the ACK applied after the reset stays recoverable").singleElement()
                .satisfies(op -> assertThat(op.getResetPending()).isNull());
    }

    @Test
    public void commitDecidedBeforeACursorResetIsAppliedBeforeTheResetLands() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(200, 1), 1))).get();
        // The commit returned to the client, but its subscription event is still in flight.
        commitHeader(txnId);

        ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
        // The reset read the transaction as COMMITTED and marked its record: the ACK must reach the cursor before the
        // cursor write, which discards it. Applied after the write, it would skip the message the seek made
        // available again.
        verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L));
        assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isTrue());

        publishDecision(txnId);
        ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
        verify(handle, after(300).times(1)).commitTxn(eq(txnId), any(), anyLong());
        Awaitility.await().untilAsserted(() -> assertThat(ackOps()).as("the persisted reset discarded it").isEmpty());
    }

    @Test
    public void cursorResetWaitsForAnOutcomeBeingApplied() throws Exception {
        CompletableFuture<Void> commitApplied = new CompletableFuture<>();
        when(handle.commitTxn(any(), any(), anyLong())).thenReturn(commitApplied);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(200, 1), 1))).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));

        CompletableFuture<Void> reset = ackStore.beforeCursorReset();
        // The ACK of the commit being applied could otherwise land after the cursor write.
        Awaitility.await().during(300, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> !reset.isDone());
        commitApplied.complete(null);
        reset.get(5, TimeUnit.SECONDS);
        verify(handle, times(1)).commitTxn(eq(txnId), any(), anyLong());
    }

    @Test
    public void cursorResetWaitsForAnApplyThatHasNotReachedTheHandleYet() throws Exception {
        ExecutorService eventThread = Executors.newSingleThreadExecutor();
        CountDownLatch inHandle = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            TxnMetadataStore offloading = spy(txnStore);
            AtomicBoolean offloadNextHeaderRead = new AtomicBoolean();
            doAnswer(invocation -> {
                CompletableFuture<?> read = (CompletableFuture<?>) invocation.callRealMethod();
                // Run the reconcile that follows this read on a thread the test can hold.
                return offloadNextHeaderRead.getAndSet(false) ? read.thenApplyAsync(value -> value, eventThread) : read;
            }).when(offloading).getHeader(any());
            when(handle.commitTxn(any(), any(), anyLong())).thenAnswer(invocation -> {
                inHandle.countDown();
                assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                return CompletableFuture.completedFuture(null);
            });
            MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, offloading);
            ackStore.replayAsync(handle, replayExecutor);
            ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
            TxnID txnId = new TxnID(1, 1);
            createOpenHeader(txnId);
            ackStore.appendIndividualAck(txnId, Collections.singletonList(
                    MutablePair.of(PositionFactory.create(200, 1), 1))).get();
            commitHeader(txnId);
            offloadNextHeaderRead.set(true);
            publishDecision(txnId);
            // The event's apply took the transaction out of the open set and is calling the handle.
            assertThat(inHandle.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> reset = ackStore.beforeCursorReset();
            // Its ACK could otherwise land after the cursor write.
            Awaitility.await().during(300, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS)
                    .until(() -> !reset.isDone());
            release.countDown();
            reset.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            eventThread.shutdownNow();
        }
    }

    @Test
    public void cursorResetSucceedsWhenTheCommitItAppliesCleansUpTheRecord() throws Exception {
        // The durable cursor covers the record, so the commit's cleanup deletes it.
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(200, 1));
        ExecutorService waiter = Executors.newSingleThreadExecutor();
        try {
            TxnMetadataStore racing = spy(txnStore);
            doAnswer(invocation -> {
                List<OpImage> images = invocation.getArgument(0);
                if (images.isEmpty() || !Boolean.TRUE.equals(images.get(0).op().getResetPending())) {
                    return invocation.callRealMethod();
                }
                // Let the cleanup delete the record before the marking lands.
                return CompletableFuture.runAsync(() -> Awaitility.await().until(() -> ackOps().isEmpty()), waiter)
                        .thenCompose(__ -> txnStore.replaceOps(images, invocation.getArgument(1),
                                invocation.getArgument(2)));
            }).when(racing).replaceOps(any(), anyBoolean(), any());
            MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, racing);
            ackStore.replayAsync(handle, replayExecutor);
            ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
            TxnID txnId = new TxnID(1, 1);
            createOpenHeader(txnId);
            ackStore.appendIndividualAck(txnId, Collections.singletonList(
                    MutablePair.of(PositionFactory.create(200, 1), 1))).get();
            commitHeader(txnId);

            // A record deleted since the reset read it holds nothing for recovery to reapply.
            ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS);
            ackStore.afterCursorReset(true).get(5, TimeUnit.SECONDS);
            assertThat(ackOps()).isEmpty();
        } finally {
            waiter.shutdownNow();
        }
    }

    @Test
    public void outcomeThatFailsToApplyBeforeACursorResetFailsTheReset() throws Exception {
        IllegalStateException injected = new IllegalStateException("injected commit failure");
        when(handle.commitTxn(any(), any(), anyLong())).thenReturn(CompletableFuture.failedFuture(injected));
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(200, 1), 1))).get();
        commitHeader(txnId);

        // Retried after the reset, the commit would apply its ACK after the cursor write.
        assertThatThrownBy(() -> ackStore.beforeCursorReset().get(5, TimeUnit.SECONDS)).hasRootCause(injected);
        ackStore.afterCursorReset(false).get(5, TimeUnit.SECONDS);
        assertThat(ackOps()).singleElement().satisfies(op -> assertThat(op.getResetPending()).isNull());
    }

    @Test
    public void rejectedIndividualAckLeavesNoRecordToRecover() throws Exception {
        PendingAckHandleImpl liveHandle = newLiveHandle();
        try {
            TxnID accepted = new TxnID(1, 1);
            TxnID rejected = new TxnID(1, 2);
            createOpenHeader(accepted);
            createOpenHeader(rejected);
            Position position = PositionFactory.create(200, 1);
            liveHandle.individualAcknowledgeMessage(accepted, List.of(MutablePair.of(position, 1)))
                    .get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> liveHandle.individualAcknowledgeMessage(rejected,
                    List.of(MutablePair.of(position, 1))).get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TransactionConflictException.class);
            // Recovery restores OPEN transactions in no particular order: a record left by the rejected ACK could
            // take the reservation of the accepted one.
            Awaitility.await().untilAsserted(() -> assertThat(ackOpsOf(rejected)).isEmpty());
            assertThat(ackOpsOf(accepted)).singleElement()
                    .satisfies(op -> assertThat(op.getEntryId()).isEqualTo(1L));
        } finally {
            liveHandle.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void rejectedCumulativeAckLeavesNoRecordToRecover() throws Exception {
        when(cursor.getMarkDeletedPosition()).thenReturn(PositionFactory.create(200, 0));
        PendingAckHandleImpl liveHandle = newLiveHandle();
        try {
            TxnID accepted = new TxnID(1, 1);
            TxnID rejected = new TxnID(1, 2);
            createOpenHeader(accepted);
            createOpenHeader(rejected);
            liveHandle.cumulativeAcknowledgeMessage(accepted, List.of(PositionFactory.create(200, 2)))
                    .get(5, TimeUnit.SECONDS);

            assertThatThrownBy(() -> liveHandle.cumulativeAcknowledgeMessage(rejected,
                    List.of(PositionFactory.create(200, 3))).get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(TransactionConflictException.class);
            Awaitility.await().untilAsserted(() -> assertThat(ackOpsOf(rejected)).isEmpty());
            assertThat(ackOpsOf(accepted)).singleElement()
                    .satisfies(op -> assertThat(op.getEntryId()).isEqualTo(2L));
        } finally {
            liveHandle.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    private PersistentSubscription newRecoverySubscription() {
        PersistentSubscription recoveredSubscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(recoveredSubscription.getTopicName()).thenReturn(SEGMENT);
        when(recoveredSubscription.getName()).thenReturn(SUB);
        when(recoveredSubscription.getCursor()).thenReturn(cursor);
        return recoveredSubscription;
    }

    private PendingAckHandleImpl startRecovery(PersistentSubscription recoveredSubscription,
                                               MetadataPendingAckStore recovered, ExecutorService executor) {
        var pulsar = recoveredSubscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(executor);
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(provider.checkInitializedBefore(recoveredSubscription))
                .thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(recoveredSubscription))
                .thenReturn(CompletableFuture.completedFuture(recovered));

        return new PendingAckHandleImpl(recoveredSubscription);
    }

    /** A real handle on a mocked subscription, recovered from this test's metadata store. */
    private PendingAckHandleImpl newLiveHandle() throws Exception {
        PersistentSubscription sub = newRecoverySubscription();
        MetadataPendingAckStore liveStore = new MetadataPendingAckStore(sub, txnStore);
        PendingAckHandleImpl liveHandle = startRecovery(sub, liveStore, replayExecutor);
        liveHandle.pendingAckHandleFuture().get(5, TimeUnit.SECONDS);
        return liveHandle;
    }

    private List<TxnOp> ackOpsOf(TxnID txnId) throws Exception {
        List<TxnOp> ops = new ArrayList<>();
        txnStore.listOpsByTxn(TxnIds.toKey(txnId), collectOps(ops)).get();
        return ops;
    }

    /** The TC's GC sweep of a finalized txn past retention: it deletes the header once no op record of it remains. */
    private void sweepFinalizedHeader(TxnID txnId) throws Exception {
        String txnIdKey = TxnIds.toKey(txnId);
        List<TxnOp> ops = new ArrayList<>();
        txnStore.listOpsByTxn(txnIdKey, collectOps(ops)).get();
        if (ops.isEmpty()) {
            txnStore.deleteHeader(txnIdKey, txnStore.getHeader(txnIdKey).get().orElseThrow().version()).get();
        }
    }

    /** Commits ACKs above the persisted mark-delete (100:100), so their records are retained after the commit. */
    private TxnID commitRetainedAcks(MetadataPendingAckStore ackStore, Position... positions) throws Exception {
        ackStore.replayAsync(handle, replayExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        List<MutablePair<Position, Integer>> acks = new ArrayList<>();
        for (Position position : positions) {
            acks.add(MutablePair.of(position, 1));
        }
        ackStore.appendIndividualAck(txnId, acks).get();
        commitHeader(txnId);
        publishDecision(txnId);
        Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        assertThat(ackOps()).hasSize(positions.length);
        return txnId;
    }

    /** A restart: a fresh store and handle recover the committed ACKs from the metadata records alone. */
    private void assertRecoveryReappliesCommittedAcks(TxnID txnId, int acks) throws Exception {
        PendingAckHandleImpl recovering = newRecoveringHandle();
        MetadataPendingAckStore recovered = new MetadataPendingAckStore(subscription, txnStore);
        recovered.replayAsync(recovering, replayExecutor);
        recovered.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(recovering, times(acks)).handleIndividualAckRecover(eq(txnId), anyList());
        verify(recovering).commitRecoveredTxn(eq(txnId), any());
    }

    private PendingAckHandleImpl newRecoveringHandle() {
        PendingAckHandleImpl recovering = mock(PendingAckHandleImpl.class);
        when(recovering.changeToReadyState()).thenReturn(true);
        when(recovering.commitRecoveredTxn(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(recovering.commitTxn(any(), any(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        when(recovering.abortTxn(any(), any(), anyLong())).thenReturn(CompletableFuture.completedFuture(null));
        return recovering;
    }

    private List<TxnOp> ackOps() throws Exception {
        List<TxnOp> ops = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(ops)).get();
        return ops;
    }

    @Test
    public void closeReleasesACursorResetWaitingForRecovery() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore);
        CompletableFuture<Void> reset = ackStore.beforeCursorReset();
        assertThat(reset).as("a reset waits for recovery").isNotDone();
        ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> reset.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(IllegalStateException.class);
    }

    private void publishDecision(TxnID txnId) throws Exception {
        txnStore.publishSubscriptionEvent(SEGMENT, SUB,
                new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();
    }

    // ---- helpers ----------------------------------------------------------

    private byte[] legacyEntryBytes() {
        MessageMetadata metadata = new MessageMetadata().setProducerName("legacy-ack")
                .setSequenceId(1).setPublishTime(1);
        if (legacyEntryBatched) {
            metadata.setNumMessagesInBatch(legacyEntryBatchSize);
        }
        ByteBuf payload = Unpooled.buffer(1).writeByte(0);
        ByteBuf entry = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        try {
            byte[] bytes = new byte[entry.readableBytes()];
            entry.getBytes(entry.readerIndex(), bytes);
            return bytes;
        } finally {
            entry.release();
            payload.release();
        }
    }

    private static ScanConsumer collectOps(List<TxnOp> out) {
        return new ScanConsumer() {
            @Override
            public void onNext(GetResult r) {
                out.add(TxnMetadataStore.fromJson(r.getValue(), TxnOp.class));
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get();
    }

    private void commitHeader(TxnID txnId) throws Exception {
        Stat created;
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        created = txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
        assertThat(created.getVersion()).isPositive();
    }

    private void abortHeader(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.ABORTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }
}
