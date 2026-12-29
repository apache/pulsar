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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckOp;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies that {@link PendingAckHandleImpl} only changes its in-memory pending-ack state on its pinned executor,
 * even when the pending-ack store or the cursor completes on another thread.
 */
@Test(groups = "broker")
public class PendingAckHandleImplThreadingTest {

    private ExecutorService pinnedExecutor;
    private PersistentSubscription subscription;
    private PendingAckStore store;
    private PendingAckHandleImpl handle;

    @BeforeMethod
    public void setUp() throws Exception {
        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-threading");
        when(subscription.getName()).thenReturn("sub");
        when(subscription.getLastCursorResetFuture()).thenReturn(null);
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        store = mock(PendingAckStore.class);
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(store));
        doAnswer(invocation -> {
            PendingAckHandleImpl h = invocation.getArgument(0);
            h.changeToReadyState();
            h.completeHandleFuture();
            return null;
        }).when(store).replayAsync(any(), any());
        when(store.appendCommitMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));

        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        pinnedExecutor.shutdownNow();
    }

    @Test
    public void testAppendCompletedOnAnotherThreadIsAppliedOnPinnedExecutor() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendIndividualAck(any(), anyList())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 1);
        CompletableFuture<Void> ackFuture = handle.individualAcknowledgeMessage(txnID, positions(5, 1));
        verify(store, timeout(10000)).appendIndividualAck(eq(txnID), anyList());

        CountDownLatch release = blockPinnedExecutor();
        try {
            // Completed here, as the store's own thread would.
            appended.complete(null);
            assertThat(handle.getStats(false).ongoingTxnSize)
                    .as("The ack must not be applied on the store's thread").isEqualTo(0);
            assertThat(ackFuture).isNotDone();
        } finally {
            release.countDown();
        }
        ackFuture.get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(1);
    }

    @Test
    public void testCommitCompletedByCursorOnAnotherThreadIsAppliedOnPinnedExecutor() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 2);
        handle.individualAcknowledgeMessage(txnID, positions(5, 2)).get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(1);

        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        CompletableFuture<Void> commitFuture = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000)).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());

        CountDownLatch release = blockPinnedExecutor();
        try {
            // Completed here, as the cursor's mark-delete callback thread would.
            cursorAck.complete(null);
            assertThat(handle.getStats(false).ongoingTxnSize)
                    .as("The committed transaction must not be removed on the cursor's thread").isEqualTo(1);
            assertThat(commitFuture).isNotDone();
        } finally {
            release.countDown();
        }
        commitFuture.get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(0);
    }

    @Test
    public void testResetStartsDuringCommitAdmissionAndFails() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 3);
        handle.individualAcknowledgeMessage(txnID, positions(5, 3)).get(10, TimeUnit.SECONDS);
        // No reset at the first check, but the cursor rejects the ACK before changing state.
        CompletableFuture<Void> reset = new CompletableFuture<>();
        when(subscription.getLastCursorResetFuture()).thenReturn(null).thenReturn(reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(new CursorResetInProgressException()))
                .thenReturn(CompletableFuture.completedFuture(null));
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000).times(2)).getLastCursorResetFuture();
        assertThat(commit).isNotDone();
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        reset.completeExceptionally(new ManagedLedgerException("reset failed"));
        commit.get(10, TimeUnit.SECONDS);
        verify(store).appendCommitMark(txnID, AckType.Individual);
        verify(subscription, times(2)).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    @Test
    public void testResetDoesNotMaskCommitPersistenceFailure() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 4);
        handle.individualAcknowledgeMessage(txnID, positions(5, 4)).get(10, TimeUnit.SECONDS);
        when(subscription.getLastCursorResetFuture()).thenReturn(null)
                .thenReturn(CompletableFuture.completedFuture(null));
        var failure = new ManagedLedgerException("cursor write failed");
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(failure))
                .thenReturn(CompletableFuture.completedFuture(null));

        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat().withCause(failure);
        verify(subscription).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();
    }

    @Test
    public void testCloseWhileCommitWaitsForReset() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 5);
        handle.individualAcknowledgeMessage(txnID, positions(5, 5)).get(10, TimeUnit.SECONDS);
        var reset = new CompletableFuture<Void>();
        when(subscription.getLastCursorResetFuture()).thenReturn(reset);
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000)).getLastCursorResetFuture();
        assertThat(commit).isNotDone();

        handle.closeAsync().get(10, TimeUnit.SECONDS);
        handle = null;
        reset.complete(null);
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(ServiceUnitNotReadyException.class);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @Test
    public void testResetCoversReplayedCommitBeforeCursorCallback() throws Exception {
        TxnID committed = new TxnID(1, 1);
        TxnID open = new TxnID(1, 2);
        var reset = new CompletableFuture<Void>();
        var cursorAck = new CompletableFuture<Void>();
        when(subscription.getLastCursorResetFuture()).thenReturn(reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(committed, positions(5, 1));
            handle.handleIndividualAckRecover(open, positions(5, 2));
            handle.handleCommit(committed, AckType.Individual, Map.of());
        }).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(List.of(PositionFactory.create(5, 1)), AckType.Individual, null);

        handle.rebuildIndividualAckPositionsAfterReset();
        reset.complete(null);
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 2));
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        cursorAck.complete(null);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 2));
        verify(subscription).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @DataProvider
    public Object[][] individualAckOutcomes() {
        return new Object[][]{{PendingAckOp.COMMIT}, {PendingAckOp.ABORT}};
    }

    @Test(dataProvider = "individualAckOutcomes")
    public void testEndIndividualTxnWhileAnotherHoldsCumulativeAck(PendingAckOp op) throws Exception {
        TxnID cumulative = new TxnID(1, 1);
        TxnID individual = new TxnID(1, 2);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(5, -1));
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendCumulativeAck(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        handle.individualAcknowledgeMessage(individual, positions(5, 5)).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(cumulative, List.of(PositionFactory.create(5, 2)))
                .get(10, TimeUnit.SECONDS);

        if (op == PendingAckOp.COMMIT) {
            when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            handle.commitTxn(individual, Map.of(), 0).get(10, TimeUnit.SECONDS);
            verify(subscription).acknowledgeMessageAsync(
                    List.of(PositionFactory.create(5, 5)), AckType.Individual, Map.of());
        } else {
            when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
            handle.abortTxn(individual, null, 0).get(10, TimeUnit.SECONDS);
            verify(store).appendAbortMark(individual, AckType.Individual);
            verify(subscription).redeliverUnacknowledgedMessages(null, List.of(PositionFactory.create(5, 5)));
        }
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
        assertThat(handle.getTransactionInPendingAckStats(cumulative).cumulativeAckPosition).isEqualTo("5:2");
    }

    @Test
    public void testReplayCumulativeAbortForAnotherTransaction() throws Exception {
        TxnID cumulative = new TxnID(1, 1);
        TxnID individual = new TxnID(1, 2);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(5, -1));
        pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(individual, positions(5, 5));
            handle.handleCumulativeAckRecover(cumulative, PositionFactory.create(5, 2));
            // Older brokers wrote a cumulative abort for the transaction with individual acks.
            handle.handleAbort(individual, AckType.Cumulative);
        }).get(10, TimeUnit.SECONDS);

        assertThat(handle.getTransactionInPendingAckStats(cumulative).cumulativeAckPosition).isEqualTo("5:2");
        assertThat(handle.getIndividualAckPositions()).isEmpty();
    }

    @Test
    public void testReplayRejectedCumulativeAckAfterCursorAdvances() throws Exception {
        TxnID committed = new TxnID(1, 1);
        TxnID rejected = new TxnID(1, 2);
        Position first = PositionFactory.create(5, 2);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(first);
        pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(rejected, positions(5, 6));
            // The cursor now covers the first ack, so replay recovers the originally conflicting ack.
            handle.handleCumulativeAckRecover(committed, first);
            handle.handleCumulativeAckRecover(rejected, PositionFactory.create(5, 5));
            handle.handleCommit(committed, AckType.Cumulative, Map.of());
            // A different transaction's commit must neither apply nor discard the recovered ack.
            assertThat(handle.getTransactionInPendingAckStats(rejected).cumulativeAckPosition).isEqualTo("5:5");
            verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
            handle.handleAbort(rejected, AckType.Individual);
        }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getTransactionInPendingAckStats(rejected).cumulativeAckPosition).isNull();
        assertThat(handle.getIndividualAckPositions()).isEmpty();
    }

    @Test
    public void testReplayRejectedCumulativeAckClearedByIndividualCommit() throws Exception {
        TxnID rejected = new TxnID(1, 2);
        pinnedExecutor.submit(() -> {
            handle.handleCumulativeAckRecover(rejected, PositionFactory.create(5, 5));
            assertThat(handle.getTransactionInPendingAckStats(rejected).cumulativeAckPosition).isEqualTo("5:5");
            handle.handleCommit(rejected, AckType.Individual, Map.of());
        }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getTransactionInPendingAckStats(rejected).cumulativeAckPosition).isNull();
    }

    @Test
    public void testAbortRejectedCumulativeAckWritesCumulativeMark() throws Exception {
        TxnID holder = new TxnID(1, 1);
        TxnID rejected = new TxnID(1, 2);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(5, -1));
        when(store.appendCumulativeAck(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        handle.cumulativeAcknowledgeMessage(holder, List.of(PositionFactory.create(5, 2)))
                .get(10, TimeUnit.SECONDS);

        handle.abortTxn(rejected, null, 0).get(10, TimeUnit.SECONDS);
        verify(store).appendAbortMark(rejected, AckType.Cumulative);
        assertThat(handle.getTransactionInPendingAckStats(holder).cumulativeAckPosition).isEqualTo("5:2");
    }

    @Test
    public void testAbortIndividualAckWritesIndividualThenCumulativeMark() throws Exception {
        TxnID holder = new TxnID(1, 1);
        TxnID aborted = new TxnID(1, 2);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(5, -1));
        when(store.appendCumulativeAck(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        handle.cumulativeAcknowledgeMessage(holder, List.of(PositionFactory.create(5, 2)))
                .get(10, TimeUnit.SECONDS);
        handle.individualAcknowledgeMessage(aborted, positions(5, 5)).get(10, TimeUnit.SECONDS);

        handle.abortTxn(aborted, null, 0).get(10, TimeUnit.SECONDS);
        var inOrder = inOrder(store);
        inOrder.verify(store).appendAbortMark(aborted, AckType.Individual);
        inOrder.verify(store).appendAbortMark(aborted, AckType.Cumulative);
        assertThat(handle.getTransactionInPendingAckStats(holder).cumulativeAckPosition).isEqualTo("5:2");
    }

    @Test
    public void testAbortWithNothingPendingWritesCumulativeMark() throws Exception {
        TxnID txn = new TxnID(1, 3);
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        handle.abortTxn(txn, null, 0).get(10, TimeUnit.SECONDS);
        verify(store).appendAbortMark(txn, AckType.Cumulative);
    }

    @DataProvider
    public Object[][] replayMutations() {
        return new Object[][]{{PendingAckOp.ACK}, {PendingAckOp.ABORT}};
    }

    @Test(dataProvider = "replayMutations")
    public void testResetWhileReplayingIndividualAcks(PendingAckOp op) throws Exception {
        Position first = spy(createPositionWithAckSet(5, 1, new long[]{0b10}));
        TxnID secondTxn = new TxnID(1, 2);
        Thread replayThread = pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(new TxnID(1, 1), List.of(MutablePair.of(first, 2)));
            handle.handleIndividualAckRecover(secondTxn, positions(5, 2));
            return Thread.currentThread();
        }).get(10, TimeUnit.SECONDS);

        CompletableFuture<Void> resumeReplay = new CompletableFuture<>();
        CompletableFuture<Void> replay = resumeReplay.thenRunAsync(() -> {
            if (op == PendingAckOp.ABORT) {
                handle.handleAbort(secondTxn, AckType.Individual);
            } else {
                handle.handleIndividualAckRecover(new TxnID(1, 3), positions(5, 3));
            }
        }, pinnedExecutor);

        // Resume replay while the reset is copying the first transaction, before it visits the second.
        long resetThreadId = Thread.currentThread().threadId();
        doAnswer(invocation -> {
            resumeReplay.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(replayThread.threadId());
                return replay.isDone() || (info != null && info.getLockOwnerId() == resetThreadId);
            });
            return invocation.callRealMethod();
        }).when(first).getExtension(AckSetState.class);

        handle.rebuildIndividualAckPositionsAfterReset();
        replay.get(10, TimeUnit.SECONDS);
        assertThat(getAckSetArrayOrNull(handle.getPositionInPendingAck(first))).containsExactly(0b10L);
        if (op == PendingAckOp.ABORT) {
            assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 1));
        } else {
            assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(
                    PositionFactory.create(5, 1), PositionFactory.create(5, 2), PositionFactory.create(5, 3));
        }
    }

    @DataProvider
    public Object[][] endTxnCases() {
        return new Object[][]{{true, false}, {false, false}, {true, true}, {false, true}};
    }

    @Test(dataProvider = "endTxnCases")
    public void testEndTxnDuringCumulativeAppend(boolean commit, boolean withIndividualAck) throws Exception {
        TxnID txn = new TxnID(1, 1);
        Position position = PositionFactory.create(7, 1);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        if (withIndividualAck) {
            when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
            handle.individualAcknowledgeMessage(new TxnID(1, 3), positions(7, 3)).get(10, TimeUnit.SECONDS);
        }

        var appended = new CompletableFuture<Void>();
        when(store.appendCumulativeAck(any(), any())).thenReturn(appended);
        var ack = handle.cumulativeAcknowledgeMessage(txn, List.of(position));
        var end = commit ? handle.commitTxn(txn, Map.of(), 0L) : handle.abortTxn(txn, null, 0L);
        // Both requests have reached the pinned executor, but the store has not completed the append.
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        verify(store, never()).appendCommitMark(any(), any());
        verify(store, never()).appendAbortMark(any(), any());
        assertThat(end).isNotDone();

        appended.complete(null);
        ack.get(10, TimeUnit.SECONDS);
        end.get(10, TimeUnit.SECONDS);
        if (commit) {
            verify(store).appendCommitMark(txn, AckType.Cumulative);
            verify(subscription).acknowledgeMessageAsync(List.of(position), AckType.Cumulative, Map.of());
        } else {
            verify(store).appendAbortMark(txn, AckType.Cumulative);
            verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
        }
        if (withIndividualAck) {
            assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(7, 3));
        }
        handle.cumulativeAcknowledgeMessage(new TxnID(1, 2), List.of(PositionFactory.create(7, 2)))
                .get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testAbortWaitsForAllCumulativeAcksEvenIfCallerCancels() throws Exception {
        TxnID txn = new TxnID(1, 1);
        Position first = PositionFactory.create(7, 1);
        Position second = PositionFactory.create(7, 2);
        var appended = new CompletableFuture<Void>();
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        when(store.appendCumulativeAck(txn, first)).thenReturn(appended);
        when(store.appendCumulativeAck(txn, second)).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));

        var ack = handle.cumulativeAcknowledgeMessage(txn, List.of(first));
        handle.cumulativeAcknowledgeMessage(txn, List.of(second)).get(10, TimeUnit.SECONDS);
        ack.cancel(false);
        var abort = handle.abortTxn(txn, null, 0L);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        verify(store, never()).appendAbortMark(any(), any());

        // Even a failed append updates the pending ack because it may have reached the log.
        appended.completeExceptionally(new ManagedLedgerException("append failed"));
        abort.get(10, TimeUnit.SECONDS);
        verify(store).appendAbortMark(txn, AckType.Cumulative);
        assertThat(handle.getTransactionInPendingAckStats(txn).cumulativeAckPosition).isNull();
    }

    @Test
    public void testCommitWaitsForCumulativeAckConflictCheck() throws Exception {
        TxnID owner = new TxnID(1, 1);
        TxnID txn = new TxnID(1, 2);
        Position position = PositionFactory.create(7, 2);
        var applied = new CompletableFuture<Void>();
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 0));
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendCumulativeAck(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.applyIfTerminal(owner)).thenReturn(applied);
        handle.cumulativeAcknowledgeMessage(owner, List.of(PositionFactory.create(7, 1))).get(10, TimeUnit.SECONDS);

        var ack = handle.cumulativeAcknowledgeMessage(txn, List.of(position));
        verify(store, timeout(10000)).applyIfTerminal(owner);
        var commit = handle.commitTxn(txn, Map.of(), 0L);
        // Applying the previous owner's outcome must still be able to call back into the handle.
        handle.abortTxn(owner, null, 0L).get(10, TimeUnit.SECONDS);
        assertThat(commit).isNotDone();
        applied.complete(null);
        ack.get(10, TimeUnit.SECONDS);
        commit.get(10, TimeUnit.SECONDS);
        verify(store).appendCommitMark(txn, AckType.Cumulative);
        verify(subscription).acknowledgeMessageAsync(List.of(position), AckType.Cumulative, Map.of());
    }

    private static List<MutablePair<Position, Integer>> positions(long ledgerId, long entryId) {
        return List.of(MutablePair.of(PositionFactory.create(ledgerId, entryId), 1));
    }

    /**
     * Occupies the pinned executor until the returned latch is released, so that any work handed to it stays queued.
     */
    private CountDownLatch blockPinnedExecutor() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        pinnedExecutor.execute(() -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        return release;
    }
}
