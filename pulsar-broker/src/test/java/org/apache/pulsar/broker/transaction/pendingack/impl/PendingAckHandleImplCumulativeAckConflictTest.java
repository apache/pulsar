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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The v5 coordinator sends the end-txn response once the transaction header is terminal and the subscription events
 * are published, before the ack participants have applied the outcome. In that window the handle still holds the
 * finished transaction in {@code cumulativeAckOfTransaction}; the cumulative ack of the next transaction on the same
 * (segment, subscription) must not be rejected because of it.
 *
 * <p>The tests pin the window: the outcome is published as {@code TransactionCoordinatorV5#endTransaction} does,
 * and the header read of the reconcile that the event triggers is held, so the handle has not applied the outcome
 * when the next transaction acks.
 */
@Test(groups = "broker")
public class PendingAckHandleImplCumulativeAckConflictTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String SUB = "my-sub";

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private PersistentSubscription subscription;
    private ExecutorService pinnedExecutor;
    private PendingAckHandleImpl handle;

    private TxnID txn1;
    private TxnID txn2;
    private String txn1Key;

    /**
     * Holds the first header read of txn1, which is the reconcile triggered by the commit event, so the decision
     * stays published-but-unapplied until the test releases it. Later reads pass through. TestNG runs all the tests
     * of the class on one instance, so {@link #setUp()} creates the gate anew for each test.
     */
    private CompletableFuture<Void> releaseReconcile;
    private CountDownLatch reconcileReadStarted;
    private AtomicInteger txn1HeaderReads;

    @BeforeMethod
    public void setUp() throws Exception {
        txn1 = new TxnID(1, 1);
        txn2 = new TxnID(2, 0);
        txn1Key = TxnIds.toKey(txn1);
        releaseReconcile = new CompletableFuture<>();
        reconcileReadStarted = new CountDownLatch(1);
        txn1HeaderReads = new AtomicInteger();

        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);

        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn(SEGMENT);
        when(subscription.getName()).thenReturn(SUB);
        // The cursor is before m0; both cumulative acks are past the mark-delete position.
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(2, -1));
        // The cursor ack completes at once, so a commit that gets applied is not held up by the mock.
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        TxnMetadataStore gatingStore = spy(txnStore);
        doAnswer(invocation -> {
            String txnIdKey = invocation.getArgument(0);
            if (txn1Key.equals(txnIdKey) && txn1HeaderReads.incrementAndGet() == 1) {
                reconcileReadStarted.countDown();
                return releaseReconcile.thenCompose(ignored -> txnStore.getHeader(txnIdKey));
            }
            return invocation.callRealMethod();
        }).when(gatingStore).getHeader(anyString());

        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, gatingStore);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(ackStore));

        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);

        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (releaseReconcile != null) {
            releaseReconcile.complete(null);
        }
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        if (pinnedExecutor != null) {
            pinnedExecutor.shutdownNow();
        }
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void testNextTransactionCumulativeAckAcceptedWhilePreviousCommitApplies() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        // txn1 is open and cumulative-acks m0 on this (segment, subscription).
        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        // The coordinator commits txn1: CAS the header to COMMITTED and publish the subscription event —
        // what TransactionCoordinatorV5#endTransaction does; the client's commit() returns once this completes,
        // while applying the decision to the participants happens afterwards.
        endHeader(txn1, TxnState.COMMITTED);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB, new TxnEvent(txn1Key, TxnState.COMMITTED))
                .get(10, TimeUnit.SECONDS);

        // The reconcile the event triggered has started but its header read is held: the decision is published,
        // yet the handle has not applied it — cumulativeAckOfTransaction still holds txn1.
        assertThat(reconcileReadStarted.await(10, TimeUnit.SECONDS))
                .as("the commit event must trigger the pending-ack reconcile").isTrue();

        // The next transaction cumulative-acks m1, past the committed position. The previous commit() has
        // already returned, so this must be accepted (apache/pulsar#28035).
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)).get(10, TimeUnit.SECONDS);

        // The previous transaction's commit is applied to the cursor.
        releaseReconcile.complete(null);
        verify(subscription, timeout(10_000))
                .acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());
    }

    @Test
    public void testNextTransactionCumulativeAckAcceptedWhilePreviousAbortApplies() throws Exception {
        Position m0 = PositionFactory.create(3, 0);

        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        endHeader(txn1, TxnState.ABORTED);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB, new TxnEvent(txn1Key, TxnState.ABORTED))
                .get(10, TimeUnit.SECONDS);
        assertThat(reconcileReadStarted.await(10, TimeUnit.SECONDS))
                .as("the abort event must trigger the pending-ack reconcile").isTrue();

        // txn1 was aborted, so the next transaction may cumulative-ack the same message again.
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);

        releaseReconcile.complete(null);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @Test
    public void testCumulativeAckOfOpenTransactionStillConflicts() throws Exception {
        // No reconcile to hold in this test.
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        // txn1 is still open: the cumulative ack of another transaction conflicts with it.
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TransactionConflictException.class);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    // ---- helpers ----------------------------------------------------------

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get(10, TimeUnit.SECONDS);
    }

    private void endHeader(TxnID txnId, TxnState state) throws Exception {
        var versioned = txnStore.getHeader(TxnIds.toKey(txnId)).get(10, TimeUnit.SECONDS).orElseThrow();
        TxnHeader open = versioned.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(state, open.getTimeout(), open.getCreatedAt(), Instant.now(), null),
                versioned.version()).get(10, TimeUnit.SECONDS);
    }
}