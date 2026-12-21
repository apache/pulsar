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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.fail;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies that the future returned by the transactional ack methods of {@link PendingAckHandleImpl} is completed
 * even when the pinned (transaction) executor has been shut down while the ack was in flight.
 */
@Test(groups = "broker")
public class PendingAckHandleImplExecutorShutdownTest {

    private ExecutorService pinnedExecutor;
    private PendingAckStore store;
    private PendingAckHandleImpl handle;

    @BeforeMethod
    public void setUp() throws Exception {
        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        PersistentSubscription subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-shutdown");
        when(subscription.getName()).thenReturn("sub");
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
        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        pinnedExecutor.shutdownNow();
    }

    @Test
    public void testIndividualAckFutureCompletesWhenExecutorShutDown() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendIndividualAck(any(), anyList())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 1);
        CompletableFuture<Void> ackFuture = handle.individualAcknowledgeMessage(txnID, positions());
        verify(store, timeout(10000)).appendIndividualAck(eq(txnID), anyList());

        pinnedExecutor.shutdownNow();
        appended.complete(null);

        assertAckFutureCompletes(ackFuture);
    }

    @Test
    public void testIndividualAckFutureCompletesWhenAppendFailsAndExecutorShutDown() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendIndividualAck(any(), anyList())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 2);
        CompletableFuture<Void> ackFuture = handle.individualAcknowledgeMessage(txnID, positions());
        verify(store, timeout(10000)).appendIndividualAck(eq(txnID), anyList());

        pinnedExecutor.shutdownNow();
        appended.completeExceptionally(new IllegalStateException("append failed"));

        assertAckFutureCompletes(ackFuture);
    }

    @Test
    public void testCumulativeAckFutureCompletesWhenExecutorShutDown() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendCumulativeAck(any(), any())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 3);
        CompletableFuture<Void> ackFuture =
                handle.cumulativeAcknowledgeMessage(txnID, List.of(PositionFactory.create(5, 1)));
        verify(store, timeout(10000)).appendCumulativeAck(eq(txnID), any());

        pinnedExecutor.shutdownNow();
        appended.complete(null);

        assertAckFutureCompletes(ackFuture);
    }

    @Test
    public void testCumulativeAckFutureCompletesWhenAppendFailsAndExecutorShutDown() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendCumulativeAck(any(), any())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 4);
        CompletableFuture<Void> ackFuture =
                handle.cumulativeAcknowledgeMessage(txnID, List.of(PositionFactory.create(5, 1)));
        verify(store, timeout(10000)).appendCumulativeAck(eq(txnID), any());

        pinnedExecutor.shutdownNow();
        appended.completeExceptionally(new IllegalStateException("append failed"));

        assertAckFutureCompletes(ackFuture);
    }

    private static void assertAckFutureCompletes(CompletableFuture<Void> ackFuture) throws Exception {
        try {
            ackFuture.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            fail("The ack future was never completed after the transaction executor was shut down");
        } catch (ExecutionException e) {
            // Completing exceptionally is acceptable; the caller must just not wait forever.
        }
    }

    private static List<MutablePair<Position, Integer>> positions() {
        return List.of(MutablePair.of(PositionFactory.create(5, 1), 1));
    }
}
