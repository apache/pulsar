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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.HashedWheelTimer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PendingAckHandleImplInitRetryTest {

    private ExecutorService executor;
    private HashedWheelTimer timer;
    private PersistentSubscription subscription;
    private TransactionPendingAckStoreProvider provider;
    private PendingAckHandleImpl handle;

    @BeforeMethod
    public void setUp() {
        executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        timer = new HashedWheelTimer(new DefaultThreadFactory("pending-ack-retry"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-retry");
        when(subscription.getName()).thenReturn("sub");
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class))).thenReturn(executor);
        when(pulsar.getTransactionTimer()).thenReturn(timer);
        provider = mock(TransactionPendingAckStoreProvider.class);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        try {
            if (handle != null) {
                handle.closeAsync().get(5, TimeUnit.SECONDS);
            }
        } finally {
            timer.stop();
            executor.shutdownNow();
        }
    }

    @Test
    public void testRetryBeforeLedgerExists() throws Exception {
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(false));
        PendingAckStore store = spy(new InMemoryPendingAckStore());
        when(provider.newPendingAckStore(subscription))
                .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("Failed before creating ledger")))
                .thenReturn(CompletableFuture.completedFuture(store));
        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(5, TimeUnit.SECONDS);
        verify(provider, never()).newPendingAckStore(subscription);

        var txn = new TxnID(1, 1);
        var positions = List.of(MutablePair.of(PositionFactory.create(1, 1), 0));
        var ack = handle.individualAcknowledgeMessage(txn, positions);
        assertThat(ack).as("the first ack must complete without another transaction request")
                .succeedsWithin(5, TimeUnit.SECONDS);
        verify(provider, times(2)).checkInitializedBefore(subscription);
        verify(provider, times(2)).newPendingAckStore(subscription);
        verify(store).appendIndividualAck(txn, positions);
    }

    @DataProvider
    public Object[][] initialCheckOutcomes() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "initialCheckOutcomes")
    public void testInitialCheckFinishesWhileStoreIsOpening(boolean checkFails) throws Exception {
        var initialCheck = new CompletableFuture<Boolean>();
        var opening = new CompletableFuture<PendingAckStore>();
        when(provider.checkInitializedBefore(subscription)).thenReturn(initialCheck);
        when(provider.newPendingAckStore(subscription)).thenReturn(opening);
        handle = new PendingAckHandleImpl(subscription);
        var ack = handle.individualAcknowledgeMessage(new TxnID(1, 1),
                List.of(MutablePair.of(PositionFactory.create(1, 1), 0)));
        try {
            // The ack and the result of the initial check run in that order on the same executor.
            if (checkFails) {
                initialCheck.completeExceptionally(new MetadataStoreException("Failed to check the ledger"));
            } else {
                initialCheck.complete(false);
            }
            executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(handle.getState()).isEqualTo(PendingAckHandleState.State.Initializing);
            assertThat(ack).isNotDone();
            if (!checkFails) {
                assertThat(handle.pendingAckHandleFuture()).isCompleted();
            }
        } finally {
            opening.complete(new InMemoryPendingAckStore());
        }
        assertThat(ack).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(handle.getState()).isEqualTo(PendingAckHandleState.State.Ready);
        verify(provider).newPendingAckStore(subscription);
    }
}
