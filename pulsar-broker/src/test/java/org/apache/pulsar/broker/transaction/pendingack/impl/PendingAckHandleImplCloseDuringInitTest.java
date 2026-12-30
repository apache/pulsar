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
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The pending-ack handle future must not stay pending when the handle is closed before its initialization has finished:
 * the consumers that subscribe wait for that future.
 */
@Test(groups = "broker")
public class PendingAckHandleImplCloseDuringInitTest {

    @DataProvider(name = "storeRequested")
    public Object[][] storeRequested() {
        // Whether the handle has already requested its store when it is closed.
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "storeRequested")
    public void testHandleFutureFailsWhenClosedBeforeStoreOpened(boolean storeRequested) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        try {
            CompletableFuture<Boolean> initializedBefore = new CompletableFuture<>();
            CompletableFuture<PendingAckStore> storeFuture = new CompletableFuture<>();
            PendingAckStore store = mock(PendingAckStore.class);
            when(store.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
            PersistentSubscription subscription = mockSubscription(provider, executor);
            when(provider.checkInitializedBefore(subscription)).thenReturn(initializedBefore);
            when(provider.newPendingAckStore(subscription)).thenReturn(storeFuture);

            PendingAckHandleImpl handle = new PendingAckHandleImpl(subscription);
            if (storeRequested) {
                initializedBefore.complete(true);
                verify(provider, timeout(5_000)).newPendingAckStore(subscription);
            }
            CompletableFuture<Void> closed = handle.closeAsync();
            initializedBefore.complete(true);
            storeFuture.complete(store);
            assertThat(closed).as("close of the handle").succeedsWithin(5, TimeUnit.SECONDS);

            assertThat(handle.pendingAckHandleFuture()).as("future that the consumers wait for")
                    .failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().withCauseInstanceOf(ServiceUnitNotReadyException.class);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testQueuedRequestsFailWhenClosedBeforeStoreOpened() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        try {
            TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
            PersistentSubscription subscription = mockSubscription(provider, executor);
            when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(false));
            CompletableFuture<PendingAckStore> storeFuture = new CompletableFuture<>();
            when(provider.newPendingAckStore(subscription)).thenReturn(storeFuture);
            PendingAckStore store = mock(PendingAckStore.class);
            when(store.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));

            PendingAckHandleImpl handle = new PendingAckHandleImpl(subscription);
            handle.pendingAckHandleFuture().get(5, TimeUnit.SECONDS);
            // The first ack opens the store lazily. The other requests arrive while it is opening.
            var requests = Map.of(
                    "individual ack", handle.individualAcknowledgeMessage(new TxnID(1, 1),
                            List.of(MutablePair.of(PositionFactory.create(1, 1), 0))),
                    "cumulative ack", handle.cumulativeAcknowledgeMessage(new TxnID(1, 2),
                            List.of(PositionFactory.create(1, 2))),
                    "commit", handle.commitTxn(new TxnID(1, 3), Map.of(), 0),
                    "abort", handle.abortTxn(new TxnID(1, 4), null, 0));
            // Wait for all four requests to reach the queue on the single-threaded executor.
            executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            verify(provider).newPendingAckStore(subscription);
            assertThat(requests).allSatisfy((name, request) -> assertThat(request).as(name).isNotDone());

            CompletableFuture<Void> closed = handle.closeAsync();
            storeFuture.complete(store);
            assertThat(closed).succeedsWithin(5, TimeUnit.SECONDS);
            verify(store).closeAsync();
            verifyNoMoreInteractions(store);
            assertThat(requests).allSatisfy((name, request) -> assertThat(request).as(name)
                    .isCompletedExceptionally().failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().withCauseInstanceOf(ServiceUnitNotReadyException.class));
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * If the close or the deletion fails after it has closed the handle, the subscription goes back into service with
     * the same handle. Without a store there is nothing to recover, so it must accept consumers again.
     */
    @Test
    public void testHandleFutureSucceedsWhenClosedBeforeNoStoreIsFound() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        try {
            CompletableFuture<Boolean> initializedBefore = new CompletableFuture<>();
            TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
            PersistentSubscription subscription = mockSubscription(provider, executor);
            when(provider.checkInitializedBefore(subscription)).thenReturn(initializedBefore);

            PendingAckHandleImpl handle = new PendingAckHandleImpl(subscription);
            assertThat(handle.closeAsync()).as("close of the handle").succeedsWithin(5, TimeUnit.SECONDS);
            initializedBefore.complete(false);

            assertThat(handle.pendingAckHandleFuture()).as("future that the consumers wait for")
                    .succeedsWithin(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static PersistentSubscription mockSubscription(TransactionPendingAckStoreProvider provider,
                                                           ExecutorService executor) {
        PersistentSubscription subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-close");
        when(subscription.getName()).thenReturn("sub");
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(executor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        return subscription;
    }
}
