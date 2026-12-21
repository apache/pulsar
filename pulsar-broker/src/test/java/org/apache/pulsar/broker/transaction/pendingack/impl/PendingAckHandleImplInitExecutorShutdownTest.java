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
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.testng.annotations.Test;

/**
 * The pending-ack handle future must complete exceptionally, not stay pending, when the transaction executor
 * is shut down while the handle initializes.
 */
@Test(groups = "broker")
public class PendingAckHandleImplInitExecutorShutdownTest {

    private PersistentSubscription newSubscription(ExecutorService executor,
                                                   TransactionPendingAckStoreProvider provider) {
        PersistentSubscription subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-shutdown");
        when(subscription.getName()).thenReturn("sub");
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(executor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        return subscription;
    }

    private static void assertFailsWithInitError(CompletableFuture<?> future) {
        ExecutionException e = expectThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
        assertTrue(e.getCause() instanceof BrokerServiceException, String.valueOf(e.getCause()));
    }

    @Test
    public void testHandleFutureCompletesWhenExecutorShutDownBeforeInit() {
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        executor.shutdownNow();
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        PersistentSubscription subscription = newSubscription(executor, provider);

        PendingAckHandleImpl handle = new PendingAckHandleImpl(subscription);

        assertFailsWithInitError(handle.pendingAckHandleFuture());
    }

    @Test
    public void testHandleFutureCompletesWhenReplayIsRejected() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        PersistentSubscription subscription = newSubscription(executor, provider);
        PendingAckStore store = mock(PendingAckStore.class);
        // Like a real store, it is created asynchronously: the stages of init() are handed to a healthy executor
        // first, so only the fallback of initPendingAckStore() can fail the handle future.
        CompletableFuture<PendingAckStore> storeFuture = new CompletableFuture<>();
        CountDownLatch storeRequested = new CountDownLatch(1);
        when(provider.newPendingAckStore(subscription)).thenAnswer(invocation -> {
            storeRequested.countDown();
            return storeFuture;
        });
        doAnswer(invocation -> {
            // The broker closes: the executor is shut down and the replay hand-off is rejected, like
            // MLPendingAckStore.replayAsync does.
            executor.shutdownNow();
            throw new RejectedExecutionException("executor shut down");
        }).when(store).replayAsync(any(), any());

        PendingAckHandleImpl handle = new PendingAckHandleImpl(subscription);
        assertTrue(storeRequested.await(5, TimeUnit.SECONDS));
        // The pinned executor is single threaded: once this task ran, the init() stages have been handed over.
        executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        new Thread(() -> storeFuture.complete(store), "pending-ack-store-created").start();

        assertFailsWithInitError(handle.pendingAckHandleFuture());
    }
}
