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
package org.apache.pulsar.broker.loadbalance.extensions;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.lang.reflect.Method;
import java.util.EnumSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerRegistryRetryAfterShutdownTest {

    @Test(timeOut = 30_000)
    @SuppressWarnings("unchecked")
    public void testRegisterFutureCompletesWhenExecutorIsShutDown() throws Exception {
        var executor = new ScheduledThreadPoolExecutor(1);
        try {
            var conf = new ServiceConfiguration();
            var pulsar = mock(PulsarService.class);
            when(pulsar.getConfiguration()).thenReturn(conf);
            when(pulsar.getConfig()).thenReturn(conf);
            when(pulsar.getBrokerId()).thenReturn("localhost:8080");
            when(pulsar.getExecutor()).thenReturn(executor);

            var cache = (MetadataCache<BrokerLookupData>) mock(MetadataCache.class);
            var put = new CompletableFuture<Void>();
            when(cache.put(anyString(), any(BrokerLookupData.class), eq(EnumSet.of(CreateOption.Ephemeral))))
                    .thenReturn(put.thenApply(__ -> null));

            var registry = new BrokerRegistryImpl(pulsar, cache);
            registry.state.set(BrokerRegistryImpl.State.Started);

            Method registerAsyncWithRetries = BrokerRegistryImpl.class.getDeclaredMethod("registerAsyncWithRetries");
            registerAsyncWithRetries.setAccessible(true);
            var future = (CompletableFuture<Void>) registerAsyncWithRetries.invoke(registry);

            // Wait until the first attempt is in flight, then shut the executor down like PulsarService.closeAsync
            // does, and fail the in-flight attempt so that the next retry can no longer be scheduled.
            Awaitility.await().untilAsserted(() -> verify(cache)
                    .put(anyString(), any(BrokerLookupData.class), eq(EnumSet.of(CreateOption.Ephemeral))));
            executor.shutdown();
            put.completeExceptionally(new MetadataStoreException("boom"));

            // The returned future must complete exceptionally instead of hanging forever.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(future::isDone);
            assertTrue(future.isCompletedExceptionally());
            var e = expectThrows(ExecutionException.class, future::get);
            assertTrue(e.getCause() instanceof RejectedExecutionException, "unexpected cause: " + e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }
}
