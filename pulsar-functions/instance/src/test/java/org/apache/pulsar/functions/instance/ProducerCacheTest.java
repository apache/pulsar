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
package org.apache.pulsar.functions.instance;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.testng.annotations.Test;

public class ProducerCacheTest {

    @Test
    @SuppressWarnings("unchecked")
    public void shouldTolerateAlreadyClosedExceptionInClose() {
        ProducerCache cache = new ProducerCache();
        Producer<?> producer = mock(Producer.class);
        when(producer.flushAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(producer.closeAsync()).thenReturn(
                CompletableFuture.failedFuture(new PulsarClientException.AlreadyClosedException("Already closed")));
        cache.getOrCreateProducer(ProducerCache.CacheArea.CONTEXT_CACHE, "topic", "key",
                () -> (Producer<Object>) producer);
        cache.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldTolerateRuntimeExceptionInClose() {
        ProducerCache cache = new ProducerCache();
        Producer<?> producer = mock(Producer.class);
        when(producer.flushAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(producer.closeAsync()).thenThrow(new RuntimeException("Some exception"));
        cache.getOrCreateProducer(ProducerCache.CacheArea.CONTEXT_CACHE, "topic", "key",
                () -> (Producer<Object>) producer);
        cache.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldTolerateRuntimeExceptionInFlush() {
        ProducerCache cache = new ProducerCache();
        Producer<?> producer = mock(Producer.class);
        when(producer.flushAsync()).thenThrow(new RuntimeException("Some exception"));
        when(producer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        cache.getOrCreateProducer(ProducerCache.CacheArea.CONTEXT_CACHE, "topic", "key",
                () -> (Producer<Object>) producer);
        cache.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldCompleteFlushBeforeCloseAndWaitForClosing() {
        ProducerCache cache = new ProducerCache();
        Producer<?> producer = mock(Producer.class);
        AtomicBoolean flushCompleted = new AtomicBoolean(false);
        // The flush and the close sleep, so they don't run on the common pool
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        when(producer.flushAsync()).thenReturn(CompletableFuture.supplyAsync(() -> {
            try {
                // add delay to make sure that cache close waits for completion of flushAsync
                Thread.sleep(100);
            } catch (InterruptedException e) {
                // ignore
            }
            flushCompleted.set(true);
            return null;
        }, executor));
        AtomicBoolean closeCompleted = new AtomicBoolean(false);
        when(producer.closeAsync()).thenReturn(CompletableFuture.supplyAsync(() -> {
            try {
                // add delay to make sure that cache close waits for completion of closeAsync
                Thread.sleep(100);
            } catch (InterruptedException e) {
                // ignore
            }
            closeCompleted.set(true);
            return null;
        }, executor));
        cache.getOrCreateProducer(ProducerCache.CacheArea.CONTEXT_CACHE, "topic", "key",
                () -> (Producer<Object>) producer);
        cache.close();
        assertTrue(flushCompleted.get());
        assertTrue(closeCompleted.get());
        assertEquals(cache.closeFutures.size(), 1);
    }
}