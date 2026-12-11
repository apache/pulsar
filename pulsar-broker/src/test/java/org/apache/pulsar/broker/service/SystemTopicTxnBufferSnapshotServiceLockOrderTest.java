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
package org.apache.pulsar.broker.service;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.testng.annotations.Test;

@Test(groups = "broker")
@SuppressWarnings("unchecked")
public class SystemTopicTxnBufferSnapshotServiceLockOrderTest {

    @Test(timeOut = 10_000)
    public void testConcurrentRetainAndReleaseDoNotDeadlock() throws Exception {
        PulsarService pulsar = mock(PulsarService.class);
        PulsarClientImpl pulsarClient = mock(PulsarClientImpl.class);
        when(pulsar.getClient()).thenReturn(pulsarClient);
        SystemTopicTxnBufferSnapshotService<String> service =
                new SystemTopicTxnBufferSnapshotService<>(pulsar, EventType.TRANSACTION_BUFFER_SNAPSHOT,
                        String.class);

        NamespaceName namespaceName = NamespaceName.get("public/default");
        SystemTopicClient<String> systemTopicClient = mock(SystemTopicClient.class);
        when(systemTopicClient.newWriterAsync())
                .thenReturn(new CompletableFuture<SystemTopicClient.Writer<String>>());
        service.clients.put(namespaceName, systemTopicClient);
        SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter<String> writer =
                service.getReferenceWriter(namespaceName);

        CountDownLatch monitorHeld = new CountDownLatch(1);
        CountDownLatch releaseInsideMonitor = new CountDownLatch(1);
        AtomicReference<Throwable> threadFailure = new AtomicReference<>();
        AtomicReference<SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter<String>> retainedWriter =
                new AtomicReference<>();
        Thread monitorHolder = new Thread(() -> {
            synchronized (writer) {
                monitorHeld.countDown();
                try {
                    releaseInsideMonitor.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    threadFailure.compareAndSet(null, e);
                }
                try {
                    writer.release();
                } catch (Throwable t) {
                    threadFailure.compareAndSet(null, t);
                }
            }
        }, "snapshot-writer-monitor-holder");
        monitorHolder.setDaemon(true);
        monitorHolder.start();
        assertThat(monitorHeld.await(5, SECONDS)).isTrue();

        Thread retainer = new Thread(() -> {
            try {
                retainedWriter.set(service.getReferenceWriter(namespaceName));
            } catch (Throwable t) {
                threadFailure.compareAndSet(null, t);
            }
        }, "snapshot-writer-retainer");
        retainer.setDaemon(true);
        retainer.start();
        awaitRetainerBlockedOrFinished(retainer);
        releaseInsideMonitor.countDown();

        monitorHolder.join(TimeUnit.SECONDS.toMillis(2));
        retainer.join(TimeUnit.SECONDS.toMillis(2));

        assertThat(monitorHolder.isAlive()).as("release must not wait for the map while holding the writer monitor")
                .isFalse();
        assertThat(retainer.isAlive()).as("retain must not wait for a writer monitor held by release").isFalse();
        assertThat(threadFailure.get()).isNull();
        assertThat(retainedWriter.get()).isNotNull();
        retainedWriter.get().release();
    }

    private static void awaitRetainerBlockedOrFinished(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.BLOCKED
                && thread.getState() != Thread.State.TERMINATED
                && System.nanoTime() < deadline) {
            Thread.yield();
        }
        assertThat(thread.getState()).as("retainer must enter compute before release is attempted")
                .isIn(Thread.State.BLOCKED, Thread.State.TERMINATED);
    }
}
