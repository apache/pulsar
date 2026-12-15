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
package org.apache.pulsar.client.impl.v5;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.ProducerBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The DLQ producer of {@link ScalableQueueConsumer} is created lazily by
 * {@code getOrCreateDlqProducer()} while holding {@code dlqProducerLock}, but
 * {@code closeAsync()} snapshots {@code dlqProducerFuture} without that lock and
 * {@code getOrCreateDlqProducer()} never checks {@code closed}. A forward that is
 * mid-creation when the consumer closes can therefore assign the field after
 * closeAsync() has already read it, and nothing closes the producer: it stays
 * connected for the life of the client.
 */
public class ScalableQueueConsumerDlqCloseTest {

    private static final CompletableFuture<Void> READY = CompletableFuture.completedFuture(null);
    private static final Duration STEP_TIMEOUT = Duration.ofSeconds(30);

    private PulsarClientV5 client;
    private CompletableFuture<Message<byte[]>> nextReceive;
    private Message<byte[]> dlqMessage;
    private ScalableQueueConsumer<byte[]> consumer;
    private ExecutorService externalExecutor;

    // Re-created in setup() for every attempt: TestNG's retry analyzer re-runs a failed test on the
    // same instance, so state initialized once per instance would leak from the failed attempt.
    /** Counts down once the (mocked) DLQ producer creation has started but not returned. */
    private CountDownLatch createStarted;
    /** Released to let the in-flight DLQ producer creation finish. */
    private CountDownLatch releaseCreate;
    private AtomicBoolean producerCreated;
    private AtomicInteger dlqProducerCloses;
    private AtomicInteger sourceAcks;

    private Thread forwardThread;
    private Thread closeThread;

    @BeforeMethod
    @SuppressWarnings("unchecked")
    public void setup() {
        createStarted = new CountDownLatch(1);
        releaseCreate = new CountDownLatch(1);
        producerCreated = new AtomicBoolean(false);
        dlqProducerCloses = new AtomicInteger(0);
        sourceAcks = new AtomicInteger(0);
        forwardThread = null;
        closeThread = null;
        externalExecutor = MoreExecutors.newDirectExecutorService();
        ExecutorService internalExecutor = mock(ExecutorService.class);
        doAnswer(invocation -> null).when(internalExecutor).execute(any());
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.getInternalExecutorService()).thenReturn(internalExecutor);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);

        dlqMessage = mock(Message.class);
        when(dlqMessage.getMessageId()).thenReturn(MessageId.earliest);
        // Redelivery count above maxRedeliverCount(0): the receive loop must go to the DLQ.
        when(dlqMessage.getRedeliveryCount()).thenReturn(1);

        Consumer<byte[]> endpoint = (Consumer<byte[]>) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(), new Class<?>[]{Consumer.class}, (proxy, method, args) -> {
                    return switch (method.getName()) {
                        case "receiveAsync" -> {
                            nextReceive = new CompletableFuture<>();
                            yield nextReceive;
                        }
                        // The pending receive is left uncompleted so a test can deliver a
                        // message after the consumer closed.
                        case "closeAsync" -> READY;
                        case "acknowledgeAsync" -> {
                            sourceAcks.incrementAndGet();
                            yield READY;
                        }
                        default -> throw new UnsupportedOperationException(method.getName());
                    };
                });
        when(v4.<byte[]>subscribeSegmentAsync(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(endpoint));

        stubDlqProducer();

        TopicName topic = TopicName.get("topic://public/default/dlq-close-test");
        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(topic);
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(0);
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(SegmentState.ACTIVE).setCreatedAtEpoch(0);
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("dlq-close-test");
        DeadLetterPolicy dlqPolicy = DeadLetterPolicy.builder()
                .maxRedeliverCount(0)
                .deadLetterTopic("persistent://public/default/dlq-close-test-DLQ")
                .build();
        consumer = ScalableQueueConsumer.createAsyncImpl(client, Schema.bytes(), conf, watch,
                ClientSegmentLayout.fromProto(dag, topic), msg -> READY, dlqPolicy).join();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        releaseCreate.countDown();
        joinQuietly(forwardThread);
        joinQuietly(closeThread);
        if (consumer != null) {
            consumer.closeAsync().join();
            consumer = null;
        }
        if (externalExecutor != null) {
            externalExecutor.shutdown();
        }
    }

    @Test
    public void closeAsyncClosesDlqProducerCreatedByInFlightForward() throws Exception {
        // Deliver the over-redelivered message on its own thread: the receive loop forwards
        // it to the DLQ and the mocked producer creation blocks — inside createAsync(),
        // while getOrCreateDlqProducer() holds dlqProducerLock but before it assigns
        // dlqProducerFuture — exactly the window closeAsync() snapshots the field in.
        forwardThread = new Thread(() -> nextReceive.complete(dlqMessage), "dlq-forward");
        forwardThread.start();
        assertTrue(createStarted.await(STEP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS),
                "the DLQ forward never started creating the DLQ producer");

        // Close the consumer while the forward is still mid-creation.
        CompletableFuture<Void> closeDone = new CompletableFuture<>();
        AtomicReference<Throwable> closeError = new AtomicReference<>();
        CountDownLatch closeEntered = new CountDownLatch(1);
        closeThread = new Thread(() -> {
            closeEntered.countDown();
            consumer.closeAsync().whenComplete((unused, ex) -> {
                if (ex != null) {
                    closeError.set(ex);
                }
                closeDone.complete(null);
            });
        }, "dlq-close");
        closeThread.start();
        assertTrue(closeEntered.await(STEP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

        // Buggy: closeAsync() reads dlqProducerFuture (still null, the creation has not
        // assigned it yet) and completes without closing anything. Fixed: closeAsync()
        // reads the field under dlqProducerLock, so it cannot pass the read until the
        // in-flight creation has assigned it — and then closes the producer. Either way,
        // wait until closeAsync() has read the field (it completed) or is blocked trying to
        // (parked on the lock), then let the creation finish.
        awaitUntil(() -> closeDone.isDone() || closeThread.getState() == Thread.State.BLOCKED,
                Duration.ofSeconds(5));
        releaseCreate.countDown();

        forwardThread.join(STEP_TIMEOUT.toMillis());
        closeThread.join(STEP_TIMEOUT.toMillis());
        assertFalse(forwardThread.isAlive(), "the DLQ forward thread did not finish");
        assertFalse(closeThread.isAlive(), "the close thread did not finish");
        assertTrue(closeDone.isDone(), "closeAsync() did not complete");
        assertNull(closeError.get(), "closeAsync() failed: " + closeError.get());

        // Expected behaviour: a DLQ producer created by a forward that raced with close
        // must not be left open — once created it must be closed.
        assertTrue(producerCreated.get(), "the DLQ producer creation never started");
        assertEquals(dlqProducerCloses.get(), 1,
                "the DLQ producer created by the in-flight forward after closeAsync() "
                        + "snapshotted dlqProducerFuture was left open");
    }

    @Test
    public void forwardAfterCloseDoesNotCreateDlqProducer() throws Exception {
        consumer.closeAsync().join();

        // A message the receive loop had already requested before the close arrives afterwards.
        nextReceive.complete(dlqMessage);

        // Expected behaviour: no DLQ producer is created for a closed consumer, and the source
        // message stays un-acked so that it is redelivered.
        verify(client, never()).newProducer(any());
        assertFalse(producerCreated.get(), "a DLQ producer was created after the consumer closed");
        assertEquals(sourceAcks.get(), 0, "the source message was acked without being forwarded");
        assertEquals(dlqProducerCloses.get(), 0);
    }

    @SuppressWarnings("unchecked")
    private void stubDlqProducer() {
        Producer<byte[]> dlqProducer = mock(Producer.class);
        AsyncProducer<byte[]> asyncProducer = mock(AsyncProducer.class);
        AsyncMessageBuilder<byte[]> msgBuilder = mock(AsyncMessageBuilder.class);
        ProducerBuilder<byte[]> producerBuilder = mock(ProducerBuilder.class);
        CompletableFuture<Producer<byte[]>> createFuture = new CompletableFuture<>();

        when(producerBuilder.topic(anyString())).thenReturn(producerBuilder);
        when(producerBuilder.blockIfQueueFull(anyBoolean())).thenReturn(producerBuilder);
        when(producerBuilder.createAsync()).thenAnswer(invocation -> {
            producerCreated.set(true);
            createStarted.countDown();
            try {
                assertTrue(releaseCreate.await(STEP_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS),
                        "timed out waiting to release the DLQ producer creation");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            createFuture.complete(dlqProducer);
            return createFuture;
        });

        when(dlqProducer.async()).thenReturn(asyncProducer);
        when(asyncProducer.newMessage()).thenReturn(msgBuilder);
        when(msgBuilder.value(any())).thenReturn(msgBuilder);
        when(msgBuilder.properties(any())).thenReturn(msgBuilder);
        when(msgBuilder.send()).thenReturn(CompletableFuture.completedFuture(null));
        when(asyncProducer.close()).thenAnswer(invocation -> {
            dlqProducerCloses.incrementAndGet();
            return READY;
        });

        doReturn(producerBuilder).when(client).newProducer(any());
    }

    private static void awaitUntil(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
    }

    private static void joinQuietly(Thread thread) {
        if (thread == null) {
            return;
        }
        try {
            thread.join(STEP_TIMEOUT.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}