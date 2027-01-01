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
package org.apache.pulsar.tests.performance.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.lang.reflect.Constructor;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.async.AsyncQueueConsumer;
import org.apache.pulsar.client.api.v5.async.AsyncStreamConsumer;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.mockito.InOrder;
import org.testng.annotations.AfterClass;
import org.testng.annotations.Test;

public class ScalablePodTest {
    private final DeliveryDetails details = new DeliveryDetails(3);

    @AfterClass(alwaysRun = true)
    public void closeDetails() throws Exception {
        details.close();
    }

    // Of three topics
    private static IotScenario scenario() {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 0), 10, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000, "string"),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, true, true, null), null, 1),
                new IotScenario.Topics(3, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(2, false)),
                new IotScenario.Applications(1, 1, "app-", new IotScenario.Client(1, 1), null, null, null, null, false,
                        null, null, null, 1, null, "stream", null), null, 300);
    }

    private static AsyncStreamConsumer<byte[]> closeable(StreamConsumer<byte[]> consumer) {
        AsyncStreamConsumer<byte[]> async = mock();
        when(consumer.async()).thenReturn(async);
        when(async.close()).thenReturn(CompletableFuture.completedFuture(null));
        return async;
    }

    @Test
    public void subscribesToEveryTopicAtOnceAndClosesAllWhenOneFails() {
        List<CompletableFuture<StreamConsumer<byte[]>>> subscribing = new ArrayList<>();
        PulsarClient client = mock();
        when(client.newStreamConsumer(any())).thenAnswer(call -> {
            StreamConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
            CompletableFuture<StreamConsumer<byte[]>> future = new CompletableFuture<>();
            when(builder.subscribeAsync()).thenReturn(future);
            synchronized (subscribing) {
                subscribing.add(future);
                if (subscribing.size() == 3) {
                    subscribing.notifyAll();
                }
            }
            return builder;
        });
        CompletableFuture<ScalablePod> opening = CompletableFuture.supplyAsync(() -> {
            try {
                return ScalablePod.open(client, scenario(), 0, 0, (message, recent, receivedNanos) -> true,
                        new ReceiptGate(), null, details, error -> { });
            } catch (PulsarClientException e) {
                throw new IllegalStateException(e);
            }
        });
        // Every subscription begins before the first one has an answer
        verify(client, timeout(10_000).times(3)).newStreamConsumer(any());
        synchronized (subscribing) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (subscribing.size() < 3 && System.nanoTime() - deadline < 0) {
                try {
                    subscribing.wait(100);
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
        StreamConsumer<byte[]> first = mock();
        AsyncStreamConsumer<byte[]> firstAsync = closeable(first);
        StreamConsumer<byte[]> last = mock();
        AsyncStreamConsumer<byte[]> lastAsync = closeable(last);
        subscribing.get(0).complete(first);
        subscribing.get(1).completeExceptionally(new PulsarClientException("no topic"));
        verify(firstAsync, timeout(10_000)).close();
        // The one that is still opening is waited for, and closed too
        assertThat(opening).isNotDone();
        subscribing.get(2).complete(last);
        assertThatThrownBy(() -> opening.get(10, TimeUnit.SECONDS)).hasStackTraceContaining("no topic");
        verify(lastAsync).close();
    }

    // As the V5 client creates it, which has no public way to do so
    private static Message<byte[]> message() throws Exception {
        org.apache.pulsar.client.api.Message<byte[]> v4 = mock();
        when(v4.getMessageId()).thenReturn(new MessageIdImpl(1, 1, -1));
        Constructor<?> constructor = Class.forName("org.apache.pulsar.client.impl.v5.MessageV5")
                .getDeclaredConstructor(org.apache.pulsar.client.api.Message.class, long.class);
        constructor.setAccessible(true);
        @SuppressWarnings("unchecked")
        Message<byte[]> message = (Message<byte[]>) constructor.newInstance(v4, 0L);
        return message;
    }

    @Test
    public void acknowledgesTheMessageInWorkBeforeItsConsumersClose() throws Exception {
        List<StreamConsumer<byte[]>> consumers = new ArrayList<>();
        List<AsyncStreamConsumer<byte[]>> closers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            StreamConsumer<byte[]> consumer = mock();
            consumers.add(consumer);
            closers.add(closeable(consumer));
            // The others wait for messages all the time
            when(consumer.receive(any())).thenAnswer(call -> {
                Thread.sleep(((Duration) call.getArgument(0)).toMillis());
                return null;
            });
        }
        Message<byte[]> message = message();
        doReturn(message).when(consumers.get(1)).receive(any());
        PulsarClient client = mock();
        Iterator<StreamConsumer<byte[]>> subscribed = consumers.iterator();
        when(client.newStreamConsumer(any())).thenAnswer(call -> {
            StreamConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
            when(builder.subscribeAsync()).thenReturn(CompletableFuture.completedFuture(subscribed.next()));
            return builder;
        });
        CountDownLatch working = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        ScalablePod pod = ScalablePod.open(client, scenario(), 0, 0, (received, recent, receivedNanos) -> {
            working.countDown();
            try {
                return finish.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }, new ReceiptGate(), null, details, failures::add);
        assertThat(working.await(10, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> closed = pod.closeAsync();
        // Longer than the other threads need to see it
        Thread.sleep(500);
        assertThat(closed).isNotDone();
        for (AsyncStreamConsumer<byte[]> closer : closers) {
            verify(closer, never()).close();
        }
        finish.countDown();
        closed.get(10, TimeUnit.SECONDS);
        InOrder inOrder = inOrder(consumers.get(1), closers.get(1));
        inOrder.verify(consumers.get(1)).acknowledgeCumulative(message.id());
        inOrder.verify(closers.get(1)).close();
        // It took no other message after that
        verify(consumers.get(1), times(1)).receive(any());
        verify(closers.get(0)).close();
        verify(closers.get(2)).close();
        assertThat(failures).isEmpty();
    }

    @Test
    public void redeliversFailedMessagesAfterTheDelayAndNamesTheDeadLetterTopic() throws Exception {
        IotScenario scenario = new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 0), 10, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000, "string"),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, false, true, null), null, 1),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(2, false)),
                new IotScenario.Applications(1, 1, "app-", new IotScenario.Client(1, 1), null, null, null, null, false,
                        null, null, null, 1, null, "queue", null),
                new IotScenario.Behaviors(null, null, new IotScenario.ProcessingFailures(0.1, 0.1, null, 2_000, 3)),
                300);
        Message<byte[]> message = message();
        QueueConsumer<byte[]> consumer = queueConsumer(message);
        QueueConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
        when(builder.subscribeAsync()).thenReturn(CompletableFuture.completedFuture(consumer));
        PulsarClient client = mock();
        when(client.newQueueConsumer(any())).thenAnswer(call -> builder);
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        // Every message fails
        ScalablePod pod = ScalablePod.open(client, scenario, 0, 0, (received, recent, receivedNanos) -> false,
                new ReceiptGate(), null, details, failures::add);
        verify(consumer, timeout(10_000)).negativeAcknowledge(message.id());
        pod.closeAsync().get(10, TimeUnit.SECONDS);
        verify(consumer, never()).acknowledge(any(MessageId.class));
        verify(builder).negativeAckRedeliveryBackoff(argThat(backoff ->
                backoff.initialInterval().equals(Duration.ofSeconds(2))
                        && backoff.maxInterval().equals(Duration.ofSeconds(2))));
        verify(builder).deadLetterPolicy(argThat(policy -> policy.maxRedeliverCount() == 3
                && "topic://public/default/iot-app-0-DLQ".equals(policy.deadLetterTopic())));

        Message<byte[]> deadLetter = message();
        QueueConsumer<byte[]> deadLetters = queueConsumer(deadLetter);
        QueueConsumerBuilder<byte[]> deadLetterBuilder = mock(RETURNS_SELF);
        when(deadLetterBuilder.subscribe()).thenReturn(deadLetters);
        when(client.newQueueConsumer(any())).thenAnswer(call -> deadLetterBuilder);
        ScalablePod deadLetterPod = ScalablePod.openDeadLetters(client, scenario, 0, "dead-letters",
                (received, recent, receivedNanos) -> true, new ReceiptGate(), details, failures::add);
        verify(deadLetters, timeout(10_000)).acknowledge(deadLetter.id());
        deadLetterPod.closeAsync().get(10, TimeUnit.SECONDS);
        verify(deadLetterBuilder).topic("topic://public/default/iot-app-0-DLQ");
        assertThat(failures).isEmpty();
    }

    // With one message, and then none
    private static QueueConsumer<byte[]> queueConsumer(Message<byte[]> message) throws Exception {
        QueueConsumer<byte[]> consumer = mock();
        AsyncQueueConsumer<byte[]> async = mock();
        when(async.close()).thenReturn(CompletableFuture.completedFuture(null));
        when(consumer.async()).thenReturn(async);
        doReturn(message).doAnswer(call -> {
            Thread.sleep(((Duration) call.getArgument(0)).toMillis());
            return null;
        }).when(consumer).receive(any());
        return consumer;
    }

    @Test
    public void waitsForTheListenerOfAV4PodBeforeItsConsumerCloses() throws Exception {
        Consumer<byte[]> consumer = mock();
        PodClients.PodClient client = mock();
        ReceiptGate receipts = new ReceiptGate();
        assertThat(receipts.enter()).isTrue();
        CompletableFuture<Void> closed = CompletableFuture.runAsync(() -> {
            try {
                new TelemetryConsumer.ClientAndConsumer(client, consumer, List.of(), null, receipts).close();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        Thread.sleep(200);
        verify(consumer, never()).close();
        // A message that comes now isn't processed
        assertThat(receipts.enter()).isFalse();
        receipts.exit();
        closed.get(10, TimeUnit.SECONDS);
        verify(consumer).close();
    }

    @Test
    public void waitsForTheListenerOfAV4PodAlsoWhenTheApplicationEnds() throws Exception {
        Consumer<byte[]> consumer = mock();
        when(consumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        PodClients.PodClient client = mock();
        when(client.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        ReceiptGate receipts = new ReceiptGate();
        assertThat(receipts.enter()).isTrue();
        CompletableFuture<Void> closed = new TelemetryConsumer.ClientAndConsumer(client, consumer, List.of(), null,
                receipts).closeAsync();
        Thread.sleep(200);
        verify(consumer, never()).closeAsync();
        assertThat(receipts.enter()).isFalse();
        receipts.exit();
        closed.get(10, TimeUnit.SECONDS);
        verify(consumer).closeAsync();
    }

    @Test
    public void closesAConsumerThatOpenedWithoutWaitingForOneThatIsStillOpening() throws Exception {
        CompletableFuture<StreamConsumer<byte[]>> pending = new CompletableFuture<>();
        StreamConsumer<byte[]> last = mock();
        AsyncStreamConsumer<byte[]> lastAsync = closeable(last);
        Iterator<CompletableFuture<StreamConsumer<byte[]>>> subscriptions = List.of(
                CompletableFuture.<StreamConsumer<byte[]>>failedFuture(new PulsarClientException("no topic")),
                pending, CompletableFuture.completedFuture(last)).iterator();
        PulsarClient client = mock();
        when(client.newStreamConsumer(any())).thenAnswer(call -> {
            StreamConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
            when(builder.subscribeAsync()).thenReturn(subscriptions.next());
            return builder;
        });
        CompletableFuture<ScalablePod> opening = CompletableFuture.supplyAsync(() -> {
            try {
                return ScalablePod.open(client, scenario(), 0, 0, (message, recent, receivedNanos) -> true,
                        new ReceiptGate(), null, details, error -> { });
            } catch (PulsarClientException e) {
                throw new IllegalStateException(e);
            }
        });
        verify(lastAsync, timeout(10_000)).close();
        assertThat(opening).isNotDone();
        StreamConsumer<byte[]> late = mock();
        AsyncStreamConsumer<byte[]> lateAsync = closeable(late);
        pending.complete(late);
        assertThatThrownBy(() -> opening.get(10, TimeUnit.SECONDS)).hasStackTraceContaining("no topic");
        verify(lateAsync).close();
    }

    @Test
    public void endsTheThreadsOfACrashedPodThatReceivesNothing() throws Exception {
        CountDownLatch receiving = new CountDownLatch(3);
        PulsarClient client = mock();
        when(client.newStreamConsumer(any())).thenAnswer(call -> {
            StreamConsumer<byte[]> consumer = mock();
            when(consumer.receive(any())).thenAnswer(receive -> {
                receiving.countDown();
                Thread.sleep(((Duration) receive.getArgument(0)).toMillis());
                return null;
            });
            // A thread that waits without a limit wouldn't end
            when(consumer.receive()).thenAnswer(receive -> {
                receiving.countDown();
                Thread.sleep(Long.MAX_VALUE);
                return null;
            });
            StreamConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
            when(builder.subscribeAsync()).thenReturn(CompletableFuture.completedFuture(consumer));
            return builder;
        });
        // A pod index that no other test has, for the threads' names
        ScalablePod pod = ScalablePod.open(client, scenario(), 0, 77, (message, recent, receivedNanos) -> true,
                new ReceiptGate(), null, details, error -> { });
        assertThat(receivingThreads()).hasSize(3);
        assertThat(receiving.await(10, TimeUnit.SECONDS)).isTrue();
        // Nothing closes its consumers
        pod.abandon();
        for (Thread thread : receivingThreads()) {
            thread.join(10_000);
        }
        assertThat(receivingThreads()).isEmpty();
    }

    @Test
    public void tellsThatThePodOfADuplicateCrashed() throws Exception {
        String topic = "segment://public/default/iot-0/0000-7fff-0";
        Message<byte[]> message = message();
        Object id = new MessageIdImpl(1, 1, -1);
        BlockingQueue<Message<byte[]>> messages = new LinkedBlockingQueue<>(List.of(message));
        PulsarClient client = mock();
        when(client.newStreamConsumer(any())).thenAnswer(call -> {
            StreamConsumer<byte[]> consumer = mock();
            when(consumer.receive(any())).thenAnswer(receive -> messages.poll(10, TimeUnit.MILLISECONDS));
            StreamConsumerBuilder<byte[]> builder = mock(RETURNS_SELF);
            when(builder.subscribeAsync()).thenReturn(CompletableFuture.completedFuture(consumer));
            return builder;
        });
        CountDownLatch received = new CountDownLatch(1);
        Path file = Files.createTempDirectory("delivery-details").resolve(DeliveryDetails.FILE_NAME);
        try (DeliveryDetails crash = new DeliveryDetails(4)) {
            ScalablePod pod = ScalablePod.open(client, scenario(), 0, 77, (first, recent, receivedNanos) -> {
                recent.received(7, 1, id, receivedNanos);
                received.countDown();
                return true;
            }, new ReceiptGate(), null, crash, error -> { });
            assertThat(received.await(10, TimeUnit.SECONDS)).isTrue();
            pod.abandon();
            for (Thread thread : receivingThreads()) {
                thread.join(10_000);
            }
            // Another pod gets the message
            DeliveryDetails.Recent next = crash.thread(1, new DeliveryDetails.PodClose());
            long nanos = System.nanoTime();
            next.received(7, 1, id, nanos);
            crash.add(DeliveryDetails.Kind.DUPLICATE, topic, 7, 1, id, 1, nanos, 1, next);
            next.acknowledging();
            next.acknowledged();
            crash.close();
            crash.write(file);
        }
        assertThat(Files.readAllLines(file)).hasSize(2).last().asString().startsWith("DUPLICATE,CRASHED,");
    }

    private static List<Thread> receivingThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("iot-application-0-pod-77-")).toList();
    }
}
