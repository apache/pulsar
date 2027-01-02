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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import io.netty.util.HashedWheelTimer;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The position vector of a message may only cover messages that the application receives before it: a cumulative
 * ack of the message acknowledges everything the vector covers.
 *
 * <p>The tests stall one segment's receive loop between publishing its message's position and enqueueing the
 * message, while another segment's loop, on another thread, delivers its own.
 */
public class ScalableStreamConsumerPositionVectorTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/position-vector-test");
    private static final TopicName OTHER_TOPIC = TopicName.get("topic://public/default/position-vector-other");
    private static final long STALLED_SEGMENT = 0;

    /** The pending receive of each segment consumer, completed by the test. */
    private final Map<Long, CompletableFuture<Message<byte[]>>> pendingReceives = new ConcurrentHashMap<>();
    /** The position each segment has been cumulatively acked up to. */
    private final Map<Long, MessageId> acked = new ConcurrentHashMap<>();
    private final List<MessageId> individuallyAcked = new ArrayList<>();
    /** What went wrong in the hook: the receive loop handles what the hook throws, so the test must look here. */
    private final AtomicReference<Throwable> hookFailure = new AtomicReference<>();
    private CountDownLatch stalled;
    private CountDownLatch resume;
    private ExecutorService externalExecutor;
    private HashedWheelTimer timer;
    private PulsarClientV5 client;
    private StreamConsumer<byte[]> consumer;

    @BeforeMethod
    public void setup() {
        pendingReceives.clear();
        acked.clear();
        individuallyAcked.clear();
        hookFailure.set(null);
        stalled = new CountDownLatch(1);
        resume = new CountDownLatch(1);
        consumer = null;
        externalExecutor = Executors.newSingleThreadExecutor();
        timer = new HashedWheelTimer();
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(timer);
        when(v4.<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            ConsumerConfigurationData<byte[]> conf = invocation.getArgument(0);
            String topic = conf.getTopicNames().iterator().next();
            long segmentId = Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1));
            return CompletableFuture.completedFuture(segmentConsumer(segmentId));
        });
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        resume.countDown();
        if (consumer != null) {
            consumer.close();
        }
        externalExecutor.shutdownNow();
        timer.stop();
    }

    @Test(timeOut = 60_000)
    public void vectorCoversOnlyMessagesReceivedBefore() throws Exception {
        ScalableStreamConsumer<byte[]> impl = ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf(),
                mock(ScalableConsumerClient.class), TOPIC.toString(),
                List.of(segment(TOPIC, 0), segment(TOPIC, 1)), null).join();
        consumer = impl;
        impl.beforeEnqueueHook = this::stallFirstSegment;

        verifyVectorsCoverOnlyMessagesReceivedBefore(1);
    }

    /** A segment of the stalled message's own topic, and one of another topic. */
    @DataProvider
    public Object[][] otherSegments() {
        return new Object[][]{{1L}, {2L}};
    }

    @Test(timeOut = 60_000, dataProvider = "otherSegments")
    public void namespaceVectorCoversOnlyMessagesReceivedBefore(long otherSegment) throws Exception {
        Map<String, List<ActiveSegment>> assignments = Map.of(
                TOPIC.toString(), List.of(segment(TOPIC, 0), segment(TOPIC, 1)),
                OTHER_TOPIC.toString(), List.of(segment(OTHER_TOPIC, 2)));
        try (var watchers = mockConstruction(ScalableTopicsWatcher.class, (watcher, context) ->
                     when(watcher.start()).thenReturn(CompletableFuture.completedFuture(
                             List.copyOf(assignments.keySet()))));
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) ->
                     when(session.start()).thenReturn(CompletableFuture.completedFuture(
                             assignments.get(context.arguments().get(1).toString()))))) {
            consumer = MultiTopicStreamConsumer.createAsync(client, Schema.bytes(), conf(),
                    NamespaceName.get("public/default"), Map.of()).join();
        }
        ((MultiTopicStreamConsumer<byte[]>) consumer).beforeEnqueueHook = this::stallFirstSegment;

        verifyVectorsCoverOnlyMessagesReceivedBefore(otherSegment);
    }

    /** A cancelled receive must leave its message to the next one, or that one's ack covers a message lost here. */
    @Test(timeOut = 60_000)
    public void ackAfterACancelledReceiveMultiCoversOnlyReceivedMessages() throws Exception {
        consumer = ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf(),
                mock(ScalableConsumerClient.class), TOPIC.toString(),
                List.of(segment(TOPIC, 0), segment(TOPIC, 1)), null).join();
        var batch = consumer.async().receiveMulti(1, Duration.ofSeconds(30));
        externalExecutor.submit(() -> { }).get();
        assertTrue(batch.cancel(false));

        deliver(0).join();
        externalExecutor.submit(() -> { }).get();
        deliver(1).join();
        var msg = consumer.receive(Duration.ofSeconds(10));
        assertNotNull(msg);
        MessageIdV5 id = (MessageIdV5) msg.id();
        consumer.acknowledgeCumulative(id);
        assertEquals(acked, Map.of(id.segmentId(), id.v4MessageId()),
                "the ack covers a message that no receive returned");
    }

    @Test(timeOut = 60_000)
    public void sharedSegmentAckStopsAtTheReceivedMessage() throws Exception {
        ActiveSegment shared = new ActiveSegment(0, HashRange.full(), segment(TOPIC, 0).segmentTopicName(),
                null, List.of(0x8000), List.of(HashRange.of(0, 0x7fff)));
        consumer = ScalableStreamConsumer.createAsync(client, Schema.bytes(), conf(),
                mock(ScalableConsumerClient.class), TOPIC.toString(), List.of(shared)).join();

        MessageId first = new MessageIdImpl(1, 5, -1);
        MessageId second = new MessageIdImpl(1, 2, -1);
        MessageId third = new MessageIdImpl(1, 1, -1);
        assertTrue(pendingReceives.get(0L).complete(message(first)));
        var received = consumer.receive(Duration.ofSeconds(10));
        assertNotNull(received);

        // Redeliveries with earlier ledger positions are still waiting in the receive queue.
        assertTrue(pendingReceives.get(0L).complete(message(second)));
        assertTrue(pendingReceives.get(0L).complete(message(third)));
        consumer.acknowledgeCumulative(received.id());
        assertThat(individuallyAcked).containsExactly(first);

        // A repeated vector must not reach a later delivery, even if the same id turns up again.
        assertTrue(pendingReceives.get(0L).complete(message(first)));
        consumer.acknowledgeCumulative(received.id());
        assertThat(individuallyAcked).containsExactly(first);

        // A restored position must still cover all earlier deliveries, including higher ledger positions.
        assertNotNull(consumer.receive(Duration.ofSeconds(10)));
        var last = consumer.receive(Duration.ofSeconds(10));
        assertNotNull(last);
        consumer.acknowledgeCumulative(MessageIdV5.fromByteArray(last.id().toByteArray()));
        assertThat(individuallyAcked).containsExactly(first, second, third);
        var repeated = consumer.receive(Duration.ofSeconds(10));
        assertNotNull(repeated);
        consumer.acknowledgeCumulative(repeated.id());
        assertThat(individuallyAcked).containsExactly(first, second, third, first);
    }

    private void verifyVectorsCoverOnlyMessagesReceivedBefore(long otherSegment) throws Exception {
        Thread stalledThread = deliver(STALLED_SEGMENT);
        assertTrue(stalled.await(30, TimeUnit.SECONDS), "segment 0's message must reach the seam");
        Thread otherThread = deliver(otherSegment);
        // The other segment's message is either enqueued ahead of the stalled one, which ends its thread, or it
        // waits for the lock that the stalled thread holds.
        while (otherThread.isAlive() && !isWaitingForDeliveryLock(otherThread, stalledThread)) {
            assertNull(hookFailure.get(), "the hook failed");
            Thread.sleep(1);
        }
        resume.countDown();
        stalledThread.join();
        otherThread.join();
        assertNull(hookFailure.get(), "the hook failed");

        Map<Long, MessageId> received = new HashMap<>();
        for (int i = 0; i < 2; i++) {
            var msg = consumer.receive(Duration.ofSeconds(10));
            assertNotNull(msg, "both messages must be delivered");
            MessageIdV5 id = (MessageIdV5) msg.id();
            received.put(id.segmentId(), id.v4MessageId());
            assertEquals(coveredPositions(id), received,
                    "the vector of message #" + i + " must cover exactly what has been received");
            consumer.acknowledgeCumulative(id);
            assertEquals(acked, received, "acking message #" + i + " must ack exactly what has been received");
        }
    }

    /** What a cumulative ack of the message acknowledges. The segment ids are unique across the test's topics. */
    private static Map<Long, MessageId> coveredPositions(MessageIdV5 id) {
        if (id.multiTopicVector() == null) {
            return id.positionVector();
        }
        Map<Long, MessageId> positions = new HashMap<>();
        id.multiTopicVector().values().forEach(positions::putAll);
        return positions;
    }

    private void stallFirstSegment(MessageV5<byte[]> msg) {
        if (((MessageIdV5) msg.id()).segmentId() != STALLED_SEGMENT) {
            return;
        }
        stalled.countDown();
        try {
            if (!resume.await(50, TimeUnit.SECONDS)) {
                hookFailure.set(new TimeoutException("the test didn't resume the stalled delivery"));
            }
        } catch (InterruptedException e) {
            hookFailure.set(e);
        }
    }

    /** Whether the thread is entering a synchronized block of a stream consumer that the owner is in. */
    private static boolean isWaitingForDeliveryLock(Thread thread, Thread owner) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.getId(), 1);
        if (info == null || info.getThreadState() != Thread.State.BLOCKED
                || info.getLockOwnerId() != owner.getId() || info.getStackTrace().length == 0) {
            return false;
        }
        String blockedIn = info.getStackTrace()[0].getClassName();
        return blockedIn.equals(ScalableStreamConsumer.class.getName())
                || blockedIn.equals(MultiTopicStreamConsumer.class.getName());
    }

    /** Completes the segment's pending receive, on a thread of its own like the v4 consumers' executors. */
    private Thread deliver(long segmentId) {
        Message<byte[]> message = message(new MessageIdImpl(segmentId, 0, -1));
        Thread thread = new Thread(() -> pendingReceives.get(segmentId).complete(message), "segment-" + segmentId);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static ConsumerConfigurationData<byte[]> conf() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        return conf;
    }

    private static ActiveSegment segment(TopicName topic, long segmentId) {
        HashRange range = HashRange.of(0, 0xffff);
        return new ActiveSegment(segmentId, range,
                SegmentTopicName.fromParent(topic, range, segmentId).toString(), null, List.of(), List.of());
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message(MessageId id) {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(id);
        return message;
    }

    /** A segment consumer whose receives are completed by the test. */
    @SuppressWarnings("unchecked")
    private Consumer<byte[]> segmentConsumer(long segmentId) {
        List<CompletableFuture<Message<byte[]>>> receives = new ArrayList<>();
        return (Consumer<byte[]>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "receiveAsync" -> {
                        CompletableFuture<Message<byte[]>> receive = new CompletableFuture<>();
                        synchronized (receives) {
                            receives.add(receive);
                        }
                        pendingReceives.put(segmentId, receive);
                        yield receive;
                    }
                    case "acknowledgeAsync" -> {
                        individuallyAcked.addAll((List<MessageId>) args[0]);
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "acknowledgeCumulativeAsync" -> {
                        acked.put(segmentId, (MessageId) args[0]);
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "closeAsync" -> {
                        List<CompletableFuture<Message<byte[]>>> pending;
                        synchronized (receives) {
                            pending = new ArrayList<>(receives);
                        }
                        pending.forEach(receive -> receive.completeExceptionally(
                                new AlreadyClosedException("closed")));
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "segment-consumer-" + segmentId;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }
}
