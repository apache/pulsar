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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A consumer that moves to another cluster with {@link PulsarClient#updateServiceUrl} must not apply the state of the
 * previous cluster to the new one. Each cluster allocates its own ledger and entry IDs. The tests give the topic the
 * same ledger ID on both clusters, so that a message of cluster A has the ID of a different message of cluster B:
 * what the consumer keeps from A then acknowledges, filters out or skips B's messages.
 */
@Test(groups = "broker-replication")
public class ClusterSwitchConsumerTest extends ReplicatorTestBase {
    private static final int MESSAGES = 20;
    // Only part of the messages, so the acked ones can be told apart from the rest
    private static final int ACKED = 10;
    private static final String SUBSCRIPTION = "sub";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Override
    @BeforeClass(timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @DataProvider
    public Object[][] acks() {
        // subscription type, cumulative ack, whether A received the acks before the switch
        return new Object[][] {
                {SubscriptionType.Failover, true, true},
                {SubscriptionType.Failover, true, false},
                {SubscriptionType.Shared, false, false},
        };
    }

    /**
     * The acks of A's messages, either sent to A or still pending at the switch, neither filter out the messages of B
     * with the same IDs nor acknowledge them on B. The receipts of the pending individual acks fail.
     */
    @Test(dataProvider = "acks")
    public void testAcksOfPreviousClusterAreNotAppliedOnNewCluster(SubscriptionType type, boolean cumulative,
                                                                    boolean ackSent) throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        assertThat(onA.get("a-0")).as("the clusters must assign the same IDs").isEqualTo(onB.get("b-0"));

        List<CompletableFuture<Void>> receipts = new ArrayList<>();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscriptionType(type).isAckReceiptEnabled(!ackSent)
                     // Sent: the default grouping, whose acks also filter out the duplicate deliveries.
                     // Pending: the acks wait for a flush that only comes after the switch.
                     .acknowledgmentGroupTime(ackSent ? 100 : 3600_000, MILLISECONDS).subscribe()) {
            Map<String, Message<String>> fromA = receive(consumer, onA);
            assertThat(fromA.keySet()).isEqualTo(onA.keySet());
            if (cumulative) {
                receipts.add(consumer.acknowledgeCumulativeAsync(fromA.get("a-" + (ACKED - 1))));
            } else {
                for (int i = 0; i < ACKED; i++) {
                    receipts.add(consumer.acknowledgeAsync(fromA.get("a-" + i)));
                }
            }
            if (ackSent) {
                FutureUtil.waitForAll(receipts).get(TIMEOUT.toMillis(), MILLISECONDS);
                await().atMost(TIMEOUT).until(() -> backlog(admin1, topic) == MESSAGES - ACKED);
            }

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertThat(receive(consumer, onB).keySet()).as("messages of B delivered after the switch")
                    .isEqualTo(onB.keySet());
            // Only the individual acks: a grouped cumulative ack completes its receipt as soon as it is queued
            if (!ackSent && !cumulative) {
                for (CompletableFuture<Void> receipt : receipts) {
                    assertThat(receipt).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                            .withCauseInstanceOf(PulsarClientException.MessageAcknowledgeException.class);
                }
            }
        }
        assertThat(backlog(admin2, topic)).as("backlog of B").isEqualTo(MESSAGES);
    }

    /**
     * A reader, whose subscription is non-durable, keeps no position of A on B: it neither answers
     * {@link Reader#hasMessageAvailable} with the last message of A, nor restarts after the last message it read from
     * A.
     */
    @Test
    public void testReaderDoesNotUsePositionsOfPreviousCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Reader<String> reader = client.newReader(Schema.STRING).topic(topic).subscriptionName("reader")
                     .startMessageId(MessageId.earliest).create()) {
            assertThat(receive(reader::readNext, onA).keySet()).isEqualTo(onA.keySet());
            // Also gets the last message ID of A
            assertThat(reader.hasMessageAvailable()).as("message available on A after reading all").isFalse();

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
            // The reader subscribes on B once it forgot the state of A
            await().atMost(TIMEOUT).until(() -> admin2.topics().getStats(topic).getSubscriptions()
                    .containsKey("reader") && reader.isConnected());

            assertThat(reader.hasMessageAvailable()).as("message available on B, which has none").isFalse();
            Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
            assertThat(onA.get("a-0")).as("the clusters must assign the same IDs").isEqualTo(onB.get("b-0"));
            assertThat(receive(reader::readNext, onB).keySet()).as("messages of B read after the switch")
                    .isEqualTo(onB.keySet());
        }
    }

    /**
     * The negative acks of A's messages do not redeliver the messages of B with the same IDs.
     */
    @Test
    public void testNegativeAcksOfPreviousClusterAreNotAppliedOnNewCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        assertThat(onA.get("a-0")).as("the clusters must assign the same IDs").isEqualTo(onB.get("b-0"));

        // Long enough for the consumer to be connected to B when the delay elapses: a redelivery request without a
        // connection is dropped
        Duration nackDelay = Duration.ofSeconds(3);
        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscriptionType(SubscriptionType.Shared)
                     .negativeAckRedeliveryDelay(nackDelay.toMillis(), MILLISECONDS).subscribe()) {
            Map<String, Message<String>> fromA = receive(consumer, onA);
            assertThat(fromA.keySet()).isEqualTo(onA.keySet());
            long redeliveryTime = System.currentTimeMillis() + nackDelay.toMillis();
            for (int i = 0; i < ACKED; i++) {
                consumer.negativeAcknowledge(fromA.get("a-" + i));
            }

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertThat(receive(consumer, onB).keySet()).as("messages of B delivered after the switch")
                    .isEqualTo(onB.keySet());
            // Wait past the time of the redelivery, with a margin
            long quietMillis = redeliveryTime + 2000 - System.currentTimeMillis();
            Message<String> redelivered = consumer.receive((int) Math.max(quietMillis, 1), MILLISECONDS);
            assertThat(redelivered == null ? null : redelivered.getValue()).as("message redelivered on B").isNull();
        }
    }

    /**
     * A seek that waits for a connection when the client switches is interrupted: its position is one of the previous
     * cluster, so it must not be applied on the new one. The seek fails with a retriable error and the consumer
     * receives the messages of B from the subscription's position.
     */
    @Test
    public void testSeekInProgressIsNotAppliedOnNewCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        assertThat(onA.get("a-0")).as("the clusters must assign the same IDs").isEqualTo(onB.get("b-0"));

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscribe()) {
            // Without a connection, the seek waits for the next one
            client.updateServiceUrl(unreachableServiceUrl());
            await().atMost(TIMEOUT).until(() -> !consumer.isConnected());
            CompletableFuture<Void> seek = consumer.seekAsync(onA.get("a-" + ACKED));

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertThat(seek).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarClientException.ConnectException.class);
            assertThat(receive(consumer, onB).keySet()).as("messages of B delivered after the switch")
                    .isEqualTo(onB.keySet());
        }
    }

    /**
     * A chunked message that A delivered only in part is not completed with a chunk of B. The producer derives the
     * UUID of a chunked message from its name and sequence ID, so a chunk of B can carry the UUID of a partial message
     * of A.
     */
    @Test
    public void testPartialChunkedMessageOfPreviousClusterIsNotCompletedOnNewCluster() throws Exception {
        String topic = newTopic();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscribe()) {
            publishChunk(pulsar1, topic, 0, "a");
            send(pulsar1, topic, "a-end");
            // The consumer receives the messages in order: it holds the first chunk once it received the next message
            assertThat(consumer.receive((int) TIMEOUT.toMillis(), MILLISECONDS).getValue()).isEqualTo("a-end");

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
            publishChunk(pulsar2, topic, 1, "b");
            send(pulsar2, topic, "b-end");

            Message<String> message = consumer.receive((int) TIMEOUT.toMillis(), MILLISECONDS);
            assertThat(message).as("message of B").isNotNull();
            assertThat(message.getValue()).as("first message of B").isEqualTo("b-end");
        }
    }

    /**
     * The messages of A that a partitioned consumer already moved from its partition's consumer to its own queue are
     * dropped after the switch: the application would acknowledge them on B.
     */
    @Test
    public void testBufferedMessagesOfPreviousClusterAreNotDeliveredByPartitionedConsumer() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://pulsar/ns1/cluster-switch-partitioned");
        // The configuration store, which holds the partitioned metadata, is shared by the clusters
        admin1.topics().createPartitionedTopic(topic, 1);
        String partition = TopicName.get(topic).getPartition(0).toString();
        alignLedgers(partition);
        Map<String, MessageId> onA = produce(pulsar1, partition, "a-");
        Map<String, MessageId> onB = produce(pulsar2, partition, "b-");
        assertThat(onA.get("a-0")).as("the clusters must assign the same IDs").isEqualTo(onB.get("b-0"));

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscribe()) {
            assertThat(consumer.receive((int) TIMEOUT.toMillis(), MILLISECONDS).getValue()).isEqualTo("a-0");
            // The queue of the partitioned consumer itself, not of its partition's consumer
            await().atMost(TIMEOUT).until(() -> consumer.getStats().getMsgNumInReceiverQueue() == MESSAGES - 1);

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
            // Until the partition's consumer connects to B, the consumer may still deliver the messages of A, as
            // before the switch. Its reset queues the drop on the partitioned consumer's executor before subscribing
            // on B: the wait for B's stats gives the drop time to run.
            await().atMost(TIMEOUT).until(() -> !admin2.topics().getStats(partition).getSubscriptions()
                    .get(SUBSCRIPTION).getConsumers().isEmpty());

            assertThat(receive(consumer, onB).keySet()).as("messages of B delivered after the switch")
                    .isEqualTo(onB.keySet());
        }
    }

    /**
     * The messages of A that the consumer already handed to the listener executor, queued behind a message that the
     * listener is still processing at the switch, are dropped: the listener gets only B's messages after it.
     */
    @Test
    public void testQueuedListenerTasksOfPreviousClusterAreDropped() throws Exception {
        String topic = newTopic();
        assertQueuedListenerTasksOfPreviousClusterAreDropped(topic, topic);
    }

    /**
     * As {@link #testQueuedListenerTasksOfPreviousClusterAreDropped()}, for a partitioned consumer: its listener tasks
     * hold the messages of its partition's consumer, whose switch tells them apart.
     */
    @Test
    public void testQueuedListenerTasksOfPreviousClusterAreDroppedByPartitionedConsumer() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://pulsar/ns1/cluster-switch-partitioned");
        admin1.topics().createPartitionedTopic(topic, 1);
        String partition = TopicName.get(topic).getPartition(0).toString();
        alignLedgers(partition);
        assertQueuedListenerTasksOfPreviousClusterAreDropped(topic, partition);
    }

    /**
     * Subscribe a listener to {@code topic} on A, hold it on a-0 while the rest of A's messages queue behind it, switch
     * to B, then release it: only a-0 of A's messages reaches the listener, and all of B's do.
     *
     * @param partition where the messages are produced and the subscription is looked up: {@code topic} itself, or its
     *                  only partition
     */
    private void assertQueuedListenerTasksOfPreviousClusterAreDropped(String topic, String partition)
            throws Exception {
        produce(pulsar1, partition, "a-");
        Map<String, MessageId> onB = produce(pulsar2, partition, "b-");
        CountDownLatch processing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     // Tracks the messages for the ack timeout, without any timeout during the test
                     .ackTimeout(1, TimeUnit.HOURS)
                     .messageListener((c, message) -> {
                         delivered.add(message.getValue());
                         if (message.getValue().equals("a-0")) {
                             processing.countDown();
                             try {
                                 release.await();
                             } catch (InterruptedException e) {
                                 Thread.currentThread().interrupt();
                             }
                         }
                     }).subscribe()) {
            try {
                assertThat(processing.await(TIMEOUT.toMillis(), MILLISECONDS)).as("listener processing a-0").isTrue();
                // With a listener, the stat counts the listener tasks: a-0's, and the rest of A's queued behind it
                await().atMost(TIMEOUT).until(() -> consumer.getStats().getMsgNumInReceiverQueue() == MESSAGES);

                client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
                await().atMost(TIMEOUT).until(() -> !admin2.topics().getStats(partition).getSubscriptions()
                        .get(SUBSCRIPTION).getConsumers().isEmpty());
                release.countDown();

                await().atMost(TIMEOUT).until(() -> delivered.containsAll(onB.keySet()));
                assertThat(delivered).as("messages of A delivered").filteredOn(value -> value.startsWith("a-"))
                        .containsExactly("a-0");
            } finally {
                // Before the close, not to leave the listener thread blocked
                release.countDown();
            }
        }
    }

    /**
     * A consumer without a receiver queue hands each message to its listener in a task of the listener executor. A
     * message of A whose task waits there across the switch is dropped, also when an interceptor replaced it with
     * another {@link Message}, which doesn't carry what the consumer recorded when the message arrived.
     */
    @Test
    public void testQueuedListenerTaskOfZeroQueueConsumerIsDroppedWhenInterceptorWrapsMessage() throws Exception {
        String topic = newTopic();
        produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        CountDownLatch blocking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch arrived = new CountDownLatch(1);
        List<String> delivered = new CopyOnWriteArrayList<>();

        // One listener thread, shared by both consumers: the blocker holds the zero-queue consumer's tasks behind it
        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).listenerThreads(1)
                .build();
             Consumer<String> blocker = client.newConsumer(Schema.STRING).topic(topic).subscriptionName("blocker")
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                     .messageListener((c, message) -> {
                         blocking.countDown();
                         try {
                             release.await();
                         } catch (InterruptedException e) {
                             Thread.currentThread().interrupt();
                         }
                     }).subscribe()) {
            try {
                assertThat(blocking.await(TIMEOUT.toMillis(), MILLISECONDS)).as("listener thread blocked").isTrue();
                try (Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic)
                        .subscriptionName(SUBSCRIPTION).receiverQueueSize(0)
                        // Tracks the messages for the ack timeout, without any timeout during the test
                        .ackTimeout(1, TimeUnit.HOURS)
                        .intercept(new WrappingInterceptor(arrived))
                        .messageListener((c, message) -> delivered.add(message.getValue())).subscribe()) {
                    // The consumer queues the listener task of a-0 before it handles the switch
                    assertThat(arrived.await(TIMEOUT.toMillis(), MILLISECONDS)).as("a-0 arrived").isTrue();

                    client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
                    await().atMost(TIMEOUT).until(() -> !admin2.topics().getStats(topic).getSubscriptions()
                            .get(SUBSCRIPTION).getConsumers().isEmpty());
                    release.countDown();

                    await().atMost(TIMEOUT).until(() -> delivered.containsAll(onB.keySet()));
                    assertThat(delivered).as("messages of A delivered").filteredOn(value -> value.startsWith("a-"))
                            .isEmpty();
                }
            } finally {
                // Before the close, not to leave the listener thread blocked
                release.countDown();
            }
        }
    }

    /**
     * Replaces each arriving message with a {@link Message} that delegates to it, as an interceptor may.
     */
    private static class WrappingInterceptor implements ConsumerInterceptor<String> {
        private final CountDownLatch arrived;

        WrappingInterceptor(CountDownLatch arrived) {
            this.arrived = arrived;
        }

        @Override
        @SuppressWarnings("unchecked")
        public Message<String> onArrival(Consumer<String> consumer, Message<String> message) {
            arrived.countDown();
            return (Message<String>) Proxy.newProxyInstance(Message.class.getClassLoader(),
                    new Class<?>[]{Message.class}, (proxy, method, args) -> {
                        try {
                            return method.invoke(message, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }

        @Override
        public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
            return message;
        }

        @Override
        public void onAcknowledge(Consumer<String> consumer, MessageId messageId, Throwable exception) {
        }

        @Override
        public void onAcknowledgeCumulative(Consumer<String> consumer, MessageId messageId, Throwable exception) {
        }

        @Override
        public void onNegativeAcksSend(Consumer<String> consumer, Set<MessageId> messageIds) {
        }

        @Override
        public void onAckTimeoutSend(Consumer<String> consumer, Set<MessageId> messageIds) {
        }

        @Override
        public void close() {
        }
    }

    /**
     * A consumer without a receiver queue asks the broker for one message per receive. A receive that waits when the
     * client switches gets a message of B: the consumer asks B for it once it subscribed there.
     */
    @Test
    public void testPendingReceiveOfZeroQueueConsumerCompletesOnNewCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .receiverQueueSize(0).subscribe()) {
            // A has no message: the receive waits
            CompletableFuture<Message<String>> pending = consumer.receiveAsync();
            assertThat(pending).as("receive on A, which has no message").isNotDone();

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertThat(pending).succeedsWithin(TIMEOUT).extracting(Message::getValue).isEqualTo("b-0");
            assertThat(consumer.receiveAsync()).succeedsWithin(TIMEOUT).extracting(Message::getValue)
                    .isEqualTo("b-1");
        }
        assertThat(onB).hasSize(MESSAGES);
    }

    /**
     * The end of a topic terminated on A does not carry over to B, where the topic goes on. B reports its own end once
     * its copy is terminated too.
     */
    @Test
    public void testEndOfTopicOfPreviousClusterIsNotReportedOnNewCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscribe()) {
            for (Message<String> message : receive(consumer, onA).values()) {
                consumer.acknowledge(message);
            }
            admin1.topics().terminateTopic(topic);
            await().atMost(TIMEOUT).until(consumer::hasReachedEndOfTopic);

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            Map<String, Message<String>> fromB = receive(consumer, onB);
            assertThat(fromB.keySet()).as("messages of B delivered after the switch").isEqualTo(onB.keySet());
            assertThat(consumer.hasReachedEndOfTopic()).as("end of topic on B, which is not terminated").isFalse();

            for (Message<String> message : fromB.values()) {
                consumer.acknowledge(message);
            }
            admin2.topics().terminateTopic(topic);
            await().atMost(TIMEOUT).until(consumer::hasReachedEndOfTopic);
        }
    }

    @DataProvider
    public Object[][] readerStarts() {
        return new Object[][] {{MessageId.earliest}, {MessageId.latest}};
    }

    /**
     * An update to the same service URL, which a failover provider makes to apply new authentication or TLS settings,
     * only reconnects: a reader goes on after the last message it read, rather than restarting from its start position.
     */
    @Test(dataProvider = "readerStarts")
    public void testReaderKeepsPositionWhenServiceUrlIsUnchanged(MessageId start) throws Exception {
        String topic = newTopic();
        String serviceUrl = pulsar1.getBrokerServiceUrl();

        try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl).build();
             Reader<String> reader = client.newReader(Schema.STRING).topic(topic).subscriptionName("reader")
                     .startMessageId(start).create()) {
            Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
            assertThat(reader.readNext((int) TIMEOUT.toMillis(), MILLISECONDS)).isNotNull()
                    .extracting(Message::getValue).isEqualTo("a-0");
            String address = consumerAddress(admin1, topic, "reader");

            client.updateServiceUrl(serviceUrl);
            await().atMost(TIMEOUT).until(() -> {
                String reconnected = consumerAddress(admin1, topic, "reader");
                return reconnected != null && !reconnected.equals(address);
            });

            onA.remove("a-0");
            assertThat(receive(reader::readNext, onA).keySet()).as("messages read after the reconnection")
                    .isEqualTo(onA.keySet());
        }
    }

    /**
     * An update to the same service URL keeps the pending acks: they are sent after the reconnection.
     */
    @Test
    public void testPendingAcksAreSentWhenServiceUrlIsUnchanged() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        String serviceUrl = pulsar1.getBrokerServiceUrl();

        List<CompletableFuture<Void>> receipts = new ArrayList<>();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .isAckReceiptEnabled(true)
                     // The acks wait for a flush that only comes with the reconnection
                     .acknowledgmentGroupTime(3600_000, MILLISECONDS).subscribe()) {
            Map<String, Message<String>> fromA = receive(consumer, onA);
            assertThat(fromA.keySet()).isEqualTo(onA.keySet());
            for (int i = 0; i < ACKED; i++) {
                receipts.add(consumer.acknowledgeAsync(fromA.get("a-" + i)));
            }

            client.updateServiceUrl(serviceUrl);

            FutureUtil.waitForAll(receipts).get(TIMEOUT.toMillis(), MILLISECONDS);
        }
        assertThat(backlog(admin1, topic)).as("backlog of A").isEqualTo(MESSAGES - ACKED);
    }

    /**
     * Publish one of the 2 chunks of a message, as its producer would, on the cluster of {@code broker} only.
     */
    private static void publishChunk(PulsarService broker, String topic, int chunkId, String payload)
            throws Exception {
        MessageMetadata metadata = new MessageMetadata();
        metadata.setProducerName("chunk-producer");
        metadata.setSequenceId(0);
        metadata.setPublishTime(System.currentTimeMillis());
        metadata.setUuid("chunk-producer-0");
        metadata.setChunkId(chunkId);
        metadata.setNumChunksFromMsg(2);
        metadata.setTotalChunkMsgSize(2);
        metadata.addReplicateTo("__local__");
        ByteBuf entry = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata,
                Unpooled.wrappedBuffer(payload.getBytes(StandardCharsets.UTF_8)));
        try {
            Topic persistentTopic = broker.getBrokerService().getTopic(topic, false).get().orElseThrow();
            CompletableFuture<Void> published = new CompletableFuture<>();
            persistentTopic.publishMessage(entry, new Topic.PublishContext() {
                @Override
                public boolean isChunked() {
                    return true;
                }

                @Override
                public void completed(Exception e, long ledgerId, long entryId) {
                    if (e == null) {
                        published.complete(null);
                    } else {
                        published.completeExceptionally(e);
                    }
                }
            });
            published.get(TIMEOUT.toMillis(), MILLISECONDS);
        } finally {
            entry.release();
        }
    }

    private static void send(PulsarService broker, String topic, String value) throws Exception {
        try (Producer<String> producer = broker.getClient().newProducer(Schema.STRING).topic(topic).create()) {
            producer.newMessage().value(value).disableReplication().send();
        }
    }

    private static String unreachableServiceUrl() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return "pulsar://127.0.0.1:" + socket.getLocalPort();
        }
    }

    /**
     * Create a topic whose current ledger has the same ID on both clusters, with {@link #SUBSCRIPTION} at the
     * earliest position.
     */
    private String newTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://pulsar/ns1/cluster-switch");
        alignLedgers(topic);
        return topic;
    }

    /**
     * Give the current ledger of {@code topic}, a non-partitioned topic or a partition, the same ID on both clusters,
     * with {@link #SUBSCRIPTION} at the earliest position.
     */
    private void alignLedgers(String topic) throws Exception {
        admin1.topics().createSubscription(topic, SUBSCRIPTION, MessageId.earliest);
        admin2.topics().createSubscription(topic, SUBSCRIPTION, MessageId.earliest);
        // Each unload rolls the topic over to a new ledger: move the cluster that is behind forward
        for (int attempt = 0; ; attempt++) {
            long ledgerOnA = currentLedger(admin1, topic);
            long ledgerOnB = currentLedger(admin2, topic);
            if (ledgerOnA == ledgerOnB) {
                return;
            }
            assertThat(attempt).as("could not give the topic the same ledger on both clusters").isLessThan(200);
            (ledgerOnA < ledgerOnB ? admin1 : admin2).topics().unload(topic);
        }
    }

    private static long currentLedger(PulsarAdmin admin, String topic) throws Exception {
        var ledgers = admin.topics().getInternalStats(topic).ledgers;
        return ledgers.get(ledgers.size() - 1).ledgerId;
    }

    private static long backlog(PulsarAdmin admin, String topic) throws Exception {
        return admin.topics().getStats(topic).getSubscriptions().get(SUBSCRIPTION).getMsgBacklog();
    }

    /**
     * The address of the connection of the first consumer of {@code subscription}, which changes when the consumer
     * reconnects, or null if the subscription has no consumer.
     */
    private static String consumerAddress(PulsarAdmin admin, String topic, String subscription) throws Exception {
        var stats = admin.topics().getStats(topic).getSubscriptions().get(subscription);
        return stats == null || stats.getConsumers().isEmpty() ? null : stats.getConsumers().get(0).getAddress();
    }

    /**
     * Publish {@link #MESSAGES} messages, without batching or replication, on the cluster of {@code broker} only.
     */
    private static Map<String, MessageId> produce(PulsarService broker, String topic, String prefix)
            throws Exception {
        Map<String, MessageId> ids = new LinkedHashMap<>();
        try (Producer<String> producer = broker.getClient().newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create()) {
            for (int i = 0; i < MESSAGES; i++) {
                String value = prefix + i;
                ids.put(value, producer.newMessage().value(value).disableReplication().send());
            }
        }
        return ids;
    }

    /**
     * Receive the messages of {@code expected} until all of them arrived or {@link #TIMEOUT} elapsed, failing on any
     * other message.
     */
    private static Map<String, Message<String>> receive(Consumer<String> consumer, Map<String, MessageId> expected)
            throws Exception {
        return receive(consumer::receive, expected);
    }

    private static Map<String, Message<String>> receive(Receiver receiver, Map<String, MessageId> expected)
            throws Exception {
        Map<String, Message<String>> received = new LinkedHashMap<>();
        long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
        while (received.size() < expected.size()) {
            long remaining = deadline - System.currentTimeMillis();
            Message<String> message = remaining > 0 ? receiver.receive((int) remaining, MILLISECONDS) : null;
            if (message == null) {
                break;
            }
            assertThat(expected).as("unexpected message").containsKey(message.getValue());
            received.putIfAbsent(message.getValue(), message);
        }
        return received;
    }

    /**
     * {@link Consumer#receive(int, TimeUnit)} or {@link Reader#readNext(int, TimeUnit)}.
     */
    private interface Receiver {
        Message<String> receive(int timeout, TimeUnit unit) throws PulsarClientException;
    }
}
