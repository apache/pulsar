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
package org.apache.pulsar.client.impl;

import static org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest.retryStrategically;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Lists;
import io.netty.buffer.ByteBuf;
import io.netty.util.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.PartitionedTopicStats;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@SuppressWarnings({ "unchecked", "rawtypes" })
@Test(groups = "broker-impl")
@CustomLog
public class TopicsConsumerImplTest extends SharedPulsarBaseTest {
    private static final long testTimeout = 90000; // 1.5 min
    private final long ackTimeOutMillis = TimeUnit.SECONDS.toMillis(2);
    private int ttlDurationDefaultInSeconds;
    private boolean activeConsumerFailoverConsistentHashing;
    private boolean subscriptionOrderEnabledBeforeTest;

    @Override
    protected boolean checkClientHandlesClosed() {
        return true;
    }

    @BeforeMethod
    public void saveConfiguration() {
        ttlDurationDefaultInSeconds = getConfig().getTtlDurationDefaultInSeconds();
        activeConsumerFailoverConsistentHashing = getConfig().isActiveConsumerFailoverConsistentHashing();
        subscriptionOrderEnabledBeforeTest =
                getConfig().isActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreConfiguration() {
        getConfig().setTtlDurationDefaultInSeconds(ttlDurationDefaultInSeconds);
        getConfig().setActiveConsumerFailoverConsistentHashing(activeConsumerFailoverConsistentHashing);
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(
                subscriptionOrderEnabledBeforeTest);
    }

    // Verify subscribe topics from different namespace should return error.
    @Test(timeOut = testTimeout)
    public void testDifferentTopicsNameSubscribe() throws Exception {
        String key = "TopicsFromDifferentNamespace";
        final String subscriptionName = "my-ex-subscription-" + key;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + createNewNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + createNewNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 2. Create consumer
        try {
            @Cleanup
            Consumer consumer = pulsarClient.newConsumer()
                .topics(topicNames)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
            assertTrue(consumer instanceof MultiTopicsConsumerImpl);
        } catch (IllegalArgumentException e) {
            // expected for have different namespace
        }
    }

    @Test(timeOut = testTimeout)
    public void testRetryClusterTopic() throws Exception {
        String key = "testRetryClusterTopic";
        final String topicName = "persistent://" + getNamespace() + "/topic-1-" + key;
        @Cleanup
        Consumer consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("my-sub")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);
    }

    @Test(timeOut = testTimeout)
    public void testGetConsumersAndGetTopics() throws Exception {
        String key = "TopicsConsumerGet";
        final String subscriptionName = "my-ex-subscription-" + key;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .topic(topicName3)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);
        assertTrue(consumer.getTopic().startsWith(MultiTopicsConsumerImpl.DUMMY_TOPIC_NAME_PREFIX));

        List<String> topics = ((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitions();
        List<ConsumerImpl<byte[]>> consumers = ((MultiTopicsConsumerImpl) consumer).getConsumers();

        topics.forEach(topic -> log.info().attr("topic", topic).log("topic"));
        consumers.forEach(c -> log.info().attr("topic", c.getTopic()).log("consumer"));

        IntStream.range(0, 6).forEach(index ->
            assertEquals(consumers.get(index).getTopic(), topics.get(index)));

        assertEquals(((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitionedTopics().size(), 2);
        // each internal consumer's configuration has only its own topic, and the consumer's keeps all of them
        consumers.forEach(c -> assertEquals(c.conf.getTopicNames(), Set.of(c.getTopic())));
        assertEquals(((MultiTopicsConsumerImpl<byte[]>) consumer).conf.getTopicNames(),
                Set.of(topicName1, topicName2, topicName3));

        consumer.unsubscribe();
        consumer.close();
    }

    @Test
    public void testMaxAcknowledgmentGroupSize() throws Exception {
        final String topicName = "persistent://" + getNamespace() + "/topic1";
        int acknowledgmentGroupSize = 6;

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-sub")
                .acknowledgmentGroupTime(10000, TimeUnit.SECONDS)
                .maxAcknowledgmentGroupSize(acknowledgmentGroupSize)
                .subscribe();

        PersistentTopic topic = (PersistentTopic) getPulsar().getBrokerService().getOrCreateTopic(topicName).get();
        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) topic.getManagedLedger();
        ManagedCursorImpl cursor = (ManagedCursorImpl) managedLedger.getCursors().iterator().next();

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        MessageIdImpl ackMessageId = new MessageIdImpl(-1, -1, -1);
        for (int i = 0; i < 10; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            if (msg != null) {
                MessageId messageId = msg.getMessageId();
                consumer.acknowledge(msg);
                // When the acknowledgmentGroupSize message is confirmed, send ack will be triggered
                if (i == (acknowledgmentGroupSize - 1)) {
                    ackMessageId = (MessageIdImpl) messageId;
                }
            }
        }

        Awaitility.await().until(() -> cursor.getMarkDeletedPosition().getLedgerId() != -1);
        Position markDeletedPosition = cursor.getMarkDeletedPosition();
        long ledgerId = markDeletedPosition.getLedgerId();
        long entryId = markDeletedPosition.getEntryId();

        assertEquals(ledgerId, ackMessageId.getLedgerId());
        assertEquals(entryId, ackMessageId.getEntryId());

        producer.close();
        consumer.close();
    }

    @Test(timeOut = testTimeout)
    public void testSyncProducerAndConsumer() throws Exception {
        String key = "TopicsConsumerSyncTest";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 30;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 1. producer connect
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topicName3)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // 3. producer publish messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
            producer2.send((messagePredicate + "producer2-" + i).getBytes());
            producer3.send((messagePredicate + "producer3-" + i).getBytes());
        }

        int messageSet = 0;
        Message<byte[]> message = consumer.receive();
        do {
            assertTrue(message instanceof TopicMessageImpl);
            messageSet++;
            consumer.acknowledge(message);
            log.debug("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, totalMessages);

        consumer.unsubscribe();
        consumer.close();
        producer1.close();
        producer2.close();
        producer3.close();
    }

    @Test(timeOut = testTimeout)
    public void testAsyncConsumer() throws Exception {
        String key = "TopicsConsumerAsyncTest";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 30;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 1. producer connect
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topicName3)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // Asynchronously produce messages
        List<Future<MessageId>> futures = new ArrayList<>();
        for (int i = 0; i < totalMessages / 3; i++) {
            futures.add(producer1.sendAsync((messagePredicate + "producer1-" + i).getBytes()));
            futures.add(producer2.sendAsync((messagePredicate + "producer2-" + i).getBytes()));
            futures.add(producer3.sendAsync((messagePredicate + "producer3-" + i).getBytes()));
        }
        log.info().attr("complete", futures.size()).log("Waiting for async publish to complete");
        for (Future<MessageId> future : futures) {
            future.get();
        }

        log.info("start async consume");
        CountDownLatch latch = new CountDownLatch(totalMessages);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(1);
        executor.execute(() -> IntStream.range(0, totalMessages).forEach(index ->
            consumer.receiveAsync()
                .thenAccept(msg -> {
                    assertTrue(msg instanceof TopicMessageImpl);
                    try {
                        consumer.acknowledge(msg);
                    } catch (PulsarClientException e1) {
                        fail("message acknowledge failed", e1);
                    }
                    latch.countDown();
                    log.info()
                            .attr("index", index)
                            .attr("countDown", latch.getCount())
                            .log("receive index: , latch countDown");
                })
                .exceptionally(ex -> {
                    log.warn()
                            .attr("index", index)
                            .exceptionMessage(ex)
                            .log("Failed to receive message");
                    ex.printStackTrace();
                    return null;
                })));

        latch.await();
        log.info("success latch wait");

        consumer.unsubscribe();
        consumer.close();
        producer1.close();
        producer2.close();
        producer3.close();
    }

    @Test(timeOut = testTimeout)
    public void testConsumerUnackedRedelivery() throws Exception {
        String key = "TopicsConsumerRedeliveryTest";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 30;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 1. producer connect
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topicName3)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // 3. producer publish messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
            producer2.send((messagePredicate + "producer2-" + i).getBytes());
            producer3.send((messagePredicate + "producer3-" + i).getBytes());
        }

        // 4. Receiver receives the message, not ack, Unacked Message Tracker size should be totalMessages.
        Message<byte[]> message = consumer.receive();
        while (message != null) {
            assertTrue(message instanceof TopicMessageImpl);
            log.debug("Consumer received : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        }
        long size = ((MultiTopicsConsumerImpl<byte[]>) consumer).getUnAckedMessageTracker().size();
        log.debug(key + " Unacked Message Tracker size is " + size);
        assertEquals(size, totalMessages);

        // 5. Blocking call, redeliver should kick in, after receive and ack, Unacked Message Tracker size should be 0.
        message = consumer.receive();
        HashSet<String> hSet = new HashSet<>();
        do {
            assertTrue(message instanceof TopicMessageImpl);
            hSet.add(new String(message.getData()));
            consumer.acknowledge(message);
            log.debug("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        } while (message != null);

        size = ((MultiTopicsConsumerImpl<byte[]>) consumer).getUnAckedMessageTracker().size();
        log.debug(key + " Unacked Message Tracker size is " + size);
        assertEquals(size, 0);
        assertEquals(hSet.size(), totalMessages);

        // 6. producer publish more messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-round2" + i).getBytes());
            producer2.send((messagePredicate + "producer2-round2" + i).getBytes());
            producer3.send((messagePredicate + "producer3-round2" + i).getBytes());
        }

        // 7. Receiver receives the message, ack them
        message = consumer.receive();
        int received = 0;
        while (message != null) {
            assertTrue(message instanceof TopicMessageImpl);
            received++;
            String data = new String(message.getData());
            log.debug("Consumer received : " + data);
            consumer.acknowledge(message);
            message = consumer.receive(100, TimeUnit.MILLISECONDS);
        }
        size = ((MultiTopicsConsumerImpl<byte[]>) consumer).getUnAckedMessageTracker().size();
        log.debug(key + " Unacked Message Tracker size is " + size);
        assertEquals(size, 0);
        assertEquals(received, totalMessages);

        // 8. Simulate ackTimeout
        Thread.sleep(ackTimeOutMillis);

        // 9. producer publish more messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-round3" + i).getBytes());
            producer2.send((messagePredicate + "producer2-round3" + i).getBytes());
            producer3.send((messagePredicate + "producer3-round3" + i).getBytes());
        }

        // 10. Receiver receives the message, doesn't ack
        message = consumer.receive();
        while (message != null) {
            String data = new String(message.getData());
            log.debug("Consumer received : " + data);
            message = consumer.receive(100, TimeUnit.MILLISECONDS);
        }
        size = ((MultiTopicsConsumerImpl<byte[]>) consumer).getUnAckedMessageTracker().size();
        log.debug(key + " Unacked Message Tracker size is " + size);
        assertEquals(size, 30);

        Thread.sleep(ackTimeOutMillis);

        // 11. Receiver receives redelivered messages
        message = consumer.receive();
        int redelivered = 0;
        while (message != null) {
            assertTrue(message instanceof TopicMessageImpl);
            redelivered++;
            String data = new String(message.getData());
            log.debug("Consumer received : " + data);
            consumer.acknowledge(message);
            message = consumer.receive(2000, TimeUnit.MILLISECONDS);
        }
        assertEquals(redelivered, 30);
        size =  ((MultiTopicsConsumerImpl<byte[]>) consumer).getUnAckedMessageTracker().size();
        log.info(key + " Unacked Message Tracker size is " + size);
        assertEquals(size, 0);

        consumer.unsubscribe();
        consumer.close();
        producer1.close();
        producer2.close();
        producer3.close();
    }

    @Test
    public void testTopicNameValid() throws Exception{
        final String topicName = "persistent://" + getNamespace() + "/testTopicNameValid";
        admin.topics().createPartitionedTopic(topicName, 3);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("subscriptionName")
                .subscribe();
        ((MultiTopicsConsumerImpl) consumer).subscribeAsync("ns-abc/testTopicNameValid", 5).handle((res, exception) -> {
            assertTrue(exception instanceof PulsarClientException.AlreadyClosedException);
            assertEquals(((PulsarClientException.AlreadyClosedException) exception).getMessage(),
                    "Topic name not valid");
            return null;
        }).get();
        ((MultiTopicsConsumerImpl) consumer).subscribeAsync(topicName, 3).handle((res, exception) -> {
            assertTrue(exception instanceof PulsarClientException.AlreadyClosedException);
            assertEquals(((PulsarClientException.AlreadyClosedException) exception).getMessage(),
                    "Already subscribed to " + topicName);
            return null;
        }).get();
    }

    @Test(timeOut = 30000)
    public void testExclusiveSubscribe() throws Exception {
        final String topicName = "persistent://" + getNamespace() + "/testTopicNameValid";
        admin.topics().createPartitionedTopic(topicName, 3);

        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("subscriptionName")
                .subscriptionType(SubscriptionType.Exclusive)
                .subscribe();

        try {
            pulsarClient.newConsumer()
                    .topics(IntStream.range(0, 3).mapToObj(i -> topicName + "-partition-" + i)
                    .collect(Collectors.toList()))
                    .subscriptionName("subscriptionName")
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscribe();
            fail("should fail");
        } catch (PulsarClientException e) {
            String errorLog = e.getMessage();
            assertTrue(errorLog.contains("Exclusive consumer is already connected"));
        }
        consumer1.close();
    }

    @Test
    public void testSubscribeUnsubscribeSingleTopic() throws Exception {
        String key = "TopicsConsumerSubscribeUnsubscribeSingleTopicTest";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 30;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // 1. producer connect
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topicName3)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // 3. producer publish messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
            producer2.send((messagePredicate + "producer2-" + i).getBytes());
            producer3.send((messagePredicate + "producer3-" + i).getBytes());
        }

        int messageSet = 0;
        Message<byte[]> message = consumer.receive();
        do {
            assertTrue(message instanceof TopicMessageImpl);
            messageSet++;
            consumer.acknowledge(message);
            log.debug("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, totalMessages);

        // 4, unsubscribe topic3
        CompletableFuture<Void> unsubFuture = ((MultiTopicsConsumerImpl<byte[]>) consumer).unsubscribeAsync(topicName3);
        unsubFuture.get();

        // 5. producer publish messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-round2" + i).getBytes());
            producer2.send((messagePredicate + "producer2-round2" + i).getBytes());
            producer3.send((messagePredicate + "producer3-round2" + i).getBytes());
        }

        // 6. should not receive messages from topic3, verify get 2/3 of all messages
        messageSet = 0;
        message = consumer.receive();
        do {
            assertTrue(message instanceof TopicMessageImpl);
            messageSet++;
            consumer.acknowledge(message);
            log.debug("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, totalMessages * 2 / 3);

        // 7. use getter to verify internal topics number after un-subscribe topic3
        List<String> topics = ((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitions();
        List<ConsumerImpl<byte[]>> consumers = ((MultiTopicsConsumerImpl) consumer).getConsumers();

        assertEquals(topics.size(), 3);
        assertEquals(consumers.size(), 3);
        assertEquals(((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitionedTopics().size(), 1);

        // 8. re-subscribe topic3
        CompletableFuture<Void> subFuture =
                ((MultiTopicsConsumerImpl<byte[]>) consumer).subscribeAsync(topicName3, true);
        subFuture.get();

        // 9. producer publish messages
        for (int i = 0; i < totalMessages / 3; i++) {
            producer1.send((messagePredicate + "producer1-round3" + i).getBytes());
            producer2.send((messagePredicate + "producer2-round3" + i).getBytes());
            producer3.send((messagePredicate + "producer3-round3" + i).getBytes());
        }

        // 10. should receive messages from all 3 topics
        messageSet = 0;
        message = consumer.receive();
        do {
            assertTrue(message instanceof TopicMessageImpl);
            messageSet++;
            consumer.acknowledge(message);
            log.debug("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(500, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, totalMessages);

        // 11. use getter to verify internal topics number after subscribe topic3
        topics = ((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitions();
        consumers = ((MultiTopicsConsumerImpl) consumer).getConsumers();

        assertEquals(topics.size(), 6);
        assertEquals(consumers.size(), 6);
        assertEquals(((MultiTopicsConsumerImpl<byte[]>) consumer).getPartitionedTopics().size(), 2);

        consumer.unsubscribe();
        consumer.close();
        producer1.close();
        producer2.close();
        producer3.close();
    }

    @Test(timeOut = testTimeout)
    public void testTopicsNameSubscribeWithBuilderFail() throws Exception {
        String key = "TopicsNameSubscribeWithBuilder";
        final String subscriptionName = "my-ex-subscription-" + key;

        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        // test failing builder with empty topics
        try {
            pulsarClient.newConsumer()
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
            fail("subscribe1 with no topicName should fail.");
        } catch (PulsarClientException e) {
            // expected
        }

        try {
            pulsarClient.newConsumer()
                .topic()
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
            fail("subscribe2 with no topicName should fail.");
        } catch (IllegalArgumentException e) {
            // expected
        }

        try {
            pulsarClient.newConsumer()
                .topics(null)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
            fail("subscribe3 with no topicName should fail.");
        } catch (IllegalArgumentException e) {
            // expected
        }

        try {
            pulsarClient.newConsumer()
                .topics(new ArrayList<>())
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
            fail("subscribe4 with no topicName should fail.");
        } catch (IllegalArgumentException e) {
            // expected
        }
    }

    /**
     * Test Listener for github issue #2547.
     */
    @Test(timeOut = 30000)
    public void testMultiTopicsMessageListener() throws Exception {
        String key = "MultiTopicsMessageListenerTest";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 6;

        // set latch larger than totalMessages, so timeout message get resend
        CountDownLatch latch = new CountDownLatch(totalMessages * 3);

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1);

        admin.topics().createPartitionedTopic(topicName1, 2);

        // 1. producer connect
        @Cleanup
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        // 2. Create consumer, set not ack in message listener, so time-out message will resend
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(1000, TimeUnit.MILLISECONDS)
            .receiverQueueSize(100)
            .messageListener((c1, msg) -> {
                assertNotNull(msg, "Message cannot be null");
                String receivedMessage = new String(msg.getData());
                latch.countDown();

                log.info()
                        .attr("message", receivedMessage)
                        .attr("latch", latch.getCount())
                        .log("Received message in the listener, latch");
                // since not acked, it should retry another time
                //c1.acknowledgeAsync(msg);
            })
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // 3. producer publish messages
        for (int i = 0; i < totalMessages; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
        }

        // verify should not time out, because of message redelivered several times.
        latch.await();

        consumer.close();
    }

    /**
     * Test topic partitions auto subscribed.
     *
     * Steps:
     * 1. Create a consumer with 2 topics, and each topic has 2 partitions: xx-partition-0, xx-partition-1.
     * 2. update topics to have 3 partitions.
     * 3. trigger partitionsAutoUpdate. this should be done automatically, this is to save time to manually trigger.
     * 4. produce message to xx-partition-2 again,  and verify consumer could receive message.
     *
     */
    @Test(timeOut = 30000)
    public void testTopicAutoUpdatePartitions() throws Exception {
        String key = "TestTopicAutoUpdatePartitions";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 6;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2);

        admin.topics().createPartitionedTopic(topicName1, 2);
        admin.topics().createPartitionedTopic(topicName2, 2);

        // 1. Create a  consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topics(topicNames)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .receiverQueueSize(4)
                .autoUpdatePartitions(true)
                .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        MultiTopicsConsumerImpl topicsConsumer = (MultiTopicsConsumerImpl) consumer;

        // 2. update to 3 partitions
        admin.topics().updatePartitionedTopic(topicName1, 3);
        admin.topics().updatePartitionedTopic(topicName2, 3);

        // 3. trigger partitionsAutoUpdate. this should be done automatically in 1 minutes,
        // this is to save time to manually trigger.
        log.info("trigger partitionsAutoUpdateTimerTask");
        Timeout timeout = topicsConsumer.getPartitionsAutoUpdateTimeout();
        timeout.task().run(timeout);
        Thread.sleep(200);

        // 4. produce message to xx-partition-2,  and verify consumer could receive message.
        @Cleanup
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1 + "-partition-2")
                .enableBatching(false)
                .create();
        @Cleanup
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2 + "-partition-2")
                .enableBatching(false)
                .create();
        for (int i = 0; i < totalMessages; i++) {
            producer1.send((messagePredicate + "topic1-partition-2 index:" + i).getBytes());
            producer2.send((messagePredicate + "topic2-partition-2 index:" + i).getBytes());
            log.info().attr("messageindex", i).log("produce message to partition-2 again. messageindex");
        }
        int messageSet = 0;
        Message<byte[]> message = consumer.receive();
        do {
            messageSet++;
            consumer.acknowledge(message);
            log.info("4 Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(200, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, 2 * totalMessages);

        consumer.close();
    }

    @Test(timeOut = testTimeout)
    public void testConsumerDistributionInFailoverSubscriptionWhenUpdatePartitions() throws Exception {
        final String topicName =
                "persistent://" + getNamespace()
                        + "/testConsumerDistributionInFailoverSubscriptionWhenUpdatePartitions";
        final String subName = "failover-test";
        admin.topics().createPartitionedTopic(topicName, 2);
        assertEquals(admin.topics().getPartitionedTopicMetadata(topicName).partitions, 2);
        @Cleanup
        Consumer<String> consumer1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionType(SubscriptionType.Failover)
                .subscriptionName(subName)
                .subscribe();
        assertTrue(consumer1 instanceof MultiTopicsConsumerImpl);

        assertEquals(((MultiTopicsConsumerImpl) consumer1).allTopicPartitionsNumber.get(), 2);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .messageRouter(new MessageRouter() {
                    @Override
                    public int choosePartition(Message<?> msg, TopicMetadata metadata) {
                        return Integer.parseInt(msg.getKey()) % metadata.numPartitions();
                    }
                })
                .create();

        final int messages = 20;
        for (int i = 0; i < messages; i++) {
            producer.newMessage().key(String.valueOf(i)).value("message - " + i).send();
        }

        int received = 0;
        Message lastMessage = null;
        for (int i = 0; i < messages; i++) {
            lastMessage = consumer1.receive();
            received++;
        }
        assertEquals(received, messages);
        consumer1.acknowledgeCumulative(lastMessage);

        // 1.Update partition and check message consumption
        admin.topics().updatePartitionedTopic(topicName, 4);
        log.info("trigger partitionsAutoUpdateTimerTask");
        Timeout timeout = ((MultiTopicsConsumerImpl) consumer1).getPartitionsAutoUpdateTimeout();
        timeout.task().run(timeout);
        Thread.sleep(200);

        assertEquals(((MultiTopicsConsumerImpl) consumer1).allTopicPartitionsNumber.get(), 4);
        for (int i = 0; i < messages; i++) {
            producer.newMessage().key(String.valueOf(i)).value("message - " + i).send();
        }

        received = 0;
        lastMessage = null;
        for (int i = 0; i < messages; i++) {
            lastMessage = consumer1.receive();
            received++;
        }
        assertEquals(received, messages);
        consumer1.acknowledgeCumulative(lastMessage);

        // 2.Create a new consumer and check active consumer changed
        @Cleanup
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionType(SubscriptionType.Failover)
                .subscriptionName(subName)
                .subscribe();
        assertTrue(consumer2 instanceof MultiTopicsConsumerImpl);
        assertEquals(((MultiTopicsConsumerImpl) consumer1).allTopicPartitionsNumber.get(), 4);

        for (int i = 0; i < messages; i++) {
            producer.newMessage().key(String.valueOf(i)).value("message - " + i).send();
        }

        Map<String, AtomicInteger> activeConsumers = new HashMap<>();
        PartitionedTopicStats stats = admin.topics().getPartitionedStats(topicName, true);
        for (TopicStats value : stats.getPartitions().values()) {
            for (SubscriptionStats subscriptionStats : value.getSubscriptions().values()) {
                assertTrue(subscriptionStats.getActiveConsumerName().equals(consumer1.getConsumerName())
                        || subscriptionStats.getActiveConsumerName().equals(consumer2.getConsumerName()));
                activeConsumers.putIfAbsent(subscriptionStats.getActiveConsumerName(), new AtomicInteger(0));
                activeConsumers.get(subscriptionStats.getActiveConsumerName()).incrementAndGet();
            }
        }
        assertEquals(activeConsumers.get(consumer1.getConsumerName()).get(), 2);
        assertEquals(activeConsumers.get(consumer2.getConsumerName()).get(), 2);

        // 4.Check new consumer can receive half of total messages
        received = 0;
        lastMessage = null;
        for (int i = 0; i < messages / 2; i++) {
            lastMessage = consumer1.receive();
            received++;
        }
        assertEquals(received, messages / 2);
        consumer1.acknowledgeCumulative(lastMessage);

        received = 0;
        lastMessage = null;
        for (int i = 0; i < messages / 2; i++) {
            lastMessage = consumer2.receive();
            received++;
        }
        assertEquals(received, messages / 2);
        consumer2.acknowledgeCumulative(lastMessage);
    }

    @Test(timeOut = testTimeout)
    public void testDefaultBacklogTTL() throws Exception {

        int defaultTTLSec = 5;
        int totalMessages = 10;
        getConfig().setTtlDurationDefaultInSeconds(defaultTTLSec);

        final String topicName = "persistent://" + getNamespace() + "/expiry";
        final String subName = "expiredSub";


        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared).ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
                .subscribe();
        consumer.close();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).enableBatching(false).create();
        for (int i = 0; i < totalMessages; i++) {
            producer.send(("" + i).getBytes());
        }

        Optional<Topic> topic = getTopic(topicName, false).get();
        assertTrue(topic.isPresent());
        PersistentSubscription subscription = (PersistentSubscription) topic.get().getSubscription(subName);

        Thread.sleep((defaultTTLSec - 1) * 1000);
        topic.get().checkMessageExpiry();
        // Wait the message expire task done and make sure the message does not expire early.
        Thread.sleep(1000);
        assertEquals(subscription.getNumberOfEntriesInBacklog(false), 10);
        Thread.sleep(2000);
        topic.get().checkMessageExpiry();
        // Wait the message expire task done and make sure the message expired.
        retryStrategically((test) -> subscription.getNumberOfEntriesInBacklog(false) == 0, 5, 200);
        assertEquals(subscription.getNumberOfEntriesInBacklog(false), 0);
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = testTimeout)
    public void testGetLastMessageId() throws Exception {
        String key = "TopicGetLastMessageId";
        final String subscriptionName = "my-ex-subscription-" + key;
        final String messagePredicate = "my-message-" + key + "-";
        final int totalMessages = 30;

        final String topicName1 = "persistent://" + getNamespace() + "/topic-1-" + key;
        final String topicName2 = "persistent://" + getNamespace() + "/topic-2-" + key;
        final String topicName3 = "persistent://" + getNamespace() + "/topic-3-" + key;
        List<String> topicNames = Lists.newArrayList(topicName1, topicName2, topicName3);

        admin.topics().createPartitionedTopic(topicName2, 2);
        admin.topics().createPartitionedTopic(topicName3, 3);

        final Set<String> topics = new HashSet<>();
        topics.add(topicName1);
        IntStream.range(0, 2).forEach(i -> topics.add(topicName2 + TopicName.PARTITIONED_TOPIC_SUFFIX + i));
        IntStream.range(0, 3).forEach(i -> topics.add(topicName3 + TopicName.PARTITIONED_TOPIC_SUFFIX + i));

        // 1. producer connect
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName1)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topicName2)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topicName3)
            .enableBatching(false)
            .messageRoutingMode(org.apache.pulsar.client.api.MessageRoutingMode.RoundRobinPartition)
            .create();

        // 2. Create consumer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topics(topicNames)
            .subscriptionName(subscriptionName)
            .subscriptionType(SubscriptionType.Shared)
            .ackTimeout(ackTimeOutMillis, TimeUnit.MILLISECONDS)
            .receiverQueueSize(4)
            .subscribe();
        assertTrue(consumer instanceof MultiTopicsConsumerImpl);

        // 3. producer publish messages
        for (int i = 0; i < totalMessages; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
            producer2.send((messagePredicate + "producer2-" + i).getBytes());
            producer3.send((messagePredicate + "producer3-" + i).getBytes());
        }

        MessageId messageId = consumer.getLastMessageId();
        assertTrue(messageId instanceof MultiMessageIdImpl);
        MultiMessageIdImpl multiMessageId = (MultiMessageIdImpl) messageId;
        Map<String, MessageId> map = multiMessageId.getMap();
        assertEquals(map.size(), 6);
        map.forEach((k, v) -> {
            log.info().attr("topic", k).attr("messageId", v.toString()).log("topic: , messageId");
            assertTrue(v instanceof MessageIdImpl);
            MessageIdImpl messageId1 = (MessageIdImpl) v;
            if (k.contains(topicName1)) {
                assertEquals(messageId1.entryId,  totalMessages  - 1);
            } else if (k.contains(topicName2)) {
                assertEquals(messageId1.entryId,  totalMessages / 2  - 1);
            } else {
                assertEquals(messageId1.entryId,  totalMessages / 3  - 1);
            }
        });

        List<TopicMessageId> msgIds = consumer.getLastMessageIds();
        assertEquals(msgIds.size(), 6);
        assertEquals(msgIds.stream().map(TopicMessageId::getOwnerTopic).collect(Collectors.toSet()), topics);
        for (TopicMessageId msgId : msgIds) {
            int numMessages = (int) ((MessageIdAdv) msgId).getEntryId() + 1;
            if (msgId.getOwnerTopic().equals(topicName1)) {
                assertEquals(numMessages, totalMessages);
            } else if (msgId.getOwnerTopic().startsWith(topicName2)) {
                assertEquals(numMessages, totalMessages / 2);
            } else {
                assertEquals(numMessages, totalMessages / 3);
            }
        }

        for (int i = 0; i < totalMessages; i++) {
            producer1.send((messagePredicate + "producer1-" + i).getBytes());
            producer2.send((messagePredicate + "producer2-" + i).getBytes());
            producer3.send((messagePredicate + "producer3-" + i).getBytes());
        }


        messageId = consumer.getLastMessageId();
        assertTrue(messageId instanceof MultiMessageIdImpl);
        MultiMessageIdImpl multiMessageId2 = (MultiMessageIdImpl) messageId;
        Map<String, MessageId> map2 = multiMessageId2.getMap();
        assertEquals(map2.size(), 6);
        map2.forEach((k, v) -> {
            log.info().attr("topic", k).attr("messageId", v.toString()).log("topic: , messageId");
            assertTrue(v instanceof MessageIdImpl);
            MessageIdImpl messageId1 = (MessageIdImpl) v;
            if (k.contains(topicName1)) {
                assertEquals(messageId1.entryId,  totalMessages * 2  - 1);
            } else if (k.contains(topicName2)) {
                assertEquals(messageId1.entryId,  totalMessages - 1);
            } else {
                assertEquals(messageId1.entryId,  totalMessages * 2 / 3  - 1);
            }
        });

        msgIds = consumer.getLastMessageIds();
        assertEquals(msgIds.size(), 6);
        assertEquals(msgIds.stream().map(TopicMessageId::getOwnerTopic).collect(Collectors.toSet()), topics);
        for (TopicMessageId msgId : msgIds) {
            int numMessages = (int) ((MessageIdAdv) msgId).getEntryId() + 1;
            if (msgId.getOwnerTopic().equals(topicName1)) {
                assertEquals(numMessages, totalMessages * 2);
            } else if (msgId.getOwnerTopic().startsWith(topicName2)) {
                assertEquals(numMessages, totalMessages);
            } else {
                assertEquals(numMessages, totalMessages / 3 * 2);
            }
        }

        consumer.unsubscribe();
        consumer.close();
        producer1.close();
        producer2.close();
        producer3.close();
    }

    @Test(timeOut = testTimeout)
    public void multiTopicsInDifferentNameSpace() throws Exception {
        String otherNamespace = createNewNamespace();
        List<String> topics = new ArrayList<>();
        topics.add("persistent://" + getNamespace() + "/topic-1");
        topics.add("persistent://" + getNamespace() + "/topic-2");
        topics.add("persistent://" + otherNamespace + "/topic-3");
        Consumer consumer = pulsarClient.newConsumer()
                .topics(topics)
                .subscriptionName("multiTopicSubscription")
                .subscriptionType(SubscriptionType.Exclusive)
                .subscribe();
        // create Producer
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic("persistent://" + getNamespace() + "/topic-1")
                .producerName("producer")
                .create();
        Producer<String> producer1 = pulsarClient.newProducer(Schema.STRING)
                .topic("persistent://" + getNamespace() + "/topic-2")
                .producerName("producer1")
                .create();
        Producer<String> producer2 = pulsarClient.newProducer(Schema.STRING)
                .topic("persistent://" + otherNamespace + "/topic-3")
                .producerName("producer2")
                .create();
        //send message
        producer.send("ns-abc/topic-1-Message1");

        producer1.send("ns-abc/topic-2-Message1");

        producer2.send("ns-abc1/topic-3-Message1");

        int messageSet = 0;
        Message<byte[]> message = consumer.receive();
        do {
            messageSet++;
            consumer.acknowledge(message);
            log.info("Consumer acknowledged : " + new String(message.getData()));
            message = consumer.receive(200, TimeUnit.MILLISECONDS);
        } while (message != null);
        assertEquals(messageSet, 3);

        consumer.unsubscribe();
        consumer.close();
        producer.close();
        producer1.close();
        producer2.close();
    }

    @Test(timeOut = testTimeout)
    public void testPartitionsUpdatesForMultipleTopics() throws Exception {
        final String topicName0 = "persistent://" + getNamespace() + "/testPartitionsUpdatesForMultipleTopics-0";
        final String subName = "my-sub";
        admin.topics().createPartitionedTopic(topicName0, 2);
        assertEquals(admin.topics().getPartitionedTopicMetadata(topicName0).partitions, 2);

        @Cleanup
        PatternMultiTopicsConsumerImpl<String> consumer =
                (PatternMultiTopicsConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING)
                .topicsPattern("persistent://" + getNamespace() + "/test.*")
                .subscriptionType(SubscriptionType.Failover)
                .subscriptionName(subName)
                .subscribe();

        Assert.assertEquals(consumer.getPartitionsOfTheTopicMap(), 2);
        Assert.assertEquals(consumer.allTopicPartitionsNumber.intValue(), 2);

        admin.topics().updatePartitionedTopic(topicName0, 5);

        Awaitility.await().untilAsserted(() -> {
            Assert.assertEquals(consumer.getPartitionsOfTheTopicMap(), 5);
            Assert.assertEquals(consumer.allTopicPartitionsNumber.intValue(), 5);
        });

        final String topicName1 = "persistent://" + getNamespace() + "/testPartitionsUpdatesForMultipleTopics-1";
        admin.topics().createPartitionedTopic(topicName1, 3);
        assertEquals(admin.topics().getPartitionedTopicMetadata(topicName1).partitions, 3);

        Awaitility.await().untilAsserted(() -> {
            Assert.assertEquals(consumer.getPartitionsOfTheTopicMap(), 8);
            Assert.assertEquals(consumer.allTopicPartitionsNumber.intValue(), 8);
        });

        admin.topics().updatePartitionedTopic(topicName1, 5);

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            Assert.assertEquals(consumer.getPartitionsOfTheTopicMap(), 10);
            Assert.assertEquals(consumer.allTopicPartitionsNumber.intValue(), 10);
        });
    }

    @DataProvider
    public Object[][] nonPartitionedTopicDomains() {
        return new Object[][] {{TopicDomain.persistent}, {TopicDomain.non_persistent}};
    }

    @Test(dataProvider = "nonPartitionedTopicDomains", timeOut = testTimeout)
    public void testNonPartitionedFailoverUsesSubscriptionOrder(TopicDomain topicDomain) throws Exception {
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(true);
        String topicName = topicDomain + "://" + getNamespace() + "/subscription-order";
        String subscriptionName = "sub";
        admin.topics().createNonPartitionedTopic(topicName);
        ConsumerEventListener consumerEventListener = mock(ConsumerEventListener.class);
        ConsumerBuilder<byte[]> failoverConsumerBuilder = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName(subscriptionName).subscriptionType(SubscriptionType.Failover)
                .consumerEventListener(consumerEventListener);

        @Cleanup Consumer<byte[]> initialActiveConsumer = failoverConsumerBuilder.clone()
                .consumerName("A").subscribe();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameActive(initialActiveConsumer, -1);
        @Cleanup Consumer<byte[]> firstStandbyConsumer = failoverConsumerBuilder.clone()
                .consumerName("Z").subscribe();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameInactive(firstStandbyConsumer, -1);
        @Cleanup Consumer<byte[]> secondStandbyConsumer = failoverConsumerBuilder.clone()
                .consumerName("B").subscribe();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameInactive(secondStandbyConsumer, -1);

        initialActiveConsumer.close();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameActive(firstStandbyConsumer, -1);
        @Cleanup Consumer<byte[]> reconnectedConsumer = failoverConsumerBuilder.clone()
                .consumerName("A").subscribe();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameInactive(reconnectedConsumer, -1);

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.send(new byte[1]);
        assertThat(firstStandbyConsumer.receive(10, TimeUnit.SECONDS))
                .as("Z should receive the message sent after A reconnects").isNotNull();
        verify(consumerEventListener, never()).becameActive(reconnectedConsumer, -1);

        firstStandbyConsumer.close();
        verify(consumerEventListener, timeout(10000).atLeastOnce()).becameActive(secondStandbyConsumer, -1);
    }

    @Test(dataProvider = "nonPartitionedTopicDomains", timeOut = testTimeout)
    public void testHigherPriorityConsumerReclaimsActiveRole(TopicDomain topicDomain) throws Exception {
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(true);
        String topicName = topicDomain + "://" + getNamespace() + "/subscription-order-priority";
        admin.topics().createNonPartitionedTopic(topicName);
        ConsumerEventListener listener = mock(ConsumerEventListener.class);
        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Failover).consumerEventListener(listener);

        @Cleanup Consumer<byte[]> preferredConsumer = consumerBuilder.clone()
                .consumerName("A").priorityLevel(0).subscribe();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(preferredConsumer, -1);
        @Cleanup Consumer<byte[]> firstStandbyConsumer = consumerBuilder.clone()
                .consumerName("Z").priorityLevel(1).subscribe();
        verify(listener, timeout(10000).atLeastOnce()).becameInactive(firstStandbyConsumer, -1);
        @Cleanup Consumer<byte[]> secondStandbyConsumer = consumerBuilder.clone()
                .consumerName("B").priorityLevel(1).subscribe();
        verify(listener, timeout(10000).atLeastOnce()).becameInactive(secondStandbyConsumer, -1);

        preferredConsumer.close();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(firstStandbyConsumer, -1);
        @Cleanup Consumer<byte[]> returningConsumer = consumerBuilder.clone()
                .consumerName("A").priorityLevel(0).subscribe();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(returningConsumer, -1);
        verify(listener, timeout(10000).atLeast(2)).becameInactive(firstStandbyConsumer, -1);

        returningConsumer.close();
        verify(listener, timeout(10000).atLeast(2)).becameActive(firstStandbyConsumer, -1);
        verify(listener, never()).becameActive(secondStandbyConsumer, -1);
    }

    @Test(dataProvider = "nonPartitionedTopicDomains", timeOut = testTimeout)
    public void testStandbyTakesOverWhenOriginalConnectionCloses(TopicDomain topicDomain) throws Exception {
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(true);
        String topicName = topicDomain + "://" + getNamespace() + "/overlapping-connections";
        admin.topics().createNonPartitionedTopic(topicName);
        ConsumerEventListener listener = mock(ConsumerEventListener.class);

        // Each client's first consumer gets the same ID, as when A reconnects before its old connection is removed.
        @Cleanup PulsarClient originalClient = newPulsarClient();
        @Cleanup PulsarClient reconnectedClient = newPulsarClient();
        @Cleanup Consumer<byte[]> originalConsumer = originalClient.newConsumer().topic(topicName)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Failover)
                .consumerName("A").consumerEventListener(listener).subscribe();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(same(originalConsumer), eq(-1));
        // Non-persistent topics drop messages until the broker receives the first FLOW.
        Awaitility.await().until(() -> admin.topics().getStats(topicName).getSubscriptions().get("sub")
                .getConsumers().stream().anyMatch(consumer -> consumer.getAvailablePermits() > 0));

        @Cleanup Consumer<byte[]> standbyConsumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Failover)
                .consumerName("Z").consumerEventListener(listener).subscribe();
        @Cleanup Consumer<byte[]> reconnectedConsumer = reconnectedClient.newConsumer().topic(topicName)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Failover)
                .consumerName("A").consumerEventListener(listener).subscribe();
        assertThat(((ConsumerImpl<?>) reconnectedConsumer).consumerId)
                .as("A reuses its consumer ID on a different connection")
                .isEqualTo(((ConsumerImpl<?>) originalConsumer).consumerId);
        verify(listener, timeout(10000).atLeastOnce()).becameInactive(same(reconnectedConsumer), eq(-1));

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.send(new byte[1]);
        assertThat(originalConsumer.receive(10, TimeUnit.SECONDS)).as("The original A still receives messages")
                .isNotNull();

        originalClient.close();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(same(standbyConsumer), eq(-1));
        // The first inactive notification is from subscribing, the second from the handoff to Z.
        verify(listener, timeout(10000).atLeast(2)).becameInactive(same(reconnectedConsumer), eq(-1));
        verify(listener, never()).becameActive(same(reconnectedConsumer), eq(-1));
        standbyConsumer.close();
        verify(listener, timeout(10000).atLeastOnce()).becameActive(same(reconnectedConsumer), eq(-1));
    }

    @Test(timeOut = testTimeout)
    public void testSeekReplaysToStandbyWithSubscriptionOrder() throws Exception {
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(true);
        admin.namespaces().setRetention(getNamespace(), new RetentionPolicies(10, 10));
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        ConsumerBuilder<byte[]> failoverConsumerBuilder = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Failover)
                .isAckReceiptEnabled(true).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        @Cleanup Consumer<byte[]> activeConsumer = failoverConsumerBuilder.clone()
                .consumerName("A").subscribe();
        @Cleanup Consumer<byte[]> standbyConsumer = failoverConsumerBuilder.clone()
                .consumerName("Z").subscribe();
        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).enableBatching(false).create();

        MessageId messageId = producer.send(new byte[1]);
        assertThat(activeConsumer.receive(10, TimeUnit.SECONDS)).as("A receives the original message")
                .isNotNull().extracting(Message::getMessageId).isEqualTo(messageId);
        activeConsumer.acknowledge(messageId);

        activeConsumer.seek(MessageId.earliest);

        assertThat(standbyConsumer.receive(10, TimeUnit.SECONDS)).as("Z receives the replay after A seeks")
                .isNotNull().extracting(Message::getMessageId).isEqualTo(messageId);
    }

    @Test
    public void testTopicsDistribution() throws Exception {
        final String topic = getNamespace() + "/topics-distribution";
        final int topicCount = 100;
        final int consumers = 10;

        for (int i = 0; i < topicCount; i++) {
            admin.topics().createNonPartitionedTopic(topic + "-" + i);
        }

        CustomizedConsumerEventListener eventListener = new CustomizedConsumerEventListener();

        List<Consumer<?>> consumerList = new ArrayList<>(consumers);
        for (int i = 0; i < consumers; i++) {
            consumerList.add(pulsarClient.newConsumer()
                    .topics(IntStream.range(0, topicCount).mapToObj(j -> topic + "-" + j).toList())
                    .subscriptionType(SubscriptionType.Failover)
                    .subscriptionName("my-sub")
                    .consumerName("consumer-" + i)
                    .consumerEventListener(eventListener)
                    .subscribe());
        }

        log.info().attr("as", eventListener.getActiveConsumers()).log("Topics are distributed to consumers as");
        Map<String, Integer> assigned = new HashMap<>();
        eventListener.getActiveConsumers().forEach((k, v) -> assigned.compute(v, (t, c) -> c == null ? 1 : ++c));
        assertEquals(assigned.size(), consumers);
        for (Consumer<?> consumer : consumerList) {
            consumer.close();
        }
    }

    @Test
    public void testPartitionedTopicDistribution() throws Exception {
        getConfig().setActiveConsumerFailoverConsistentHashing(true);
        // Subscription order applies only to non-partitioned topics. Partition 0 of each topic still uses hashing.
        getConfig().setActiveConsumerFailoverUseSubscriptionOrderForNonPartitionedTopics(true);
        final String topic = getNamespace() + "/partitioned-topics-distribution";
        final int topicCount = 100;
        final int consumers = 10;

        for (int i = 0; i < topicCount; i++) {
            admin.topics().createPartitionedTopic(topic + "-" + i, 1);
        }

        CustomizedConsumerEventListener eventListener = new CustomizedConsumerEventListener();

        List<Consumer<?>> consumerList = new ArrayList<>(consumers);
        for (int i = 0; i < consumers; i++) {
            consumerList.add(pulsarClient.newConsumer()
                    .topics(IntStream.range(0, topicCount).mapToObj(j -> topic + "-" + j).toList())
                    .subscriptionType(SubscriptionType.Failover)
                    .subscriptionName("my-sub")
                    .consumerName("consumer-" + i)
                    .consumerEventListener(eventListener)
                    .subscribe());
        }

        log.info().attr("as", eventListener.getActiveConsumers()).log("Topics are distributed to consumers as");
        Map<String, Integer> assigned = new HashMap<>();
        eventListener.getActiveConsumers().forEach((k, v) -> assigned.compute(v, (t, c) -> c == null ? 1 : ++c));
        assertEquals(assigned.size(), consumers);
        for (Consumer<?> consumer : consumerList) {
            consumer.close();
        }
    }

    // With pooled messages, the client owns a message until it hands it to the application. A message that the
    // partition's consumer hands over after the multi-topics consumer has closed never reaches the application, so
    // the client must release it.
    @Test(timeOut = testTimeout)
    public void testCloseReleasesPooledMessagesHandedOverAfterTheClose() throws Exception {
        final String topic = TopicName.get(newTopicName()).toString();
        admin.topics().createPartitionedTopic(topic, 1);
        final String partition = TopicName.get(topic).getPartition(0).toString();
        // The payload of each message the partition's consumer handles. The test takes a reference of its own to it:
        // a buffer that is still referenced cannot be reused, so its reference count stays readable.
        List<ByteBuf> payloads = new CopyOnWriteArrayList<>();
        Consumer<Integer> consumer = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .poolMessages(true)
                .intercept(new ConsumerInterceptor<Integer>() {
                    @Override
                    public Message<Integer> onArrival(Consumer<Integer> consumer, Message<Integer> message) {
                        payloads.add(((MessageImpl<Integer>) message).getDataBuffer().retain());
                        return message;
                    }

                    @Override
                    public Message<Integer> beforeConsume(Consumer<Integer> consumer, Message<Integer> message) {
                        return message;
                    }

                    @Override
                    public void onAcknowledge(Consumer<Integer> consumer, MessageId messageId, Throwable exception) {
                    }

                    @Override
                    public void onAcknowledgeCumulative(Consumer<Integer> consumer, MessageId messageId,
                                                        Throwable exception) {
                    }

                    @Override
                    public void onNegativeAcksSend(Consumer<Integer> consumer, Set<MessageId> messageIds) {
                    }

                    @Override
                    public void onAckTimeoutSend(Consumer<Integer> consumer, Set<MessageId> messageIds) {
                    }

                    @Override
                    public void close() {
                    }
                })
                .subscribe();
        ConsumerImpl<Integer> partitionConsumer =
                ((MultiTopicsConsumerImpl<Integer>) consumer).getConsumers().get(0);
        CountDownLatch closeConfirmed = new CountDownLatch(1);
        CompletableFuture<Void> closeFuture = null;
        try {
            ClientCnx cnx = partitionConsumer.getClientCnx();
            Awaitility.await().untilAsserted(() -> assertThat(partitionConsumer.hasNextPendingReceive())
                    .as("the multi-topics consumer waits in a receive of the partition's consumer")
                    .isTrue());

            // Hold the partition consumer's tasks back until it has handled the confirmation of its close, so that
            // it hands the message over after the close.
            partitionConsumer.internalPinnedExecutor.execute(() -> {
                try {
                    closeConfirmed.await(testTimeout, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            // A client of its own, whose executors the test does not hold
            @Cleanup
            PulsarClient producerClient = newPulsarClient();
            @Cleanup
            Producer<Integer> producer = producerClient.newProducer(Schema.INT32)
                    .topic(topic)
                    .enableBatching(false)
                    .compressionType(CompressionType.LZ4)
                    .compressionMinMsgBodySize(0)
                    .create();
            producer.send(0);
            // The broker sent the message before the close, so the consumer receives it before the close's
            // confirmation
            Awaitility.await().untilAsserted(() -> assertThat(
                    admin.topics().getStats(partition).getSubscriptions().get("sub").getMsgOutCounter())
                    .as("messages the broker dispatched to the subscription")
                    .isEqualTo(1));

            closeFuture = consumer.closeAsync();
            Awaitility.await().untilAsserted(() -> assertThat(partitionConsumer.getState())
                    .as("state of the partition's consumer")
                    .isEqualTo(HandlerState.State.Closed));
            // The connection's thread handles the confirmation. It has queued the last task of the close on the
            // partition consumer's executor once it gets to this task.
            cnx.ctx().channel().eventLoop().submit(() -> { }).get(10, TimeUnit.SECONDS);
            closeConfirmed.countDown();
            closeFuture.get(10, TimeUnit.SECONDS);

            Awaitility.await().untilAsserted(() -> assertThat(payloads)
                    .as("payload reference count of the pooled message handed over after the close: only the test's"
                            + " own reference must be left")
                    .extracting(ByteBuf::refCnt)
                    .containsExactly(1));
        } finally {
            // Let the partition consumer's executor go when the test fails before the close: the close needs it
            closeConfirmed.countDown();
            try {
                // The consumer has closed and its executor has run the tasks it had, so that no message arrives
                // after the test has given its references back. Closing again would not wait for the first close.
                (closeFuture != null ? closeFuture : consumer.closeAsync()).get(10, TimeUnit.SECONDS);
                partitionConsumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
            } finally {
                payloads.forEach(ByteBuf::release);
            }
        }
    }

    // A seek of a partition completes when the broker confirms it. The messages that arrived before the confirmation
    // may still be on their way through the partition's consumer then, and must not reach the application.
    @Test(timeOut = testTimeout)
    public void testSeekDropsMessagesHandedOverAfterTheSeekCompleted() throws Exception {
        final String topic = TopicName.get(newTopicName()).toString();
        admin.topics().createPartitionedTopic(topic, 1);
        final String partition = TopicName.get(topic).getPartition(0).toString();
        @Cleanup
        Consumer<Integer> consumer = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        ConsumerImpl<Integer> partitionConsumer =
                ((MultiTopicsConsumerImpl<Integer>) consumer).getConsumers().get(0);

        // The partition's consumer handles each message it receives in a task on its internal executor. Hold the
        // tasks back until the seek has completed.
        CountDownLatch seekCompleted = new CountDownLatch(1);
        partitionConsumer.internalPinnedExecutor.execute(() -> {
            try {
                seekCompleted.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        // A client of its own, whose executors the test does not hold
        @Cleanup
        PulsarClient producerClient = newPulsarClient();
        @Cleanup
        Producer<Integer> producer = producerClient.newProducer(Schema.INT32)
                .topic(topic)
                .create();
        List<MessageId> msgIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            msgIds.add(producer.send(i));
        }
        // The broker sent the messages before the seek, so the consumer receives them before the seek's confirmation
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().getStats(partition).getSubscriptions().get("sub").getMsgOutCounter(), 10));

        consumer.seek(TopicMessageId.create(partition, msgIds.get(5)));
        seekCompleted.countDown();

        for (int i = 6; i < 10; i++) {
            Message<Integer> msg = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(msg);
            assertEquals(msg.getValue(), i);
        }
    }

    // With pooled messages, the client owns a message until it hands it to the application, so it must release the
    // messages from before a seek that it drops.
    @Test(timeOut = testTimeout)
    public void testSeekReleasesPooledMessagesDroppedAfterTheSeekCompleted() throws Exception {
        record Arrival(MessageId messageId, ByteBuf payload) {
        }
        record Position(long ledgerId, long entryId, int partitionIndex) {
            static Position of(MessageId messageId) {
                MessageIdAdv id = (MessageIdAdv) messageId;
                return new Position(id.getLedgerId(), id.getEntryId(), id.getPartitionIndex());
            }
        }
        final String topic = TopicName.get(newTopicName()).toString();
        admin.topics().createPartitionedTopic(topic, 1);
        final String partition = TopicName.get(topic).getPartition(0).toString();
        // Each message the partition's consumer handles, in that order. The test takes a reference of its own to the
        // payload: a buffer that is still referenced cannot be reused, so its reference count stays readable.
        List<Arrival> arrivals = new CopyOnWriteArrayList<>();
        Consumer<Integer> consumer = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .poolMessages(true)
                .intercept(new ConsumerInterceptor<Integer>() {
                    @Override
                    public Message<Integer> onArrival(Consumer<Integer> consumer, Message<Integer> message) {
                        ByteBuf payload = ((MessageImpl<Integer>) message).getDataBuffer();
                        arrivals.add(new Arrival(message.getMessageId(), payload.retain()));
                        return message;
                    }

                    @Override
                    public Message<Integer> beforeConsume(Consumer<Integer> consumer, Message<Integer> message) {
                        return message;
                    }

                    @Override
                    public void onAcknowledge(Consumer<Integer> consumer, MessageId messageId, Throwable exception) {
                    }

                    @Override
                    public void onAcknowledgeCumulative(Consumer<Integer> consumer, MessageId messageId,
                                                        Throwable exception) {
                    }

                    @Override
                    public void onNegativeAcksSend(Consumer<Integer> consumer, Set<MessageId> messageIds) {
                    }

                    @Override
                    public void onAckTimeoutSend(Consumer<Integer> consumer, Set<MessageId> messageIds) {
                    }

                    @Override
                    public void close() {
                    }
                })
                .subscribe();
        CountDownLatch seekCompleted = new CountDownLatch(1);
        try {
            ConsumerImpl<Integer> partitionConsumer =
                    ((MultiTopicsConsumerImpl<Integer>) consumer).getConsumers().get(0);

            // Hold the partition consumer's tasks back until the seek has completed, so that it hands the messages
            // from before the seek over after it.
            partitionConsumer.internalPinnedExecutor.execute(() -> {
                try {
                    seekCompleted.await(testTimeout, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            @Cleanup
            PulsarClient producerClient = newPulsarClient();
            @Cleanup
            Producer<Integer> producer = producerClient.newProducer(Schema.INT32)
                    .topic(topic)
                    .enableBatching(false)
                    .compressionType(CompressionType.LZ4)
                    .compressionMinMsgBodySize(0)
                    .create();
            List<MessageId> msgIds = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                msgIds.add(producer.send(i));
            }
            Awaitility.await().untilAsserted(() -> assertThat(
                    admin.topics().getStats(partition).getSubscriptions().get("sub").getMsgOutCounter())
                    .as("messages the broker dispatched to the subscription")
                    .isEqualTo(10));

            consumer.seek(TopicMessageId.create(partition, msgIds.get(5)));
            seekCompleted.countDown();

            for (int i = 6; i < 10; i++) {
                Message<Integer> msg = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(msg).as("message %d after the seek", i).isNotNull();
                try {
                    assertThat(msg.getValue()).as("value of the next message after the seek").isEqualTo(i);
                } finally {
                    msg.release();
                }
            }

            Awaitility.await().untilAsserted(() -> {
                assertThat(arrivals).as("messages the partition's consumer handled")
                        .hasSizeGreaterThanOrEqualTo(10);
                List<Arrival> beforeSeek = arrivals.subList(0, 10);
                assertThat(beforeSeek)
                        .as("positions of the messages handled first: the ones that arrived before the seek")
                        .extracting(arrival -> Position.of(arrival.messageId()))
                        .containsExactlyInAnyOrderElementsOf(msgIds.stream().map(Position::of).toList());
                assertThat(beforeSeek)
                        .as("payload reference counts of the pooled messages dropped after the seek: only the test's"
                                + " own reference must be left")
                        .extracting(arrival -> arrival.payload().refCnt())
                        .containsOnly(1);
            });
        } finally {
            // Let the partition consumer's executor go when the test fails before the seek: the close needs it
            seekCompleted.countDown();
            try {
                // Closed first, so that no message arrives after the test has given its references back
                consumer.close();
            } finally {
                arrivals.forEach(arrival -> arrival.payload().release());
            }
        }
    }

    private static class CustomizedConsumerEventListener implements ConsumerEventListener {

        private final Map<String, String> activeConsumers = new HashMap<>();

        @Override
        public void becameActive(Consumer<?> consumer, int partitionId) {
            activeConsumers.put(consumer.getTopic(), consumer.getConsumerName());
        }

        @Override
        public void becameInactive(Consumer<?> consumer, int partitionId) {
            //no-op
        }

        public Map<String, String> getActiveConsumers() {
            return activeConsumers;
        }
    }
}
