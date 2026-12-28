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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.Data;
import org.apache.avro.reflect.Nullable;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.impl.ConsumerBuilderImpl;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
@CustomLog
public class DeadLetterTopicTest extends SharedPulsarBaseTest {

    private String createMessagePayload(int size) {
        StringBuilder str = new StringBuilder();
        Random rand = new Random();
        for (int i = 0; i < size; i++) {
            str.append(rand.nextInt(10));
        }
        return str.toString();
    }

    /**
     * Waits until the subscription has no unacknowledged message left.
     */
    private void waitForEmptyBacklog(String topic, String subscription) {
        Awaitility.await().untilAsserted(() -> assertEquals(getMsgBacklog(topic, subscription), 0));
    }

    /**
     * Waits until no message can go to the DLQ anymore: the subscription has no unacknowledged message left, and none
     * of the consumers holds a DLQ candidate, which a consumer drops once the candidate is in the DLQ or acknowledged.
     */
    private void waitForNoMoreDeadLetters(String topic, String subscription, List<? extends Consumer<?>> consumers) {
        Awaitility.await().untilAsserted(() -> {
            for (Consumer<?> consumer : consumers) {
                assertThat(((ConsumerImpl<?>) consumer).getPossibleSendToDeadLetterTopicMessages()).isEmpty();
            }
            assertEquals(getMsgBacklog(topic, subscription), 0);
        });
    }

    private long getMsgBacklog(String topic, String subscription) throws PulsarAdminException {
        return admin.topics().getStats(topic, true).getSubscriptions().get(subscription).getMsgBacklog();
    }

    @Test
    public void testDeadLetterTopicWithMessageKey() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .key("test-key")
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .send();
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the consumer stopped receiving before "
                    + sendMessages * (maxRedeliveryCount + 1) + " deliveries");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the dead letter consumer stopped receiving before " + sendMessages
                    + " messages");
            assertEquals(message.getKey(), "test-key");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
    }

    @Test
    public void testDeadLetterTopicWithBinaryMessageKey() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        byte[] key = new byte[]{1, 2, 3, 4};
        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .keyBytes(key)
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .send();
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the consumer stopped receiving before "
                    + sendMessages * (maxRedeliveryCount + 1) + " deliveries");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the dead letter consumer stopped receiving before " + sendMessages
                    + " messages");
            assertEquals(message.getKeyBytes(), key);
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
    }

    @Test
    public void testDeadLetterTopicMessagesWithOrderingKey() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        byte[] key = new byte[]{1, 2, 3, 4};
        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .orderingKey(key)
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .send();
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the consumer stopped receiving before "
                    + sendMessages * (maxRedeliveryCount + 1) + " deliveries");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "the dead letter consumer stopped receiving before " + sendMessages
                    + " messages");
            assertEquals(message.getOrderingKey(), key);
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
    }

    @Test
    public void testDeadLetterTopicMessagesWithEventTime() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        long testEventTime = Instant.now().toEpochMilli();
        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .eventTime(testEventTime)
                    .value(String.format("Hello Pulsar, eventTime: [%d]", testEventTime).getBytes())
                    .send();
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive();
            assertEquals(message.getEventTime(), testEventTime);
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();
    }

    public void testDeadLetterTopicWithProducerName() throws Exception {
        final String topic = newTopicName();
        final String subscription = "my-subscription";
        final String consumerName = "my-consumer";
        // Extract the short topic name from the full topic for matching
        String shortTopicName = topic.substring(topic.lastIndexOf('/') + 1);
        Pattern deadLetterProducerNamePattern =
                Pattern.compile("^persistent://" + Pattern.quote(getNamespace()) + "/" + Pattern.quote(shortTopicName)
                        + "-my-subscription"
                        + "-my-consumer"
                        + "-[a-zA-Z0-9]{5}"
                        + "-DLQ$");

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .send();
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive();
            assertTrue(deadLetterProducerNamePattern.matcher(message.getProducerName()).matches());
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .attr("producerName", message.getProducerName())
                    .log("dead letter consumer received message , dead letter producer name");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();
    }

    @Test(timeOut = 30000)
    public void testMultipleSameNameConsumersToDeadLetterTopic() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 1;
        final int messageCount = 10;
        final int consumerCount = 3;

        //1 start 3 parallel consumers
        List<Consumer<String>> consumers = new CopyOnWriteArrayList<>();
        final AtomicInteger totalReceived = new AtomicInteger(0);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(consumerCount);
        for (int i = 0; i < consumerCount; i++) {
            executor.execute(() -> {
                try {
                    Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                            .topic(topic)
                            .subscriptionName("my-subscription-DuplicatedMessage")
                            .subscriptionType(SubscriptionType.Shared)
                            .consumerName("my-consumer")
                            .ackTimeout(1001, TimeUnit.MILLISECONDS)
                            .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                            .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount)
                                    .deadLetterTopic(topic + "-DLQ").build())
                            .negativeAckRedeliveryDelay(1001, TimeUnit.MILLISECONDS)
                            .receiverQueueSize(100)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .messageListener((MessageListener<String>) (consumer1, msg) -> {
                                totalReceived.getAndIncrement();
                                //never ack
                            })
                            .subscribe();
                    consumers.add(consumer);
                } catch (PulsarClientException e) {
                    fail();
                }
            });
        }

        //2 send messages
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        for (int i = 0; i < messageCount; i++) {
            producer.send(String.format("Message [%d]", i));
        }

        //3 start a DLQ consumer
        Consumer<String> deadLetterConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic + "-DLQ")
                .subscriptionName("my-subscription-DuplicatedMessage-DLQ")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        for (int i = 0; i < messageCount; i++) {
            Message<String> message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            deadLetterConsumer.acknowledge(message);
        }
        waitForNoMoreDeadLetters(topic, "my-subscription-DuplicatedMessage", consumers);

        //4 The number of messages that consumers can consume should be equal to messageCount * (maxRedeliveryCount + 1)
        assertEquals(totalReceived.get(), messageCount * (maxRedeliveryCount + 1));

        //5 The message in DLQ should be equal to messageCount
        assertNull(deadLetterConsumer.receive(200, TimeUnit.MILLISECONDS));

        //6 clean up
        producer.close();
        deadLetterConsumer.close();
        for (Consumer<String> consumer : consumers) {
            consumer.close();
        }
    }

    @DataProvider(name = "produceLargeMessages")
    public Object[][] produceLargeMessages() {
        return new Object[][] { { false }, { true } };
    }

    @Test(dataProvider = "produceLargeMessages")
    public void testDeadLetterTopic(boolean produceLargeMessages) throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 2;

        final int sendMessages = 100;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableChunking(produceLargeMessages)
                .enableBatching(!produceLargeMessages)
                .create();

        Map<Integer, String> messageContent = new HashMap<>();

        for (int i = 0; i < sendMessages; i++) {
            String data;
            if (!produceLargeMessages) {
                data = String.format("Hello Pulsar [%d]", i);
            } else {
                data = createMessagePayload(1024 * 10);
            }
            producer.newMessage().key(String.valueOf(i)).value(data.getBytes()).send();
            messageContent.put(i, data);
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message, "The consumer should be able to receive messages.");
            log.info().attr("receivedMessage", message.getMessageId()).log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message, "the deadLetterConsumer should receive messages.");
            assertEquals(new String(message.getData()), messageContent.get(Integer.parseInt(message.getKey())));
            messageContent.remove(Integer.parseInt(message.getKey()));
            log.info().attr("receivedMessage", message.getMessageId()).log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);
        assertTrue(messageContent.isEmpty());

        deadLetterConsumer.close();
        try (consumer) {
            // DLQ delivery can precede the send callback that acknowledges the source message.
            waitForEmptyBacklog(topic, "my-subscription");
        }

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(200, TimeUnit.MILLISECONDS);
        if (checkMessage != null) {
            log.info().attr("receivedMessage", checkMessage.getMessageId())
                    .attr("value", new String(checkMessage.getData())).log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 20000)
    public void testDeadLetterTopicHasOriginalInfo() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;
        final int sendMessages = 10;
        final String subscriptionName = "my-subscription";

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        Set<String> messageIds = new HashSet<>();
        for (int i = 0; i < sendMessages; i++) {
            MessageId messageId = producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
            messageIds.add(messageId.toString());
        }
        producer.close();

        int totalReceived = 0;
        do {
            consumer.receive();
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive();
            //Original info should exists
            assertEquals(message.getProperties().get(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC), topic);
            assertEquals(message.getProperties().get(RetryMessageUtil.SYSTEM_PROPERTY_REAL_SUBSCRIPTION),
                    subscriptionName);
            assertTrue(messageIds.contains(message.getProperties()
                    .get(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID)));
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);
        assertEquals(totalInDeadLetter, sendMessages);
        deadLetterConsumer.close();
        consumer.close();
    }

    @Data
    public static class Foo {
        @Nullable
        private String field1;
        @Nullable
        private String field2;
    }

    @Data
    public static class FooV2 {
        @Nullable
        private String field1;
        @Nullable
        private String field2;
        @Nullable
        private String field3;
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 20000)
    public void testAutoConsumeSchemaDeadLetter() throws Exception {
        final String topic = newTopicName();
        final String subName = "my-subscription";
        final int maxRedeliveryCount = 1;
        final int sendMessages = 10;

        admin.topics().createNonPartitionedTopic(topic);
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<FooV2> deadLetterConsumer = newPulsarClient.newConsumer(Schema.AVRO(FooV2.class))
                .topic(topic + "-" + subName + "-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.AUTO_PRODUCE_BYTES())
                .topic(topic)
                .create();
        Set<String> messageIds = new HashSet<>();
        for (int i = 0; i < sendMessages; i++) {
            if (i % 2 == 0) {
                Foo foo = new Foo();
                foo.field1 = i + "";
                foo.field2 = i + "";
                messageIds.add(producer.newMessage(Schema.AVRO(Foo.class)).value(foo).send().toString());
            } else {
                FooV2 foo = new FooV2();
                foo.field1 = i + "";
                foo.field2 = i + "";
                foo.field3 = i + "";
                messageIds.add(producer.newMessage(Schema.AVRO(FooV2.class)).value(foo).send().toString());
            }
        }
        Consumer<GenericRecord> consumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        producer.close();

        int totalReceived = 0;
        do {
            consumer.receive();
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;

        for (int i = 0; i < sendMessages; i++) {
            Message<FooV2> message;
            message = deadLetterConsumer.receive();
            FooV2 fooV2 = message.getValue();
            assertNotNull(fooV2.field1);
            assertEquals(fooV2.field2, fooV2.field1);
            assertTrue(fooV2.field3 == null || fooV2.field1.equals(fooV2.field3));
            assertEquals(message.getProperties().get(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC), topic);
            assertTrue(messageIds.contains(message.getProperties()
                    .get(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID)));
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        }
        assertEquals(totalInDeadLetter, sendMessages);
        deadLetterConsumer.close();
        consumer.close();
        newPulsarClient.close();
    }

    @Test(timeOut = 30000)
    public void testDuplicatedMessageSendToDeadLetterTopic() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 1;
        final int messageCount = 10;
        final int consumerCount = 3;
        //1 start 3 parallel consumers
        List<Consumer<String>> consumers = new CopyOnWriteArrayList<>();
        final AtomicInteger totalReceived = new AtomicInteger(0);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(consumerCount);
        for (int i = 0; i < consumerCount; i++) {
            executor.execute(() -> {
                try {
                    Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                            .topic(topic)
                            .subscriptionName("my-subscription-DuplicatedMessage")
                            .subscriptionType(SubscriptionType.Shared)
                            .ackTimeout(1001, TimeUnit.MILLISECONDS)
                            .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                            .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount)
                                    .deadLetterTopic(topic + "-DLQ").build())
                            .negativeAckRedeliveryDelay(1001, TimeUnit.MILLISECONDS)
                            .receiverQueueSize(100)
                            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                            .messageListener((MessageListener<String>) (consumer1, msg) -> {
                                totalReceived.getAndIncrement();
                                //never ack
                            })
                            .subscribe();
                    consumers.add(consumer);
                } catch (PulsarClientException e) {
                    fail();
                }
            });
        }

        //2 send messages
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        for (int i = 0; i < messageCount; i++) {
            producer.send(String.format("Message [%d]", i));
        }

        //3 start a DLQ consumer
        Consumer<String> deadLetterConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic + "-DLQ")
                .subscriptionName("my-subscription-DuplicatedMessage-DLQ")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        for (int i = 0; i < messageCount; i++) {
            Message<String> message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            deadLetterConsumer.acknowledge(message);
        }
        waitForNoMoreDeadLetters(topic, "my-subscription-DuplicatedMessage", consumers);

        //4 The number of messages that consumers can consume should be equal to messageCount * (maxRedeliveryCount + 1)
        assertEquals(totalReceived.get(), messageCount * (maxRedeliveryCount + 1));

        //5 The message in DLQ should be equal to messageCount
        assertNull(deadLetterConsumer.receive(200, TimeUnit.MILLISECONDS));

        //6 clean up
        producer.close();
        deadLetterConsumer.close();
        for (Consumer<String> consumer : consumers) {
            consumer.close();
        }
    }

    /**
     * The test is disabled <a href="https://github.com/apache/pulsar/issues/2647">#2647</a>.
     * @throws Exception
     */
    @Test(enabled = false)
    public void testDeadLetterTopicWithMultiTopic() throws Exception {
        final String topic1 = newTopicName();
        final String topic2 = newTopicName();

        final int maxRedeliveryCount = 2;

        int sendMessages = 100;

        // subscribe to the original topics before publish
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic1, topic2)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        // subscribe to the DLQ topics before consuming original topics
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic1 + "-my-subscription-DLQ",
                        topic2 + "-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer1 = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic1)
                .create();

        Producer<byte[]> producer2 = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic2)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer1.send(String.format("Hello Pulsar [%d]", i).getBytes());
            producer2.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }

        sendMessages = sendMessages * 2;

        producer1.close();
        producer2.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .attr("total", ++totalReceived).log("consumer received message : - total");
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();

        Consumer<byte[]> checkConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic1, topic2)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info().attr("receivedMessage", checkMessage.getMessageId())
                    .attr("value", new String(checkMessage.getData())).log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }

    @Test(groups = "quarantine")
    public void testDeadLetterTopicByCustomTopicName() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 2;
        final int sendMessages = 100;
        final String customDlqTopic = "persistent://" + getNamespace()
                + "/dead-letter-custom-topic-my-subscription-custom-DLQ";

        // subscribe before publish
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .receiverQueueSize(100)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .deadLetterTopic(customDlqTopic)
                        .build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(customDlqTopic)
                .subscriptionName("my-subscription")
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }
        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));
        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);
        deadLetterConsumer.close();
        // The consumer acknowledges a message only once its DLQ send completes, which can be after the DLQ consumer
        // received it: closing the consumer before that drops the acknowledgment and leaves the message unacknowledged
        waitForEmptyBacklog(topic, "my-subscription");
        consumer.close();
        @Cleanup
        PulsarClient newPulsarClient1 = newPulsarClient();
        Consumer<byte[]> checkConsumer = newPulsarClient1.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info().attr("receivedMessage", checkMessage.getMessageId())
                    .attr("value", new String(checkMessage.getData())).log("check consumer received message");
        }
        assertNull(checkMessage);
        checkConsumer.close();
    }

    /**
     * issue https://github.com/apache/pulsar/issues/3077.
     */
    @Test(timeOut = 200000)
    public void testDeadLetterWithoutConsumerReceiveImmediately() throws PulsarClientException, InterruptedException {
        final String topic = newTopicName();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-subscription")
                .ackTimeout(1, TimeUnit.SECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(1).build())
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .create();

        producer.send(("a message").getBytes());

        // Wait a while, message should not be send to DLQ
        Thread.sleep(5000L);

        Message<byte[]> msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNotNull(msg);
    }

    @Test
    public void testDeadLetterTopicUnderPartitionedTopicWithKeyShareType() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 2;

        final int sendMessages = 1;

        int partitionCount = 2;

        admin.topics().createPartitionedTopic(topic, partitionCount);

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Key_Shared)
                .keySharedPolicy(KeySharedPolicy.autoSplitHashRange())
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        // The message goes to the DLQ of the partition it was published to
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-partition-0-my-subscription-DLQ", topic + "-partition-1-my-subscription-DLQ")
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(3, TimeUnit.SECONDS);
            if (message != null) {
                log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                        .log("dead letter consumer received message");
                deadLetterConsumer.acknowledge(message);
                totalInDeadLetter++;
            } else {
                break;
            }
        } while (totalInDeadLetter < sendMessages);

        assertEquals(totalInDeadLetter, sendMessages);
        try (consumer) {
            // Keep the source consumer open until the DLQ send callbacks acknowledge each partition.
            for (int i = 0; i < partitionCount; i++) {
                waitForEmptyBacklog(topic + "-partition-" + i, "my-subscription");
            }
        }
        assertNull(deadLetterConsumer.receive(200, TimeUnit.MILLISECONDS));
        deadLetterConsumer.close();

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(200, TimeUnit.MILLISECONDS);
        if (checkMessage != null) {
            log.info().attr("receivedMessage", checkMessage.getMessageId())
                    .attr("value", new String(checkMessage.getData())).log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }

    @Test
    public void testDeadLetterTopicWithInitialSubscription() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        final String subscriptionName = "my-subscription";
        final String dlqInitialSub = "init-sub";

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .initialSubscriptionName(dlqInitialSub)
                        .build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(3, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("consumer received message");
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        String deadLetterTopic = topic + "-my-subscription-DLQ";
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertTrue(admin.namespaces().getTopics(getNamespace()).contains(deadLetterTopic));
            assertTrue(admin.topics().getSubscriptions(deadLetterTopic).contains(dlqInitialSub));
        });

        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(deadLetterTopic)
                .subscriptionName(dlqInitialSub)
                .subscribe();

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "Dead letter consumer can not receive messages.");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();
    }

    @Test()
    public void testDeadLetterTopicWithProducerBuilder() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 2;
        final int sendMessages = 100;

        // enable batch
        DeadLetterProducerBuilderCustomizer producerBuilderCustomizer = (context, producerBuilder) -> {
            producerBuilder.enableBatching(true);
            producerBuilder.enableChunking(false);
        };
        String subscriptionName = "my-subscription";
        String subscriptionNameDLQ = "my-subscription-DLQ";
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .initialSubscriptionName(subscriptionNameDLQ)
                        .deadLetterProducerBuilderCustomizer(producerBuilderCustomizer)
                        .retryLetterProducerBuilderCustomizer(producerBuilderCustomizer)
                        .build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-" + subscriptionName + "-DLQ")
                .subscriptionName(subscriptionNameDLQ)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(true)
                .create();

        Map<Integer, String> messageContent = new HashMap<>();
        for (int i = 0; i < sendMessages; i++) {
            String data = String.format("Hello Pulsar [%d]", i);
            producer.newMessage().key(String.valueOf(i)).value(data.getBytes()).send();
            messageContent.put(i, data);
        }
        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message, "The consumer should be able to receive messages.");
            log.info().attr("receivedMessage", message.getMessageId()).log("consumer received message");
            totalReceived++;
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message, "the deadLetterConsumer should receive messages.");
            assertEquals(new String(message.getData()), messageContent.get(Integer.parseInt(message.getKey())));
            messageContent.remove(Integer.parseInt(message.getKey()));
            log.info().attr("receivedMessage", message.getMessageId()).log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);
        assertTrue(messageContent.isEmpty());

        // check the retry topic producer enable batch
        List<ConsumerImpl<byte[]>> consumers = ((MultiTopicsConsumerImpl<byte[]>) consumer).getConsumers();
        for (ConsumerImpl<byte[]> consumerImpl : consumers) {
            Producer<byte[]> retryProducer = consumerImpl.getRetryLetterProducer();
            Producer<byte[]> deadLetterProducer = consumerImpl.getDeadLetterProducer();
            // there are two type of consumers in MultiTopicsConsumerImpl when enableRetry is true
            // 1. consumer subscribe to original topic
            // 2. consumer subscribe to retry topic
            if (consumerImpl.getTopic().endsWith(RetryMessageUtil.RETRY_GROUP_TOPIC_SUFFIX)) {
                assertTrue(((ProducerImpl<byte[]>) retryProducer).isBatchMessagingEnabled());
                assertTrue(((ProducerImpl<byte[]>) deadLetterProducer).isBatchMessagingEnabled());
            } else {
                assertTrue(((ProducerImpl<byte[]>) retryProducer).isBatchMessagingEnabled());
                assertNull(deadLetterProducer);
            }
        }

        deadLetterConsumer.close();
        consumer.close();

        // Every message was acknowledged once it was in the DLQ
        waitForEmptyBacklog(topic, "my-subscription");
        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(200, TimeUnit.MILLISECONDS);
        if (checkMessage != null) {
            log.info().attr("receivedMessage", checkMessage.getMessageId())
                    .attr("value", new String(checkMessage.getData())).log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }

    private CompletableFuture<Void> consumerReceiveForDLQ(Consumer<byte[]> consumer, AtomicInteger totalReceived,
                                                          int sendMessages, int maxRedeliveryCount,
                                                          Executor executor) {
        return CompletableFuture.runAsync(() -> {
            while (true) {
                Message<byte[]> message;
                try {
                    message = consumer.receive(3, TimeUnit.SECONDS);
                } catch (PulsarClientException e) {
                    log.info().exceptionMessage(e).log("fail while receiving messages");
                    break;
                }
                if (message == null) {
                    break;
                }
                log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                        .log("consumer received message");
                totalReceived.incrementAndGet();
                if (totalReceived.get() >= sendMessages * (maxRedeliveryCount + 1)) {
                    break;
                }
            }
        }, executor);
    }

    @Test
    public void testDeadLetterTopicWithInitialSubscriptionAndMultiConsumers() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 1;

        final int sendMessages = 100;

        final String subscriptionName = "my-subscription";
        final String dlqInitialSub = "init-sub";

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .initialSubscriptionName(dlqInitialSub)
                        .build())
                .receiverQueueSize(20)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Consumer<byte[]> otherConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .initialSubscriptionName(dlqInitialSub)
                        .build())
                .receiverQueueSize(20)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }

        producer.close();

        final AtomicInteger totalReceived = new AtomicInteger(0);
        // The consumers receive concurrently, each on a thread of its own
        @Cleanup("shutdownNow")
        ExecutorService receivers = Executors.newFixedThreadPool(2);
        CompletableFuture.allOf(
                        consumerReceiveForDLQ(consumer, totalReceived, sendMessages, maxRedeliveryCount, receivers),
                        consumerReceiveForDLQ(otherConsumer, totalReceived, sendMessages, maxRedeliveryCount,
                                receivers))
                .get(10, TimeUnit.SECONDS);

        String deadLetterTopic = topic + "-my-subscription-DLQ";
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertTrue(admin.namespaces().getTopics(getNamespace()).contains(deadLetterTopic));
            assertTrue(admin.topics().getSubscriptions(deadLetterTopic).contains(dlqInitialSub));
            // Each consumer creates its DLQ producer asynchronously after its final redelivery.
            assertEquals(admin.topics().getStats(deadLetterTopic).getPublishers().size(), 2);
        });

        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(deadLetterTopic)
                .subscriptionName(dlqInitialSub)
                .subscribe();

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "Dead letter consumer can not receive messages.");
            log.info().attr("receivedMessage", message.getMessageId()).attr("value", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        otherConsumer.close();
        consumer.close();
    }

    @Test
    public void testDeadLetterPolicyDeserialize() throws Exception {
        ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING);
        DeadLetterPolicy policy =
                DeadLetterPolicy.builder().deadLetterTopic("a").retryLetterTopic("a").initialSubscriptionName("a")
                        .maxRedeliverCount(1).build();
        consumerBuilder.deadLetterPolicy(policy);
        Map<String, Object> config = new HashMap<>();
        consumerBuilder.loadConf(config);
        assertEquals(((ConsumerBuilderImpl) consumerBuilder).getConf().getDeadLetterPolicy(), policy);
    }

    @Data
    static class Payload {
        String number;

        public Payload() {

        }

        public Payload(String number) {
            this.number = number;
        }
    }

    @Data
    static class PayloadIncompatible {
        long number;

        public PayloadIncompatible() {
        }

        public PayloadIncompatible(long number) {
            this.number = number;
        }
    }

    // reproduce issue reported in https://github.com/apache/pulsar/issues/20635#issuecomment-1709616321
    @Test
    public void testCloseDeadLetterTopicProducerOnExceptionToPreventProducerLeak() throws Exception {
        String namespace = getNamespace();
        // don't enforce schema validation
        admin.namespaces().setSchemaValidationEnforced(namespace, false);
        // set schema compatibility strategy to always compatible
        admin.namespaces().setSchemaCompatibilityStrategy(namespace, SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);

        Schema<Payload> schema = Schema.AVRO(Payload.class);
        Schema<PayloadIncompatible> schemaIncompatible = Schema.AVRO(PayloadIncompatible.class);
        String topic = newTopicName();
        String dlqTopic = topic + "-DLQ";

        // create topics
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createNonPartitionedTopic(dlqTopic);

        AtomicInteger nackCounter = new AtomicInteger(0);
        Consumer<Payload> payloadConsumer = null;
        try {
            payloadConsumer = pulsarClient.newConsumer(schema).topic(topic)
                    .subscriptionType(SubscriptionType.Shared).subscriptionName("sub")
                    .ackTimeout(1, TimeUnit.SECONDS)
                    .negativeAckRedeliveryDelay(1, TimeUnit.MILLISECONDS)
                    .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(3).deadLetterTopic(dlqTopic).build())
                    .messageListener((c, msg) -> {
                        if (nackCounter.incrementAndGet() < 10) {
                            c.negativeAcknowledge(msg);
                        }
                    }).subscribe();

            // send a message to the topic with the incompatible schema
            PayloadIncompatible payloadIncompatible = new PayloadIncompatible(123);
            try (Producer<PayloadIncompatible> producer = pulsarClient.newProducer(schemaIncompatible).topic(topic)
                    .create()) {
                producer.send(payloadIncompatible);
            }

            Thread.sleep(2000L);

            assertThat(getTopicReference(dlqTopic).get().getProducers().size())
                    .describedAs("producer count of dlq topic %s should be <= 1 so that it doesn't leak producers",
                            dlqTopic)
                    .isLessThanOrEqualTo(1);

        } finally {
            if (payloadConsumer != null) {
                try {
                    payloadConsumer.close();
                } catch (PulsarClientException e) {
                    // ignore
                }
            }
        }

        assertThat(getTopicReference(dlqTopic).get().getProducers().size())
                .describedAs("producer count of dlq topic %s should be 0 here",
                        dlqTopic)
                .isEqualTo(0);
    }

    /**
     * A dead letter producer whose creation fails synchronously (for example a builder customizer that
     * throws) must keep being retried with backoff while the failure lasts, and recover once the
     * customizer stops throwing.
     */
    @Test(timeOut = 60_000)
    public void testDeadLetterProducerCreationFailureRetriesWithBackoff() throws Exception {
        final String topic = newTopicName();
        final String dlqTopic = topic + "-my-subscription-DLQ";
        // track retry attempt time gap
        Queue<Long> attemptNanos = new ConcurrentLinkedQueue<>();
        AtomicInteger attempts = new AtomicInteger();

        @Cleanup
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(dlqTopic)
                .subscriptionName("dlq-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(1)
                        .deadLetterTopic(dlqTopic)
                        .deadLetterProducerBuilderCustomizer((context, builder) -> {
                            attemptNanos.add(System.nanoTime());
                            if (attempts.incrementAndGet() <= 4) {
                                throw new RuntimeException("Injected dead letter producer creation failure");
                            }
                        })
                        .build())
                .messageListener((c, msg) -> {
                    // Consume without acknowledging: the message stays tracked for the ack timeout, so
                    // it is redelivered until it is parked as a dead letter candidate.
                })
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES).topic(topic).create();
        producer.newMessage().key("key-0").value("m-0".getBytes()).send();

        try {
            // The first four attempts are enough to detect retries that ignore the backoff.
            Awaitility.await().atMost(Duration.ofSeconds(10)).until(() -> attemptNanos.size() >= 4);
            List<Long> gapsMillis = new ArrayList<>(3);
            long previous = attemptNanos.poll();
            for (int i = 0; i < 3; i++) {
                long next = attemptNanos.poll();
                gapsMillis.add(TimeUnit.NANOSECONDS.toMillis(next - previous));
                previous = next;
            }
            log.info().attr("gapsMillis", gapsMillis).log("Dead letter producer creation attempt gaps");
            // The smallest backed-off gap is ~95ms (100ms initial delay, 5% jitter); 50ms is half of
            // that and well above a redelivery round-trip.
            for (int i = 0; i < gapsMillis.size(); i++) {
                assertTrue(gapsMillis.get(i) >= 50,
                        "creation attempt " + (i + 1) + " -> " + (i + 2) + " is not backed off, gaps were "
                                + gapsMillis + "ms");
            }

            // Once the customizer stops throwing, the next backed-off retry must create the producer
            // and deliver the parked message to the dead letter topic.
            Message<byte[]> dlqMessage = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(dlqMessage);
            assertEquals(new String(dlqMessage.getValue()), "m-0");
            deadLetterConsumer.acknowledge(dlqMessage);

            // After recovery, closing the consumer must succeed cleanly.
            consumer.close();
        } finally {
            // Avoid @Cleanup here: if an assertion fails before recovery, close() throws while the
            // dead letter producer future is still failed and would mask the AssertionError.
            try {
                consumer.close();
            } catch (PulsarClientException e) {
                // ignore
            }
        }
    }

    @Test
    public void testDeadLetterTopicWithMaxUnackedMessagesBlocking() throws Exception {
        final String topic = newTopicName();
        final String dlq = topic + "-my-subscription-DLQ";
        final int maxRedeliveryCount = 3;
        final int maxUnackedMessages = 100;
        final int sendMessages = 1000;

        admin.topics().createNonPartitionedTopic(topic);
        admin.topicPolicies().setMaxUnackedMessagesOnConsumer(topic, maxUnackedMessages);
        admin.topicPolicies().setMaxUnackedMessagesOnSubscription(topic, maxUnackedMessages);

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .deadLetterTopic(dlq)
                        .build())
                .receiverQueueSize(200)
                .negativeAckRedeliveryDelay(1, TimeUnit.MILLISECONDS)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(dlq)
                .subscriptionName("my-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.newMessage()
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .send();
        }
        producer.close();

        Set<String> receivedMessages = new HashSet<>();
        int totalReceived = 0;

        while (totalReceived < sendMessages * (maxRedeliveryCount + 1)) {
            try {
                Message<byte[]> message = consumer.receive();
                if (message != null) {
                    String messageContent = new String(message.getData());
                    receivedMessages.add(messageContent);
                    totalReceived++;
                    log.info().attr("receivedMessage", messageContent).attr("total", totalReceived)
                            .attr("redeliveryCount", message.getRedeliveryCount())
                            .log("Received message: (total:), redelivery count");
                    consumer.negativeAcknowledge(message);
                }
            } catch (Exception e) {
                log.warn().exception(e).log("Exception while receiving message");
                break;
            }
        }

        log.info().attr("messagesReceived", totalReceived).attr("expected", sendMessages)
                .log("Total messages received, Expected");
        log.info().attr("messagesReceived", receivedMessages.size()).log("Unique messages received");

        int totalInDeadLetter = 0;

        while (totalInDeadLetter < sendMessages) {
            try {
                Message<byte[]> message = deadLetterConsumer.receive();
                if (message != null) {
                    String messageContent = new String(message.getData());
                    log.info().attr("messageReceived", messageContent).log("Dead letter message received");
                    deadLetterConsumer.acknowledge(message);
                    totalInDeadLetter++;
                } else {
                    log.warn("No more messages in DLQ");
                    break;
                }
            } catch (Exception e) {
                log.warn().exception(e).log("Exception while receiving from DLQ");
                break;
            }
        }

        log.info().attr("letterQueue", totalInDeadLetter).attr("expected", sendMessages)
                .log("Total messages in dead letter queue");
        assertEquals(totalInDeadLetter, sendMessages,
                "All messages should eventually reach DLQ, but flow control may prevent this");

        deadLetterConsumer.close();
        consumer.close();

    }

    // reproduce issue reported in https://github.com/apache/pulsar/issues/24541
    @Test
    public void sendDeadLetterTopicWithMismatchSchemaProducer() throws Exception {
        String namespace = getNamespace();
        // don't enforce schema validation
        admin.namespaces().setSchemaValidationEnforced(namespace, false);
        // set schema compatibility strategy to always compatible
        admin.namespaces().setSchemaCompatibilityStrategy(namespace, SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);
        final String topic = newTopicName();
        final String retryTopic = topic + "-RETRY";
        final String deadLetterTopic = topic + "-DLQ";
        final Long deadLetterMessageValue = 1234567890L;
        // create topics
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createNonPartitionedTopic(deadLetterTopic);
        admin.topics().createNonPartitionedTopic(retryTopic);

        final int maxRedeliverCount = 1;
        final String subscriptionName = "my-subscription";
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.AVRO(String.class))
                .topic(topic)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName(subscriptionName)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .deadLetterTopic(deadLetterTopic)
                        .retryLetterTopic(retryTopic)
                        .maxRedeliverCount(maxRedeliverCount)
                        .build())
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .messageListener(Consumer::negativeAcknowledge)
                .subscribe();

        Consumer<GenericRecord> deadLetterConsumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(deadLetterTopic)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName(subscriptionName)
                .subscribe();
        Producer<Long> producer = pulsarClient.newProducer(Schema.AVRO(Long.class)).topic(topic).create();
        producer.send(deadLetterMessageValue);

        // The consumer acknowledges the message once it is in the DLQ, so it isn't redelivered after that
        Message<GenericRecord> deadLetterMessage = deadLetterConsumer.receive(3, TimeUnit.SECONDS);
        assertNotNull(deadLetterMessage);
        assertTrue(deadLetterMessage.getValue().getNativeObject() instanceof Long);
        assertEquals(deadLetterMessage.getValue().getNativeObject(), deadLetterMessageValue);

        assertThat(getTopicReference(topic).get()
                .getSubscription(subscriptionName).getConsumers().get(0).getMessageRedeliverCounter())
                .describedAs("redeliver count of topic %s should be less than or equal to 2 because of mismatch schema",
                        topic)
                .isLessThanOrEqualTo(maxRedeliverCount + 1);

        producer.close();
        consumer.close();
        deadLetterConsumer.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCheckUnnecessaryGetPartitionedTopicMetadataWhenUseRetryAndDQL() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        ClientConfigurationData clientConf = new ClientConfigurationData();
        when(client.getConfiguration()).thenReturn(clientConf);
        when(client.getPartitionedTopicMetadata(anyString(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(0)));
        when(client.subscribeAsync(any(ConsumerConfigurationData.class), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(Consumer.class)));

        // Case 1: DeadLetterPolicy is null
        ConsumerBuilderImpl<byte[]> consumerBuilder1 = new ConsumerBuilderImpl<>(client, Schema.BYTES);
        consumerBuilder1.topic("persistent://public/default/test");
        consumerBuilder1.subscriptionName("sub");
        consumerBuilder1.enableRetry(true);
        consumerBuilder1.subscribeAsync();

        verify(client, times(1)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-RETRY"), anyBoolean(), anyBoolean());
        verify(client, times(1)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-DLQ"), anyBoolean(), anyBoolean());

        clearInvocations(client);

        // Case 2: DeadLetterPolicy with custom Retry topic
        ConsumerBuilderImpl<byte[]> consumerBuilder2 = new ConsumerBuilderImpl<>(client, Schema.BYTES);
        consumerBuilder2.topic("persistent://public/default/test");
        consumerBuilder2.subscriptionName("sub");
        consumerBuilder2.enableRetry(true);
        consumerBuilder2.deadLetterPolicy(DeadLetterPolicy.builder()
                .maxRedeliverCount(10)
                .retryLetterTopic("persistent://public/default/topic-retry")
                .build());
        consumerBuilder2.subscribeAsync();

        verify(client, times(0)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-RETRY"), anyBoolean(), anyBoolean());
        verify(client, times(1)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-DLQ"), anyBoolean(), anyBoolean());

        clearInvocations(client);

        // Case 3: DeadLetterPolicy with custom DLQ topic
        ConsumerBuilderImpl<byte[]> consumerBuilder3 = new ConsumerBuilderImpl<>(client, Schema.BYTES);
        consumerBuilder3.topic("persistent://public/default/test");
        consumerBuilder3.subscriptionName("sub");
        consumerBuilder3.enableRetry(true);
        consumerBuilder3.deadLetterPolicy(DeadLetterPolicy.builder()
                .maxRedeliverCount(10)
                .deadLetterTopic("persistent://public/default/topic-dlq")
                .build());
        consumerBuilder3.subscribeAsync();

        verify(client, times(1)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-RETRY"), anyBoolean(), anyBoolean());
        verify(client, times(0)).getPartitionedTopicMetadata(
                eq("persistent://public/default/sub-DLQ"), anyBoolean(), anyBoolean());

        clearInvocations(client);

        // Case 4: DeadLetterPolicy with both custom topics
        ConsumerBuilderImpl<byte[]> consumerBuilder4 = new ConsumerBuilderImpl<>(client, Schema.BYTES);
        consumerBuilder4.topic("persistent://public/default/test");
        consumerBuilder4.subscriptionName("sub");
        consumerBuilder4.enableRetry(true);
        consumerBuilder4.deadLetterPolicy(DeadLetterPolicy.builder()
                .maxRedeliverCount(10)
                .retryLetterTopic("custom-retry")
                .deadLetterTopic("custom-dlq")
                .build());
        consumerBuilder4.subscribeAsync();

        verify(client, times(0)).getPartitionedTopicMetadata(anyString(), anyBoolean(), anyBoolean());
    }

    @Test
    public void testAckedBatchMessageNotSentToDeadLetterTopicOnFinalRedeliveryRound() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 3;
        final int batchSize = 5;
        final String subscriptionName = "my-subscription";

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .enableBatchIndexAcknowledgment(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .receiverQueueSize(100)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-" + subscriptionName + "-DLQ")
                .subscriptionName(subscriptionName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                .create();
        List<CompletableFuture<MessageId>> sendFutures = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            sendFutures.add(producer.newMessage().value(("message-" + i).getBytes()).sendAsync());
        }
        for (CompletableFuture<MessageId> future : sendFutures) {
            future.get();
        }
        producer.close();

        // Batch indices 1 and 2 are deliberately left to time out for the first `maxRedeliveryCount`
        // rounds, then explicitly acked on the final round (redeliveryCount == maxRedeliveryCount) --
        // the app's last chance to prevent them from being routed to the DLQ. The other 3 messages in
        // the batch are acked immediately on the first delivery.
        // Expected deliveries: (batchSize - 2) once each, plus indices 1 and 2 redelivered on every
        // round from 0 through maxRedeliveryCount inclusive.
        final int expectedDeliveries = (batchSize - 2) + 2 * (maxRedeliveryCount + 1);
        int received = 0;
        while (received < expectedDeliveries) {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message, "consumer should keep receiving messages until the batch settles");
            received++;
            MessageIdAdv messageId = (MessageIdAdv) message.getMessageId();
            int batchIndex = messageId.getBatchIndex();
            int redeliveryCount = message.getRedeliveryCount();
            if ((batchIndex == 1 || batchIndex == 2) && redeliveryCount < maxRedeliveryCount) {
                // Let it time out instead of acking.
                continue;
            }
            consumer.acknowledge(message);
        }

        // No message should ever be routed to the DLQ, since every message was explicitly acked at or
        // before its final allowed redelivery round.
        waitForNoMoreDeadLetters(topic, subscriptionName, List.of(consumer));
        Message<byte[]> deadLetterMessage = deadLetterConsumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(deadLetterMessage, "no message should have been routed to the DLQ, "
                + "but received: " + deadLetterMessage);

        deadLetterConsumer.close();
        consumer.close();
    }

    /**
     * {@link org.apache.pulsar.client.impl.ConsumerImpl#processPossibleToDLQ} looks the entry up with the batch
     * index discarded, because {@code possibleSendToDeadLetterTopicMessages} is always keyed by the entry-level
     * message id. It must delete it with the same key: a message id that still carries its batch index -- the
     * shape {@link MultiTopicsConsumerImpl} passes down from its unacked-message tracker, which keeps the batch
     * index -- otherwise the entry survives the delivery to the DLQ, the map grows without bound and the whole
     * batch is written to the DLQ again on the next redelivery of that entry.
     */
    @Test
    public void testPossibleToDeadLetterEntryIsRemovedWhenRedeliveringABatchMessageId() throws Exception {
        final String topic = newTopicName();
        final String subscriptionName = "my-subscription";
        final int batchSize = 5;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(1).build())
                .subscribe();

        @Cleanup
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-" + subscriptionName + "-DLQ")
                .subscriptionName(subscriptionName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                .create();
        List<CompletableFuture<MessageId>> sendFutures = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            sendFutures.add(producer.newMessage().value(("message-" + i).getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(sendFutures).get();

        // First delivery: redeliveryCount is 0, below maxRedeliverCount, so nothing is registered yet
        for (int i = 0; i < batchSize; i++) {
            assertNotNull(consumer.receive(5, TimeUnit.SECONDS));
        }
        consumer.redeliverUnacknowledgedMessages();

        // Second delivery: redeliveryCount reaches maxRedeliverCount, so the whole batch is registered as a
        // DLQ candidate under its entry-level message id
        List<Message<byte[]>> messages = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            messages.add(consumer.receive(5, TimeUnit.SECONDS));
        }
        ConsumerImpl<byte[]> consumerImpl = (ConsumerImpl<byte[]>) consumer;
        // The batch messages are handed to the application before the entry is registered as a DLQ candidate,
        // so receive() may return before the registration is visible
        Awaitility.await().untilAsserted(() -> assertThat(consumerImpl.getPossibleSendToDeadLetterTopicMessages())
                .hasSize(1));

        // Redeliver a single message id that still carries its batch index
        MessageId batchMessageId = messages.get(0).getMessageId();
        assertThat(((MessageIdAdv) batchMessageId).getBatchIndex()).isNotNegative();
        consumerImpl.redeliverUnacknowledgedMessages(Collections.singleton(batchMessageId));

        // The batch really was routed to the DLQ, so the bookkeeping below is not vacuously satisfied
        for (int i = 0; i < batchSize; i++) {
            assertNotNull(deadLetterConsumer.receive(10, TimeUnit.SECONDS),
                    "every message of the batch should be routed to the DLQ");
        }

        Awaitility.await().untilAsserted(() -> assertThat(consumerImpl.getPossibleSendToDeadLetterTopicMessages())
                .as("the entry must be dropped once its batch reached the DLQ")
                .isEmpty());
    }

    @DataProvider(name = "enableBatching")
    public Object[][] enableBatching() {
        return new Object[][] { { false }, { true } };
    }

    /**
     * With {@code poolMessages} enabled, the application releases a message after processing it, which recycles
     * the {@link MessageImpl} and releases its payload. A message delivered on its
     * last allowed redelivery is also kept as a DLQ candidate, which must stay readable until it is sent to the
     * DLQ.
     */
    @Test(dataProvider = "enableBatching")
    public void testDeadLetterTopicWithPoolMessages(boolean enableBatching) throws Exception {
        final String topic = newTopicName();
        final String subscriptionName = "my-subscription";
        final int numMessages = 5;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .poolMessages(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(1).build())
                .subscribe();

        @Cleanup
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-" + subscriptionName + "-DLQ")
                .subscriptionName(subscriptionName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(enableBatching)
                .batchingMaxMessages(numMessages)
                .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                .create();
        Set<String> expectedValues = new HashSet<>();
        List<CompletableFuture<MessageId>> sendFutures = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            expectedValues.add("message-" + i);
            sendFutures.add(producer.newMessage().value(("message-" + i).getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(sendFutures).get();

        // First delivery: redeliveryCount is 0, below maxRedeliverCount
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            message.release();
        }
        consumer.redeliverUnacknowledgedMessages();

        // Second delivery: redeliveryCount reaches maxRedeliverCount, so the messages are registered as DLQ
        // candidates and still delivered. The application releases them, as poolMessages requires.
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getRedeliveryCount(), 1);
            message.release();
        }

        ConsumerImpl<byte[]> consumerImpl = (ConsumerImpl<byte[]>) consumer;
        Set<String> candidateValues = new HashSet<>();
        for (List<MessageImpl<byte[]>> candidates : consumerImpl.getPossibleSendToDeadLetterTopicMessages().values()) {
            for (MessageImpl<byte[]> candidate : candidates) {
                assertNotNull(candidate.getMessageId(), "a DLQ candidate must survive the application's release");
                candidateValues.add(new String(candidate.getData()));
            }
        }
        assertEquals(candidateValues, expectedValues);

        consumerImpl.redeliverUnacknowledgedMessages(
                new HashSet<>(consumerImpl.getPossibleSendToDeadLetterTopicMessages().keySet()));

        Set<String> deadLetterValues = new HashSet<>();
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> deadLetterMessage = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(deadLetterMessage, "every message should be routed to the DLQ");
            deadLetterValues.add(new String(deadLetterMessage.getValue()));
        }
        assertEquals(deadLetterValues, expectedValues);

        Awaitility.await().untilAsserted(() -> assertThat(consumerImpl.getPossibleSendToDeadLetterTopicMessages())
                .isEmpty());
    }
}
