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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.Data;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.reflect.Nullable;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import org.testng.collections.Lists;

@Test(groups = "broker-api")
@CustomLog
public class RetryTopicTest extends SharedPulsarBaseTest {

    @Test
    public void testRetryTopic() throws Exception {
        final String topic = newTopicName();

        final int maxRedeliveryCount = 2;

        final int sendMessages = 100;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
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
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }

        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }

    @Test
    public void testRetryTopicWithProducerBuilder() throws Exception {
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
                .create();

        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }
        producer.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message<byte[]> message = deadLetterConsumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
    }

    /**
     * Retry topic feature relies on the delay queue feature when consumer produce a delayed message
     * to the retry topic. The delay queue feature is only supported in shared and key-shared subscription type.
     * As a result, the subscription type of the retry topic should be shared or key-shared.
     * @throws Exception
     */
    @Test
    public void testRetryTopicWithExclusiveMode() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 2;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Exclusive)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();

        producer.send("Hello Pulsar".getBytes());
        producer.close();

        // receive message and set delay to 5 seconds
        Message<byte[]> message = consumer.receive();
        long timestamp = System.currentTimeMillis();
        consumer.reconsumeLater(message, 4, TimeUnit.SECONDS);

        // receive message and check the delay is at least 4 seconds
        consumer.receive();
        long delay = System.currentTimeMillis() - timestamp;
        assertTrue(delay >= 2000);
        consumer.close();
    }

    @DataProvider
    public static Object[][] nonSharedConsumers() {
        return new Object[][] {
                // subscriptionType / usePayloadProcessor
                { SubscriptionType.Exclusive, false },
                { SubscriptionType.Exclusive, true },
                { SubscriptionType.Failover, false },
                { SubscriptionType.Failover, true }
        };
    }

    // The retry topic is always consumed with a shared subscription, so its messages can reach the maximum redelivery
    // count whatever the subscription type of the consumer is.
    @Test(dataProvider = "nonSharedConsumers", timeOut = 60000)
    public void testNegativelyAckedRetryMessageIsSentToDeadLetterTopic(SubscriptionType subscriptionType,
                                                                       boolean usePayloadProcessor) throws Exception {
        final String topic = newTopicName();
        final String retryTopic = topic + "-RETRY";
        final String deadLetterTopic = topic + "-DLQ";
        final int maxRedeliverCount = 2;

        @Cleanup
        Consumer<String> deadLetterConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(deadLetterTopic)
                .subscriptionName("dlq-sub")
                .subscribe();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(subscriptionType)
                .enableRetry(true)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliverCount)
                        .retryLetterTopic(retryTopic)
                        .deadLetterTopic(deadLetterTopic)
                        .build())
                .messagePayloadProcessor(usePayloadProcessor ? MessagePayloadProcessor.DEFAULT : null)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();
        producer.send("msg");

        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).as("message of the original topic").isNotNull();
        consumer.reconsumeLater(message, 100, TimeUnit.MILLISECONDS);

        for (int redeliveryCount = 0; redeliveryCount <= maxRedeliverCount; redeliveryCount++) {
            message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message of the retry topic with redelivery count %s", redeliveryCount).isNotNull();
            assertThat(message.getTopicName()).isEqualTo(retryTopic);
            assertThat(message.getRedeliveryCount()).isEqualTo(redeliveryCount);
            consumer.negativeAcknowledge(message);
        }

        Message<String> deadLetter = deadLetterConsumer.receive(10, TimeUnit.SECONDS);
        assertThat(deadLetter).as("message in the dead letter topic").isNotNull();
        assertThat(deadLetter.getValue()).isEqualTo("msg");
        Awaitility.await().untilAsserted(() -> assertThat(
                admin.topics().getStats(retryTopic).getSubscriptions().get("my-subscription").getMsgBacklog())
                .as("backlog of the retry topic").isZero());
        assertThat(consumer.receive(500, TimeUnit.MILLISECONDS))
                .as("message delivered above the maximum redelivery count").isNull();
    }

    @Test(timeOut = 30000)
    public void testRetryTopicCumulativeKeepsCustomProperties() throws Exception {
        final String topic = newTopicName();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Exclusive)
                .enableRetry(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        producer.send("Hello Pulsar".getBytes());

        Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        consumer.reconsumeLaterCumulativeAsync(message, Map.of("custom_key", "custom_value"), 1, TimeUnit.SECONDS)
                .get();

        Message<byte[]> retried = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(retried);
        assertEquals(retried.getProperty("custom_key"), "custom_value");
    }

    @Test(timeOut = 30000)
    public void testReconsumeLaterMessagesFailsWithoutRetryEnabled() throws Exception {
        final String topic = newTopicName();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(3).timeout(5, TimeUnit.SECONDS).build())
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        for (int i = 0; i < 3; i++) {
            producer.send(("message-" + i).getBytes());
        }

        Messages<byte[]> messages = consumer.batchReceive();
        assertEquals(messages.size(), 3);

        // Retry is not enabled: like reconsumeLater(Message), the batch variant must report it
        assertThrows(PulsarClientException.class, () -> consumer.reconsumeLater(messages, 1, TimeUnit.SECONDS));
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

    @Test(timeOut = 20000)
    public void testAutoConsumeSchemaRetryLetter() throws Exception {
        final String topic = newTopicName();
        final String subName = "my-subscription";
        final String retrySubName = "my-subscription" + "-RETRY";
        final int sendMessages = 10;
        final String retryTopic = topic + "-RETRY";

        admin.topics().createNonPartitionedTopic(topic);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.AUTO_PRODUCE_BYTES())
                .topic(topic)
                .enableBatching(false)
                .create();
        @Cleanup
        Consumer<GenericRecord> consumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(topic)
                .subscriptionName(subName)
                .isAckReceiptEnabled(true)
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().retryLetterTopic(retryTopic)
                        .maxRedeliverCount(Integer.MAX_VALUE).build())
                .subscribe();
        @Cleanup
        Consumer<GenericRecord> retryTopicConsumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(retryTopic)
                .subscriptionName(retrySubName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Set<MessageId> messageIds = new HashSet<>();
        for (int i = 0; i < sendMessages; i++) {
            if (i % 2 == 0) {
                Foo foo = new Foo();
                foo.field1 = i + "";
                foo.field2 = i + "";
                messageIds.add(producer.newMessage(Schema.AVRO(Foo.class)).value(foo).send());
            } else {
                FooV2 foo = new FooV2();
                foo.field1 = i + "";
                foo.field2 = i + "";
                foo.field3 = i + "";
                messageIds.add(producer.newMessage(Schema.AVRO(FooV2.class)).value(foo).send());
            }
        }
        producer.close();

        int totalReceived = 0;
        do {
            Message<GenericRecord> message = consumer.receive();
            log.info()
                    .attr("schema", message.getReaderSchema().get())
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            assertTrue(messageIds.contains(message.getMessageId()));
            totalReceived++;
        } while (totalReceived < sendMessages);

        // consume receive retry message
        Set<MessageId> retryTopicMessageIds = new HashSet<>();
        do {
            Message<GenericRecord> message = consumer.receive();
            log.info()
                    .attr("schema", message.getReaderSchema().get())
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received retry message (schema");
            consumer.acknowledge(message);
            retryTopicMessageIds.add(message.getMessageId());
            assertFalse(messageIds.contains(message.getMessageId()));
            totalReceived++;
        } while (totalReceived - sendMessages < sendMessages);

        Message<GenericRecord> message = consumer.receive(2, TimeUnit.SECONDS);
        assertNull(message);

        totalReceived = 0;

        // retryTopicConsumer receive retry messages
        do {
            Message<GenericRecord> retryTopicMessage = retryTopicConsumer.receive();
            assertTrue(retryTopicMessageIds.contains(retryTopicMessage.getMessageId()));
            assertEquals(retryTopicMessage.getValue().getField("field1"), totalReceived + "");
            assertEquals(retryTopicMessage.getValue().getField("field2"), totalReceived + "");
            if (totalReceived % 2 == 0) {
                try {
                    retryTopicMessage.getValue().getField("field3");
                } catch (Exception e) {
                    assertTrue(e instanceof AvroRuntimeException);
                    assertEquals(e.getMessage(), "Not a valid schema field: field3");
                }
            } else {
                assertEquals(retryTopicMessage.getValue().getField("field3"), totalReceived + "");
            }
            totalReceived++;
        } while (totalReceived < sendMessages);

        message = retryTopicConsumer.receive(2, TimeUnit.SECONDS);
        assertNull(message);
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 60000)
    public void testRetryTopicProperties() throws Exception {
        final String topic = newTopicName();

        byte[] key = "key".getBytes();
        byte[] orderingKey = "orderingKey".getBytes();
        long eventTime = Instant.now().toEpochMilli();

        final int maxRedeliveryCount = 3;

        final int sendMessages = 10;

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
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

        Set<String> originMessageIds = new HashSet<>();
        for (int i = 0; i < sendMessages; i++) {
            MessageId msgId = producer.newMessage()
                    .value(String.format("Hello Pulsar [%d]", i).getBytes())
                    .keyBytes(key)
                    .orderingKey(orderingKey)
                    .eventTime(eventTime)
                    .send();
            originMessageIds.add(msgId.toString());
        }

        int totalReceived = 0;
        Set<String> retryMessageIds = new HashSet<>();
        do {
            Message<byte[]> message = consumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            // retry message
            if (message.hasProperty(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES)) {
                // check the REAL_TOPIC property
                assertEquals(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC), topic);
                assertTrue(message.hasKey());
                assertEquals(message.getKeyBytes(), key);
                assertTrue(message.hasOrderingKey());
                assertEquals(message.getOrderingKey(), orderingKey);
                assertEquals(message.getEventTime(), eventTime);
                retryMessageIds.add(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID));
            }
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        // check the REAL_TOPIC property
        assertEquals(retryMessageIds, originMessageIds);

        int totalInDeadLetter = 0;
        Set<String> deadLetterMessageIds = new HashSet<>();
        do {
            Message message = deadLetterConsumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            // dead letter message
            if (message.hasProperty(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES)) {
                // check the REAL_TOPIC property
                assertEquals(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC), topic);
                assertTrue(message.hasKey());
                assertEquals(message.getKeyBytes(), key);
                assertTrue(message.hasOrderingKey());
                assertEquals(message.getOrderingKey(), orderingKey);
                assertEquals(message.getEventTime(), eventTime);
                deadLetterMessageIds.add(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID));
            }
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        assertEquals(deadLetterMessageIds, originMessageIds);

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();

        // check the custom properties
        producer.send(String.format("Hello Pulsar [%d]", 1).getBytes());
        for (int i = 0; i < maxRedeliveryCount + 1; i++) {
            Map<String, String> customProperties = new HashMap<String, String>();
            customProperties.put("custom_key", "custom_value" + i);
            Message<byte[]> message = consumer.receive();
            log.info().attr("message", new String(message.getValue())).log("Received message");
            consumer.reconsumeLater(message, customProperties, 1, TimeUnit.SECONDS);
            if (i > 0) {
                String value = message.getProperty("custom_key");
                assertEquals(value, "custom_value" + (i - 1));
                assertEquals(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID),
                        message.getProperty(RetryMessageUtil.PROPERTY_ORIGIN_MESSAGE_ID));
            }
        }
        assertNull(consumer.receive(3, TimeUnit.SECONDS));
        Message<byte[]> message = deadLetterConsumer.receive();
        String value = message.getProperty("custom_key");
        assertEquals(value, "custom_value" + maxRedeliveryCount);
        assertEquals(message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID),
                message.getProperty(RetryMessageUtil.PROPERTY_ORIGIN_MESSAGE_ID));

        producer.close();
        consumer.close();
        deadLetterConsumer.close();
    }

    //Issue 9327: do compatibility check in case of the default retry and dead letter topic name changed
    @Test
    public void testRetryTopicNameForCompatibility () throws Exception {
        final String topic = newTopicName();

        final String oldRetryTopic = "persistent://" + getNamespace() + "/my-subscription-RETRY";

        final String oldDeadLetterTopic = "persistent://" + getNamespace() + "/my-subscription-DLQ";

        final int maxRedeliveryCount = 2;

        final int sendMessages = 100;

        admin.topics().createPartitionedTopic(oldRetryTopic, 2);
        admin.topics().createPartitionedTopic(oldDeadLetterTopic, 2);

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(maxRedeliveryCount).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(oldDeadLetterTopic)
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
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);

        deadLetterConsumer.close();
        consumer.close();

        Consumer<byte[]> checkConsumer = this.pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);

        checkConsumer.close();
        newPulsarClient.close();
    }

    /**
     * Test retry topic with multiple topics.
     * @throws Exception
     */
    @Test
    public void testRetryTopicWithMultiTopic() throws Exception {
        final String topic1 = newTopicName();
        final String topic2 = newTopicName();

        final int maxRedeliveryCount = 2;

        final int sendMessages = 100;
        final int totalMessages = sendMessages * 2;
        final String subscriptionName = "my-subscription";
        // Use an explicit DLQ topic name since the auto-generated name depends on the
        // alphabetical ordering of the topics in the TreeSet, which is unpredictable
        // with random topic names.
        final String dlqTopic = newTopicName() + "-DLQ";

        // subscribe to the original topics before publish
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic1, topic2)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .deadLetterTopic(dlqTopic)
                        .build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        // subscribe to the DLQ topic before consuming original topics.
        @Cleanup
        Consumer<byte[]> deadLetterConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(dlqTopic)
                .subscriptionName(subscriptionName)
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

        producer1.close();
        producer2.close();

        int totalReceived = 0;
        do {
            Message<byte[]> message = consumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message, "Expected more messages, received " + totalReceived);
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .attr("total", ++totalReceived)
                    .log("consumer received message : - total");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
        } while (totalReceived < totalMessages * (maxRedeliveryCount + 1));

        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message, "Expected more DLQ messages, received " + totalInDeadLetter);
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < totalMessages);

        consumer.close();

        @Cleanup
        Consumer<byte[]> checkConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic1, topic2)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Message<byte[]> checkMessage = checkConsumer.receive(3, TimeUnit.SECONDS);
        if (checkMessage != null) {
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);
    }

    @Test
    public void testRetryTopicByCustomTopicName() throws Exception {
        final String topic = newTopicName();
        final int maxRedeliveryCount = 2;
        final int sendMessages = 100;

        final String customRetryTopic = "persistent://" + getNamespace() + "/my-subscription-custom-Retry";

        // subscribe before publish
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .receiverQueueSize(100)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .retryLetterTopic(customRetryTopic)
                        .build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient();
        Consumer<byte[]> deadLetterConsumer = newPulsarClient.newConsumer(Schema.BYTES)
                .topic(topic + "-my-subscription-DLQ")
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
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("consumer received message");
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            totalReceived++;
        } while (totalReceived < sendMessages * (maxRedeliveryCount + 1));
        int totalInDeadLetter = 0;
        do {
            Message message = deadLetterConsumer.receive();
            log.info()
                    .attr("messageId", message.getMessageId())
                    .attr("data", new String(message.getData()))
                    .log("dead letter consumer received message");
            deadLetterConsumer.acknowledge(message);
            totalInDeadLetter++;
        } while (totalInDeadLetter < sendMessages);
        deadLetterConsumer.close();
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
            log.info()
                    .attr("messageId", checkMessage.getMessageId())
                    .attr("data", new String(checkMessage.getData()))
                    .log("check consumer received message");
        }
        assertNull(checkMessage);
        checkConsumer.close();
    }


    @Test(timeOut = 30000L)
    public void testRetryTopicException() throws Exception {
        final String topic = newTopicName();
        String retryLetterTopic = topic + "-RETRY";
        final int maxRedeliveryCount = 2;
        final int sendMessages = 1;
        // subscribe before publish
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .receiverQueueSize(100)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .retryLetterTopic(retryLetterTopic)
                        .build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }
        producer.close();

        admin.topics().terminateTopic(retryLetterTopic);

        Message<byte[]> message = consumer.receive();
        log.info()
                .attr("messageId", message.getMessageId())
                .attr("data", new String(message.getData()))
                .log("consumer received message");
        try {
            consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
            fail("exception should be PulsarClientException.TopicTerminatedException");
        } catch (PulsarClientException.TopicTerminatedException e) {
            // ok
        }
    }


    @Test(timeOut = 30000L)
    public void testRetryProducerWillCloseByConsumer() throws Exception {
        final String topicName = newTopicName();
        final String subscriptionName = "sub1";
        final String topicRetry = topicName + "-" + subscriptionName + "-RETRY";
        final String topicDLQ = topicName + "-" + subscriptionName + "-DLQ";

        // Trigger the DLQ and retry topic creation.
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .deadLetterPolicy(DeadLetterPolicy.builder().deadLetterTopic(topicDLQ).maxRedeliverCount(2).build())
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .create();
        // send messages.
        for (int i = 0; i < 5; i++) {
            producer.newMessage()
                    .value("msg-" + i)
                    .sendAsync();
        }
        producer.flush();
        for (int i = 0; i < 20; i++) {
            Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
            if (msg != null) {
                consumer.reconsumeLater(msg, 1, TimeUnit.SECONDS);
            } else {
                break;
            }
        }

        consumer.close();
        producer.close();
        admin.topics().delete(topicName, false);

        // Verify: "retryLetterProducer" and "deadLetterProducer" will be closed by "consumer.close()", so these two
        //  topics can be deleted successfully.
        admin.topics().delete(topicRetry, false);
        admin.topics().delete(topicDLQ, false);
    }


    @Test(timeOut = 30000L)
    public void testRetryTopicExceptionWithConcurrent() throws Exception {
        final String topic = newTopicName();
        String retryLetterTopic = topic + "-RETRY";
        final int maxRedeliveryCount = 2;
        final int sendMessages = 10;
        // subscribe before publish
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .receiverQueueSize(100)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(maxRedeliveryCount)
                        .retryLetterTopic(retryLetterTopic)
                        .build())
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        for (int i = 0; i < sendMessages; i++) {
            producer.send(String.format("Hello Pulsar [%d]", i).getBytes());
        }
        producer.close();

        admin.topics().terminateTopic(retryLetterTopic);

        List<Message<byte[]>> messages = Lists.newArrayList();
        for (int i = 0; i < sendMessages; i++) {
            messages.add(consumer.receive());
        }

        // mock call the reconsumeLater method concurrently
        CountDownLatch latch = new CountDownLatch(messages.size());
        for (Message<byte[]> message : messages) {
            new Thread(() -> {
                try {
                    consumer.reconsumeLater(message, 1, TimeUnit.SECONDS);
                } catch (PulsarClientException.TopicTerminatedException e) {
                    // ok
                    latch.countDown();
                } catch (PulsarClientException e) {
                    // unexpected exception
                    fail("unexpected exception", e);
                }
            }).start();
        }

        latch.await(sendMessages, TimeUnit.SECONDS);
        consumer.close();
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

    // reproduce similar issue as reported in https://github.com/apache/pulsar/issues/20635#issuecomment-1709616321
    // but for retry topic
    @Test
    public void testCloseRetryLetterTopicProducerOnExceptionToPreventProducerLeak() throws Exception {
        // don't enforce schema validation
        admin.namespaces().setSchemaValidationEnforced(getNamespace(), false);
        // set schema compatibility strategy to always compatible
        admin.namespaces()
                .setSchemaCompatibilityStrategy(getNamespace(), SchemaCompatibilityStrategy.ALWAYS_COMPATIBLE);

        Schema<Payload> schema = Schema.AVRO(Payload.class);
        Schema<PayloadIncompatible> schemaIncompatible = Schema.AVRO(
                PayloadIncompatible.class);
        String topic = newTopicName();
        String dlqTopic = topic + "-DLQ";
        String retryTopic = topic + "-RETRY";

        // create topics
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createNonPartitionedTopic(dlqTopic);
        admin.topics().createNonPartitionedTopic(retryTopic);

        Consumer<Payload> payloadConsumer = null;
        try {
            payloadConsumer = pulsarClient.newConsumer(schema).topic(topic)
                    .subscriptionType(SubscriptionType.Shared).subscriptionName("sub")
                    .ackTimeout(1, TimeUnit.SECONDS)
                    .negativeAckRedeliveryDelay(1, TimeUnit.MILLISECONDS)
                    .enableRetry(true)
                    .deadLetterPolicy(DeadLetterPolicy.builder().retryLetterTopic(retryTopic).maxRedeliverCount(3)
                            .deadLetterTopic(dlqTopic).build())
                    .messageListener((c, msg) -> {
                        try {
                            c.reconsumeLater(msg, 1, TimeUnit.MILLISECONDS);
                        } catch (PulsarClientException e) {
                            throw new RuntimeException(e);
                        }
                    }).subscribe();

            // send a message to the topic with the incompatible schema
            PayloadIncompatible payloadIncompatible = new PayloadIncompatible(123);
            try (Producer<PayloadIncompatible> producer = pulsarClient.newProducer(schemaIncompatible).topic(topic)
                    .create()) {
                producer.send(payloadIncompatible);
            }

            Thread.sleep(2000L);

            assertThat(getTopicReference(retryTopic).get().getProducers().size())
                    .describedAs("producer count of retry topic %s should be <= 1 so that it doesn't leak producers",
                            retryTopic)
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

        assertThat(getTopicReference(retryTopic).get().getProducers().size())
                .describedAs("producer count of retry topic %s should be 0 here",
                        retryTopic)
                .isEqualTo(0);
    }

    /**
     * A retry letter producer whose creation fails synchronously (for example a builder customizer that
     * throws) must keep being retried with backoff while the failure lasts, and recover once the
     * customizer stops throwing.
     */
    @Test(timeOut = 60_000)
    public void testRetryLetterProducerCreationFailureRetriesWithBackoff() throws Exception {
        final String topic = newTopicName();
        // track retry attempt time gap
        Queue<Long> attemptNanos = new ConcurrentLinkedQueue<>();
        AtomicInteger attempts = new AtomicInteger();
        CompletableFuture<Message<byte[]>> retriedMessage = new CompletableFuture<>();

        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                // The unreachable max redeliver count keeps the message on the reconsumeLater path:
                // at the max redeliver count a redelivery is parked for the dead letter producer
                // instead, and that producer would be created successfully here.
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(Integer.MAX_VALUE)
                        .retryLetterProducerBuilderCustomizer((context, builder) -> {
                            attemptNanos.add(System.nanoTime());
                            if (attempts.incrementAndGet() <= 4) {
                                throw new RuntimeException("Injected retry letter producer creation failure");
                            }
                        })
                        .build())
                .messageListener((c, msg) -> {
                    if (msg.hasProperty(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES)) {
                        c.acknowledgeAsync(msg);
                        retriedMessage.complete(msg);
                        return;
                    }
                    // Every reconsumeLater triggers a creation attempt; its failure redelivers the
                    // message back here.
                    try {
                        c.reconsumeLater(msg, 1, TimeUnit.MILLISECONDS);
                    } catch (PulsarClientException e) {
                        // ignore
                    }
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
            log.info().attr("gapsMillis", gapsMillis).log("Retry letter producer creation attempt gaps");
            // The smallest backed-off gap is ~95ms (100ms initial delay, 5% jitter); 50ms is half of
            // that and well above a redelivery round-trip.
            for (int i = 0; i < gapsMillis.size(); i++) {
                assertTrue(gapsMillis.get(i) >= 50,
                        "creation attempt " + (i + 1) + " -> " + (i + 2) + " is not backed off, gaps were "
                                + gapsMillis + "ms");
            }

            // Once the customizer stops throwing, the next backed-off retry must create the producer
            // and deliver the message through the retry letter topic.
            Message<byte[]> retried = retriedMessage.get(10, TimeUnit.SECONDS);
            assertEquals(new String(retried.getValue()), "m-0");
            assertEquals(retried.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES), "1");

            // After recovery, closing the consumer must succeed cleanly.
            consumer.close();
        } finally {
            // Avoid @Cleanup here: if an assertion fails before recovery, close() throws while the
            // retry letter producer future is still failed and would mask the AssertionError.
            try {
                consumer.close();
            } catch (PulsarClientException e) {
                // ignore
            }
        }
    }
}
