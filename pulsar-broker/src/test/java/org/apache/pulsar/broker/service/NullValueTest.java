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

import static java.nio.charset.StandardCharsets.UTF_8;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.common.schema.KeyValue;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Null value message produce and consume test.
 */
@CustomLog
@Test(groups = "broker")
public class NullValueTest extends SharedPulsarBaseTest {

    @DataProvider(name = "partitions")
    public static Object[][] partitions() {
        return new Object[][]{
                {1},
                {3},
        };
    }

    @Test(dataProvider = "partitions")
    public void nullValueBytesSchemaTest(int partitions) throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, partitions);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("test")
                .subscribe();

        int numMessage = 10;
        for (int i = 0; i < numMessage; i++) {
            producer.newMessage().value(i % 2 == 0 ? "not null".getBytes(UTF_8) : null).send();
        }

        for (int i = 0; i < numMessage; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertBytesMessage(message, i);
            consumer.acknowledge(message);
        }

        CompletableFuture<?>[] sends = new CompletableFuture<?>[numMessage];
        for (int i = 0; i < numMessage; i++) {
            sends[i] = producer.newMessage().value(i % 2 == 0 ? "not null".getBytes(UTF_8) : null).sendAsync();
        }

        CompletableFuture<?>[] receives = new CompletableFuture<?>[numMessage];
        for (int i = 0; i < numMessage; i++) {
            final int index = i;
            receives[i] = consumer.receiveAsync().thenCompose(message -> {
                assertBytesMessage(message, index);
                return consumer.acknowledgeAsync(message);
            });
        }
        CompletableFuture.allOf(sends).get(10, TimeUnit.SECONDS);
        CompletableFuture.allOf(receives).get(10, TimeUnit.SECONDS);
    }

    private static void assertBytesMessage(Message<byte[]> message, int index) {
        Assert.assertNotNull(message, "Missing message at index " + index);
        if (index % 2 == 0) {
            Assert.assertEquals(message.getData(), "not null".getBytes(UTF_8));
            Assert.assertEquals(message.getValue(), "not null".getBytes(UTF_8));
        } else {
            Assert.assertNull(message.getData());
            Assert.assertNull(message.getValue());
        }
    }

    @Test(dataProvider = "partitions")
    public void nullValueBooleanSchemaTest(int partitions) throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, partitions);

        @Cleanup
        Producer<Boolean> producer = pulsarClient.newProducer(Schema.BOOL)
                .topic(topic)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        @Cleanup
        Consumer<Boolean> consumer = pulsarClient.newConsumer(Schema.BOOL)
                .topic(topic)
                .subscriptionName("test")
                .subscribe();

        int numMessage = 10;
        CompletableFuture<?>[] sends = new CompletableFuture<?>[numMessage];
        for (int i = 0; i < numMessage; i++) {
            sends[i] = producer.newMessage().value(null).sendAsync();
        }
        CompletableFuture.allOf(sends).get(10, TimeUnit.SECONDS);

        for (int i = 0; i < numMessage; i++) {
            Message<Boolean> message = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(message, "Missing message at index " + i);
            Assert.assertNull(message.getValue());
            Assert.assertNull(message.getData());
        }
    }

    @Test(dataProvider = "partitions")
    public void keyValueNullInlineTest(int partitions)
            throws PulsarClientException, PulsarAdminException {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, partitions);

        @Cleanup
        Producer<KeyValue<String, String>> producer = pulsarClient
                .newProducer(KeyValueSchemaImpl.of(Schema.STRING, Schema.STRING))
                .topic(topic)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        @Cleanup
        Consumer<KeyValue<String, String>> consumer = pulsarClient
                .newConsumer(KeyValueSchemaImpl.of(Schema.STRING, Schema.STRING))
                .topic(topic)
                .subscriptionName("test")
                .subscribe();

        int numMessage = 10;
        for (int i = 0; i < numMessage; i++) {
            producer.newMessage().value(new KeyValue<>(null, "test")).send();
            producer.newMessage().value(new KeyValue<>("test", null)).send();
            producer.newMessage().value(new KeyValue<>(null, null)).send();
        }

        Message<KeyValue<String, String>> message;
        KeyValue<String, String> keyValue;
        for (int i = 0; i < numMessage; i++) {
            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertNull(keyValue.getKey());
            Assert.assertEquals(keyValue.getValue(), "test");

            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertEquals(keyValue.getKey(), "test");
            Assert.assertNull(keyValue.getValue());

            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertNull(keyValue.getKey());
            Assert.assertNull(keyValue.getValue());
        }
    }

    @Test(dataProvider = "partitions")
    public void keyValueNullSeparatedTest(int partitions)
            throws PulsarClientException, PulsarAdminException {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, partitions);

        @Cleanup
        Producer<KeyValue<String, String>> producer = pulsarClient
                .newProducer(KeyValueSchemaImpl.of(Schema.STRING, Schema.STRING, KeyValueEncodingType.SEPARATED))
                .topic(topic)
                // The default SinglePartition routing mode will be affected by the key when the KeyValueEncodingType is
                // SEPARATED so we need to define a message router to guarantee the message order.
                .messageRouter(new MessageRouter() {
                    @Override
                    public int choosePartition(Message<?> msg, TopicMetadata metadata) {
                        return 0;
                    }
                })
                .create();

        @Cleanup
        Consumer<KeyValue<String, String>> consumer = pulsarClient
                .newConsumer(KeyValueSchemaImpl.of(Schema.STRING, Schema.STRING, KeyValueEncodingType.SEPARATED))
                .topic(topic)
                .subscriptionName("test")
                .subscribe();

        int numMessage = 10;
        for (int i = 0; i < numMessage; i++) {
            producer.newMessage().value(new KeyValue<>(null, "test")).send();
            producer.newMessage().value(new KeyValue<>("test", null)).send();
            producer.newMessage().value(new KeyValue<>(null, null)).send();
        }

        Message<KeyValue<String, String>> message;
        KeyValue<String, String> keyValue;
        for (int i = 0; i < numMessage; i++) {
            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertNull(keyValue.getKey());
            Assert.assertEquals(keyValue.getValue(), "test");

            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertEquals(keyValue.getKey(), "test");
            Assert.assertNull(keyValue.getValue());

            message = consumer.receive();
            keyValue = message.getValue();
            Assert.assertNull(keyValue.getKey());
            Assert.assertNull(keyValue.getValue());
        }
    }
}
