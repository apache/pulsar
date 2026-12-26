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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.PulsarChannelInitializer;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.common.api.proto.CommandFlow;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Non-durable subscription tests that restart their broker or count the flow commands of their broker's connections,
 * so they run on a broker of their own. {@link NonDurableSubscriptionTest} has the tests that share one.
 */
@Test(groups = "broker-api")
@CustomLog
public class NonDurableSubscriptionOwnBrokerTest extends ProducerConsumerBase {

    private final AtomicInteger numFlow = new AtomicInteger(0);

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setTopicLevelPoliciesEnabled(false);
        conf.setSystemTopicEnabled(false);
        conf.setSubscriptionExpirationTimeMinutes(1);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Override
    protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
        brokerService.setPulsarChannelInitializerFactory((_pulsar, opts) -> {
            return new PulsarChannelInitializer(_pulsar, opts) {
                @Override
                protected ServerCnx newServerCnx(PulsarService pulsar, String listenerName) throws Exception {
                    return new ServerCnx(pulsar) {

                        @Override
                        protected void handleFlow(CommandFlow flow) {
                            super.handleFlow(flow);
                            numFlow.incrementAndGet();
                        }
                    };
                }
            };
        });
        return brokerService;
    }

    @DataProvider(name = "subscriptionTypes")
    public static Object[][] subscriptionTypes() {
        Object[][] result = new Object[SubscriptionType.values().length][];
        int i = 0;
        for (SubscriptionType type : SubscriptionType.values()) {
            result[i++] = new Object[] {type};
        }
        return result;
    }

    @Test(dataProvider = "subscriptionTypes")
    public void testNonDurableSubscriptionRecovery(SubscriptionType subscriptionType) throws Exception {
        log.info().attr("testing", subscriptionType).log("testing");
        String topicName = "persistent://my-property/my-ns/nonDurable-sub-recorvery-" + subscriptionType;
        // 1 setup producer、consumer
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                .create();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionType(subscriptionType)
                .subscriptionName("my-nonDurable-subscriber")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        // 2 send the first batch and receive it before disconnecting
        int messageNum = 15;
        for (int i = 0; i < 5; i++) {
            producer.send("message" + i);
        }
        for (int i = 0; i < 5; i++) {
            Message<String> message = consumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message);
            Assert.assertEquals(message.getValue(), "message" + i);
            consumer.acknowledge(message);
        }
        // 3 trigger reconnect and wait for the consumer to subscribe again
        long lastDisconnectedTimestamp = ((ConsumerImpl<?>) consumer).getLastDisconnectedTimestamp();
        ((ConsumerImpl<?>) consumer).getClientCnx().close();
        awaitResubscribed(consumer, lastDisconnectedTimestamp);

        // 4 send the next batch only after the reconnect; it cannot come from the old receive queue
        sendAndReceive(producer, consumer, 5, 10);

        // 5 restart broker and wait for the consumer to subscribe again
        lastDisconnectedTimestamp = ((ConsumerImpl<?>) consumer).getLastDisconnectedTimestamp();
        restartBroker();
        awaitResubscribed(consumer, lastDisconnectedTimestamp);

        // 6 send the last batch only after the restart; it cannot come from the old receive queue
        sendAndReceive(producer, consumer, 10, messageNum);
    }

    private static void awaitResubscribed(Consumer<?> consumer, long lastDisconnectedTimestamp) {
        ConsumerImpl<?> consumerImpl = (ConsumerImpl<?>) consumer;
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .until(() -> consumerImpl.getLastDisconnectedTimestamp() > lastDisconnectedTimestamp);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(consumerImpl::isConnected);
    }

    private static void sendAndReceive(Producer<String> producer, Consumer<String> consumer, int start, int end)
            throws PulsarClientException {
        for (int i = start; i < end; i++) {
            producer.send("message" + i);
        }
        for (int i = start; i < end; i++) {
            Message<String> message = consumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message);
            Assert.assertEquals(message.getValue(), "message" + i);
        }
    }

    @Test
    public void testFlowCountForMultiTopics() throws Exception {
        String topicName = "persistent://my-property/my-ns/test-flow-count";
        int numPartitions = 5;
        admin.topics().createPartitionedTopic(topicName, numPartitions);
        numFlow.set(0);

        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName("my-nonDurable-subscriber")
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscribe();
        consumer.receive(1, TimeUnit.SECONDS);
        consumer.close();

        assertEquals(numFlow.get(), numPartitions);
    }
}
