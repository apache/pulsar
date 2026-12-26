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

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ConsumerEpochRedeliveryRaceTest extends ProducerConsumerBase {

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] subscriptionTypes() {
        return new Object[][] {{SubscriptionType.Exclusive}, {SubscriptionType.Failover}};
    }

    @Test(dataProvider = "subscriptionTypes", timeOut = 60_000)
    public void testNoStaleMessageWhenRedeliveringDuringEnqueue(SubscriptionType type) throws Exception {
        String topic = "persistent://my-property/my-ns/epoch-race-" + type;
        CountDownLatch arrived = new CountDownLatch(1);
        CountDownLatch redelivered = new CountDownLatch(1);
        // onArrival runs between the first epoch check and the enqueue, so it can hold a message there
        ConsumerInterceptor<String> interceptor = new ConsumerInterceptor<String>() {
            @Override
            public void close() {
            }

            @Override
            public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
                return message;
            }

            @Override
            public Message<String> onArrival(Consumer<String> consumer, Message<String> message) {
                if (message.getValue().equals("5") && arrived.getCount() > 0) {
                    arrived.countDown();
                    try {
                        redelivered.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return message;
            }

            @Override
            public void onAcknowledge(Consumer<String> consumer, MessageId messageId, Throwable cause) {
            }

            @Override
            public void onAcknowledgeCumulative(Consumer<String> consumer, MessageId messageId, Throwable cause) {
            }

            @Override
            public void onNegativeAcksSend(Consumer<String> consumer, Set<MessageId> messageIds) {
            }

            @Override
            public void onAckTimeoutSend(Consumer<String> consumer, Set<MessageId> messageIds) {
            }
        };

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .intercept(interceptor)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        for (int i = 0; i < 10; i++) {
            producer.send(String.valueOf(i));
        }

        consumer.receive();
        consumer.acknowledgeCumulative(consumer.receive()); // 0 and 1 are processed
        consumer.receive(); // 2 fails
        assertThat(arrived.await(30, TimeUnit.SECONDS)).isTrue();
        consumer.redeliverUnacknowledgedMessages();
        redelivered.countDown();

        List<String> received = new ArrayList<>();
        Message<String> message;
        while ((message = consumer.receive(3, TimeUnit.SECONDS)) != null) {
            received.add(message.getValue());
            consumer.acknowledgeCumulative(message);
        }
        assertThat(received).containsExactly("2", "3", "4", "5", "6", "7", "8", "9");
    }
}
