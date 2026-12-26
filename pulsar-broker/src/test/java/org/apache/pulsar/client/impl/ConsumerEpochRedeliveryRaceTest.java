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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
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
    public void testZeroQueueListenerFiltersStaleEpochDuringEnqueueLock(SubscriptionType type) throws Exception {
        String topic = "persistent://my-property/my-ns/zero-queue-listener-enqueue-race-" + type;
        List<String> received = new CopyOnWriteArrayList<>();

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .receiverQueueSize(0)
                .messageListener((c, msg) -> received.add(msg.getValue()))
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        // Park the delivery thread on incomingQueueLock after executeNotifyCallback's earlier checks.
        ReentrantLock lock = (ReentrantLock) ((ConsumerImpl<?>) consumer).incomingQueueLock;
        lock.lock();
        try {
            producer.send("0");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(lock::hasQueuedThreads);
            consumer.redeliverUnacknowledgedMessages();
        } finally {
            lock.unlock();
        }

        producer.send("1");
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> received.contains("1"));
        assertThat(received).containsExactly("0", "1");
    }

    @Test(dataProvider = "subscriptionTypes", timeOut = 60_000)
    public void testZeroQueueBlockedReceiveFiltersStaleEpochDuringEnqueueLock(SubscriptionType type)
            throws Exception {
        String topic = "persistent://my-property/my-ns/zero-queue-receive-enqueue-race-" + type;

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .receiverQueueSize(0)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        ReentrantLock lock = (ReentrantLock) ((ConsumerImpl<?>) consumer).incomingQueueLock;
        CompletableFuture<Message<String>> receiveFuture = CompletableFuture.supplyAsync(() -> {
            try {
                return consumer.receive();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        lock.lock();
        try {
            producer.send("0");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(lock::hasQueuedThreads);
            consumer.redeliverUnacknowledgedMessages();
        } finally {
            lock.unlock();
        }

        Message<String> first = receiveFuture.get(10, TimeUnit.SECONDS);
        assertThat(first.getValue()).isEqualTo("0");

        producer.send("1");
        Message<String> second = CompletableFuture.supplyAsync(() -> {
            try {
                return consumer.receive();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }).get(10, TimeUnit.SECONDS);
        assertThat(second.getValue()).isEqualTo("1");
        consumer.acknowledgeCumulative(second);
    }
}
