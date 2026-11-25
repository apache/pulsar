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
import io.netty.util.Timeout;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class PartitionedConsumerRecoveryTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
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

    @DataProvider(name = "expandBeforeRecovery")
    public Object[][] expandBeforeRecovery() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "expandBeforeRecovery", timeOut = 60000)
    public void testRetryFailedNewPartition(boolean expandBeforeRecovery) throws Exception {
        String topic = newTopicName();
        String subscription = "subscription";
        String partition2 = topic + "-partition-2";
        String partition3 = topic + "-partition-3";
        String partition4 = topic + "-partition-4";
        admin.topics().createPartitionedTopic(topic, 2);

        try (MultiTopicsConsumerImpl<byte[]> consumer = (MultiTopicsConsumerImpl<byte[]>) pulsarClient
                .newConsumer()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .autoUpdatePartitionsInterval(60, TimeUnit.SECONDS)
                .subscribe();
             TestLogAppender appender = TestLogAppender.create(PersistentTopic.class)) {
            admin.topics().updatePartitionedTopic(topic, 4);
            try (Consumer<byte[]> blocker = pulsarClient.newConsumer()
                    .topic(partition2)
                    .subscriptionName(subscription)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscribe()) {
                runPartitionUpdate(consumer);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(consumer.partitionsAutoUpdateFuture).isCompleted();
                    assertThat(appender.getEvents()).anySatisfy(event -> {
                        assertThat(event.getMessage().getFormattedMessage()).contains("already connected");
                        assertThat(event.getMessage().getFormattedMessage()).startsWith("[" + partition2 + "]");
                    });
                });

                if (expandBeforeRecovery) {
                    // The other new partition must begin receiving even though partition 2 failed.
                    sendAndReceive(consumer, partition3, (byte) 3);
                    admin.topics().updatePartitionedTopic(topic, 5);
                    runPartitionUpdate(consumer);
                    Awaitility.await().atMost(10, TimeUnit.SECONDS)
                            .untilAsserted(() -> assertThat(consumer.partitionsAutoUpdateFuture).isCompleted());
                    sendAndReceive(consumer, partition4, (byte) 4);
                }
            }

            // The partition count can be unchanged at this point. A later check must still retry partition 2.
            runPartitionUpdate(consumer);
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(consumer.partitionsAutoUpdateFuture).isCompleted());
            sendAndReceive(consumer, partition2, (byte) 2);
            sendAndReceive(consumer, partition3, (byte) 3);

            if (!expandBeforeRecovery) {
                admin.topics().updatePartitionedTopic(topic, 5);
                runPartitionUpdate(consumer);
                Awaitility.await().atMost(10, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertThat(consumer.partitionsAutoUpdateFuture).isCompleted());
                sendAndReceive(consumer, partition4, (byte) 4);
            }
        }
    }

    private void sendAndReceive(Consumer<byte[]> consumer, String topic, byte value) throws Exception {
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
            producer.send(new byte[] {value});
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message from %s", topic).isNotNull();
            assertThat(message.getValue()).containsExactly(value);
            consumer.acknowledge(message);
        }
    }

    private static void runPartitionUpdate(MultiTopicsConsumerImpl<?> consumer) throws Exception {
        Timeout timeout = consumer.getPartitionsAutoUpdateTimeout();
        try {
            timeout.task().run(timeout);
        } finally {
            timeout.cancel();
        }
    }
}
