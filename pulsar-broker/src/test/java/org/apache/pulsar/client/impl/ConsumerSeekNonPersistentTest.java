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
import static org.awaitility.Awaitility.await;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
public class ConsumerSeekNonPersistentTest extends SharedPulsarBaseTest {
    private static final int TIMEOUT_SECONDS = 10;
    private static final String SUBSCRIPTION = "seek-non-persistent";

    @DataProvider
    public Object[][] singleTopicSeekCases() {
        return new Object[][] {
                {SubscriptionType.Exclusive, 4},
                {SubscriptionType.Exclusive, 10},
                {SubscriptionType.Shared, 4},
                {SubscriptionType.Shared, 10}
        };
    }

    @Test(timeOut = 30000, dataProvider = "singleTopicSeekCases")
    public void testSeekReturnsPermitsForDiscardedMessagesOnNonPersistentTopic(SubscriptionType subscriptionType,
                                                                               int queuedMessages) throws Exception {
        String topic = newNonPersistentTopic();
        int receiverQueueSize = 10;
        try (PulsarClient client = newPulsarClient();
             Producer<String> producer = client.newProducer(Schema.STRING).topic(topic)
                     .enableBatching(false).create();
             ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                     .topic(topic).subscriptionName(SUBSCRIPTION).subscriptionType(subscriptionType)
                     .receiverQueueSize(receiverQueueSize).subscribe()) {
            for (int i = 0; i < queuedMessages; i++) {
                producer.sendAsync("before-" + i);
            }
            producer.flush();
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(consumer.numMessagesInQueue()).isEqualTo(queuedMessages);
                assertThat(brokerAvailablePermits(topic)).isEqualTo(receiverQueueSize - queuedMessages);
            });

            consumer.seek(MessageId.latest);

            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(consumer.numMessagesInQueue()).isZero();
                assertThat(brokerAvailablePermits(topic) + consumer.getAvailablePermits())
                        .isEqualTo(receiverQueueSize);
            });

            // Non-persistent topics drop messages published while no permits are available, so receive each round.
            int messagesPerRound = 4;
            int rounds = 5;
            int messageIndex = 0;
            for (int round = 0; round < rounds; round++) {
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < messagesPerRound; i++) {
                    String value = "after-" + messageIndex++;
                    expected.add(value);
                    producer.sendAsync(value);
                }
                producer.flush();
                List<String> received = new ArrayList<>();
                for (int i = 0; i < messagesPerRound; i++) {
                    Message<String> message = consumer.receive(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    assertThat(message).as("message %d after seek", round * messagesPerRound + i).isNotNull();
                    try {
                        received.add(message.getValue());
                    } finally {
                        message.release();
                    }
                }
                assertThat(received).containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testSeekMultiTopicsNonPersistentDoesNotOverGrantPermits() throws Exception {
        String topic1 = newNonPersistentTopic();
        String topic2 = newNonPersistentTopic();
        int receiverQueueSize = 10;
        int queuedMessages = 4;
        try (PulsarClient client = newPulsarClient();
             Producer<String> producer1 = client.newProducer(Schema.STRING).topic(topic1)
                     .enableBatching(false).create();
             Producer<String> producer2 = client.newProducer(Schema.STRING).topic(topic2)
                     .enableBatching(false).create();
             MultiTopicsConsumerImpl<String> consumer = (MultiTopicsConsumerImpl<String>)
                     client.newConsumer(Schema.STRING).topics(List.of(topic1, topic2))
                             .subscriptionName(SUBSCRIPTION).receiverQueueSize(receiverQueueSize).subscribe()) {
            for (int i = 0; i < queuedMessages; i++) {
                producer1.sendAsync("before-" + i);
            }
            producer1.flush();
            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(consumer.getTotalIncomingMessages()).isEqualTo(queuedMessages));
            ConsumerImpl<String> child1 = childForTopic(consumer, topic1);
            ConsumerImpl<String> child2 = childForTopic(consumer, topic2);

            consumer.seek(MessageId.latest);

            await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(consumer.getTotalIncomingMessages()).isZero();
                assertThat(child1.getAvailablePermits()).isEqualTo(queuedMessages);
                assertThat(brokerAvailablePermits(topic1) + child1.getAvailablePermits())
                        .isEqualTo(receiverQueueSize);
                assertThat(child2.getAvailablePermits()).isZero();
                assertThat(brokerAvailablePermits(topic2)).isEqualTo(receiverQueueSize);
            });

            // Non-persistent topics drop messages published while no permits are available, so receive each round.
            int messagesPerTopicPerRound = 4;
            int rounds = 3;
            int messageIndex = 0;
            for (int round = 0; round < rounds; round++) {
                List<String> expected = new ArrayList<>();
                for (int i = 0; i < messagesPerTopicPerRound; i++) {
                    String value1 = "after-1-" + messageIndex;
                    String value2 = "after-2-" + messageIndex++;
                    expected.add(value1);
                    expected.add(value2);
                    producer1.sendAsync(value1);
                    producer2.sendAsync(value2);
                }
                producer1.flush();
                producer2.flush();
                List<String> received = new ArrayList<>();
                for (int i = 0; i < expected.size(); i++) {
                    Message<String> message = consumer.receive(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    assertThat(message).as("message %d after seek", round * expected.size() + i).isNotNull();
                    try {
                        received.add(message.getValue());
                    } finally {
                        message.release();
                    }
                }
                assertThat(received).containsExactlyInAnyOrderElementsOf(expected);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testSeekMultiTopicsNonPersistentListenerReturnsPermitsForSkippedMessages() throws Exception {
        String topic1 = newNonPersistentTopic();
        String topic2 = newNonPersistentTopic();
        int receiverQueueSize = 10;
        int queuedMessages = 4;
        AtomicInteger listenerMessages = new AtomicInteger();
        try (PulsarClient producerClient = newPulsarClient();
             Producer<String> producer1 = producerClient.newProducer(Schema.STRING).topic(topic1)
                     .enableBatching(false).create();
             Producer<String> producer2 = producerClient.newProducer(Schema.STRING).topic(topic2)
                     .enableBatching(false).create();
             PulsarClient consumerClient = newPulsarClient();
             Consumer<String> consumer = consumerClient.newConsumer(Schema.STRING)
                     .topics(List.of(topic1, topic2)).subscriptionName(SUBSCRIPTION)
                     .receiverQueueSize(receiverQueueSize)
                     .messageListener((__, ___) -> listenerMessages.incrementAndGet())
                     .subscribe()) {
            MultiTopicsConsumerImpl<String> multiTopicsConsumer = (MultiTopicsConsumerImpl<String>) consumer;
            ConsumerImpl<String> child1 = childForTopic(multiTopicsConsumer, topic1);
            ConsumerImpl<String> child2 = childForTopic(multiTopicsConsumer, topic2);
            CountDownLatch releaseExecutor = new CountDownLatch(1);
            try {
                child1.internalPinnedExecutor.execute(() -> {
                    try {
                        releaseExecutor.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                for (int i = 0; i < queuedMessages; i++) {
                    producer1.sendAsync("before-" + i);
                }
                producer1.flush();
                await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(brokerMsgOutCounter(topic1)).isEqualTo(queuedMessages);
                    assertThat(brokerAvailablePermits(topic1)).isEqualTo(receiverQueueSize - queuedMessages);
                });

                // The broker wrote the messages before answering the seek on the same connection, while their
                // callbacks are still queued on the held executor.
                consumer.seek(MessageId.latest);
                releaseExecutor.countDown();

                await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(child1.getAvailablePermits()).isEqualTo(queuedMessages);
                    assertThat(brokerAvailablePermits(topic1) + child1.getAvailablePermits())
                            .isEqualTo(receiverQueueSize);
                    assertThat(child2.getAvailablePermits()).isZero();
                    assertThat(brokerAvailablePermits(topic2)).isEqualTo(receiverQueueSize);
                    assertThat(listenerMessages.get()).isZero();
                });

                int messagesPerTopicPerRound = 4;
                int rounds = 2;
                for (int round = 0; round < rounds; round++) {
                    for (int i = 0; i < messagesPerTopicPerRound; i++) {
                        producer1.sendAsync("after-1-" + round + "-" + i);
                        producer2.sendAsync("after-2-" + round + "-" + i);
                    }
                    producer1.flush();
                    producer2.flush();
                    int receivedAfterRound = (round + 1) * messagesPerTopicPerRound * 2;
                    await().atMost(TIMEOUT_SECONDS, TimeUnit.SECONDS).untilAsserted(() ->
                            assertThat(listenerMessages.get()).isEqualTo(receivedAfterRound));
                }
            } finally {
                releaseExecutor.countDown();
            }
        }
    }

    private ConsumerImpl<String> childForTopic(MultiTopicsConsumerImpl<String> consumer, String topic) {
        return consumer.getConsumers().stream()
                .filter(child -> child.getTopic().equals(topic))
                .findFirst().orElseThrow();
    }

    private String newNonPersistentTopic() {
        return "non-persistent://" + getNamespace() + "/topic-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private int brokerAvailablePermits(String topic) {
        return getTopicReference(topic).orElseThrow().getSubscription(SUBSCRIPTION)
                .getConsumers().get(0).getAvailablePermits();
    }

    private long brokerMsgOutCounter(String topic) {
        return getTopicReference(topic).orElseThrow().getSubscription(SUBSCRIPTION)
                .getConsumers().get(0).getMsgOutCounter();
    }
}
