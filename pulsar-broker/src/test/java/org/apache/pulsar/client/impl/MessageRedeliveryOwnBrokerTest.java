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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Redelivery tests that intercept storage reads or replace an entry of the broker's topic map.
 * {@link MessageRedeliveryTest} has the tests that share one.
 */
@Test(groups = "broker-impl")
public class MessageRedeliveryOwnBrokerTest extends ProducerConsumerBase {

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

    @Test(timeOut = 60_000)
    public void testLateReadCannotSkipRedeliveryAfterUnload() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/late-redelivery");
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscriptionType(SubscriptionType.Exclusive).receiverQueueSize(1)
                .isAckReceiptEnabled(true).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        List<MessageId> remaining;
        try (ConsumerImpl<String> consumer = (ConsumerImpl<String>) builder.subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                     .enableBatching(false).create()) {
            MessageId first = producer.send("A");
            // Leave A in the one-slot queue so the broker cannot start reading B yet.
            Awaitility.await().until(() -> consumer.numMessagesInQueue() == 1);
            MessageIdAdv second = (MessageIdAdv) producer.send("B");
            remaining = List.of(second, producer.send("C"), producer.send("D"));
            PersistentTopic brokerTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic)
                    .orElseThrow();
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) brokerTopic.getManagedLedger();
            ManagedCursorImpl cursor = (ManagedCursorImpl) brokerTopic.getSubscription("sub").getCursor();
            ledger.getFactory().getEntryCacheManager().getEntryCache(ledger).clear();
            CompletableFuture<Void> started = new CompletableFuture<>();
            CompletableFuture<Void> release = new CompletableFuture<>();
            var bookKeeper = pulsarTestContext.getMockBookKeeper();
            var previous = bookKeeper.getReadHandleInterceptor();
            bookKeeper.setReadHandleInterceptor((id, from, to, entries) -> {
                if (id == second.getLedgerId() && from == second.getEntryId() && started.complete(null)) {
                    return release.thenApply(__ -> entries);
                }
                return CompletableFuture.completedFuture(entries);
            });
            try {
                assertThat(receiveId(consumer)).isEqualTo(first);
                started.get(10, TimeUnit.SECONDS);
                consumer.redeliverUnacknowledgedMessages();
                // The rewound cursor has delivered A again, but the original read of B is still in flight.
                Awaitility.await().until(() -> consumer.numMessagesInQueue() == 1);
            } finally {
                bookKeeper.setReadHandleInterceptor(previous);
                release.complete(null);
            }
            Awaitility.await().until(() -> cursor.getPendingReadOpsCount() == 0);
            MessageId redelivered = receiveId(consumer);
            assertThat(redelivered).isEqualTo(first);
            consumer.acknowledgeCumulative(redelivered);
            // A late position advance would skip B here. Leave it unacknowledged for the recovery check.
            assertThat(receiveId(consumer)).isEqualTo(second);
        }

        admin.topics().unload(topic);
        try (Consumer<String> reopened = builder.subscribe()) {
            for (MessageId expected : remaining) {
                assertThat(receiveId(reopened)).isEqualTo(expected);
            }
        }
    }

    private static MessageId receiveId(Consumer<String> consumer) throws Exception {
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        return message.getMessageId();
    }

    /**
     * A redeliver called while the consumer reconnects bumps the client epoch after the subscribe was sent with
     * the previous one. The broker must still learn the new epoch, or the client discards every message.
     */
    @Test(timeOut = 60_000)
    public void testRedeliveryWhileReconnecting() throws Exception {
        final String topic = "persistent://my-property/my-ns/testRedeliveryWhileReconnecting";
        final String subName = "my-sub";
        // A client of its own, so that the consumer's connection only carries the consumer's subscribe
        @Cleanup
        PulsarClient consumerClient = newPulsarClient(lookupUrl.toString(), 0);
        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) consumerClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("Pulsar");
        }

        // Hold the topic, so that the subscribe sent by the reconnection stays pending on the broker
        Map<String, CompletableFuture<Optional<Topic>>> topics = pulsar.getBrokerService().getTopics();
        CompletableFuture<Optional<Topic>> topicFuture = topics.get(topic);
        CompletableFuture<Optional<Topic>> heldTopicFuture = new CompletableFuture<>();
        topics.put(topic, heldTopicFuture);
        try {
            consumer.getClientCnx().channel().close();
            Awaitility.await().until(() -> {
                ClientCnx cnx = consumer.getClientCnx();
                return consumer.getState() == HandlerState.State.Connecting && cnx != null
                        && !cnx.pendingRequests.isEmpty();
            });

            consumer.redeliverUnacknowledgedMessages();
        } finally {
            topics.put(topic, topicFuture);
            heldTopicFuture.complete(topicFuture.join());
        }

        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getValue(), "Pulsar");
    }
}
