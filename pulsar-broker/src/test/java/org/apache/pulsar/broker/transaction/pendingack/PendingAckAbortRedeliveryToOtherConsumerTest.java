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
package org.apache.pulsar.broker.transaction.pendingack;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PendingAckAbortRedeliveryToOtherConsumerTest extends TransactionTestBase {

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, NAMESPACE1 + "/test", 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    @Test
    public void testAbortedPartialBatchAckRedeliveredToOtherConsumerReleasesPendingAck() throws Exception {
        String topic = NAMESPACE1 + "/testAbortedPartialBatchAckRedelivery";
        String subName = "sub";
        int batchSize = 6;

        @Cleanup
        Consumer<byte[]> consumerA = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(1)
                .enableBatchIndexAcknowledgment(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        for (int i = 0; i < batchSize; i++) {
            producer.newMessage().value(("msg-" + i).getBytes()).sendAsync();
        }
        producer.flush();

        // A receives the batch (first message of it is enough, the whole entry is dispatched to A)
        List<Message<byte[]>> received = new ArrayList<>();
        Message<byte[]> first = consumerA.receive(10, TimeUnit.SECONDS);
        assertNotNull(first);
        received.add(first);

        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopic("persistent://" + topic, false).get().orElseThrow().getSubscription(subName);
        org.apache.pulsar.broker.service.Consumer brokerConsumerA = subscription.getConsumers().get(0);
        Awaitility.await().untilAsserted(() -> assertEquals(brokerConsumerA.getUnackedMessages(), batchSize));
        assertEquals(brokerConsumerA.getPendingAcks().size(), 1);

        // Transaction acks part of the batch through A, then aborts
        Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(30, TimeUnit.SECONDS)
                .build().get();
        consumerA.acknowledgeAsync(first.getMessageId(), txn).get();
        Message<byte[]> second = consumerA.receive(10, TimeUnit.SECONDS);
        assertNotNull(second);
        received.add(second);
        consumerA.acknowledgeAsync(second.getMessageId(), txn).get();
        assertEquals(brokerConsumerA.getUnackedMessages(), batchSize - 2);

        @Cleanup
        Consumer<byte[]> consumerB = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();

        txn.abort().get();

        // the replay goes to B, which acknowledges the whole batch
        for (int i = 0; i < batchSize; i++) {
            Message<byte[]> m = consumerB.receive(10, TimeUnit.SECONDS);
            assertNotNull(m, "B should receive the replayed message " + i);
            consumerB.acknowledge(m);
        }

        Awaitility.await().untilAsserted(() ->
                assertEquals(subscription.getNumberOfEntriesInBacklog(false), 0));

        // everything is acknowledged: A must not keep a pending ack nor an unacked count
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(brokerConsumerA.getPendingAcks().size(), 0, "A's stale pending ack");
            assertEquals(brokerConsumerA.getUnackedMessages(), 0, "A's stale unackedMessages");
        });
    }

    @DataProvider(name = "singleActiveConsumerTypes")
    public Object[][] singleActiveConsumerTypes() {
        return new Object[][] {{SubscriptionType.Exclusive}, {SubscriptionType.Failover}};
    }

    @Test(dataProvider = "singleActiveConsumerTypes")
    public void testLowWaterMarkAbortRedeliversToActiveConsumer(SubscriptionType subscriptionType) throws Exception {
        String topic = NAMESPACE1 + "/testLowWaterMarkAbortRedeliver-" + subscriptionType;
        String subName = "sub";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(subscriptionType)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false)
                .create();

        List<String> sentMessages = List.of("m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8");
        for (String message : sentMessages) {
            producer.send(message.getBytes());
        }
        List<Message<byte[]>> receivedMessages = new ArrayList<>();
        for (String sentMessage : sentMessages) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(new String(message.getValue()), sentMessage);
            receivedMessages.add(message);
        }

        Transaction cumulativeTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS)
                .build().get();
        consumer.acknowledgeCumulativeAsync(receivedMessages.get(1).getMessageId(), cumulativeTxn).get();
        consumer.acknowledgeAsync(receivedMessages.get(4).getMessageId(), cumulativeTxn).get();
        consumer.acknowledgeAsync(receivedMessages.get(5).getMessageId(), cumulativeTxn).get();
        cumulativeTxn.commit().get();

        Transaction individualTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS)
                .build().get();
        consumer.acknowledgeAsync(receivedMessages.get(7).getMessageId(), individualTxn).get();
        individualTxn.commit().get();

        // The low water mark aborts the leftover individual acks of the first transaction. Its messages and
        // the other unacknowledged messages must be redelivered to the connected consumer without resubscribing.
        List<String> redeliveredMessages = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "Expected redelivery " + (i + 1) + " after the low water mark abort");
            redeliveredMessages.add(new String(message.getValue()));
            consumer.acknowledge(message);
        }
        assertEquals(redeliveredMessages, List.of("m3", "m4", "m5", "m6", "m7"));
    }

    @Test
    public void testAbortedPartialBatchAckRedeliveredToSameConsumerReleasesUnackedCount() throws Exception {
        String topic = NAMESPACE1 + "/testAbortedPartialBatchAckRedeliveryToSameConsumer";
        String subName = "sub";
        int batchSize = 6;

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(1)
                .enableBatchIndexAcknowledgment(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        for (int i = 0; i < batchSize; i++) {
            producer.newMessage().value(("msg-" + i).getBytes()).sendAsync();
        }
        producer.flush();

        Message<byte[]> first = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(first);

        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopic("persistent://" + topic, false).get().orElseThrow().getSubscription(subName);
        org.apache.pulsar.broker.service.Consumer brokerConsumer = subscription.getConsumers().get(0);
        Awaitility.await().untilAsserted(() -> assertEquals(brokerConsumer.getUnackedMessages(), batchSize));

        Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(30, TimeUnit.SECONDS)
                .build().get();
        consumer.acknowledgeAsync(first.getMessageId(), txn).get();
        Message<byte[]> second = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(second);
        consumer.acknowledgeAsync(second.getMessageId(), txn).get();
        assertEquals(brokerConsumer.getUnackedMessages(), batchSize - 2);

        txn.abort().get();

        // the replay goes to the same consumer, which acknowledges the whole batch
        for (int i = 0; i < batchSize; i++) {
            Message<byte[]> m = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(m, "the consumer should receive the replayed message " + i);
            consumer.acknowledge(m);
        }

        Awaitility.await().untilAsserted(() ->
                assertEquals(subscription.getNumberOfEntriesInBacklog(false), 0));
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(brokerConsumer.getPendingAcks().size(), 0);
            assertEquals(brokerConsumer.getUnackedMessages(), 0, "stale unackedMessages");
        });
    }
}
