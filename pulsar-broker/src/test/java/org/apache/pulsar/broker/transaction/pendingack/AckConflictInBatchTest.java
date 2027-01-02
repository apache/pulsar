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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Only one transaction can acknowledge a message of a batch, also when all messages in a word of the ack set are
 * acknowledged.
 */
@Test(groups = "broker")
public class AckConflictInBatchTest extends TransactionTestBase {

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /** All messages of the batch are acknowledged, one of them in an open transaction. */
    @Test
    public void testAllMessagesAcknowledged() throws Exception {
        String topic = newTopic();
        try (Consumer<Integer> consumer = subscribe(topic)) {
            List<MessageId> ids = sendAndReceive(topic, consumer, 2);
            Transaction owner = newTransaction();
            Transaction other = newTransaction();
            consumer.acknowledgeAsync(ids.get(1)).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(ids.get(0), owner).get(10, TimeUnit.SECONDS);

            assertRejected(consumer, ids.get(0), other);
            assertNotDeliveredAfterAbort(consumer, other);
            owner.commit().get(10, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] redeliveredBatchAcks() {
        return new Object[][] {{true, 0}, {true, 1}, {true, 2}, {true, 9}, {false, 9}};
    }

    @Test(dataProvider = "redeliveredBatchAcks")
    public void testAbortAfterPlainAckOfRedeliveredBatch(boolean batchIndexAck, int ackCount) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        List<MessageId> ids;
        try (Consumer<Integer> first = subscribe(topic)) {
            ids = sendAndReceive(topic, first, 10);
            first.acknowledgeAsync(ids.get(0), transaction).get(10, TimeUnit.SECONDS);
        }

        // The dispatcher skips index 0 while the transaction is open.
        try (Consumer<Integer> second = subscribe(topic, SubscriptionType.Shared, batchIndexAck)) {
            for (int i = 1; i < ids.size(); i++) {
                Message<Integer> message = second.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getMessageId()).isEqualTo(ids.get(i));
                if (i <= ackCount) {
                    second.acknowledge(message);
                }
            }
            assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getUnackedMessages())
                    .isEqualTo(ids.size() - 1 - ackCount);
            transaction.abort().get(10, TimeUnit.SECONDS);
        }

        try (Consumer<Integer> consumer = subscribe(topic)) {
            List<MessageId> expected = new ArrayList<>(ids);
            expected.subList(1, 1 + ackCount).clear();
            for (MessageId id : expected) {
                Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).as("redelivery of %s after abort", id).isNotNull();
                assertThat(message.getMessageId()).isEqualTo(id);
            }
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        }
    }

    @Test
    public void testPlainAckWithTwoTransactionsInRedeliveredBatch() throws Exception {
        String topic = newTopic();
        Transaction committed = newTransaction();
        Transaction aborted = newTransaction();
        List<MessageId> ids;
        try (Consumer<Integer> first = subscribe(topic)) {
            ids = sendAndReceive(topic, first, 65);
            first.acknowledge(ids.get(1));
            first.acknowledgeAsync(ids.get(0), committed).get(10, TimeUnit.SECONDS);
            first.acknowledgeAsync(ids.get(64), aborted).get(10, TimeUnit.SECONDS);
        }
        // The last word of the dispatcher's bitmap is empty and is omitted on the wire.
        try (Consumer<Integer> second = subscribe(topic, SubscriptionType.Shared, false)) {
            for (int i = 2; i < 64; i++) {
                Message<Integer> message = second.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getMessageId()).isEqualTo(ids.get(i));
                second.acknowledge(message);
            }
            committed.commit().get(10, TimeUnit.SECONDS);
            aborted.abort().get(10, TimeUnit.SECONDS);
        }
        try (Consumer<Integer> consumer = subscribe(topic)) {
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getMessageId()).isEqualTo(ids.get(64));
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        }
    }

    /** The messages in the last word of the ack set are acknowledged in an open transaction, the others are not. */
    @Test
    public void testLastWordAcknowledged() throws Exception {
        String topic = newTopic();
        try (Consumer<Integer> consumer = subscribe(topic)) {
            List<MessageId> ids = sendAndReceive(topic, consumer, 130);
            Transaction owner = newTransaction();
            Transaction other = newTransaction();
            Transaction third = newTransaction();
            consumer.acknowledgeAsync(ids.get(128), owner).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(ids.get(129), owner).get(10, TimeUnit.SECONDS);

            assertRejected(consumer, ids.get(129), other);
            assertNotDeliveredAfterAbort(consumer, other);
            // Messages that nobody has acknowledged are still accepted
            consumer.acknowledgeAsync(ids.get(5), third).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(ids.get(127), third).get(10, TimeUnit.SECONDS);
            third.commit().get(10, TimeUnit.SECONDS);
            owner.commit().get(10, TimeUnit.SECONDS);
        }
    }

    /** Only the cursor has the acks without a transaction on an exclusive subscription. */
    @Test
    public void testLastWordAcknowledgedInCursor() throws Exception {
        String topic = newTopic();
        try (Consumer<Integer> consumer = subscribe(topic, SubscriptionType.Exclusive)) {
            List<MessageId> ids = sendAndReceive(topic, consumer, 130);
            Transaction transaction = newTransaction();
            consumer.acknowledgeAsync(ids.get(128)).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(ids.get(129)).get(10, TimeUnit.SECONDS);

            assertRejected(consumer, ids.get(129), transaction);
            transaction.abort().get(10, TimeUnit.SECONDS);
        }
    }

    /**
     * The log also has the record of a rejected ack. The replay must not restore it, because its other message would
     * then belong to the transaction and wouldn't be delivered again.
     */
    @Test
    public void testReplayOfRejectedAck() throws Exception {
        String topic = newTopic();
        try (Consumer<Integer> consumer = subscribe(topic)) {
            List<MessageId> ids = sendAndReceive(topic, consumer, 2);
            MessageId single = sendAndReceive(topic, consumer, 1).get(0);
            Transaction owner = newTransaction();
            Transaction other = newTransaction();
            consumer.acknowledgeAsync(ids.get(0), owner).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(ids.get(1), owner).get(10, TimeUnit.SECONDS);
            assertRejected(consumer, List.of(ids.get(0), single), other);

            admin.topics().unload(topic);
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("the other message of the rejected ack").isNotNull();
            assertThat(message.getMessageId()).isEqualTo(single);
            assertNotDeliveredAfterAbort(consumer, other);
            owner.commit().get(10, TimeUnit.SECONDS);
        }
    }

    private static void assertRejected(Consumer<Integer> consumer, List<MessageId> ids, Transaction transaction) {
        assertThatThrownBy(() -> consumer.acknowledgeAsync(ids, transaction).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
    }

    private static void assertRejected(Consumer<Integer> consumer, MessageId id, Transaction transaction) {
        assertThatThrownBy(() -> consumer.acknowledgeAsync(id, transaction).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
    }

    private static void assertNotDeliveredAfterAbort(Consumer<Integer> consumer, Transaction transaction)
            throws Exception {
        transaction.abort().get(10, TimeUnit.SECONDS);
        assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
    }

    private List<MessageId> sendAndReceive(String topic, Consumer<Integer> consumer, int batchSize) throws Exception {
        try (Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32).topic(topic)
                .batchingMaxMessages(1000).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            for (int i = 0; i < batchSize; i++) {
                producer.sendAsync(i);
            }
            producer.flush();
        }
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message.getValue()).isEqualTo(i);
            ids.add(message.getMessageId());
        }
        return ids;
    }

    private Transaction newTransaction() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(2, TimeUnit.MINUTES).build()
                .get(10, TimeUnit.SECONDS);
    }

    private Consumer<Integer> subscribe(String topic) throws Exception {
        return subscribe(topic, SubscriptionType.Shared);
    }

    private Consumer<Integer> subscribe(String topic, SubscriptionType type) throws Exception {
        return subscribe(topic, type, true);
    }

    private Consumer<Integer> subscribe(String topic, SubscriptionType type, boolean batchIndexAck) throws Exception {
        return pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .enableBatchIndexAcknowledgment(batchIndexAck)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();
    }

    private static String newTopic() {
        return "persistent://" + NAMESPACE1 + "/ack-conflict-" + System.nanoTime();
    }
}
