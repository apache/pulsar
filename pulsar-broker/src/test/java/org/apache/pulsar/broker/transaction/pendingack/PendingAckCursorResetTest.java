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
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests for apache/pulsar#27752: a successful cursor reset must not keep hiding the batch
 * indexes of committed transactional ACKs on the live owner.
 */
@CustomLog
@Test(groups = "broker")
public class PendingAckCursorResetTest extends TransactionTestBase {

    private static final int NUM_PARTITIONS = 16;

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, NUM_PARTITIONS, NAMESPACE1 + "/test", 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    /**
     * Reproduces apache/pulsar#27752. Produce a batched entry of 4 messages, acknowledge
     * batch index 0 in a transaction and commit it, then seek the subscription to earliest.
     * A consumer reconnecting to the same owner broker must receive all 4 messages,
     * including the index that was acknowledged in the committed transaction. Before the
     * fix, the reset leaves the committed position in {@code individualAckPositions}, so
     * {@code AbstractBaseDispatcher.filterEntriesForConsumer} keeps applying its merged batch
     * mask and index 0 is never delivered.
     */
    @Test
    public void testSeekAfterCommittedTxnBatchAckDeliversAckedBatchIndex() throws Exception {
        String normalTopic = NAMESPACE1 + "/testSeekAfterCommittedTxnBatchAck";
        String subscriptionName = "test";

        // 1. Subscribe a shared subscription, then produce a batched entry of 4 messages.
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(normalTopic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .create();
        for (int i = 0; i < 4; i++) {
            producer.newMessage().value(("msg-" + i).getBytes(StandardCharsets.UTF_8)).sendAsync();
        }
        producer.flush();

        // 2. Receive the batch on the shared subscription.
        List<Message<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            received.add(message);
        }
        MessageIdAdv firstMessageId = (MessageIdAdv) received.get(0).getMessageId();
        // sanity: all 4 messages share one batch entry, so acking index 0 is a partial-batch ack
        assertEquals(firstMessageId.getBatchSize(), 4);

        // 3. Acknowledge batch index 0 in a transaction and commit it.
        Transaction txn = getTxn();
        consumer.acknowledgeAsync(received.get(0).getMessageId(), txn).get();
        txn.commit().get();

        // The position is in pending-ack state after the commit; a successful reset must drop it.
        Topic t = getPulsarServiceList().get(0)
                .getBrokerService()
                .getTopic("persistent://" + normalTopic, false)
                .get()
                .orElseThrow();
        PersistentSubscription subscription = (PersistentSubscription) t.getSubscription(subscriptionName);
        PendingAckHandleImpl pendingAckHandle = (PendingAckHandleImpl) subscription.getPendingAckHandle();
        Position batchPosition = PositionFactory.create(firstMessageId.getLedgerId(), firstMessageId.getEntryId());
        Awaitility.await().untilAsserted(() -> assertTrue(
                pendingAckHandle.getIndividualAckPositions().containsKey(batchPosition)));

        // 4. Seek the subscription to earliest.
        consumer.close();
        admin.topics().resetCursor(normalTopic, subscriptionName, MessageId.earliest);

        // 5. A consumer reconnecting to the same owner must receive all 4 messages, including
        // the index acknowledged in the committed transaction.
        @Cleanup
        Consumer<byte[]> reconnectedConsumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Set<String> payloads = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = reconnectedConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "After the seek, expected all 4 batch messages but only received " + payloads);
            payloads.add(new String(message.getValue(), StandardCharsets.UTF_8));
        }
        assertEquals(payloads, Set.of("msg-0", "msg-1", "msg-2", "msg-3"));
    }

    /**
     * A reset keeps hiding the batch index that an OPEN transaction has acknowledged.
     */
    @Test
    public void testSeekKeepsBatchIndexOfOpenTxnHidden() throws Exception {
        String normalTopic = NAMESPACE1 + "/testSeekKeepsBatchIndexOfOpenTxnHidden";
        String subscriptionName = "test";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(normalTopic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .create();
        for (int i = 0; i < 4; i++) {
            producer.newMessage().value(("msg-" + i).getBytes(StandardCharsets.UTF_8)).sendAsync();
        }
        producer.flush();
        List<Message<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            received.add(message);
        }

        // index 0 is acknowledged by a transaction that stays open
        Transaction openTxn = getTxn();
        consumer.acknowledgeAsync(received.get(0).getMessageId(), openTxn).get();

        consumer.close();
        admin.topics().resetCursor(normalTopic, subscriptionName, MessageId.earliest);

        @Cleanup
        Consumer<byte[]> reconnectedConsumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Set<String> payloads = new HashSet<>();
        for (int i = 0; i < 3; i++) {
            Message<byte[]> message = reconnectedConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            payloads.add(new String(message.getValue(), StandardCharsets.UTF_8));
        }
        assertEquals(payloads, Set.of("msg-1", "msg-2", "msg-3"));
        assertEquals(reconnectedConsumer.receive(2, TimeUnit.SECONDS), null);
    }

    private Transaction getTxn() throws Exception {
        return pulsarClient
                .newTransaction()
                .withTransactionTimeout(10, TimeUnit.SECONDS)
                .build()
                .get();
    }
}