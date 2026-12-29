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
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.ServiceConfiguration;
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
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class PendingAckInMemoryDeleteTest extends TransactionTestBase {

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
     * A message of a batch is acknowledged without a transaction, and before this reaches the cursor, a transaction
     * acknowledges another message of the batch. That message must be delivered again after the abort.
     */
    @Test
    public void testAckInTransactionDuringPlainAckOfSameBatch() throws Exception {
        String topic = NAMESPACE1 + "/testAckInTransactionDuringPlainAckOfSameBatch";
        Transaction transaction = newTransactionWithLongTimeout();
        acknowledgeInTransactionDuringPlainAck(topic, transaction, 1);
        transaction.abort().get(10, TimeUnit.SECONDS);

        @Cleanup
        Consumer<byte[]> nextConsumer = subscribeWithBatchIndexAck(topic);
        for (int i = 1; i < 3; i++) {
            Message<byte[]> message = nextConsumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(message);
            assertEquals(message.getValue()[0], i);
        }
    }

    /**
     * Without batch index acks in the broker, the cursor ignores the acks of a part of a batch. The batch must still
     * leave the backlog if the two acks cover it together.
     */
    @Test
    public void testAckInTransactionDuringPlainAckWithoutBatchIndexAckInBroker() throws Exception {
        String topic = NAMESPACE1 + "/testAckInTransactionDuringPlainAckWithoutBatchIndexAckInBroker";
        ServiceConfiguration configuration = getPulsarServiceList().get(0).getConfiguration();
        configuration.setAcknowledgmentAtBatchIndexLevelEnabled(false);
        try {
            Transaction transaction = newTransactionWithLongTimeout();
            PersistentSubscription subscription = acknowledgeInTransactionDuringPlainAck(topic, transaction, 1, 2);
            transaction.commit().get(10, TimeUnit.SECONDS);
            assertEquals(subscription.getNumberOfEntriesInBacklog(true), 0);
        } finally {
            configuration.setAcknowledgmentAtBatchIndexLevelEnabled(true);
        }
    }

    private Transaction newTransactionWithLongTimeout() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build()
                .get(10, TimeUnit.SECONDS);
    }

    // Sends a batch of three messages and acknowledges the first one without a transaction. The transaction
    // acknowledges the messages with the given indexes between the two steps of the broker for this.
    private PersistentSubscription acknowledgeInTransactionDuringPlainAck(String topic, Transaction transaction,
                                                                          int... indexes) throws Exception {
        @Cleanup
        Consumer<byte[]> consumer = subscribeWithBatchIndexAck(topic);
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 3; i++) {
            producer.sendAsync(new byte[]{(byte) i});
        }
        producer.flush();
        List<MessageIdAdv> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add((MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId());
        }
        MessageIdAdv first = ids.get(0);
        assertEquals(first.getBatchSize(), 3);
        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopic("persistent://" + topic, false).get().orElseThrow().getSubscription("test");

        Position ackOfFirst = AckSetStateUtil.createPositionWithAckSet(first.getLedgerId(), first.getEntryId(),
                new long[]{0b110});
        subscription.syncBatchPositionBitSetForPendingAck(ackOfFirst);
        BitSet unacknowledged = BitSet.valueOf(new long[]{0b110});
        for (int index : indexes) {
            consumer.acknowledgeAsync(ids.get(index), transaction).get(10, TimeUnit.SECONDS);
            unacknowledged.clear(index);
        }
        assertEquals(BitSet.valueOf(AckSetStateUtil.getAckSetArrayOrNull(
                subscription.getPositionInPendingAck(ackOfFirst))), unacknowledged, "All acks must be pending");
        subscription.acknowledgeMessageAsync(List.of(ackOfFirst), AckType.Individual, Map.of())
                .get(10, TimeUnit.SECONDS);
        return subscription;
    }

    private Consumer<byte[]> subscribeWithBatchIndexAck(String topic) throws Exception {
        return pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("test")
                .subscriptionType(SubscriptionType.Shared)
                .enableBatchIndexAcknowledgment(true)
                .isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe();
    }

    @Test
    public void txnAckTestNoBatchAndSharedSubMemoryDeleteTest() throws Exception {
        String normalTopic = NAMESPACE1 + "/txnAckTestNoBatchAndSharedSubMemoryDeleteTest";
        String subscriptionName = "test";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .isAckReceiptEnabled(true)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(2, TimeUnit.SECONDS)
                .acknowledgmentGroupTime(0, TimeUnit.MICROSECONDS)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(normalTopic)
                .enableBatching(false)
                .create();

        for (int retryCnt = 0; retryCnt < 2; retryCnt++) {

            int messageCnt = 1000;
            // produce normal messages
            for (int i = 0; i < messageCnt; i++){
                producer.newMessage().value("hello".getBytes()).sendAsync();
            }
            Message<byte[]> message;

            Transaction commitTxn = getTxn();
            //send 1000 and ack 999, and test the consumer pending ack has already clear 999 messages
            for (int i = 0; i < messageCnt - 1; i++) {
                message = consumer.receive(2, TimeUnit.SECONDS);
                Assert.assertNotNull(message);
                if (i % 2 == 0) {
                    consumer.acknowledgeAsync(message.getMessageId(), commitTxn).get();
                    log.info().attr("receiveMsgId", message.getMessageId()).attr("count", i)
                            .log("txn receive msgId, count");
                } else {
                    consumer.acknowledge(message.getMessageId());
                    log.info().attr("receiveMsgId", message.getMessageId()).attr("count", i)
                            .log("normal receive msgId, count");
                }
            }

            commitTxn.commit().get();

            int count = 0;
            for (int i = 0; i < getPulsarServiceList().size(); i++) {
                final var topics = getPulsarServiceList().get(i).getBrokerService().getTopics();
                CompletableFuture<Optional<Topic>> completableFuture = topics.get("persistent://" + normalTopic);
                if (completableFuture != null) {
                    Optional<Topic> topic = completableFuture.get();
                    if (topic.isPresent()) {
                        PersistentSubscription persistentSubscription = (PersistentSubscription) topic.get()
                                .getSubscription(subscriptionName);
                        var field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
                        field.setAccessible(true);
                        PendingAckHandleImpl pendingAckHandle =
                                (PendingAckHandleImpl) field.get(persistentSubscription);
                        field = PendingAckHandleImpl.class.getDeclaredField("individualAckOfTransaction");
                        field.setAccessible(true);
                        @SuppressWarnings("unchecked")
                        LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction =
                                (LinkedMap<TxnID, HashMap<Position, Position>>) field.get(pendingAckHandle);
                        assertTrue(individualAckOfTransaction.isEmpty());
                        if (retryCnt == 0) {
                            //one message are not ack
                            assertEquals(persistentSubscription.getConsumers().get(0).getPendingAcks().size(), 1);
                        } else {
                            //two message are not ack
                            assertEquals(persistentSubscription.getConsumers().get(0).getPendingAcks().size(), 2);
                        }
                        count++;
                    }
                }
            }
            //make sure the consumer is ownership for a broker server
            assertEquals(count, 1);
        }
    }

    @Test
    public void txnAckTestBatchAndSharedSubMemoryDeleteTest() throws Exception {
        String normalTopic = NAMESPACE1 + "/txnAckTestBatchAndSharedSubMemoryDeleteTest";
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
                .batchingMaxMessages(200)
                .create();

        PendingAckHandleImpl pendingAckHandle = null;

        LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction = null;
        ManagedCursorImpl managedCursor = null;

        MessageId[] messageIds = new MessageId[2];
        for (int retryCnt = 0; retryCnt < 2; retryCnt++) {

            int messageCnt = 1000;
            // produce normal messages
            for (int i = 0; i < messageCnt; i++){
                producer.newMessage().value("hello".getBytes()).sendAsync();
            }
            Message<byte[]> message;

            // after transaction abort, the messages could be received
            Transaction commitTxn = getTxn();

            //send 1000 and ack 999, and test the consumer pending ack has already clear 999 messages
            for (int i = 0; i < messageCnt; i++) {
                message = consumer.receive(2, TimeUnit.SECONDS);
                Assert.assertNotNull(message);
                // in order to free up 2 position to judge the consumer pending ack delete
                if (i != 500) {
                    if (i % 2 == 0) {
                        consumer.acknowledgeAsync(message.getMessageId(), commitTxn).get();
                        log.info().attr("receiveMsgId", message.getMessageId()).attr("count", i)
                                .log("txn receive msgId, count");
                    } else {
                        consumer.acknowledge(message.getMessageId());
                        log.info().attr("receiveMsgId", message.getMessageId()).attr("count", i)
                                .log("normal receive msgId, count");
                    }
                } else {
                    messageIds[retryCnt] = message.getMessageId();
                }
            }

            commitTxn.commit().get();
            int count = 0;
            for (int i = 0; i < getPulsarServiceList().size(); i++) {
                final var topics = getPulsarServiceList().get(i).getBrokerService().getTopics();
                CompletableFuture<Optional<Topic>> completableFuture = topics.get("persistent://" + normalTopic);
                if (completableFuture != null) {
                    Optional<Topic> topic = completableFuture.get();
                    if (topic.isPresent()) {
                        PersistentSubscription testPersistentSubscription =
                                (PersistentSubscription) topic.get().getSubscription(subscriptionName);
                        var field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
                        field.setAccessible(true);
                        pendingAckHandle = (PendingAckHandleImpl) field.get(testPersistentSubscription);
                        field = PendingAckHandleImpl.class.getDeclaredField("individualAckOfTransaction");
                        field.setAccessible(true);
                        @SuppressWarnings("unchecked")
                        LinkedMap<TxnID, HashMap<Position, Position>> ackOfTransaction =
                                (LinkedMap<TxnID, HashMap<Position, Position>>) field.get(pendingAckHandle);
                        individualAckOfTransaction = ackOfTransaction;
                        assertTrue(individualAckOfTransaction.isEmpty());
                        managedCursor = (ManagedCursorImpl) testPersistentSubscription.getCursor();
                        final var batchDeletedIndexes = managedCursor.getBatchDeletedIndexes();
                        if (retryCnt == 0) {
                            //one message are not ack
                            Awaitility.await().until(() -> {
                                return testPersistentSubscription.getConsumers().get(0).getPendingAcks().size() == 1;
                            });

                            assertEquals(batchDeletedIndexes.size(), 1);
                            assertEquals(testPersistentSubscription.getConsumers().get(0).getPendingAcks().size(), 1);
                        } else {
                            //two message are not ack
                            Awaitility.await().until(() -> {
                                return testPersistentSubscription.getConsumers().get(0).getPendingAcks().size() == 2;
                            });

                            Transaction commitTwice = getTxn();

                            //this message is in one batch point
                            consumer.acknowledge(messageIds[0]);
                            Awaitility.await().until(() -> {
                                return batchDeletedIndexes.size() == 1;
                            });
                            // the broker removes the consumer pending ack once the acknowledgement completes, after
                            // the cursor has updated its batch deleted indexes, so await it as well
                            Awaitility.await().untilAsserted(() -> assertEquals(
                                    testPersistentSubscription.getConsumers().get(0).getPendingAcks().size(), 1));

                            // this test is for the last message has been cleared in this consumer pending acks
                            // and it won't clear the last message in cursor batch index ack set
                            consumer.acknowledgeAsync(messageIds[1], commitTwice).get();
                            assertEquals(batchDeletedIndexes.size(), 1);
                            // the consumer pending ack is removed asynchronously on the broker after it processes
                            // the transactional acknowledgement, so the client side future completing does not
                            // guarantee the pending ack has been cleared yet; await instead of asserting immediately
                            Awaitility.await().untilAsserted(() -> assertEquals(
                                    testPersistentSubscription.getConsumers().get(0).getPendingAcks().size(), 0));

                            // the messages has been produced were all acked,
                            // the memory in broker for the messages has been cleared.
                            commitTwice.commit().get();
                            // the cursor batch deleted indexes are cleared asynchronously on the broker after it
                            // processes the transaction commit, so await instead of asserting immediately
                            Awaitility.await().untilAsserted(() -> assertEquals(batchDeletedIndexes.size(), 0));
                            assertEquals(testPersistentSubscription.getConsumers().get(0).getPendingAcks().size(), 0);
                        }
                        count++;
                    }
                }
            }
            assertEquals(count, 1);
        }
    }

    @Test
    public void testPendingAckClearPositionIsSmallerThanMarkDelete() throws Exception {
        String normalTopic = NAMESPACE1 + "/testPendingAckClearPositionIsSmallerThanMarkDelete";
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
                .batchingMaxMessages(200)
                .create();

        // mark delete position
        producer.send("test1".getBytes());

        Transaction commitTxn = getTxn();

        consumer.acknowledgeAsync(consumer.receive().getMessageId(), commitTxn).get();

        Topic t = getPulsarServiceList().get(0)
                .getBrokerService()
                .getTopic("persistent://" + normalTopic, false)
                .get()
                .orElseThrow();
        PersistentSubscription subscription = (PersistentSubscription) t.getSubscription(subscriptionName);
        PendingAckHandleImpl pendingAckHandle = (PendingAckHandleImpl) subscription.getPendingAckHandle();
        Map<Position, MutablePair<Position, Integer>> individualAckPositions =
                pendingAckHandle.getIndividualAckPositions();
        // one message in pending ack state
        assertEquals(1, individualAckPositions.size());

        // put the PositionImpl.EARLIEST to the map
        individualAckPositions.put(PositionFactory.EARLIEST, new MutablePair<>(PositionFactory.EARLIEST, 0));

        // put the PositionImpl.LATEST to the map
        individualAckPositions.put(PositionFactory.LATEST, new MutablePair<>(PositionFactory.EARLIEST, 0));

        // three position in pending ack state
        assertEquals(3, individualAckPositions.size());

        // commit this txn will delete the received position and PositionImpl.EARLIEST, don't delete PositionImpl.LATEST
        commitTxn.commit().get();
        assertEquals(1, individualAckPositions.size());
    }

    private Transaction getTxn() throws Exception {
        return pulsarClient
                .newTransaction()
                .withTransactionTimeout(10, TimeUnit.SECONDS)
                .build()
                .get();
    }
}
