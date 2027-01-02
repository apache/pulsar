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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.util.Codec;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
@CustomLog
public class NonDurableSubscriptionTest extends SharedPulsarBaseTest {

    @Override
    protected boolean checkClientHandlesClosed() {
        return true;
    }

    @BeforeMethod
    public void disableDeduplication() throws Exception {
        // the tests that trim ledgers need the topics without the cursor of deduplication, as on a broker of their
        // own, where deduplication is off
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
    }

    @Test
    public void testNonDurableSubscription() throws Exception {
        String topicName = "persistent://" + getNamespace() + "/nonDurable-topic1";
        // a client of its own: the test closes its consumer's connection
        @Cleanup
        PulsarClient client = newPulsarClient();
        // 1 setup producer、consumer
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topicName)
                .create();
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topicName)
                .readCompacted(true)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName("my-nonDurable-subscriber")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        // 2 send message
        int messageNum = 10;
        for (int i = 0; i < messageNum; i++) {
            producer.send("message" + i);
        }
        // 3 receive the first 5 messages
        for (int i = 0; i < 5; i++) {
            Message<String> message = consumer.receive();
            assertNotNull(message);
            Assert.assertEquals(message.getValue(), "message" + i);
            consumer.acknowledge(message);
        }
        // 4 trigger reconnect
        ((ConsumerImpl) consumer).getClientCnx().close();
        // 5 for non-durable we are going to restart from the next entry
        for (int i = 5; i < messageNum; i++) {
            Message<String> message = consumer.receive();
            assertNotNull(message);
            Assert.assertEquals(message.getValue(), "message" + i);
        }

    }

    @Test
    public void testSameSubscriptionNameForDurableAndNonDurableSubscription() throws Exception {
        String topicName = "persistent://" + getNamespace() + "/same-sub-name-topic";
        // first test for create Durable subscription and then create NonDurable subscription
        // 1. create a subscription with SubscriptionMode.Durable
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .readCompacted(true)
                .subscriptionMode(SubscriptionMode.Durable)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName("mix-subscription")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        consumer.close();

        // 2. create a subscription with SubscriptionMode.NonDurable
        try {
            @Cleanup
            Consumer<String> consumerNoDurable =
                    pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                    .readCompacted(true)
                    .subscriptionMode(SubscriptionMode.NonDurable)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscriptionName("mix-subscription")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();
            Assert.fail("should fail since durable subscription already exist.");
        } catch (PulsarClientException.NotAllowedException exception) {
            //ignore
        }

        // second test for create NonDurable subscription and then create Durable subscription
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                .create();
        // 1. create a subscription with SubscriptionMode.NonDurable
        @Cleanup
        Consumer<String> noDurableConsumer =
                pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                        .subscriptionMode(SubscriptionMode.NonDurable)
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionName("mix-subscription-01")
                        .receiverQueueSize(1)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

        // 2. create a subscription with SubscriptionMode.Durable
        try {
            @Cleanup
            Consumer<String> durableConsumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                    .subscriptionMode(SubscriptionMode.Durable)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionName("mix-subscription-01")
                    .receiverQueueSize(1)
                    .startMessageIdInclusive()
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe();
        } catch (PulsarClientException.NotAllowedException exception) {
            //ignore
        }
    }

    @Test
    public void testNonDurableCursorIsNamedByEncodedSubscriptionName() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + getNamespace() + "/tp");
        String subscriptionName = "tenant/ns/my reader";
        String cursorName = Codec.encode(subscriptionName);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        for (int i = 0; i < 3; i++) {
            producer.send("message" + i);
        }
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionName(subscriptionName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        for (int i = 0; i < 3; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getValue(), "message" + i);
            consumer.acknowledge(message);
        }

        PersistentTopic topic =
                (PersistentTopic) getPulsar().getBrokerService().getTopic(topicName, false).join().get();
        ManagedCursor cursor = topic.getSubscription(subscriptionName).getCursor();
        assertFalse(cursor.isDurable());
        assertEquals(cursor.getName(), cursorName);
        assertThat(admin.topics().getInternalStats(topicName).cursors).containsOnlyKeys(cursorName);

        // Unsubscribing deletes the cursor together with the subscription
        consumer.unsubscribe();
        Awaitility.await().untilAsserted(() -> {
            assertThat(topic.getSubscriptions()).doesNotContainKey(subscriptionName);
            assertThat(admin.topics().getInternalStats(topicName).cursors).isEmpty();
        });
    }

    private void trimLedgers(final String tpName) {
        // Wait for topic loading.
        org.awaitility.Awaitility.await().untilAsserted(() -> {
            PersistentTopic persistentTopic =
                    (PersistentTopic) getPulsar().getBrokerService().getTopic(tpName, false).join().get();
            assertNotNull(persistentTopic);
        });
        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsar().getBrokerService().getTopic(tpName, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        CompletableFuture<Void> trimLedgersTask = new CompletableFuture<>();
        ml.trimConsumedLedgersInBackground(trimLedgersTask);
        trimLedgersTask.join();
    }

    private void switchLedgerManually(final String tpName) throws Exception {
        Method ledgerClosed =
                ManagedLedgerImpl.class.getDeclaredMethod("ledgerClosed", new Class[]{LedgerHandle.class});
        Method createLedgerAfterClosed =
                ManagedLedgerImpl.class.getDeclaredMethod("createLedgerAfterClosed", new Class[0]);
        ledgerClosed.setAccessible(true);
        createLedgerAfterClosed.setAccessible(true);

        // Wait for topic create.
        org.awaitility.Awaitility.await().untilAsserted(() -> {
            PersistentTopic persistentTopic =
                    (PersistentTopic) getPulsar().getBrokerService().getTopic(tpName, false).join().get();
            assertNotNull(persistentTopic);
        });

        // Switch ledger.
        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsar().getBrokerService().getTopic(tpName, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        LedgerHandle currentLedger1 = WhiteboxImpl.getInternalState(ml, "currentLedger");
        ledgerClosed.invoke(ml, new Object[]{currentLedger1});
        createLedgerAfterClosed.invoke(ml, new Object[0]);
        Awaitility.await().untilAsserted(() -> {
            LedgerHandle currentLedger2 = WhiteboxImpl.getInternalState(ml, "currentLedger");
            assertNotEquals(currentLedger1.getId(), currentLedger2.getId());
        });
    }

    @Test
    public void testHasMessageAvailableIfIncomingQueueNotEmpty() throws Exception {
        final String nonDurableCursor = "non-durable-cursor";
        final String topicName = BrokerTestUtil.newUniqueName("persistent://" + getNamespace() + "/tp");
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName).receiverQueueSize(1)
                .subscriptionName(nonDurableCursor).startMessageId(MessageIdImpl.earliest).create();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        MessageIdImpl msgSent = (MessageIdImpl) producer.send("1");

        // Trigger switch ledger.
        // Trigger a trim ledgers task, and verify trim ledgers successful.
        switchLedgerManually(topicName);
        trimLedgers(topicName);

        // Since there is one message in the incoming queue, so the method "reader.hasMessageAvailable" should return
        // true.
        boolean hasMessageAvailable = reader.hasMessageAvailable();
        Message<String> msgReceived = reader.readNext(2, TimeUnit.SECONDS);
        if (msgReceived == null) {
            assertFalse(hasMessageAvailable);
        } else {
            log.info().attr("receiveMsg", msgReceived.getValue()).log("receive msg");
            assertTrue(hasMessageAvailable);
            assertEquals(msgReceived.getValue(), "1");
        }

        // cleanup.
        reader.close();
        producer.close();
        admin.topics().delete(topicName);
    }

    @Test
    public void testInitReaderAtSpecifiedPosition() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + getNamespace() + "/tp");
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "s0", MessageId.earliest);

        // Trigger 5 ledgers.
        ArrayList<Long> ledgers = new ArrayList<>();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        for (int i = 0; i < 5; i++) {
            MessageIdImpl msgId = (MessageIdImpl) producer.send("1");
            ledgers.add(msgId.getLedgerId());
            admin.topics().unload(topicName);
        }
        producer.close();
        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsar().getBrokerService().getTopic(topicName, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        LedgerHandle currentLedger = WhiteboxImpl.getInternalState(ml, "currentLedger");
        log.info().attr("currentledger", currentLedger.getId()).log("currentLedger");

        // Less than the first ledger, and entry id is "-1".
        log.info("start test s1");
        String s1 = "s1";
        MessageIdImpl startMessageId1 = new MessageIdImpl(ledgers.get(0) - 1, -1, -1);
        Reader<String> reader1 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s1)
                .receiverQueueSize(0).startMessageId(startMessageId1).create();
        ManagedLedgerInternalStats.CursorStats cursor1 = admin.topics().getInternalStats(topicName).cursors.get(s1);
        log.info().attr("cursor1ReadPosition", cursor1.readPosition)
                .attr("markdeletedposition", cursor1.markDeletePosition)
                .log("cursor1 readPosition, markDeletedPosition");
        Position p1 = parseReadPosition(cursor1);
        assertEquals(p1.getLedgerId(), ledgers.get(0));
        assertEquals(p1.getEntryId(), 0);
        reader1.close();

        // Less than the first ledger, and entry id is Long.MAX_VALUE.
        log.info("start test s2");
        String s2 = "s2";
        MessageIdImpl startMessageId2 = new MessageIdImpl(ledgers.get(0) - 1, Long.MAX_VALUE, -1);
        Reader<String> reader2 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s2)
                .receiverQueueSize(0).startMessageId(startMessageId2).create();
        ManagedLedgerInternalStats.CursorStats cursor2 = admin.topics().getInternalStats(topicName).cursors.get(s2);
        log.info().attr("cursor2ReadPosition", cursor2.readPosition)
                .attr("markdeletedposition", cursor2.markDeletePosition)
                .log("cursor2 readPosition, markDeletedPosition");
        Position p2 = parseReadPosition(cursor2);
        assertEquals(p2.getLedgerId(), ledgers.get(0));
        assertEquals(p2.getEntryId(), 0);
        reader2.close();

        // Larger than the latest ledger, and entry id is "-1".
        log.info("start test s3");
        String s3 = "s3";
        MessageIdImpl startMessageId3 = new MessageIdImpl(currentLedger.getId() + 1, -1, -1);
        Reader<String> reader3 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s3)
                .receiverQueueSize(0).startMessageId(startMessageId3).create();
        ManagedLedgerInternalStats.CursorStats cursor3 = admin.topics().getInternalStats(topicName).cursors.get(s3);
        log.info().attr("cursor3ReadPosition", cursor3.readPosition)
                .attr("markdeletedposition", cursor3.markDeletePosition)
                .log("cursor3 readPosition, markDeletedPosition");
        Position p3 = parseReadPosition(cursor3);
        assertEquals(p3.getLedgerId(), currentLedger.getId());
        assertEquals(p3.getEntryId(), 0);
        reader3.close();

        // Larger than the latest ledger, and entry id is Long.MAX_VALUE.
        log.info("start test s4");
        String s4 = "s4";
        MessageIdImpl startMessageId4 = new MessageIdImpl(currentLedger.getId() + 1, Long.MAX_VALUE, -1);
        Reader<String> reader4 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s4)
                .receiverQueueSize(0).startMessageId(startMessageId4).create();
        ManagedLedgerInternalStats.CursorStats cursor4 = admin.topics().getInternalStats(topicName).cursors.get(s4);
        log.info().attr("cursor4ReadPosition", cursor4.readPosition)
                .attr("markdeletedposition", cursor4.markDeletePosition)
                .log("cursor4 readPosition, markDeletedPosition");
        Position p4 = parseReadPosition(cursor4);
        assertEquals(p4.getLedgerId(), currentLedger.getId());
        assertEquals(p4.getEntryId(), 0);
        reader4.close();

        // Ledger id and entry id both are Long.MAX_VALUE.
        log.info("start test s5");
        String s5 = "s5";
        MessageIdImpl startMessageId5 = new MessageIdImpl(Long.MAX_VALUE, Long.MAX_VALUE, -1);
        Reader<String> reader5 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s5)
                .receiverQueueSize(0).startMessageId(startMessageId5).create();
        ManagedLedgerInternalStats.CursorStats cursor5 = admin.topics().getInternalStats(topicName).cursors.get(s5);
        log.info().attr("cursor5ReadPosition", cursor5.readPosition)
                .attr("markdeletedposition", cursor5.markDeletePosition)
                .log("cursor5 readPosition, markDeletedPosition");
        Position p5 = parseReadPosition(cursor5);
        assertEquals(p5.getLedgerId(), currentLedger.getId());
        assertEquals(p5.getEntryId(), 0);
        reader5.close();

        // Ledger id equals LAC, and entry id is "-1".
        log.info("start test s6");
        String s6 = "s6";
        MessageIdImpl startMessageId6 = new MessageIdImpl(ledgers.get(ledgers.size() - 1), -1, -1);
        Reader<String> reader6 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s6)
                .receiverQueueSize(0).startMessageId(startMessageId6).create();
        ManagedLedgerInternalStats.CursorStats cursor6 = admin.topics().getInternalStats(topicName).cursors.get(s6);
        log.info().attr("cursor6ReadPosition", cursor6.readPosition)
                .attr("markdeletedposition", cursor6.markDeletePosition)
                .log("cursor6 readPosition, markDeletedPosition");
        Position p6 = parseReadPosition(cursor6);
        assertEquals(p6.getLedgerId(), ledgers.get(ledgers.size() - 1));
        assertEquals(p6.getEntryId(), 0);
        reader6.close();

        // Ledger id equals LAC, and entry id is Long.MAX_VALUE.
        log.info("start test s7");
        String s7 = "s7";
        MessageIdImpl startMessageId7 = new MessageIdImpl(ledgers.get(ledgers.size() - 1), Long.MAX_VALUE, -1);
        Reader<String> reader7 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s7)
                .receiverQueueSize(0).startMessageId(startMessageId7).create();
        ManagedLedgerInternalStats.CursorStats cursor7 = admin.topics().getInternalStats(topicName).cursors.get(s7);
        log.info().attr("cursor7ReadPosition", cursor7.readPosition)
                .attr("markdeletedposition", cursor7.markDeletePosition)
                .log("cursor7 readPosition, markDeletedPosition");
        Position p7 = parseReadPosition(cursor7);
        assertEquals(p7.getLedgerId(), currentLedger.getId());
        assertEquals(p7.getEntryId(), 0);
        reader7.close();

        // A middle ledger id, and entry id is "-1".
        log.info("start test s8");
        String s8 = "s8";
        MessageIdImpl startMessageId8 = new MessageIdImpl(ledgers.get(2), -1, -1);
        Reader<String> reader8 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s8)
                .receiverQueueSize(0).startMessageId(startMessageId8).create();
        ManagedLedgerInternalStats.CursorStats cursor8 = admin.topics().getInternalStats(topicName).cursors.get(s8);
        log.info().attr("cursor8ReadPosition", cursor8.readPosition)
                .attr("markdeletedposition", cursor8.markDeletePosition)
                .log("cursor8 readPosition, markDeletedPosition");
        Position p8 = parseReadPosition(cursor8);
        assertEquals(p8.getLedgerId(), ledgers.get(2));
        assertEquals(p8.getEntryId(), 0);
        reader8.close();

        // A middle ledger id, and entry id is Long.MAX_VALUE.
        log.info("start test s9");
        String s9 = "s9";
        MessageIdImpl startMessageId9 = new MessageIdImpl(ledgers.get(2), Long.MAX_VALUE, -1);
        Reader<String> reader9 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s9)
                .receiverQueueSize(0).startMessageId(startMessageId9).create();
        ManagedLedgerInternalStats.CursorStats cursor9 = admin.topics().getInternalStats(topicName).cursors.get(s9);
        log.info().attr("cursor9ReadPosition", cursor9.readPosition)
                .attr("markdeletedposition", cursor9.markDeletePosition)
                .log("cursor9 readPosition, markDeletedPosition");
        Position p9 = parseReadPosition(cursor9);
        assertEquals(p9.getLedgerId(), ledgers.get(3));
        assertEquals(p9.getEntryId(), 0);
        reader9.close();

        // A middle ledger id, and entry id equals with the max entry id of this ledger.
        log.info("start test s10");
        String s10 = "s10";
        MessageIdImpl startMessageId10 = new MessageIdImpl(ledgers.get(2), 0, -1);
        Reader<String> reader10 = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName(s10)
                .receiverQueueSize(0).startMessageId(startMessageId10).create();
        ManagedLedgerInternalStats.CursorStats cursor10 = admin.topics().getInternalStats(topicName).cursors.get(s10);
        log.info().attr("cursor10ReadPosition", cursor10.readPosition)
                .attr("markdeletedposition", cursor10.markDeletePosition)
                .log("cursor10 readPosition, markDeletedPosition");
        Position p10 = parseReadPosition(cursor10);
        assertEquals(p10.getLedgerId(), ledgers.get(2));
        assertEquals(p10.getEntryId(), 0);
        reader10.close();

        // cleanup
        admin.topics().delete(topicName, false);
    }

    private Position parseReadPosition(ManagedLedgerInternalStats.CursorStats cursorStats) {
        String[] ledgerIdAndEntryId = cursorStats.readPosition.split(":");
        return PositionFactory.create(Long.valueOf(ledgerIdAndEntryId[0]), Long.valueOf(ledgerIdAndEntryId[1]));
    }

    @Test
    public void testReaderInitAtDeletedPosition() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + getNamespace() + "/tp");
        admin.topics().createNonPartitionedTopic(topicName);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        producer.send("1");
        producer.send("2");
        producer.send("3");
        MessageIdImpl msgIdInDeletedLedger4 = (MessageIdImpl) producer.send("4");
        MessageIdImpl msgIdInDeletedLedger5 = (MessageIdImpl) producer.send("5");

        // Trigger a trim ledgers task, and verify trim ledgers successful.
        admin.topics().unload(topicName);
        trimLedgers(topicName);
        List<ManagedLedgerInternalStats.LedgerInfo> ledgers = admin.topics().getInternalStats(topicName).ledgers;
        assertEquals(ledgers.size(), 1);
        assertNotEquals(ledgers.get(0).ledgerId, msgIdInDeletedLedger5.getLedgerId());

        // Start a reader at a deleted ledger.
        MessageIdImpl startMessageId =
                new MessageIdImpl(msgIdInDeletedLedger4.getLedgerId(), msgIdInDeletedLedger4.getEntryId(), -1);
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName).subscriptionName("s1")
                .startMessageId(startMessageId).create();
        Message<String> msg1 = reader.readNext(2, TimeUnit.SECONDS);
        Assert.assertNull(msg1);

        // Verify backlog and markDeletePosition is correct.
        Awaitility.await().untilAsserted(() -> {
            SubscriptionStats subscriptionStats = admin.topics()
                    .getStats(topicName, true, true, true).getSubscriptions().get("s1");
            log.info().attr("backlogSize", subscriptionStats.getMsgBacklog()).log("backlog size");
            assertEquals(subscriptionStats.getMsgBacklog(), 0);
            ManagedLedgerInternalStats.CursorStats cursorStats =
                    admin.topics().getInternalStats(topicName).cursors.get("s1");
            String[] ledgerIdAndEntryId = cursorStats.markDeletePosition.split(":");
            Position actMarkDeletedPos =
                    PositionFactory.create(Long.valueOf(ledgerIdAndEntryId[0]), Long.valueOf(ledgerIdAndEntryId[1]));
            Position expectedMarkDeletedPos =
                    PositionFactory.create(msgIdInDeletedLedger5.getLedgerId(), msgIdInDeletedLedger5.getEntryId());
            log.info().attr("deletedPosition", expectedMarkDeletedPos).log("Expected mark deleted position");
            log.info().attr("deletedPosition", cursorStats.markDeletePosition).log("Actual mark deleted position");
            assertTrue(actMarkDeletedPos.compareTo(expectedMarkDeletedPos) >= 0);
        });

        // cleanup.
        reader.close();
        producer.close();
        admin.topics().delete(topicName, false);
    }

    @Test
    public void testTrimLedgerIfNoDurableCursor() throws Exception {
        final String nonDurableCursor = "non-durable-cursor";
        final String durableCursor = "durable-cursor";
        final String topicName = BrokerTestUtil.newUniqueName("persistent://" + getNamespace() + "/tp");
        admin.topics().createNonPartitionedTopic(topicName);
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName).receiverQueueSize(1)
                .subscriptionName(nonDurableCursor).startMessageId(MessageIdImpl.earliest).create();
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName).receiverQueueSize(1)
                .subscriptionName(durableCursor).subscribe();
        consumer.close();

        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        producer.send("1");
        producer.send("2");
        producer.send("3");
        producer.send("4");
        MessageIdImpl msgIdInDeletedLedger5 = (MessageIdImpl) producer.send("5");

        Message<String> msg1 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg1.getValue(), "1");
        Message<String> msg2 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg2.getValue(), "2");
        Message<String> msg3 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg3.getValue(), "3");

        // Unsubscribe durable cursor.
        // Trigger a trim ledgers task, and verify trim ledgers successful.
        admin.topics().unload(topicName);
        Thread.sleep(3 * 1000);
        admin.topics().deleteSubscription(topicName, durableCursor);
        // Trim ledgers after release durable cursor.
        trimLedgers(topicName);
        List<ManagedLedgerInternalStats.LedgerInfo> ledgers = admin.topics().getInternalStats(topicName).ledgers;
        assertEquals(ledgers.size(), 1);
        assertNotEquals(ledgers.get(0).ledgerId, msgIdInDeletedLedger5.getLedgerId());

        // Verify backlog and markDeletePosition is correct.
        Awaitility.await().untilAsserted(() -> {
            SubscriptionStats subscriptionStats = admin.topics().getStats(topicName, true, true, true)
                    .getSubscriptions().get(nonDurableCursor);
            log.info().attr("backlogSize", subscriptionStats.getMsgBacklog()).log("backlog size");
            assertEquals(subscriptionStats.getMsgBacklog(), 0);
            ManagedLedgerInternalStats.CursorStats cursorStats =
                    admin.topics().getInternalStats(topicName).cursors.get(nonDurableCursor);
            String[] ledgerIdAndEntryId = cursorStats.markDeletePosition.split(":");
            Position actMarkDeletedPos =
                    PositionFactory.create(Long.valueOf(ledgerIdAndEntryId[0]), Long.valueOf(ledgerIdAndEntryId[1]));
            Position expectedMarkDeletedPos =
                    PositionFactory.create(msgIdInDeletedLedger5.getLedgerId(), msgIdInDeletedLedger5.getEntryId());
            log.info().attr("deletedPosition", expectedMarkDeletedPos).log("Expected mark deleted position");
            log.info().attr("deletedPosition", cursorStats.markDeletePosition).log("Actual mark deleted position");
            Assert.assertTrue(actMarkDeletedPos.compareTo(expectedMarkDeletedPos) >= 0);
        });

        // Clear the incoming queue of the reader for next test.
        while (true) {
            Message<String> msg = reader.readNext(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            log.info().attr("clearMsg", msg.getValue()).log("clear msg");
        }

        // The following tests are designed to verify the api "getNumberOfEntries" and "consumedEntries" still work
        // after changes.See the code-description added with the PR https://github.com/apache/pulsar/pull/10667.
        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsar().getBrokerService().getTopic(topicName, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.getCursors().get(nonDurableCursor);

        // Verify "getNumberOfEntries" if there is no entries to consume.
        assertEquals(0, cursor.getNumberOfEntries());
        assertEquals(0, ml.getNumberOfEntries());

        // Verify "getNumberOfEntries" if there is 1 entry to consume.
        producer.send("6");
        producer.send("7");
        Awaitility.await().untilAsserted(() -> {
            assertEquals(2, ml.getNumberOfEntries());
            // Since there is one message has been pulled into the incoming queue of reader. There is only one messages
            // waiting to cursor read.
            assertEquals(1, cursor.getNumberOfEntries());
        });

        // Verify "consumedEntries" is correct.
        ManagedLedgerInternalStats.CursorStats cursorStats =
                admin.topics().getInternalStats(topicName).cursors.get(nonDurableCursor);
        // "messagesConsumedCounter" should be 0 after unload the topic.
        // Note: "topic_internal_stat.cursor.messagesConsumedCounter" means how many messages were acked on this
        //   cursor. The similar one "topic_stats.lastConsumedTimestamp" means the last time of sending messages to
        //   the consumer.
        assertEquals(0, cursorStats.messagesConsumedCounter);
        Message<String> msg6 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg6.getValue(), "6");
        Message<String> msg7 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg7.getValue(), "7");
        Awaitility.await().untilAsserted(() -> {
            // "messagesConsumedCounter" should be 2 after consumed 2 message.
            ManagedLedgerInternalStats.CursorStats cStat =
                    admin.topics().getInternalStats(topicName).cursors.get(nonDurableCursor);
            assertEquals(2, cStat.messagesConsumedCounter);
        });

        // cleanup.
        reader.close();
        producer.close();
        admin.topics().delete(topicName, false);
    }

    @DataProvider
    public static Object[][] batchingAndRecreation() {
        // batching, recreate the subscription by unloading the topic (true) or by reconnecting the consumer (false),
        // payload processor
        return new Object[][] {
                {false, true, null},
                {true, true, null},
                {false, false, null},
                {true, false, null},
                {false, true, MessagePayloadProcessor.DEFAULT},
                {true, true, MessagePayloadProcessor.DEFAULT},
        };
    }

    @DataProvider
    public static Object[][] recreationAndBatchIndexAck() {
        // recreate the subscription by unloading the topic (true) or by reconnecting the consumer (false)
        return new Object[][] {{true, true}, {false, true}, {true, false}, {false, false}};
    }

    @Test(dataProvider = "batchingAndRecreation")
    public void testBacklogAfterNonDurableSubscriptionIsRecreated(boolean batching, boolean unload,
                                                                  MessagePayloadProcessor payloadProcessor)
            throws Exception {
        String topicName = newTopicName();
        String subName = "non-durable-sub";
        // a client of its own: the test closes its consumer's connection
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topicName).enableBatching(batching)
                .batchingMaxMessages(5).batchingMaxPublishDelay(1, TimeUnit.HOURS).create();
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topicName).subscriptionName(subName)
                .subscriptionMode(SubscriptionMode.NonDurable).messagePayloadProcessor(payloadProcessor)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        for (int i = 0; i < 10; i++) {
            producer.sendAsync("message" + i);
        }
        producer.flush();
        for (int i = 0; i < 10; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %d", i).isNotNull();
            consumer.acknowledge(message);
        }
        awaitBacklog(topicName, subName, 0);

        recreateSubscription(consumer, topicName, subName, unload);
        // the entry the broker resends from before the start is dropped by the consumer and must not stay in backlog
        awaitBacklog(topicName, subName, 0);
        assertThat(consumer.receive(1, TimeUnit.SECONDS)).as("message delivered again").isNull();
    }

    @Test(dataProvider = "recreationAndBatchIndexAck")
    public void testBacklogAfterRecreationInTheMiddleOfABatch(boolean unload, boolean batchIndexAck)
            throws Exception {
        String topicName = newTopicName();
        String subName = "non-durable-sub";
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topicName).enableBatching(true)
                .batchingMaxMessages(5).batchingMaxPublishDelay(1, TimeUnit.HOURS).create();
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topicName).subscriptionName(subName)
                .subscriptionMode(SubscriptionMode.NonDurable).isAckReceiptEnabled(true)
                .enableBatchIndexAcknowledgment(batchIndexAck)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        for (int i = 0; i < 5; i++) {
            producer.sendAsync("message" + i);
        }
        producer.flush();
        // the subscription that is about to be recreated has the acknowledgments of the first two messages
        for (int i = 0; i < 2; i++) {
            consumer.acknowledgeAsync(consumer.receive(10, TimeUnit.SECONDS)).get(10, TimeUnit.SECONDS);
        }

        // the consumer restarts from the third message of the batch, which is still in its receiver queue
        recreateSubscription(consumer, topicName, subName, unload);
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 2; i < 5; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %d", i).isNotNull();
            assertThat(message.getValue()).isEqualTo("message" + i);
            messages.add(message);
        }
        assertThat(admin.topics().getStats(topicName).getSubscriptions().get(subName).getMsgBacklog())
                .as("backlog before the application acknowledges the rest of the batch").isEqualTo(1);
        for (Message<String> message : messages) {
            consumer.acknowledge(message);
        }
        awaitBacklog(topicName, subName, 0);
    }

    @DataProvider
    public static Object[][] subscriptionTypeAndReadCompacted() {
        // subscription type, read compacted, acknowledgments made for the dropped entry
        return new Object[][] {
                {SubscriptionType.Exclusive, false, 1},
                {SubscriptionType.Shared, false, 0},
                {SubscriptionType.Exclusive, true, 0},
        };
    }

    @Test(dataProvider = "subscriptionTypeAndReadCompacted")
    public void testAcknowledgmentOfEntryDroppedBeforeStart(SubscriptionType subscriptionType, boolean readCompacted,
                                                            int droppedEntryAcks) throws Exception {
        String topicName = newTopicName();
        String subName = "non-durable-sub";
        AtomicInteger acks = new AtomicInteger();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false)
                .create();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName(subName)
                .subscriptionMode(SubscriptionMode.NonDurable).subscriptionType(subscriptionType)
                .readCompacted(readCompacted).isAckReceiptEnabled(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .intercept(new ConsumerInterceptor<String>() {
                    @Override
                    public void close() {
                    }

                    @Override
                    public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
                        return message;
                    }

                    @Override
                    public void onAcknowledge(Consumer<String> consumer, MessageId messageId, Throwable exception) {
                        if (exception == null) {
                            acks.incrementAndGet();
                        }
                    }

                    @Override
                    public void onAcknowledgeCumulative(Consumer<String> consumer, MessageId messageId,
                                                        Throwable exception) {
                    }

                    @Override
                    public void onNegativeAcksSend(Consumer<String> consumer, Set<MessageId> messageIds) {
                    }

                    @Override
                    public void onAckTimeoutSend(Consumer<String> consumer, Set<MessageId> messageIds) {
                    }
                }).subscribe();
        for (int i = 0; i < 3; i++) {
            producer.send("message" + i);
        }
        for (int i = 0; i < 3; i++) {
            consumer.acknowledgeAsync(consumer.receive(10, TimeUnit.SECONDS)).get(10, TimeUnit.SECONDS);
        }
        assertThat(acks.get()).as("acknowledgments before the unload").isEqualTo(3);

        recreateSubscription(consumer, topicName, subName, true);
        // the broker resends the last entry, which the consumer drops before it receives the next message
        producer.send("message3");
        Message<String> next = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(next).as("message after the dropped entry").isNotNull();
        assertThat(next.getValue()).isEqualTo("message3");
        assertThat(acks.get()).as("acknowledgments seen by the interceptor").isEqualTo(3 + droppedEntryAcks);
    }

    @DataProvider
    public static Object[][] batchingAndInclusiveStart() {
        return new Object[][] {{false, false}, {true, false}, {false, true}, {true, true}};
    }

    @Test(dataProvider = "batchingAndInclusiveStart")
    public void testReaderBacklogOnIdleTopicAfterUnload(boolean batching, boolean inclusiveStart) throws Exception {
        String topicName = newTopicName();
        String subName = "non-durable-reader";
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(batching)
                .batchingMaxMessages(5).batchingMaxPublishDelay(1, TimeUnit.HOURS).create();
        ReaderBuilder<String> readerBuilder = pulsarClient.newReader(Schema.STRING).topic(topicName)
                .subscriptionName(subName).startMessageId(MessageId.earliest);
        if (inclusiveStart) {
            readerBuilder.startMessageIdInclusive();
        }
        @Cleanup
        Reader<String> reader = readerBuilder.create();
        for (int i = 0; i < 5; i++) {
            producer.sendAsync("message" + i);
        }
        producer.flush();
        for (int i = 0; i < 5; i++) {
            assertThat(reader.readNext(10, TimeUnit.SECONDS)).as("message %d", i).isNotNull();
        }
        awaitBacklog(topicName, subName, 0);

        admin.topics().unload(topicName);
        Awaitility.await().until(() -> reader.isConnected()
                && admin.topics().getStats(topicName).getSubscriptions().containsKey(subName));
        awaitBacklog(topicName, subName, 0);
    }

    private void recreateSubscription(Consumer<String> consumer, String topicName, String subName, boolean unload)
            throws Exception {
        ConsumerImpl<String> consumerImpl = (ConsumerImpl<String>) consumer;
        ClientCnx previousCnx = consumerImpl.getClientCnx();
        if (unload) {
            admin.topics().unload(topicName);
        } else {
            previousCnx.close();
        }
        Awaitility.await().until(() -> consumer.isConnected()
                && (unload || consumerImpl.getClientCnx() != previousCnx)
                && admin.topics().getStats(topicName).getSubscriptions().containsKey(subName));
    }

    private void awaitBacklog(String topicName, String subName, long expected) {
        Awaitility.await().untilAsserted(() -> assertThat(
                admin.topics().getStats(topicName).getSubscriptions().get(subName).getMsgBacklog())
                .as("backlog of %s", subName).isEqualTo(expected));
    }
}
