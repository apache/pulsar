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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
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
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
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
        PendingAckHandleImpl pendingAckHandle = getPendingAckHandle(normalTopic, subscriptionName);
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
     * A reset keeps only the open transaction's index hidden when two transactions ack the same batch.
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
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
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
        try {
            consumer.acknowledgeAsync(received.get(0).getMessageId(), openTxn).get();
            Transaction committedTxn = getTxn();
            consumer.acknowledgeAsync(received.get(1).getMessageId(), committedTxn).get();
            committedTxn.commit().get();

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
            assertNoMoreMessages(reconnectedConsumer);
        } finally {
            openTxn.abort().get();
        }
    }

    @Test
    public void testSeekRestoresOpenTxnBatchAckAfterMarkDelete() throws Exception {
        String topic = NAMESPACE1 + "/testSeekRestoresOpenTxnBatchAckAfterMarkDelete";
        String subscription = "test";
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Exclusive)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 12; i++) {
            producer.sendAsync(new byte[]{(byte) i});
        }
        producer.flush();
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            ids.add(message.getMessageId());
        }
        MessageIdAdv first = (MessageIdAdv) ids.get(0);
        assertEquals(first.getBatchSize(), 4);
        Position position = PositionFactory.create(first.getLedgerId(), first.getEntryId());
        PendingAckHandleImpl handle = getPendingAckHandle(topic, subscription);
        Transaction openTxn = getTxn();
        try {
            consumer.acknowledgeAsync(first, openTxn).get();
            assertNotNull(handle.getPositionInPendingAck(position));

            // Move mark-delete past the first batch, then let an individual ack prune its cached mask.
            consumer.acknowledgeCumulative(ids.get(7));
            for (int i = 8; i < 12; i++) {
                consumer.acknowledge(ids.get(i));
            }
            Awaitility.await().untilAsserted(() -> assertNull(handle.getPositionInPendingAck(position)));
            consumer.close();
            admin.topics().resetCursor(topic, subscription, MessageId.earliest);

            @Cleanup
            Consumer<byte[]> reconnected = pulsarClient.newConsumer()
                    .topic(topic)
                    .subscriptionName(subscription)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscribe();
            Message<byte[]> next = reconnected.receive(10, TimeUnit.SECONDS);
            assertNotNull(next);
            assertEquals(next.getMessageId(), ids.get(1), "Index 0 is still held by the open transaction");
            assertEquals(handle.getIndividualAckPositions().get(position).getRight().intValue(), first.getBatchSize());
        } finally {
            openTxn.abort().get();
        }
    }

    @Test(timeOut = 60000)
    public void testTimestampSeekDuringCommittedAckReplay() throws Exception {
        String topic = NAMESPACE1 + "/testTimestampSeekDuringCommittedAckReplay";
        var builder = pulsarClient.newConsumer().topic(topic).subscriptionName("test")
                .subscriptionType(SubscriptionType.Shared);
        MessageIdAdv first;
        MessageId second;
        try (Consumer<byte[]> consumer = builder.subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                     .batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            producer.sendAsync(new byte[]{0});
            producer.sendAsync(new byte[]{1});
            producer.flush();
            first = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
            second = consumer.receive(10, TimeUnit.SECONDS).getMessageId();
            assertThat(first.getBatchSize()).isEqualTo(2);
            Transaction txn = getTxn();
            consumer.acknowledgeAsync(first, txn).get(10, TimeUnit.SECONDS);
            txn.commit().get(10, TimeUnit.SECONDS);
        }

        // Clear the cursor bitmap while the pending-ack log still contains the historical ACK and COMMIT.
        var original = getSubscription(topic, "test");
        long logLedger = original.getPendingAckManageLedger().get(10, TimeUnit.SECONDS)
                .getLastConfirmedEntry().getLedgerId();
        Position batch = PositionFactory.create(first.getLedgerId(), first.getEntryId());
        original.resetCursor(batch).get(10, TimeUnit.SECONDS);
        admin.topics().unload(topic);

        var bkc = pulsarTestContexts.get(0).getMockBookKeeper();
        var replayStarted = new CompletableFuture<Void>();
        var releaseReplay = new CompletableFuture<Void>();
        var releaseLookup = new CompletableFuture<Void>();
        bkc.setReadHandleInterceptor((ledgerId, from, to, entries) -> {
            if (ledgerId == logLedger) {
                replayStarted.complete(null);
                return releaseReplay.thenApply(__ -> entries);
            }
            return CompletableFuture.completedFuture(entries);
        });
        try {
            Topic reopened = getPulsarServiceList().get(0).getBrokerService()
                    .getTopic("persistent://" + topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            var sub = (PersistentSubscription) reopened.getSubscription("test");
            var handle = (PendingAckHandleImpl) sub.getPendingAckHandle();
            replayStarted.get(10, TimeUnit.SECONDS);
            assertThat(sub.getCursor().getBatchPositionAckSet(batch)).isNull();

            // Admit the seek before replay. If the timestamp lookup starts now, keep it pending
            // until the log and the transaction executor have processed the old COMMIT.
            bkc.setReadHandleInterceptor((ledgerId, from, to, entries) -> ledgerId == batch.getLedgerId()
                    ? releaseLookup.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries));
            var seek = sub.resetCursor(1L);
            releaseReplay.complete(null);
            handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
            handle.getInternalPinnedExecutor().submit(() -> { }).get(10, TimeUnit.SECONDS);
            releaseLookup.complete(null);
            seek.get(10, TimeUnit.SECONDS);
            assertThat(handle.getPositionInPendingAck(batch)).isNull();
            assertThat(sub.getCursor().getBatchPositionAckSet(batch)).isNull();
        } finally {
            bkc.setReadHandleInterceptor(null);
            releaseReplay.complete(null);
            releaseLookup.complete(null);
        }
        @Cleanup
        Consumer<byte[]> reconnected = builder.subscribe();
        assertThat(List.of(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(),
                reconnected.receive(10, TimeUnit.SECONDS).getMessageId())).containsExactlyInAnyOrder(first, second);
    }

    @Test(timeOut = 60000)
    public void testCommitDuringPendingCursorReset() throws Exception {
        String topic = NAMESPACE1 + "/testCommitDuringPendingCursorReset";
        var builder = pulsarClient.newConsumer().topic(topic).subscriptionName("test")
                .subscriptionType(SubscriptionType.Shared)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true);
        @Cleanup
        Consumer<byte[]> consumer = builder.subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                .batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        // A regular ACK opens the cursor ledger. The transaction only owns index 0 of the next batch.
        producer.send(new byte[]{0});
        producer.sendAsync(new byte[]{1});
        producer.sendAsync(new byte[]{2});
        producer.flush();
        MessageIdAdv first = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        consumer.acknowledge(first);
        MessageIdAdv batch = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        assertEquals(batch.getBatchSize(), 2);
        assertEquals(batch.getBatchIndex(), 0);
        MessageId last = consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        Transaction txn = getTxn();
        consumer.acknowledgeAsync(batch, txn).get(10, TimeUnit.SECONDS);
        consumer.close();

        PersistentSubscription subscription = getSubscription(topic, "test");
        ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
        PendingAckHandleImpl handle = (PendingAckHandleImpl) subscription.getPendingAckHandle();
        ManagedLedgerImpl pendingAckLog = (ManagedLedgerImpl) handle.getStoreManageLedger().get(10, TimeUnit.SECONDS);
        Position beforeCommit = pendingAckLog.getLastConfirmedEntry();
        long beforeReset = cursor.getCursorLedgerLastEntry();
        assertThat(beforeReset).isNotNegative();
        var gate = pulsarTestContexts.get(0).getMockBookKeeper().addEntryResponseGate();
        try {
            var reset = subscription.resetCursor(PositionFactory.create(first.getLedgerId(), first.getEntryId()));
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.getCursorLedgerLastEntry() > beforeReset);
            var commit = txn.commit();
            // Drain the COMMIT append callback and the pending-ack task it enqueues while reset is still writing.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                    pendingAckLog.getLastConfirmedEntry().compareTo(beforeCommit) > 0);
            CompletableFuture.runAsync(() -> { }, pendingAckLog.getExecutor()).get(5, TimeUnit.SECONDS);
            handle.getInternalPinnedExecutor().submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(reset).isNotDone();
            assertThat(commit).isNotDone();
            gate.complete(null);
            reset.get(10, TimeUnit.SECONDS);
            commit.get(10, TimeUnit.SECONDS);
        } finally {
            gate.complete(null);
        }

        // Check the cursor itself too. A stale pending-ack mask could otherwise hide the same index.
        Position position = PositionFactory.create(batch.getLedgerId(), batch.getEntryId());
        assertThat(cursor.getBatchPositionAckSet(position)).containsExactly(2L);
        @Cleanup
        Consumer<byte[]> reconnected = builder.subscribe();
        assertThat(List.of(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(),
                reconnected.receive(10, TimeUnit.SECONDS).getMessageId())).containsExactlyInAnyOrder(first, last);
        assertNoMoreMessages(reconnected);
    }

    private PersistentSubscription getSubscription(String topic, String subscriptionName) throws Exception {
        Topic t = getPulsarServiceList().get(0).getBrokerService()
                .getTopic("persistent://" + topic, false).get().orElseThrow();
        return (PersistentSubscription) t.getSubscription(subscriptionName);
    }

    private PendingAckHandleImpl getPendingAckHandle(String topic, String subscriptionName) throws Exception {
        return (PendingAckHandleImpl) getSubscription(topic, subscriptionName).getPendingAckHandle();
    }

    private Transaction getTxn() throws Exception {
        return pulsarClient
                .newTransaction()
                .withTransactionTimeout(2, TimeUnit.MINUTES)
                .build()
                .get();
    }
}
