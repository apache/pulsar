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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.commons.lang3.ArraySorter;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.EncryptionKeyInfo;
import org.apache.pulsar.client.api.InjectedClientCnxClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.TopicMessageIdImpl;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandError;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.util.RelativeTimeUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class SubscriptionSeekTest extends BrokerTestBase {

    @Override
    protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
        brokerService.setPulsarChannelInitializerFactory((pulsar, options) ->
                new PulsarChannelInitializer(pulsar, options) {
                    @Override
                    protected ServerCnx newServerCnx(PulsarService service, String listenerName) {
                        return new SeekTestServerCnx(service, listenerName);
                    }
                });
        return brokerService;
    }

    private static class SeekTestServerCnx extends ServerCnx {
        private volatile CompletableFuture<Void> executeGate = CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Optional<Boolean>> livenessGate;

        SeekTestServerCnx(PulsarService pulsar, String listenerName) {
            super(pulsar, listenerName);
        }

        @Override
        public CompletableFuture<Optional<Boolean>> checkConnectionLiveness() {
            var gate = livenessGate;
            return gate == null ? super.checkConnectionLiveness() : gate;
        }

        @Override
        public void execute(Runnable task) {
            CompletableFuture<Void> gate = executeGate;
            if (gate.isDone()) {
                super.execute(task);
            } else {
                gate.thenRun(() -> super.execute(task));
            }
        }
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        conf.setManagedLedgerMaxEntriesPerLedger(10);
        conf.setDefaultRetentionSizeInMB(100);
        conf.setDefaultRetentionTimeInMinutes(100);
        conf.setAutoSkipNonRecoverableData(true);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testSeek() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeek";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();

        // Disable pre-fetch in consumer to track the messages received
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-subscription").receiverQueueSize(0).subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);
        assertEquals(topicRef.getSubscriptions().size(), 1);

        List<MessageId> messageIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            MessageId msgId = producer.send(message.getBytes());
            messageIds.add(msgId);
        }

        PersistentSubscription sub = topicRef.getSubscription("my-subscription");
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 10);

        consumer.seek(MessageId.latest);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 0);

        // Wait for consumer to reconnect
        Awaitility.await().until(consumer::isConnected);
        consumer.seek(MessageId.earliest);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 10);

        Awaitility.await().until(consumer::isConnected);
        consumer.seek(messageIds.get(5));
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 5);

        MessageIdImpl messageId = (MessageIdImpl) messageIds.get(5);
        MessageIdImpl beforeEarliest = new MessageIdImpl(
                messageId.getLedgerId() - 1, messageId.getEntryId(), messageId.getPartitionIndex());
        MessageIdImpl afterLatest = new MessageIdImpl(
                messageId.getLedgerId() + 1, messageId.getEntryId(), messageId.getPartitionIndex());

        log.info().attr("messageid", messageId).attr("beforeearliest", beforeEarliest).attr("afterlatest", afterLatest)
                .log("MessageId: beforeEarliest, afterLatest");

        Awaitility.await().until(consumer::isConnected);
        consumer.seek(beforeEarliest);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 10);

        Awaitility.await().until(consumer::isConnected);
        consumer.seek(afterLatest);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 0);
    }

    @DataProvider
    public Object[][] individualAckSubscriptions() {
        return new Object[][] {{SubscriptionType.Shared}, {SubscriptionType.Key_Shared}};
    }

    @Test(dataProvider = "individualAckSubscriptions")
    public void testSeekRejectsGroupedAckFromDisconnectedConsumer(SubscriptionType type) throws Exception {
        String topicName = "persistent://prop/ns-abc/seek-rejects-old-consumer-ack-" + type;
        try (var clientConsumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                     .subscriptionType(type).enableBatchIndexAcknowledgment(true).subscribe();
             var producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(true)
                     .batcherBuilder(BatcherBuilder.KEY_BASED)
                     .batchingMaxMessages(2).batchingMaxPublishDelay(10, TimeUnit.SECONDS).create()) {
            var leading = producer.newMessage().key("key").value("whole").sendAsync();
            producer.flush();
            var first = producer.newMessage().key("key").value("first").sendAsync();
            var second = producer.newMessage().key("key").value("second").sendAsync();
            producer.flush();
            MessageIdAdv wholeId = (MessageIdAdv) leading.get(5, TimeUnit.SECONDS);
            MessageIdAdv batchId = (MessageIdAdv) first.get(5, TimeUnit.SECONDS);
            assertThat(((MessageIdAdv) second.get(5, TimeUnit.SECONDS)).getBatchIndex()).isEqualTo(1);
            assertThat(batchId.getBatchIndex()).isZero();
            for (String value : List.of("whole", "first", "second")) {
                assertThat(clientConsumer.receive(5, TimeUnit.SECONDS)).extracting(Message::getValue).isEqualTo(value);
            }

            var topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            var subscription = topic.getSubscription("sub");
            var oldConsumer = subscription.getConsumers().getFirst();
            CommandAck ack = new CommandAck().setConsumerId(oldConsumer.consumerId())
                    .setAckType(CommandAck.AckType.Individual);
            ack.addMessageId().setLedgerId(wholeId.getLedgerId()).setEntryId(wholeId.getEntryId());
            ack.addMessageId().setLedgerId(batchId.getLedgerId()).setEntryId(batchId.getEntryId()).addAckSet(2L);

            clientConsumer.seek(MessageId.earliest);
            assertThat(subscription.getConsumers()).noneMatch(consumer -> consumer == oldConsumer);
            // The connection selected its Consumer before seek and resumed handling this command afterwards.
            assertThatThrownBy(() -> oldConsumer.messageAcked(ack, true).get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(BrokerServiceException.SubscriptionFencedException.class);
            Position whole = PositionFactory.create(wholeId.getLedgerId(), wholeId.getEntryId());
            Position batch = PositionFactory.create(batchId.getLedgerId(), batchId.getEntryId());
            assertThat(subscription.getCursor().isMessageDeleted(whole)).isFalse();
            assertThat(subscription.getCursor().getBatchPositionAckSet(batch)).isNull();
            for (String value : List.of("whole", "first", "second")) {
                assertThat(clientConsumer.receive(5, TimeUnit.SECONDS)).extracting(Message::getValue).isEqualTo(value);
            }

            var newConsumer = subscription.getConsumers().getFirst();
            var pending = newConsumer.getPendingAcks();
            assertThat(pending.getRemainingUnacked(whole.getLedgerId(), whole.getEntryId())).isEqualTo(1);
            assertThat(pending.getRemainingUnacked(batch.getLedgerId(), batch.getEntryId())).isEqualTo(2);
            // Without a receipt the old command returns normally. Its entries now belong to the reconnected consumer.
            oldConsumer.messageAcked(ack).get(5, TimeUnit.SECONDS);
            assertThat(subscription.getCursor().isMessageDeleted(whole)).isFalse();
            assertThat(subscription.getCursor().getBatchPositionAckSet(batch)).isNull();
            assertThat(pending.getRemainingUnacked(whole.getLedgerId(), whole.getEntryId())).isEqualTo(1);
            assertThat(pending.getRemainingUnacked(batch.getLedgerId(), batch.getEntryId())).isEqualTo(2);

            ack.setConsumerId(newConsumer.consumerId());
            newConsumer.messageAcked(ack, true).get(5, TimeUnit.SECONDS);
            assertThat(subscription.getCursor().isMessageDeleted(whole)).isTrue();
            assertThat(subscription.getCursor().getBatchPositionAckSet(batch)).containsExactly(2L);
            assertThat(pending.contains(whole.getLedgerId(), whole.getEntryId())).isFalse();
            assertThat(pending.getRemainingUnacked(batch.getLedgerId(), batch.getEntryId())).isEqualTo(1);
        }
    }

    @Test
    public void testSeekIsByReceive() throws PulsarClientException {
        final String topicName = "persistent://prop/ns-abc/testSeekIsByReceive";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();

        String subscriptionName = "my-subscription";
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName(subscriptionName)
                .subscribe();

        List<MessageId> messageIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            MessageId msgId = producer.send(message.getBytes());
            messageIds.add(msgId);
        }

        consumer.seek(messageIds.get(5));
        Message<byte[]> message = consumer.receive();
        assertThat(message.getMessageId()).isEqualTo(messageIds.get(6));
    }

    @Test
    public void testSeekForBatch() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeekForBatch";
        String subscriptionName = "my-subscription-batch";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(100, TimeUnit.MILLISECONDS)
                .topic(topicName).create();

        List<MessageId> messageIds = new ArrayList<>();
        List<CompletableFuture<MessageId>> futureMessageIds = new ArrayList<>();

        List<String> messages = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            messages.add(message);
            CompletableFuture<MessageId> messageIdCompletableFuture = producer.sendAsync(message);
            futureMessageIds.add(messageIdCompletableFuture);
        }

        for (CompletableFuture<MessageId> futureMessageId : futureMessageIds) {
            MessageId messageId = futureMessageId.get();
            messageIds.add(messageId);
        }

        producer.close();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .startMessageIdInclusive()
                .subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);

        assertEquals(topicRef.getSubscriptions().size(), 1);

        consumer.seek(MessageId.earliest);
        Message<String> receiveBeforEarliest = consumer.receive();
        assertEquals(receiveBeforEarliest.getValue(), messages.get(0));
        consumer.seek(MessageId.latest);
        Message<String> receiveAfterLatest = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(receiveAfterLatest);

        for (MessageId messageId : messageIds) {
            consumer.seek(messageId);
            MessageId receiveId = consumer.receive().getMessageId();
            assertEquals(receiveId, messageId);
        }
    }

    @Test
    public void testSeekForBatchMessageAndSpecifiedBatchIndex() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeekForBatchMessageAndSpecifiedBatchIndex";
        String subscriptionName = "my-subscription-batch";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(true)
                .batchingMaxMessages(3)
                // set batch max publish delay big enough to make sure entry has 3 messages
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS)
                .topic(topicName).create();

        List<MessageId> messageIds = new ArrayList<>();
        List<CompletableFuture<MessageId>> futureMessageIds = new ArrayList<>();

        List<String> messages = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String message = "my-message-" + i;
            messages.add(message);
            CompletableFuture<MessageId> messageIdCompletableFuture = producer.sendAsync(message);
            futureMessageIds.add(messageIdCompletableFuture);
        }

        for (CompletableFuture<MessageId> futureMessageId : futureMessageIds) {
            MessageId messageId = futureMessageId.get();
            messageIds.add(messageId);
        }

        producer.close();

        assertTrue(messageIds.get(0) instanceof  BatchMessageIdImpl);
        assertTrue(messageIds.get(1) instanceof  BatchMessageIdImpl);
        assertTrue(messageIds.get(2) instanceof  BatchMessageIdImpl);

        BatchMessageIdImpl batchMsgId0 = (BatchMessageIdImpl) messageIds.get(0);
        BatchMessageIdImpl batchMsgId1 = (BatchMessageIdImpl) messageIds.get(1);
        BatchMessageIdImpl msgIdToSeekFirst = (BatchMessageIdImpl) messageIds.get(2);

        assertEquals(batchMsgId0.getEntryId(), batchMsgId1.getEntryId());
        assertEquals(batchMsgId1.getEntryId(), msgIdToSeekFirst.getEntryId());

        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder()
                // set start backoff interval short enough to make sure client will re-connect quickly
                .startingBackoffInterval(1, TimeUnit.MICROSECONDS)
                .serviceUrl(lookupUrl.toString())
                .build();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = newPulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .startMessageIdInclusive()
                .subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getSubscriptions().size(), 1);

        consumer.seek(msgIdToSeekFirst);
        MessageId msgId = consumer.receive().getMessageId();
        assertTrue(msgId instanceof BatchMessageIdImpl);
        BatchMessageIdImpl batchMsgId = (BatchMessageIdImpl) msgId;
        assertEquals(batchMsgId, msgIdToSeekFirst);

        consumer.seek(MessageId.earliest);
        Message<String> receiveBeforEarliest = consumer.receive();
        assertEquals(receiveBeforEarliest.getValue(), messages.get(0));
        consumer.seek(MessageId.latest);
        Message<String> receiveAfterLatest = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(receiveAfterLatest);

        for (MessageId messageId : messageIds) {
            consumer.seek(messageId);
            MessageId receiveId = consumer.receive().getMessageId();
            assertEquals(receiveId, messageId);
        }
    }

    @Test
    public void testSeekForBatchByAdmin() throws PulsarClientException, ExecutionException,
            InterruptedException, PulsarAdminException {
        final String topicName = "persistent://prop/ns-abc/testSeekForBatchByAdmin-"
                + UUID.randomUUID().toString();
        String subscriptionName = "my-subscription-batch";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(100, TimeUnit.MILLISECONDS)
                .topic(topicName).create();

        List<MessageId> messageIds = new ArrayList<>();
        List<CompletableFuture<MessageId>> futureMessageIds = new ArrayList<>();

        List<String> messages = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            messages.add(message);
            CompletableFuture<MessageId> messageIdCompletableFuture = producer.sendAsync(message);
            futureMessageIds.add(messageIdCompletableFuture);
        }

        for (CompletableFuture<MessageId> futureMessageId : futureMessageIds) {
            MessageId messageId = futureMessageId.get();
            messageIds.add(messageId);
        }

        producer.close();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .subscribe();

        admin.topics().resetCursor(topicName, subscriptionName, MessageId.earliest);

        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        Message<String> receiveBeforeEarliest = consumer.receive();
        assertEquals(receiveBeforeEarliest.getValue(), messages.get(0));

        admin.topics().resetCursor(topicName, subscriptionName, MessageId.latest);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        Message<String> receiveAfterLatest = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(receiveAfterLatest);

        admin.topics().resetCursor(topicName, subscriptionName, messageIds.get(0), true);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        Message<String> received = consumer.receive();
        assertEquals(received.getMessageId(), messageIds.get(1));

        admin.topics().resetCursor(topicName, subscriptionName, messageIds.get(0), false);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        received = consumer.receive();
        assertEquals(received.getMessageId(), messageIds.get(0));

        admin.topics().resetCursor(topicName, subscriptionName, messageIds.get(messageIds.size() - 1), true);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        received = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(received);

        admin.topics().resetCursor(topicName, subscriptionName, messageIds.get(messageIds.size() - 1), false);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        received = consumer.receive();
        assertEquals(received.getMessageId(), messageIds.get(messageIds.size() - 1));

        admin.topics().resetCursor(topicName, subscriptionName,
                new BatchMessageIdImpl(-1, -1, -1, 10), true);
        // Wait consumer reconnect
        Awaitility.await().until(consumer::isConnected);
        received = consumer.receive();
        assertEquals(received.getMessageId(), messageIds.get(0));
    }

    @Test
    public void testConcurrentResetCursor() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testConcurrentReset_" + System.currentTimeMillis();
        final String subscriptionName = "test-sub-name";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();

        admin.topics().createSubscription(topicName, subscriptionName, MessageId.earliest);

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        List<MessageId> messageIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            MessageId msgId = producer.send(message.getBytes());
            messageIds.add(msgId);
        }

        List<PulsarAdminException> exceptions = new ArrayList<>();
        class ResetCursorThread extends Thread {
            public void run() {
                try {
                    admin.topics().resetCursor(topicName, subscriptionName, messageIds.get(3));
                } catch (PulsarAdminException e) {
                    exceptions.add(e);
                }
            }
        }

        List<ResetCursorThread> resetCursorThreads = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            ResetCursorThread thread = new ResetCursorThread();
            resetCursorThreads.add(thread);
        }
        for (int i = 0; i < 4; i++) {
            resetCursorThreads.get(i).start();
        }
        for (int i = 0; i < 4; i++) {
            resetCursorThreads.get(i).join();
        }

        for (PulsarAdminException exception : exceptions) {
            log.error().exception(exception).log("Meet Exception");
            assertTrue(exception.getMessage().contains("Failed to fence subscription"));
        }
    }

    @Test
    public void testConcurrentResetCursorByTimestamp() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testConcurrentResetTimestamp_"
                + System.currentTimeMillis();
        final String subscriptionName = "test-sub-name";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();

        admin.topics().createSubscription(topicName, subscriptionName, MessageId.earliest);

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        PersistentSubscription subscription = (PersistentSubscription) topicRef.getSubscription(subscriptionName);

        ManagedCursor originalCursor = subscription.getCursor();
        ManagedCursor spyCursor = spy(originalCursor);

        Field cursorField = PersistentSubscription.class.getDeclaredField("cursor");
        cursorField.setAccessible(true);
        cursorField.set(subscription, spyCursor);

        AtomicInteger findCallCount = new AtomicInteger(0);
        doAnswer(invocation -> {
            findCallCount.incrementAndGet();
            return invocation.callRealMethod();
        }).when(spyCursor).asyncFindNewestMatching(any(), any(), any(), any(), any(), any(), anyBoolean());

        long resetTimestamp = System.currentTimeMillis();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        int resets = 4;
        CyclicBarrier barrier = new CyclicBarrier(resets);
        // A thread for each reset, since they wait for each other at the barrier
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(resets);

        for (int i = 0; i < resets; i++) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                try {
                    barrier.await();
                    admin.topics().resetCursor(topicName, subscriptionName, resetTimestamp);
                } catch (Exception e) {
                }
            }, executor);
            futures.add(future);
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        assertEquals(findCallCount.get(), 1,
                "asyncFindNewestMatching should only be called once due to subscription fencing");
    }

    @Test
    public void testSeekOnPartitionedTopic() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeekPartitions";

        admin.topics().createPartitionedTopic(topicName, 2);
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-subscription").subscribe();

        try {
            consumer.seek(MessageId.latest);
        } catch (PulsarClientException e) {
            fail("Should not have exception");
        }
    }

    @Test
    public void testSeekWithNonOwnerTopicMessage() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testNonOwnerTopicMessage";

        admin.topics().createPartitionedTopic(topicName, 2);
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-subscription").subscribe();
        assertThatThrownBy(
                // seek with a TopicMessageIdImpl that has a null topic.
                () -> consumer.seek(new TopicMessageIdImpl(null, new BatchMessageIdImpl(123L, 345L, 566, 789)))
            )
            .isInstanceOf(PulsarClientException.class)
            .hasMessage("The owner topic is null");
    }

    @Test
    public void testSeekTime() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeekTime";
        String resetTimeStr = "100s";
        long resetTimeInMillis = TimeUnit.SECONDS
                .toMillis(RelativeTimeUtil.parseRelativeTimeInSeconds(resetTimeStr));

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();

        // Disable pre-fetch in consumer to track the messages received
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-subscription").receiverQueueSize(0).subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getProducers().size(), 1);
        assertEquals(topicRef.getSubscriptions().size(), 1);
        PersistentSubscription sub = topicRef.getSubscription("my-subscription");

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        assertEquals(sub.getNumberOfEntriesInBacklog(false), 10);

        long currentTimestamp = System.currentTimeMillis();
        consumer.seek(currentTimestamp);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 0);

        // Wait for consumer to reconnect
        Awaitility.await().until(consumer::isConnected);
        consumer.seek(currentTimestamp - resetTimeInMillis);
        assertEquals(sub.getNumberOfEntriesInBacklog(false), 10);
    }

    @Test(timeOut = 30_000)
    public void testSeekByTimestamp() throws Exception {
        String topicName = "persistent://prop/ns-abc/testSeekByTimestamp";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "my-sub", MessageId.earliest);

        @Cleanup
        Producer<String> producer =
                pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create();
        for (int i = 0; i < 25; i++) {
            producer.send(("message-" + i));
            Thread.sleep(10);
        }

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).get().get();

        Map<Long, MessageId> timestampToMessageId = new HashMap<>();
        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName)
                .startMessageId(MessageId.earliest).create();
        while (reader.hasMessageAvailable()) {
           Message<String> message = reader.readNext();
              timestampToMessageId.put(message.getPublishTime(), message.getMessageId());
        }

        Assert.assertEquals(timestampToMessageId.size(), 25);

        PersistentSubscription subscription = topic.getSubscription("my-sub");
        ManagedCursor cursor = subscription.getCursor();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        long[] timestamps = timestampToMessageId.keySet().stream().mapToLong(Long::longValue).toArray();
        ArrayUtils.shuffle(timestamps);
        for (long timestamp : timestamps) {
            MessageIdImpl messageId = (MessageIdImpl) timestampToMessageId.get(timestamp);
            consumer.seek(timestamp);
            Position readPosition = cursor.getReadPosition();
            Assert.assertEquals(readPosition.getLedgerId(), messageId.getLedgerId());
            Assert.assertEquals(readPosition.getEntryId(), messageId.getEntryId());
        }
    }

    @Test(timeOut = 30_000)
    public void testSeekByTimestampWithSkipNonRecoverableData() throws Exception {
        String topicName = "persistent://prop/ns-abc/testSeekByTimestampWithSkipNonRecoverableData";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "my-sub", MessageId.earliest);

        @Cleanup
        Producer<String> producer =
            pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create();
        for (int i = 0; i < 55; i++) {
            producer.send(("message-" + i));
            Thread.sleep(10);
        }

        Map<Long, MessageIdImpl> timestampToMessageId = new HashMap<>();
        List<Long> ledgerIds = new ArrayList<>();
        @Cleanup
        Reader<String> reader =
            pulsarClient.newReader(Schema.STRING).topic(topicName).startMessageId(MessageId.earliest).create();
        while (reader.hasMessageAvailable()) {
            Message<String> message = reader.readNext();
            log.info().attr("message", message.getMessageId()).attr("publishTime", message.getPublishTime())
                    .log("message:");
            timestampToMessageId.put(message.getPublishTime(), (MessageIdImpl) message.getMessageId());
            long ledgerId = ((MessageIdImpl) message.getMessageId()).getLedgerId();
            if (!ledgerIds.contains(ledgerId)) {
                ledgerIds.add(ledgerId);
            }
        }

        Assert.assertEquals(timestampToMessageId.size(), 55);

        LinkedHashSet<Long> deletedLedgerIds = new LinkedHashSet<>();
        deletedLedgerIds.add(ledgerIds.get(0));
        deletedLedgerIds.add(ledgerIds.get(ledgerIds.size() - 1));
        int mid = ledgerIds.size() / 2;
        deletedLedgerIds.add(ledgerIds.get(mid));

        for (Long deletedLedgerId : deletedLedgerIds) {
            pulsar.getBookKeeperClient().deleteLedger(deletedLedgerId);
            log.info().attr("deleteLedger", deletedLedgerId).log("delete ledger");
        }

        admin.topics().unload(topicName);

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
            .receiverQueueSize(0)
            .topic(topicName).subscriptionName("my-sub")
            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        long[] timestamps = timestampToMessageId.keySet().stream().mapToLong(Long::longValue).toArray();
        ArraySorter.sort(timestamps);

        timestampToMessageId.values().removeIf(messageId -> deletedLedgerIds.contains(messageId.getLedgerId()));

        final int lastNonRecoverableEntryNums = 5;

        for (int i = 0; i < timestamps.length - lastNonRecoverableEntryNums; i++) {
            MessageIdImpl nextValidMessageId = timestampToMessageId.get(timestamps[i]);
            int l = i;
            while (nextValidMessageId == null) {
                nextValidMessageId = timestampToMessageId.get(timestamps[l++]);
            }

            consumer.seek(timestamps[i]);
            Message<String> receive = consumer.receive();

            MessageIdImpl msgId = (MessageIdImpl) receive.getMessageId();
            Assert.assertEquals(msgId.getLedgerId(), nextValidMessageId.getLedgerId());
            Assert.assertEquals(msgId.getEntryId(), nextValidMessageId.getEntryId());
        }

        MessageIdImpl lastMessageId = (MessageIdImpl) producer.send(("message-last"));

        for (int i = timestamps.length - lastNonRecoverableEntryNums; i < timestamps.length; i++) {
            consumer.seek(timestamps[i]);
            Message<String> receive = consumer.receive();

            MessageIdImpl msgId = (MessageIdImpl) receive.getMessageId();
            Assert.assertEquals(msgId.getLedgerId(), lastMessageId.getLedgerId());
            Assert.assertEquals(msgId.getEntryId(), lastMessageId.getEntryId());
        }
    }

    @Test(timeOut = 30_000)
    public void testSeekByTimestampWithLedgerTrim() throws Exception {
        String topicName = "persistent://prop/ns-abc/testSeekByTimestampWithLedgerTrim";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "my-sub", MessageId.earliest);

        @Cleanup
        Producer<String> producer =
                pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create();
        for (int i = 0; i < 25; i++) {
            producer.send(("message-" + i));
            Thread.sleep(10);
        }

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).get().get();
        ManagedLedger ledger = topic.getManagedLedger();
        ManagedLedgerConfig config = ledger.getConfig();
        config.setRetentionTime(0, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(0);

        Map<Long, MessageId> timestampToMessageId = new HashMap<>();
        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topicName)
                .startMessageId(MessageId.earliest).create();
        while (reader.hasMessageAvailable()) {
            Message<String> message = reader.readNext();
            timestampToMessageId.put(message.getPublishTime(), message.getMessageId());
        }

        Assert.assertEquals(timestampToMessageId.size(), 25);

        PersistentSubscription subscription = topic.getSubscription("my-sub");
        ManagedCursor cursor = subscription.getCursor();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        long[] timestamps = timestampToMessageId.keySet().stream().mapToLong(Long::longValue).toArray();
        ArrayUtils.shuffle(timestamps);
        boolean enterLedgerTrimmedBranch = false;
        for (long timestamp : timestamps) {
            MessageIdImpl messageId = (MessageIdImpl) timestampToMessageId.get(timestamp);
            consumer.seek(timestamp);
            CompletableFuture<?> trimFuture = new CompletableFuture<>();
            ledger.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.get();
            Position readPosition = cursor.getReadPosition();
            Map.Entry<Long, ManagedLedgerInfo.LedgerInfo> firstLedger =
                    ledger.getLedgersInfo().firstEntry();
            Assert.assertNotNull(firstLedger);
            if (firstLedger.getKey() > messageId.getLedgerId()) {
                Assert.assertEquals(readPosition.getLedgerId(), firstLedger.getKey());
                Assert.assertEquals(readPosition.getEntryId(), 0);
                enterLedgerTrimmedBranch = true;
            } else {
                Assert.assertEquals(readPosition.getLedgerId(), messageId.getLedgerId());
                Assert.assertEquals(readPosition.getEntryId(), messageId.getEntryId());
            }
        }
        // May have a chance to cause flaky test, because the result of `ArrayUtils.shuffle(timestamps);` is random.
        Assert.assertTrue(enterLedgerTrimmedBranch);
    }

    @Test
    public void testSeekTimeByFunction() throws Exception {
        final String topicName = "persistent://prop/ns-abc/test" + UUID.randomUUID();
        int partitionNum = 4;
        int msgNum = 20;
        admin.topics().createPartitionedTopic(topicName, partitionNum);
        creatProducerAndSendMsg(topicName, msgNum);
        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient
                .newConsumer(Schema.STRING).startMessageIdInclusive()
                .topic(topicName).subscriptionName("my-sub").subscribe();
        long now = System.currentTimeMillis();
        consumer.seek((topic) -> now);
        assertNull(consumer.receive(1, TimeUnit.SECONDS));

        consumer.seek((topic) -> {
            TopicName name = TopicName.get(topic);
            switch (name.getPartitionIndex()) {
                case 0:
                    return MessageId.latest;
                case 1:
                    return MessageId.earliest;
                case 2:
                    return now;
                case 3:
                    return now - 999999;
                default:
                    return null;
            }
        });
        int count = 0;
        while (true) {
            Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            count++;
        }
        int msgNumInPartition0 = 0;
        int msgNumInPartition1 = msgNum / partitionNum;
        int msgNumInPartition2 = 0;
        int msgNumInPartition3 = msgNum / partitionNum;

        assertEquals(count, msgNumInPartition0 + msgNumInPartition1 + msgNumInPartition2 + msgNumInPartition3);

    }

    @Test
    public void testSeekTimeOnPartitionedTopic() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testSeekTimePartitions";
        final String resetTimeStr = "100s";
        final int partitions = 2;
        long resetTimeInMillis = TimeUnit.SECONDS
                .toMillis(RelativeTimeUtil.parseRelativeTimeInSeconds(resetTimeStr));
        admin.topics().createPartitionedTopic(topicName, partitions);
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        // Disable pre-fetch in consumer to track the messages received
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-subscription").subscribe();

        List<PersistentSubscription> subs = new ArrayList<>();

        for (int i = 0; i < partitions; i++) {
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topicName + TopicName.PARTITIONED_TOPIC_SUFFIX + i).get();
            assertNotNull(topicRef);
            assertEquals(topicRef.getProducers().size(), 1);
            assertEquals(topicRef.getSubscriptions().size(), 1);
            PersistentSubscription sub = topicRef.getSubscription("my-subscription");
            assertNotNull(sub);
            subs.add(sub);
        }

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        long backlogs = 0;
        for (PersistentSubscription sub : subs) {
            backlogs += sub.getNumberOfEntriesInBacklog(false);
        }

        assertEquals(backlogs, 10);

        backlogs = 0;
        long currentTimestamp = System.currentTimeMillis();
        consumer.seek(currentTimestamp);
        for (PersistentSubscription sub : subs) {
            backlogs += sub.getNumberOfEntriesInBacklog(false);
        }
        assertEquals(backlogs, 0);

        // Wait for consumer to reconnect
        Awaitility.await().until(consumer::isConnected);
        consumer.seek(currentTimestamp - resetTimeInMillis);
        backlogs = 0;

        for (PersistentSubscription sub : subs) {
            backlogs += sub.getNumberOfEntriesInBacklog(false);
        }
        assertEquals(backlogs, 10);
    }

    @Test
    public void testShouldCloseAllConsumersForMultipleConsumerDispatcherWhenSeek() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testShouldCloseAllConsumersFor"
                + "MultipleConsumerDispatcherWhenSeek";
        // Disable pre-fetch in consumer to track the messages received
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-subscription")
                .subscribe();

        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-subscription")
                .subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);
        assertEquals(topicRef.getSubscriptions().size(), 1);
        List<Consumer> consumers = topicRef.getSubscriptions().get("my-subscription").getConsumers();
        assertEquals(consumers.size(), 2);
        Set<String> connectedSinceSet = new HashSet<>();
        for (Consumer consumer : consumers) {
            connectedSinceSet.add(consumer.getStats().getConnectedSince());
        }
        assertEquals(connectedSinceSet.size(), 2);
        consumer1.seek(MessageId.earliest);
        // Wait for consumer to reconnect
        Awaitility.await().until(consumer1::isConnected);
        Awaitility.await().until(consumer2::isConnected);

        consumers = topicRef.getSubscriptions().get("my-subscription").getConsumers();
        assertEquals(consumers.size(), 2);
        for (Consumer consumer : consumers) {
            assertFalse(connectedSinceSet.contains(consumer.getStats().getConnectedSince()));
        }
    }

    @Test
    public void testOnlyCloseActiveConsumerForSingleActiveConsumerDispatcherWhenSeek() throws Exception {
        final String topicName = "persistent://prop/ns-abc/testOnlyCloseActiveConsumer"
                + "ForSingleActiveConsumerDispatcherWhenSeek";
        var builder = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("my-subscription")
                .subscriptionType(SubscriptionType.Failover).isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        try (var standby = builder.clone().consumerName("standby").priorityLevel(1).subscribe();
             var producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create()) {
            var topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            var subscription = topic.getSubscription("my-subscription");
            Consumer retained = subscription.getConsumers().getFirst();
            MessageIdAdv originalId;
            Position position;
            try (var active = builder.clone().consumerName("active").priorityLevel(0).subscribe()) {
                var dispatcher = (AbstractDispatcherSingleActiveConsumer) subscription.getDispatcher();
                Consumer originalActive = dispatcher.getActiveConsumer();
                assertThat(originalActive.consumerName()).isEqualTo("active");
                originalId = (MessageIdAdv) producer.send("replay");
                position = PositionFactory.create(originalId.getLedgerId(), originalId.getEntryId());
                Message<String> message = active.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                active.acknowledgeAsync(message).get(10, TimeUnit.SECONDS);
                assertThat(subscription.getCursor().isMessageDeleted(position)).isTrue();

                active.seek(MessageId.earliest);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertThat(subscription.getConsumers()).hasSize(2).anyMatch(consumer -> consumer == retained)
                                .noneMatch(consumer -> consumer == originalActive));
                assertThat(subscription.getCursor().isMessageDeleted(position)).isFalse();
            }
            // Once the reconnected primary closes, the standby must ACK the replay on its original connection.
            Message<String> replay = standby.receive(10, TimeUnit.SECONDS);
            assertThat(replay).isNotNull();
            assertThat(replay.getMessageId()).isEqualTo(originalId);
            assertThat(replay.getValue()).isEqualTo("replay");
            assertThat(subscription.getConsumers()).singleElement().isSameAs(retained);
            standby.acknowledgeAsync(replay).get(10, TimeUnit.SECONDS);
            assertThat(subscription.getCursor().isMessageDeleted(position)).isTrue();
        }
    }

    @DataProvider
    public Object[][] attachDuringReset() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "attachDuringReset", timeOut = 60000)
    public void testExclusiveConsumerCanAckAfterLivenessCheckSpansSeek(boolean duringReset) throws Exception {
        String topicName = "persistent://prop/ns-abc/exclusive-liveness-check-during-seek-" + duringReset;
        try (var first = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                     .subscriptionType(SubscriptionType.Exclusive).isAckReceiptEnabled(true)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
             var client = PulsarClient.builder().serviceUrl(lookupUrl.toString()).build();
             var producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create()) {
            var topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            var subscription = topic.getSubscription("sub");
            var connection = (SeekTestServerCnx) subscription.getConsumers().getFirst().cnx();
            ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
            cursor.setThrottleMarkDelete(0);
            MessageIdAdv id = (MessageIdAdv) producer.send("replay");
            Position position = PositionFactory.create(id.getLedgerId(), id.getEntryId());
            Message<String> original = first.receive(10, TimeUnit.SECONDS);
            assertThat(original).isNotNull();
            first.acknowledgeAsync(original).get(10, TimeUnit.SECONDS);
            assertThat(subscription.getCursor().isMessageDeleted(position)).isTrue();

            // The replacement starts subscribing before the seek but joins only after the old connection is gone.
            var liveness = new CompletableFuture<Optional<Boolean>>();
            connection.livenessGate = liveness;
            var subscribing = client.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                    .subscriptionType(SubscriptionType.Exclusive).isAckReceiptEnabled(true)
                    .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribeAsync();
            try {
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> liveness.getNumberOfDependents() > 0);
                first.closeAsync().get(5, TimeUnit.SECONDS);
                if (duringReset) {
                    var write = pulsarTestContext.getMockBookKeeper().addEntryResponseGate(cursor.getCursorLedger());
                    try {
                        var reset = subscription.resetCursor(position);
                        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> write.getNumberOfDependents() > 0);
                        liveness.complete(Optional.of(false));
                        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                                .until(() -> !subscription.getConsumers().isEmpty());
                        assertThat(subscribing).isNotDone();
                        write.complete(null);
                        reset.get(10, TimeUnit.SECONDS);
                    } finally {
                        write.complete(null);
                    }
                } else {
                    subscription.resetCursor(position).get(10, TimeUnit.SECONDS);
                    assertThat(subscribing).isNotDone();
                }
                assertThat(cursor.isMessageDeleted(position)).isFalse();
            } finally {
                connection.livenessGate = null;
                liveness.complete(Optional.of(false));
            }

            try (var replacement = subscribing.get(10, TimeUnit.SECONDS)) {
                Message<String> replay = replacement.receive(10, TimeUnit.SECONDS);
                assertThat(replay).isNotNull();
                assertThat(replay.getMessageId()).isEqualTo(id);
                replacement.acknowledgeAsync(replay).get(10, TimeUnit.SECONDS);
                assertThat(subscription.getCursor().isMessageDeleted(position)).isTrue();
            }
        }
    }

    @Test
    public void testFailoverSeekWaitsForAckAlreadyRoutedToStandby() throws Exception {
        String topicName = "persistent://prop/ns-abc/seek-with-routed-standby-ack";
        try (var standby = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                     .subscriptionType(SubscriptionType.Failover).consumerName("standby").priorityLevel(1)
                     .isAckReceiptEnabled(true).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
             var primaryClient = PulsarClient.builder().serviceUrl(lookupUrl.toString()).build();
             var producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create()) {
            var topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            var subscription = topic.getSubscription("sub");
            Consumer retained = subscription.getConsumers().getFirst();
            MessageIdAdv id = (MessageIdAdv) producer.send("replay");
            Position position = PositionFactory.create(id.getLedgerId(), id.getEntryId());
            Message<String> original = standby.receive(10, TimeUnit.SECONDS);
            assertThat(original).isNotNull();
            standby.acknowledgeAsync(original).get(10, TimeUnit.SECONDS);
            assertThat(subscription.getCursor().isMessageDeleted(position)).isTrue();

            try (var primary = primaryClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                    .subscriptionType(SubscriptionType.Failover).consumerName("primary").priorityLevel(0)
                    .receiverQueueSize(0).subscribe()) {
                var dispatcher = (AbstractDispatcherSingleActiveConsumer) subscription.getDispatcher();
                assertThat(dispatcher.getActiveConsumer().consumerName()).isEqualTo(primary.getConsumerName());
                CommandAck duplicate = new CommandAck().setConsumerId(retained.consumerId())
                        .setAckType(CommandAck.AckType.Individual);
                duplicate.addMessageId().setLedgerId(id.getLedgerId()).setEntryId(id.getEntryId());
                CompletableFuture<Void> routed = new CompletableFuture<>();
                CompletableFuture<Void> release = new CompletableFuture<>();
                // The connection routed a duplicate ACK for its earlier delivery before seek refreshed its generation.
                CompletableFuture<Void> oldAck = CompletableFuture.supplyAsync(() -> {
                    routed.complete(null);
                    release.orTimeout(15, TimeUnit.SECONDS).join();
                    return retained.messageAcked(duplicate, true);
                }, retained.cnx()::execute).thenCompose(Function.identity());
                long generation = subscription.getPendingAckHandle().getOrdinaryAckGeneration();
                CompletableFuture<Void> seek;
                try {
                    routed.get(5, TimeUnit.SECONDS);
                    seek = subscription.resetCursor(position);
                    Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() ->
                            subscription.getPendingAckHandle().getOrdinaryAckGeneration() != generation);
                    assertThat(subscription.getCursor().isMessageDeleted(position)).isFalse();
                    assertThat(seek).isNotDone();
                } finally {
                    release.complete(null);
                }
                assertThatThrownBy(() -> oldAck.get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(CursorResetInProgressException.class);
                seek.get(10, TimeUnit.SECONDS);
                assertThat(subscription.getCursor().isMessageDeleted(position)).isFalse();
                assertThat(subscription.getConsumers()).anyMatch(consumer -> consumer == retained);
            }
        }
    }

    @Test
    public void testFailoverSeekPausesDeliveryUntilRetainedConsumersAreRefreshed() throws Exception {
        String topicName = "persistent://prop/ns-abc/seek-with-retained-consumer-refresh";
        var builder = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Failover).isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        try (var standby = builder.clone().consumerName("standby").priorityLevel(1).subscribe();
             var departing = builder.clone().consumerName("departing").priorityLevel(2).subscribe();
             var slowClient = PulsarClient.builder().serviceUrl(lookupUrl.toString()).build();
             var slow = slowClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                     .subscriptionType(SubscriptionType.Failover).consumerName("slow").priorityLevel(3).subscribe();
             // Closing a reconnecting primary can close its channel. Keep the standby ACK receipt independent.
             var primaryClient = PulsarClient.builder().serviceUrl(lookupUrl.toString()).build();
             var primary = primaryClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName("sub")
                     .subscriptionType(SubscriptionType.Failover).consumerName("primary").priorityLevel(0)
                     .receiverQueueSize(0).subscribe();
             var producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).enableBatching(false).create()) {
            var topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            var subscription = topic.getSubscription("sub");
            var cursor = (ManagedCursorImpl) subscription.getCursor();
            var dispatcher = (AbstractDispatcherSingleActiveConsumer) subscription.getDispatcher();
            Consumer retained = subscription.getConsumers().stream()
                    .filter(consumer -> consumer.consumerName().equals(standby.getConsumerName()))
                    .findFirst().orElseThrow();
            Consumer slowConsumer = subscription.getConsumers().stream()
                    .filter(consumer -> consumer.consumerName().equals(slow.getConsumerName()))
                    .findFirst().orElseThrow();
            assertThat(slowConsumer.cnx()).isNotSameAs(retained.cnx());
            assertThat(dispatcher.getActiveConsumer().consumerName()).isEqualTo(primary.getConsumerName());
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> retained.getAvailablePermits() > 0);

            MessageIdAdv id = (MessageIdAdv) producer.send("replay");
            Position position = PositionFactory.create(id.getLedgerId(), id.getEntryId());
            cursor.markDelete(position);
            long generation = subscription.getPendingAckHandle().getOrdinaryAckGeneration();
            CompletableFuture<Void> release = new CompletableFuture<>();
            ((SeekTestServerCnx) slowConsumer.cnx()).executeGate = release;
            CompletableFuture<Void> seek;
            try {
                seek = subscription.resetCursor(position);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() ->
                        subscription.getPendingAckHandle().getOrdinaryAckGeneration() != generation
                                && release.getNumberOfDependents() > 0);
                assertThat(seek).isNotDone();
                assertThat(cursor.isMessageDeleted(position)).isFalse();

                primary.close();
                // Removing a standby triggers selection after seek disconnects the old primary.
                departing.close();
                assertThat(dispatcher.getActiveConsumer()).isSameAs(retained);
                assertThat(retained.getAvailablePermits()).isPositive();
                assertThat(cursor.getPendingReadOpsCount()).isZero();
                assertThat(cursor.getReadPosition()).isEqualTo(position);
            } finally {
                release.complete(null);
            }
            seek.get(10, TimeUnit.SECONDS);

            Message<String> replay = standby.receive(10, TimeUnit.SECONDS);
            assertThat(replay).isNotNull();
            assertThat(replay.getMessageId()).isEqualTo(id);
            standby.acknowledgeAsync(replay).get(10, TimeUnit.SECONDS);
            assertThat(cursor.isMessageDeleted(position)).isTrue();
        }
    }

    @Test
    public void testSeekByFunction() throws Exception {
        final String topicName = "persistent://prop/ns-abc/test" + UUID.randomUUID();
        int partitionNum = 4;
        int msgNum = 160;
        admin.topics().createPartitionedTopic(topicName, partitionNum);
        creatProducerAndSendMsg(topicName, msgNum);
        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient
                .newConsumer(Schema.STRING).startMessageIdInclusive()
                .topic(topicName).subscriptionName("my-sub").subscribe();

        TopicName partitionedTopic = TopicName.get(topicName);
        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .startMessageId(MessageId.earliest)
                .topic(partitionedTopic.getPartition(0).toString()).create();
        List<MessageId> list = new ArrayList<>();
        while (reader.hasMessageAvailable()) {
            list.add(reader.readNext().getMessageId());
        }
        // get middle msg from partition-0
        MessageId middleMsgIdInPartition0 = list.get(list.size() / 2);
        List<MessageId> msgNotIn = list.subList(0, list.size() / 2 - 1);
        // get last msg from partition-1
        MessageId lastMsgInPartition1 = admin.topics().getLastMessageId(partitionedTopic.getPartition(1).toString());
        reader.close();
        reader = pulsarClient.newReader(Schema.STRING)
                .startMessageId(MessageId.earliest)
                .topic(partitionedTopic.getPartition(2).toString()).create();
        // get first msg from partition-2
        MessageId firstMsgInPartition2 = reader.readNext().getMessageId();

        consumer.seek((topic) -> {
            int index = TopicName.get(topic).getPartitionIndex();
            if (index == 0) {
                return middleMsgIdInPartition0;
            } else if (index == 1) {
                return lastMsgInPartition1;
            } else if (index == 2) {
                return firstMsgInPartition2;
            }
            return null;
        });
        Set<MessageId> received = new HashSet<>();
        while (true) {
            Message<String> message = consumer.receive(2, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            received.add(message.getMessageId());
        }
        int msgNumFromPartition1 = list.size() / 2;
        int msgNumFromPartition2 = 1;
        int msgNumFromPartition3 = msgNum / partitionNum;
        assertEquals(received.size(), msgNumFromPartition1 + msgNumFromPartition2 + msgNumFromPartition3);
        assertTrue(received.contains(middleMsgIdInPartition0));
        assertTrue(received.contains(lastMsgInPartition1));
        assertTrue(received.contains(firstMsgInPartition2));
        for (MessageId messageId : msgNotIn) {
            assertFalse(received.contains(messageId));
        }
    }

    private List<MessageId> creatProducerAndSendMsg(String topic, int msgNum) throws Exception {
        List<MessageId> messageIds = new ArrayList<>();
        @Cleanup
        Producer<String> producer = pulsarClient
                .newProducer(Schema.STRING)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.RoundRobinPartition)
                .topic(topic).create();
        for (int i = 0; i < msgNum; i++) {
            messageIds.add(producer.send("msg" + i));
        }
        return messageIds;
    }

    @Test
    public void testSeekByFunctionAndMultiTopic() throws Exception {
        final String topicName = "persistent://prop/ns-abc/test" + UUID.randomUUID();
        final String topicName2 = "persistent://prop/ns-abc/test" + UUID.randomUUID();
        int partitionNum = 3;
        int msgNum = 15;
        admin.topics().createPartitionedTopic(topicName, partitionNum);
        admin.topics().createPartitionedTopic(topicName2, partitionNum);
        creatProducerAndSendMsg(topicName, msgNum);
        creatProducerAndSendMsg(topicName2, msgNum);
        TopicName topic = TopicName.get(topicName);
        TopicName topic2 = TopicName.get(topicName2);
        MessageId msgIdInTopic1Partition0 = admin.topics().getLastMessageId(topic.getPartition(0).toString());
        MessageId msgIdInTopic1Partition2 = admin.topics().getLastMessageId(topic.getPartition(2).toString());
        MessageId msgIdInTopic2Partition0 = admin.topics().getLastMessageId(topic2.getPartition(0).toString());
        MessageId msgIdInTopic2Partition2 = admin.topics().getLastMessageId(topic2.getPartition(2).toString());

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = pulsarClient
                .newConsumer(Schema.STRING).startMessageIdInclusive()
                .topics(Arrays.asList(topicName, topicName2)).subscriptionName("my-sub").subscribe();
        consumer.seek((partitionedTopic) -> {
            if (partitionedTopic.equals(topic.getPartition(0).toString())) {
                return msgIdInTopic1Partition0;
            }
            if (partitionedTopic.equals(topic.getPartition(2).toString())) {
                return msgIdInTopic1Partition2;
            }
            if (partitionedTopic.equals(topic2.getPartition(0).toString())) {
                return msgIdInTopic2Partition0;
            }
            if (partitionedTopic.equals(topic2.getPartition(2).toString())) {
                return msgIdInTopic2Partition2;
            }
            return MessageId.earliest;
        });
        int count = 0;
        while (true) {
            Message message = consumer.receive(2, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            count++;
        }
        int msgInTopic1Partition0 = 1;
        int msgInTopic1Partition1 = msgNum / partitionNum;
        int msgInTopic1Partition2 = 1;
        assertEquals(count, (msgInTopic1Partition0 + msgInTopic1Partition1 + msgInTopic1Partition2) * 2);
    }

    @Test
    public void testSeekWillNotEncounteredFencedError() throws Exception {
        String topicName = "persistent://prop/ns-abc/my-topic2";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topicPolicies().setRetention(topicName, new RetentionPolicies(3600, -1));
        // Create a pulsar client with a subscription fenced counter.
        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl(lookupUrl.toString());
        AtomicInteger receivedFencedErrorCounter = new AtomicInteger();
        // Count switch: Default off, turn on again before seek starts.
        final AtomicBoolean countAfterSeek = new AtomicBoolean(false);
        @Cleanup
        PulsarClient client = InjectedClientCnxClientBuilder.create(clientBuilder, (conf, eventLoopGroup) ->
                new ClientCnx(InstrumentProvider.NOOP, conf, eventLoopGroup) {
                    protected void handleError(CommandError error) {
                        if (error.getMessage() != null && error.getMessage().contains("Subscription is fenced")
                                && countAfterSeek.get()) {
                            receivedFencedErrorCounter.incrementAndGet();
                        }
                        super.handleError(error);
                    }
                });

        // publish some messages.
        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer = client.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName("s1")
                .subscribe();

        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING)
                .topic(topicName).create();
        MessageIdImpl msgId1 = (MessageIdImpl) producer.send("0");
        for (int i = 1; i < 11; i++) {
            admin.topics().unload(topicName);
            producer.send(i + "");
        }

        // Inject a delay for reset-cursor, without holding up the other ZooKeeper operations: the broker's session
        // watcher would report the connection as lost, and the topic couldn't be deleted until its next check.
        mockZooKeeper.delayMulti(3000, (op, path) -> {
            if (path.equals("/managed-ledgers/prop/ns-abc/persistent/my-topic2/s1")) {
                return op.toString().equalsIgnoreCase("SET");
            }
            return false;
        });

        // Verify: consumer will not receive "subscription fenced" error after a seek.
        for (int i = 1; i < 11; i++) {
            Message<String> msg = consumer.receive(2, TimeUnit.SECONDS);
            assertNotNull(msg);
            consumer.acknowledge(msg);
        }
        countAfterSeek.set(true);
        consumer.seek(msgId1);
        Awaitility.await().untilAsserted(() -> assertTrue(consumer.isConnected()));
        assertEquals(receivedFencedErrorCounter.get(), 0);

        // cleanup.
        producer.close();
        consumer.close();
        client.close();
        admin.topics().delete(topicName);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExceptionBySeekFunction() throws Exception {
        final String topicName = "persistent://prop/ns-abc/test" + UUID.randomUUID();
        creatProducerAndSendMsg(topicName, 10);
        @Cleanup
        org.apache.pulsar.client.api.Consumer consumer = pulsarClient
                .newConsumer()
                .topic(topicName).subscriptionName("my-sub").subscribe();
        try {
            consumer.seek((Function<String, MessageId>) null);
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException);
            assertTrue(e.getMessage().contains("Function must be set"));
        }
        assertNull(consumer.seekAsync((topic)-> null).get());
        try {
            assertNull(consumer.seekAsync((topic)-> new Object()).get());
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof PulsarClientException);
            assertTrue(e.getCause().getMessage().contains("Only support seek by messageId or timestamp"));
        }
    }

    /**
     * Seeking exclusively to a messageId re-dispatches that boundary message, which the consumer
     * filters out instead of delivering. The dropped message's flow-control permit must still be
     * returned; otherwise, with receiverQueueSize=1, the single leaked permit exhausts the budget and
     * the consumer stalls right after the seek, never delivering the message after the seek target.
     */
    @Test
    public void testSeekBoundaryDropDoesNotLeakPermit() throws Exception {
        final String topicName = "persistent://prop/ns-abc/seekBoundaryPermitLeak";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false).create();

        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ids.add(producer.send(("seek-msg-" + i).getBytes()));
        }

        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("my-sub")
                .receiverQueueSize(1)   // tiny budget: a single leaked permit stalls the consumer
                .subscribe();

        // Seek exclusively to index 1. The boundary message (index 1) is filtered; the messages
        // after it (index 2, 3, 4) must still be deliverable.
        consumer.seek(ids.get(1));

        Message<byte[]> msg = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(msg, "consumer stalled after seek: the boundary-message drop leaked its permit "
                + "and the receiverQueueSize=1 budget was exhausted");
        assertEquals(msg.getValue(), "seek-msg-2".getBytes());
        consumer.acknowledge(msg);
    }

    /**
     * The chunked variant of {@link #testSeekBoundaryDropDoesNotLeakPermit}: the boundary message
     * dropped on seek is a chunked message. The ConsumerImpl drop block credits the non-last chunks
     * at arrival and must repay the last chunk's permit when the assembled message is filtered;
     * otherwise, with receiverQueueSize=1, the consumer stalls and the next chunked message is never
     * delivered.
     */
    @Test
    public void testSeekBoundaryDropDoesNotLeakPermitForChunkedMessage() throws Exception {
        final String topicName = "persistent://prop/ns-abc/seekBoundaryPermitLeakChunked";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .enableChunking(true)
                .chunkMaxMessageSize(100)   // force multi-chunk from a modest payload
                .create();

        // Each message is ~3 chunks at chunkMaxMessageSize=100.
        byte[] payload = new byte[250];
        Arrays.fill(payload, (byte) 'x');
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(producer.send(payload));
        }

        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("my-sub")
                .receiverQueueSize(1)
                .subscribe();

        // Seek exclusively to the first chunked message; it is filtered as the boundary. The chunked
        // message after it must still be delivered.
        consumer.seek(ids.get(0));

        Message<byte[]> msg = consumer.receive(15, TimeUnit.SECONDS);
        assertNotNull(msg, "consumer stalled after seek: dropping the chunked boundary message leaked "
                + "a flow-control permit and the receiverQueueSize=1 budget was exhausted");
        assertEquals(msg.getMessageId(), ids.get(1));
        consumer.acknowledge(msg);
    }

    /**
     * Seeking to a batch message id makes the broker redeliver that entry with only the not-yet-acked
     * batch indexes, and it charges the consumer one permit per such index (not per message in the
     * batch). If the consumer then drops the entry (here an undecryptable batch consumed with
     * ConsumerCryptoFailureAction.CONSUME), it must refund exactly the permits that were charged.
     */
    @Test
    public void testSeekBoundaryDropRefundsOnlyChargedPermitsForPartiallyAckedBatch() throws Exception {
        final String topicName = "persistent://prop/ns-abc/seekBoundaryPermitPartialAckSet";
        final String subName = "my-sub";
        final int batchSize = 10;
        final int seekBatchIndex = 7;       // broker redelivers indexes 7..9 -> charges 3 of 10 permits
        final int receiverQueueSize = 8;    // refund flush threshold is 4: a full 10 refund would flush

        class TestKeyReader implements CryptoKeyReader {
            private EncryptionKeyInfo read(String prefix, String keyName) {
                try {
                    EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();
                    keyInfo.setKey(Files.readAllBytes(Paths.get("./src/test/resources/certificate/" + prefix
                            + keyName)));
                    keyInfo.setMetadata(new HashMap<>());
                    return keyInfo;
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            }

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                return read("public-key.", keyName);
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                return read("private-key.", keyName);
            }
        }

        // No key reader on the consumer + CONSUME: the encrypted batch is delivered undecryptable and
        // is never expanded into individual messages.
        @Cleanup
        org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .receiverQueueSize(receiverQueueSize)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .addEncryptionKey("client-rsa.pem")
                .cryptoKeyReader(new TestKeyReader())
                .enableBatching(true)
                .batchingMaxMessages(batchSize)
                // long delay so that all messages end up in a single entry
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS)
                .create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        for (int i = 0; i < batchSize; i++) {
            futures.add(producer.sendAsync(("batch-msg-" + i).getBytes()));
        }
        List<MessageId> ids = new ArrayList<>();
        for (CompletableFuture<MessageId> future : futures) {
            ids.add(future.get());
        }
        assertTrue(ids.get(seekBatchIndex) instanceof BatchMessageIdImpl);
        BatchMessageIdImpl producedId = (BatchMessageIdImpl) ids.get(seekBatchIndex);
        assertEquals(producedId.getBatchIndex(), seekBatchIndex);
        // Ids returned by the producer do not carry the batch size, but the seek's ackSet is built from
        // it, so supply it explicitly.
        BatchMessageIdImpl seekId = new BatchMessageIdImpl(producedId.getLedgerId(), producedId.getEntryId(),
                producedId.getPartitionIndex(), seekBatchIndex, batchSize, null);

        // Consume the initial dispatch of the undecryptable batch.
        assertNotNull(consumer.receive(10, TimeUnit.SECONDS));

        // Exclusive seek into the batch: the broker redelivers the entry with ackSet = indexes 7..9
        // and the client drops it as the seek boundary.
        consumer.seek(seekId);
        Awaitility.await().until(consumer::isConnected);

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription sub = topicRef.getSubscription(subName);
        // The (reconnected) broker-side consumer has dispatched the redelivered entry.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertFalse(sub.getConsumers().isEmpty());
            assertTrue(sub.getConsumers().get(0).getMsgOutCounter() > 0);
        });

        // Nothing is queued for the application, so every permit must be accounted for: those the broker
        // still holds plus those the client has refunded but not yet flushed. A missing refund leaves the
        // total below receiverQueueSize (budget leaked); an over-refund pushes it above (over-credit).
        ConsumerImpl<byte[]> consumerImpl = (ConsumerImpl<byte[]>) consumer;
        Awaitility.await().during(2, TimeUnit.SECONDS).atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            int brokerPermits = sub.getConsumers().get(0).getAvailablePermits();
            int clientUnflushed = consumerImpl.getAvailablePermits();
            assertEquals(brokerPermits + clientUnflushed, receiverQueueSize,
                    "permit accounting is off after dropping a partially-acked batch (broker permits "
                            + brokerPermits + ", client unflushed " + clientUnflushed + ")");
        });
    }
}
