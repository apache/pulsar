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

import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.returnsSecondArg;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.PartitionedTopicStats;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
@CustomLog
public class MessageRedeliveryTest extends SharedPulsarBaseTest {

    private int managedLedgerMaxEntriesPerLedger;
    private int managedLedgerMinLedgerRolloverTimeMinutes;

    @Override
    protected boolean checkClientHandlesClosed() {
        return true;
    }

    @BeforeMethod
    public void saveConfiguration() {
        managedLedgerMaxEntriesPerLedger = getConfig().getManagedLedgerMaxEntriesPerLedger();
        managedLedgerMinLedgerRolloverTimeMinutes = getConfig().getManagedLedgerMinLedgerRolloverTimeMinutes();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreConfiguration() {
        // testRedelivery changes them; the shared broker reads them when a topic loads
        getConfig().setManagedLedgerMaxEntriesPerLedger(managedLedgerMaxEntriesPerLedger);
        getConfig().setManagedLedgerMinLedgerRolloverTimeMinutes(managedLedgerMinLedgerRolloverTimeMinutes);
    }

    @DataProvider(name = "useOpenRangeSet")
    public static Object[][] useOpenRangeSet() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    /**
     * It tests that ManagedCursor tracks individually deleted messages and markDeletePosition correctly with different
     * range-set implementation and re-delivers messages as expected.
     *
     * @param useOpenRangeSet
     * @throws Exception
     */
    @Test(dataProvider = "useOpenRangeSet", timeOut = 30000)
    public void testRedelivery(boolean useOpenRangeSet) throws Exception {

        getConfig().setManagedLedgerMaxEntriesPerLedger(5);
        getConfig().setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        @Cleanup("shutdownNow")
        final ScheduledExecutorService executor = Executors.newScheduledThreadPool(20,
                new DefaultThreadFactory("pulsar"));
        final String ns1 = getNamespace();
        final String subName = "my-subscriber-name";
        final int numMessages = 50;

        final String topic1 = "persistent://" + ns1 + "/my-topic";

        ConsumerImpl<byte[]> consumer1 = (ConsumerImpl<byte[]>) pulsarClient.newConsumer().topic(topic1)
                .subscriptionName(subName).subscriptionType(SubscriptionType.Shared).receiverQueueSize(10)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
        ConsumerImpl<byte[]> consumer2 = (ConsumerImpl<byte[]>) pulsarClient.newConsumer().topic(topic1)
                .subscriptionName(subName).subscriptionType(SubscriptionType.Shared).receiverQueueSize(10)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) pulsarClient.newProducer().topic(topic1).create();

        for (int i = 0; i < numMessages; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        CountDownLatch latch = new CountDownLatch(numMessages);
        AtomicBoolean consume1 = new AtomicBoolean(true);
        AtomicBoolean consume2 = new AtomicBoolean(true);
        Set<String> ackedMessages = Sets.newConcurrentHashSet();
        AtomicInteger counter = new AtomicInteger(0);

        // (1) ack alternate message from consumer-1 which creates ack-hole.
        executor.submit(() -> {
            while (true) {
                try {
                    Message<byte[]> msg = consumer1.receive(1000, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        if (counter.getAndIncrement() % 2 == 0) {
                            try {
                                consumer1.acknowledge(msg);
                                // ack alternate messages
                                ackedMessages.add(new String(msg.getData()));
                            } catch (PulsarClientException e1) {
                                log.warn().exceptionMessage(e1).log("Failed to ack message");
                            }
                        }
                    } else {
                        break;
                    }
                } catch (PulsarClientException e2) {
                    // Ok
                    break;
                }
                latch.countDown();
            }
        });

        // (2) ack all the consumed messages from consumer-2
        executor.submit(() -> {
            while (consume2.get()) {
                try {
                    Message<byte[]> msg = consumer2.receive(1000, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        consumer2.acknowledge(msg);
                        // ack alternate messages
                        ackedMessages.add(new String(msg.getData()));
                    } else {
                        break;
                    }
                } catch (PulsarClientException e2) {
                    // Ok
                    break;
                }
                latch.countDown();
            }
        });

        latch.await(10000, TimeUnit.MILLISECONDS);
        consume1.set(false);

        // (3) sleep so, consumer2 should timeout on it's pending read operation and not consume more messages
        Thread.sleep(1000);

        // (4) here we consume all messages but consumer1 only acked alternate messages.
        assertNotEquals(ackedMessages.size(), numMessages);

        PersistentTopic pTopic = (PersistentTopic) getTopicIfExists(topic1).get().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) pTopic.getManagedLedger();
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.getCursors().iterator().next();

        // (5) now, close consumer1 and let broker deliver consumer1's unack messages to consumer2
        consumer1.close();

        // (6) broker should redeliver all unack messages of consumer-1 and consumer-2 should ack all of them
        CountDownLatch latch2 = new CountDownLatch(1);
        executor.submit(() -> {
            while (true) {
                try {
                    Message<byte[]> msg = consumer2.receive(1000, TimeUnit.MILLISECONDS);
                    if (msg != null) {
                        consumer2.acknowledge(msg);
                        // ack alternate messages
                        ackedMessages.add(new String(msg.getData()));
                    } else {
                        break;
                    }
                } catch (PulsarClientException e2) {
                    // Ok
                    break;
                }
                if (ackedMessages.size() == numMessages) {
                    latch2.countDown();
                }
            }

        });

        latch2.await(20000, TimeUnit.MILLISECONDS);

        consumer2.close();

        assertEquals(ackedMessages.size(), numMessages);

        // (7) acked message set should be empty
        assertEquals(cursor.getIndividuallyDeletedMessagesSet().size(), 0);

        // markDelete position should be one position behind read position
        assertEquals(cursor.getReadPosition(), cursor.getMarkDeletedPosition().getNext());

        producer.close();
        consumer2.close();


    }

    @Test
    public void testDoNotRedeliveryMarkDeleteMessages() throws PulsarClientException, PulsarAdminException {
        final String topic = getNamespace() + "/testDoNotRedeliveryMarkDeleteMessages";
        final String subName = "my-sub";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .ackTimeoutTickTime(100, TimeUnit.MILLISECONDS)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(false)
                .create();

        producer.send("Pulsar".getBytes());

        for (int i = 0; i < 2; i++) {
            Message message = consumer.receive();
            assertNotNull(message);
        }

        admin.topics().skipAllMessages(topic, subName);

        Message message = null;

        try {
            message = consumer.receive(2, TimeUnit.SECONDS);
        } catch (Exception ignore) {
        }

        assertNull(message);
    }

    @Test(dataProvider = "enableBatch")
    public void testRedeliveryAddEpoch(boolean enableBatch) throws Exception{
        final String topic = getNamespace() + "/testRedeliveryAddEpoch";
        final String subName = "my-sub";
        // a client of its own: the test closes its consumer's connection
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        ConsumerImpl<String> consumer = ((ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe());

        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatch)
                .create();

        String test1 = "Pulsar1";
        String test2 = "Pulsar2";
        String test3 = "Pulsar3";

        consumer.setConsumerEpoch(1);
        int permits = consumer.getAvailablePermits();
        producer.send(test1);
        waitForDroppedMessage(consumer, permits);
        Message<String> message = consumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(message);
        consumer.redeliverUnacknowledgedMessages();
        message = consumer.receive(3, TimeUnit.SECONDS);
        assertNotNull(message);
        consumer.acknowledgeCumulativeAsync(message).get();
        assertEquals(message.getValue(), test1);

        consumer.setConsumerEpoch(3);

        permits = consumer.getAvailablePermits();
        producer.send(test2);
        waitForDroppedMessage(consumer, permits);
        message = consumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(message);

        consumer.redeliverUnacknowledgedMessages();
        message = consumer.receive(3, TimeUnit.SECONDS);
        consumer.acknowledgeCumulativeAsync(message).get();
        consumer.redeliverUnacknowledgedMessages();
        assertNotNull(message);
        assertEquals(message.getValue(), test2);

        consumer.setConsumerEpoch(6);
        permits = consumer.getAvailablePermits();
        producer.send(test3);
        waitForDroppedMessage(consumer, permits);
        message = consumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(message);

        ConnectionHandler connectionHandler = consumer.getConnectionHandler();

        connectionHandler.cnx().channel().close();

        consumer.grabCnx();
        message = consumer.receive(3, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getValue(), test3);
    }

    @Test(dataProvider = "enableBatch")
    public void testRedeliveryAddEpochAndPermits(boolean enableBatch) throws Exception {
        final String topic = getNamespace() + "/testRedeliveryAddEpochAndPermits";
        final String subName = "my-sub";
        // set receive queue size is 4, and first send 4 messages,
        // then call redeliver messages, assert receive msg num.
        int receiveQueueSize = 4;

        @Cleanup
        ConsumerImpl<String> consumer = ((ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .receiverQueueSize(receiveQueueSize)
                .autoScaledReceiverQueueSizeEnabled(false)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe());

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatch)
                .create();

        consumer.setConsumerEpoch(1);
        for (int i = 0; i < receiveQueueSize; i++) {
            producer.send("pulsar" + i);
        }
        assertNull(consumer.receive(1, TimeUnit.SECONDS));

        consumer.redeliverUnacknowledgedMessages();
        for (int i = 0; i < receiveQueueSize; i++) {
            Message<String> msg = consumer.receive();
            assertEquals("pulsar" + i, msg.getValue());
        }
    }

    @Test(dataProvider = "enableBatch")
    public void testBatchReceiveRedeliveryAddEpoch(boolean enableBatch) throws Exception{
        final String topic = getNamespace() + "/testBatchReceiveRedeliveryAddEpoch";
        final String subName = "my-sub";
        // a client of its own: the test closes its consumer's connection
        @Cleanup
        PulsarClient client = newPulsarClient();

        @Cleanup
        ConsumerImpl<String> consumer = ((ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .batchReceivePolicy(BatchReceivePolicy.builder()
                        .maxNumMessages(1)
                        .timeout(1000, TimeUnit.MILLISECONDS)
                        .build())
                .subscriptionType(SubscriptionType.Failover)
                .subscribe());

        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatch)
                .create();

        String test1 = "Pulsar1";
        String test2 = "Pulsar2";
        String test3 = "Pulsar3";

        consumer.setConsumerEpoch(1);
        producer.send(test1);

        Messages<String> messages;
        Message<String> message;

        messages = consumer.batchReceive();
        assertEquals(messages.size(), 0);
        consumer.redeliverUnacknowledgedMessages();
        messages = consumer.batchReceive();
        assertEquals(messages.size(), 1);
        message = messages.iterator().next();
        consumer.acknowledgeCumulativeAsync(message).get();
        assertEquals(message.getValue(), test1);

        consumer.setConsumerEpoch(3);
        producer.send(test2);
        messages = consumer.batchReceive();
        assertEquals(messages.size(), 0);
        consumer.redeliverUnacknowledgedMessages();
        messages = consumer.batchReceive();
        assertEquals(messages.size(), 1);
        message = messages.iterator().next();
        assertEquals(message.getValue(), test2);
        consumer.acknowledgeCumulativeAsync(message).get();

        consumer.setConsumerEpoch(6);
        producer.send(test3);
        messages = consumer.batchReceive();
        assertEquals(messages.size(), 0);

        ConnectionHandler connectionHandler = consumer.getConnectionHandler();
        connectionHandler.cnx().channel().close();

        consumer.grabCnx();
        messages = consumer.batchReceive();
        assertEquals(messages.size(), 1);
        message = messages.iterator().next();
        assertEquals(message.getValue(), test3);
    }

    @DataProvider(name = "enableBatch")
    public static Object[][] enableBatch() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }


    @Test(dataProvider = "enableBatch")
    public void testMultiConsumerRedeliveryAddEpoch(boolean enableBatch) throws Exception{
        final String topic = getNamespace() + "/testMultiConsumerRedeliveryAddEpoch";
        final String subName = "my-sub";
        admin.topics().createPartitionedTopic(topic, 5);
        final int messageNumber = 50;
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatch)
                .create();

        for (int i = 0; i < messageNumber; i++) {
            producer.send("" + i);
        }

        for (int i = 0; i < messageNumber; i++) {
            consumer.receive();
        }

        // redeliverUnacknowledgedMessages once
        consumer.redeliverUnacknowledgedMessages();

        Message<String> message;
        for (int i = 0; i < messageNumber; i++) {
            message = consumer.receive();
            // message consumer epoch is 1
            assertEquals((((MessageImpl) ((TopicMessageImpl) message).getMessage())).getConsumerEpoch(), 1);
        }

        // can't receive message again
        waitForDispatched(topic, subName, 2);
        message = consumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(message);

        // redeliverUnacknowledgedMessages twice
        consumer.redeliverUnacknowledgedMessages();

        for (int i = 0; i < messageNumber; i++) {
            message = consumer.receive();
            // message consumer epoch is 2
            assertEquals((((MessageImpl) ((TopicMessageImpl) message).getMessage())).getConsumerEpoch(), 2);
        }

        // can't receive message again
        waitForDispatched(topic, subName, 3);
        message = consumer.receive(200, TimeUnit.MILLISECONDS);
        assertNull(message);
    }

    @DataProvider
    public Object[][] listenerSubscriptionTypes() {
        return new Object[][] {
                {SubscriptionType.Exclusive, 1L},
                {SubscriptionType.Failover, 1L},
                {SubscriptionType.Shared, DEFAULT_CONSUMER_EPOCH},
                {SubscriptionType.Key_Shared, DEFAULT_CONSUMER_EPOCH}
        };
    }

    @Test(dataProvider = "listenerSubscriptionTypes", timeOut = 30000)
    public void testZeroQueueListenerAfterRedelivery(SubscriptionType type, long expectedEpoch) throws Exception {
        checkZeroQueueListenerAfterRedelivery(type, expectedEpoch, false);
    }

    @Test(timeOut = 30000)
    public void testZeroQueueListenerAfterRedeliveryAndReconnect() throws Exception {
        checkZeroQueueListenerAfterRedelivery(SubscriptionType.Exclusive, 1L, true);
    }

    @SuppressWarnings("unchecked")
    private void checkZeroQueueListenerAfterRedelivery(SubscriptionType type, long expectedEpoch, boolean reconnect)
            throws Exception {
        String topic = newTopicName();
        CompletableFuture<MessageImpl<String>> arrival = new CompletableFuture<>();
        ConsumerInterceptor<String> interceptor = mock(ConsumerInterceptor.class);
        when(interceptor.onArrival(any(), any())).thenAnswer(invocation -> {
            MessageImpl<String> message = invocation.getArgument(1);
            arrival.complete(message);
            return message;
        });
        when(interceptor.beforeConsume(any(), any())).thenAnswer(returnsSecondArg());
        LinkedBlockingQueue<Long> epochs = new LinkedBlockingQueue<>();
        try (ConsumerImpl<String> consumer = (ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING)
                     .topic(topic).subscriptionName("sub").subscriptionType(type).receiverQueueSize(0)
                     .poolMessages(true).intercept(interceptor).ackTimeout(1, TimeUnit.MINUTES)
                     .messageListener((c, msg) -> {
                         epochs.add(((MessageImpl<?>) msg).getConsumerEpoch());
                         msg.release();
                     }).subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                     .enableBatching(false).create()) {
            // Wait for the internal executor to submit the listener, but keep the listener thread busy.
            CompletableFuture<Void> resumeListener = new CompletableFuture<>();
            consumer.externalPinnedExecutor.get().execute(resumeListener::join);
            try {
                producer.send("first");
                MessageImpl<String> message = arrival.get(10, TimeUnit.SECONDS);
                consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
                @Cleanup("release") ByteBuf payload = message.getDataBuffer().retain();
                consumer.pause();
                consumer.redeliverUnacknowledgedMessages();
                if (reconnect) {
                    long connectionEpoch = consumer.getConnectionHandler().getEpoch();
                    admin.topics().unload(topic);
                    Awaitility.await().until(() -> consumer.getConnectionHandler().getEpoch() > connectionEpoch
                            && consumer.isConnected());
                }
                resumeListener.complete(null);
                consumer.externalPinnedExecutor.get().submit(() -> { }).get(10, TimeUnit.SECONDS);
                if (expectedEpoch != DEFAULT_CONSUMER_EPOCH) {
                    assertThat(epochs).isEmpty();
                    assertThat(consumer.getStats().getNumMsgsReceived()).isZero();
                    assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
                } else {
                    assertThat(epochs.poll()).isEqualTo(DEFAULT_CONSUMER_EPOCH);
                }
                assertThat(payload.refCnt()).isOne();
                assertThat(consumer.getAvailablePermits()).isOne();
            } finally {
                resumeListener.complete(null);
            }
            consumer.resume();
            assertThat(epochs.poll(10, TimeUnit.SECONDS)).isEqualTo(expectedEpoch);
            producer.send("second");
            assertThat(epochs.poll(10, TimeUnit.SECONDS)).isEqualTo(expectedEpoch);
        }
    }

    @Test(dataProvider = "listenerSubscriptionTypes", timeOut = 30000)
    public void testMultiTopicListenerAfterRedelivery(SubscriptionType type, long expectedEpoch) throws Exception {
        checkMultiTopicListenerAfterRedelivery(type, expectedEpoch, false);
    }

    @Test(timeOut = 30000)
    public void testMultiTopicListenerAfterChildRedelivery() throws Exception {
        checkMultiTopicListenerAfterRedelivery(SubscriptionType.Failover, 2L, true);
    }

    private void checkMultiTopicListenerAfterRedelivery(SubscriptionType type, long expectedEpoch, boolean childFirst)
            throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 1);
        record PendingListener(Runnable task, ByteBuf payload) { }
        LinkedBlockingQueue<PendingListener> tasks = new LinkedBlockingQueue<>();
        LinkedBlockingQueue<Long> epochs = new LinkedBlockingQueue<>();
        try (MultiTopicsConsumerImpl<String> consumer = (MultiTopicsConsumerImpl<String>) pulsarClient
                     .newConsumer(Schema.STRING).topic(topic).subscriptionName("sub").subscriptionType(type)
                     .receiverQueueSize(1).poolMessages(true).ackTimeout(1, TimeUnit.MINUTES)
                     .messageListenerExecutor((msg, task) -> {
                         MessageImpl<?> inner = (MessageImpl<?>) ((TopicMessageImpl<?>) msg).getMessage();
                         tasks.add(new PendingListener(task, inner.getDataBuffer()));
                     })
                     .messageListener((c, msg) -> {
                         epochs.add(((MessageImpl<?>) ((TopicMessageImpl<?>) msg).getMessage()).getConsumerEpoch());
                         msg.release();
                     }).subscribe();
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                     .enableBatching(false).create()) {
            ConsumerImpl<String> child = consumer.getConsumers().get(0);
            producer.send("first");
            if (childFirst) {
                // A child can advance independently, e.g. after a negative acknowledgment.
                PendingListener pending = tasks.poll(10, TimeUnit.SECONDS);
                assertThat(pending).isNotNull();
                consumer.pause();
                child.redeliverUnacknowledgedMessages();
                pending.task().run();
                assertThat(epochs).isEmpty();
                consumer.resume();
            }
            PendingListener first = tasks.poll(10, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            @Cleanup("release") ByteBuf buffer = first.payload().retain();
            consumer.pause();
            // Run the listener after the parent returns but before its queued task can update the child.
            consumer.internalPinnedExecutor.submit(() -> {
                consumer.redeliverUnacknowledgedMessages();
                first.task().run();
                if (expectedEpoch != DEFAULT_CONSUMER_EPOCH) {
                    assertThat(epochs).isEmpty();
                    assertThat(consumer.getUnAckedMessageTracker().isEmpty()).isTrue();
                } else {
                    assertThat(epochs.poll()).isEqualTo(DEFAULT_CONSUMER_EPOCH);
                }
            }).get(10, TimeUnit.SECONDS);
            assertThat(buffer.refCnt()).isOne();
            consumer.internalPinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
            assertThat(child.getAvailablePermits()).isOne();
            consumer.resume();
            PendingListener next = tasks.poll(10, TimeUnit.SECONDS);
            assertThat(next).isNotNull();
            next.task().run();
            assertThat(epochs).containsExactly(expectedEpoch);
        }
    }

    @Test(timeOut = 30000)
    public void testMultiConsumerReceiveRightAfterRedeliverSkipsQueuedMessages() throws Exception {
        final String topic = getNamespace() + "/testMultiConsumerReceiveRightAfterRedeliverSkipsQueuedMessages";
        final String subName = "my-sub";
        admin.topics().createPartitionedTopic(topic, 2);
        final int messageNumber = 10;
        @Cleanup
        MultiTopicsConsumerImpl<String> consumer = (MultiTopicsConsumerImpl<String>) pulsarClient
                .newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        Set<String> sent = new HashSet<>();
        for (int i = 0; i < messageNumber; i++) {
            producer.send("" + i);
            sent.add("" + i);
        }
        Awaitility.await().until(() -> consumer.getTotalIncomingMessages() == messageNumber);

        // Hold the consumer's pinned executor, so that the task submitted by redeliverUnacknowledgedMessages()
        // can't clear the queued messages before the receive below
        CountDownLatch holdPinnedExecutor = new CountDownLatch(1);
        consumer.internalPinnedExecutor.execute(() -> {
            try {
                holdPinnedExecutor.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            consumer.redeliverUnacknowledgedMessages();

            // The queued messages were sent before the redeliver, and the broker sends them again
            assertNull(consumer.receive(100, TimeUnit.MILLISECONDS));
            assertEquals(consumer.getTotalIncomingMessages(), 0);
        } finally {
            holdPinnedExecutor.countDown();
        }

        Set<String> received = new HashSet<>();
        for (int i = 0; i < messageNumber; i++) {
            Message<String> message = consumer.receive();
            assertEquals((((MessageImpl) ((TopicMessageImpl) message).getMessage())).getConsumerEpoch(), 1);
            received.add(message.getValue());
        }
        assertEquals(received, sent);
    }

    @Test(dataProvider = "enableBatch")
    public void testMultiConsumerBatchRedeliveryAddEpoch(boolean enableBatch) throws Exception{

        final String topic = getNamespace() + "/testMultiConsumerBatchRedeliveryAddEpoch";
        final String subName = "my-sub";
        admin.topics().createPartitionedTopic(topic, 5);
        final int messageNumber = 50;

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .batchReceivePolicy(BatchReceivePolicy.builder().timeout(200, TimeUnit.MILLISECONDS).build())
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(enableBatch)
                .create();

        for (int i = 0; i < messageNumber; i++) {
            producer.send("" + i);
        }

        int receiveNum = 0;
        while (receiveNum < messageNumber) {
            receiveNum += consumer.batchReceive().size();
        }

        // redeliverUnacknowledgedMessages once
        consumer.redeliverUnacknowledgedMessages();

        receiveNum = 0;
        while (receiveNum < messageNumber) {
            Messages<String> messages = consumer.batchReceive();
            receiveNum += messages.size();
            for (Message<String> message : messages) {
                assertEquals((((MessageImpl) ((TopicMessageImpl) message).getMessage())).getConsumerEpoch(), 1);
            }
        }

        // can't receive message again
        waitForDispatched(topic, subName, 2);
        assertEquals(consumer.batchReceive().size(), 0);

        // redeliverUnacknowledgedMessages twice
        consumer.redeliverUnacknowledgedMessages();

        receiveNum = 0;
        while (receiveNum < messageNumber) {
            Messages<String> messages = consumer.batchReceive();
            receiveNum += messages.size();
            for (Message<String> message : messages) {
                assertEquals((((MessageImpl) ((TopicMessageImpl) message).getMessage())).getConsumerEpoch(), 2);
            }
        }

        // can't receive message again
        waitForDispatched(topic, subName, 3);
        assertEquals(consumer.batchReceive().size(), 0);
    }

    /**
     * Waits until the consumer handled the message the broker sent with a previous epoch: it counts the permit of a
     * dropped message as available right away, while a message it keeps stays in its queue until it is received.
     */
    private static void waitForDroppedMessage(ConsumerImpl<?> consumer, int availablePermits) {
        Awaitility.await().until(() -> consumer.getAvailablePermits() > availablePermits
                || consumer.numMessagesInQueue() > 0);
    }

    /**
     * Waits until the broker dispatched every message of the partitioned topic {@code deliveries} times: until the
     * next redelivery, it has nothing more to dispatch.
     */
    private void waitForDispatched(String topic, String subName, int deliveries) {
        Awaitility.await().untilAsserted(() -> {
            PartitionedTopicStats stats = admin.topics().getPartitionedStats(topic, false);
            assertEquals(stats.getSubscriptions().get(subName).getMsgOutCounter(),
                    deliveries * stats.getMsgInCounter());
        });
    }

    /**
     * This test validates that client lib correctly increases permits of individual consumer to retrieve data in case
     * of incorrect epoch for partition-topic multi-consumer.
     *
     * @throws Exception
     */
    @Test
    public void testRedeliveryWithMultiConsumerAndListenerAddEpoch() throws Exception {
        final String topic = getNamespace() + "/testRedeliveryWithMultiConsumerAndListenerAddEpoch";
        final String subName = "my-sub";
        int totalMessages = 100;
        admin.topics().createPartitionedTopic(topic, 2);

        Map<MessageId, String> ids = new ConcurrentHashMap<>();
        CountDownLatch latch = new CountDownLatch(totalMessages);
        MessageListener<String> msgListener = (Consumer<String> consumer, Message<String> msg) -> {
            String id = msg.getMessageId().toString();
            consumer.acknowledgeCumulativeAsync(msg);
            if (ids.put(msg.getMessageId(), id) == null) {
                latch.countDown();
            }
        };
        @Cleanup
        Consumer<String> newConsumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(subName)
                .messageListener(msgListener).subscriptionType(SubscriptionType.Failover)
                .receiverQueueSize(totalMessages / 10).subscribe();

        MultiTopicsConsumerImpl<String> consumer = (MultiTopicsConsumerImpl<String>) newConsumer;
        long epoch = consumer.getConsumerEpoch() + 1;
        consumer.setConsumerEpoch(epoch);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();

        for (int i = 0; i < totalMessages; i++) {
            producer.sendAsync("test" + i);
        }
        producer.flush();

        // make sure listener has not received any messages until
        // we call redelivery with correct epoch
        waitForDispatched(topic, subName, 1);
        assertTrue(ids.isEmpty());
        // make epoch valid to consume redelivery message again
        consumer.setConsumerEpoch(epoch - 1);
        consumer.redeliverUnacknowledgedMessages();

        latch.await(10, TimeUnit.SECONDS);
        assertEquals(ids.size(), totalMessages);
    }
}
