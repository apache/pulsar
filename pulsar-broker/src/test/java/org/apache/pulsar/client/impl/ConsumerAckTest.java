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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import io.netty.channel.ChannelHandlerContext;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import lombok.AllArgsConstructor;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessagePayloadProcessor;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import org.testng.collections.Sets;

@CustomLog
@Test(groups = "broker-impl")
public class ConsumerAckTest extends SharedPulsarBaseTest {

    private PulsarClient clientWithStats;

    @SuppressWarnings("deprecation")
    @BeforeMethod(alwaysRun = true)
    public void setupConsumerAckTest() throws Exception {
        this.clientWithStats = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .statsInterval(30, TimeUnit.SECONDS)
                .build();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanupConsumerAckTest() throws Exception {
        if (this.clientWithStats != null) {
            this.clientWithStats.close();
        }
    }

    @Test(timeOut = 30000)
    public void testAckReceipt() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .enableBatching(false)
                .create();
        @Cleanup
        ConsumerImpl<Integer> consumer = (ConsumerImpl<Integer>) pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .isAckReceiptEnabled(true)
                .subscribe();
        for (int i = 0; i < 10; i++) {
            producer.send(i);
        }
        Message<Integer> message = consumer.receive();
        MessageId messageId = message.getMessageId();
        consumer.acknowledgeCumulativeAsync(messageId).get();
        consumer.acknowledgeCumulativeAsync(messageId).get();
        consumer.close();
        @Cleanup
        ConsumerImpl<Integer> consumer2 = (ConsumerImpl<Integer>) pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS)
                .subscribe();
        message = consumer2.receive();
        messageId = message.getMessageId();
        consumer2.acknowledgeCumulativeAsync(messageId).get();
        consumer2.acknowledgeCumulativeAsync(messageId).get();
    }

    @DataProvider
    public Object[][] batchIndexAcks() {
        return new Object[][]{{true}, {false}};
    }

    /** Without batch index acks, the client sends nothing until it has the acks of the whole batch. */
    @Test(timeOut = 60000, dataProvider = "batchIndexAcks")
    public void testReceiptOfListAckOfPartOfBatch(boolean batchIndexAcks) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Consumer<Integer> consumer = subscribeWithReceipts(topic, batchIndexAcks);
        List<MessageId> ids = sendAndReceive(topic, consumer, true);
        assertEquals(ids.stream().map(MessageIdAdvUtils::discardBatch).distinct().count(), 1);

        consumer.acknowledgeAsync(ids.subList(0, 2)).get(10, TimeUnit.SECONDS);
        assertEquals(getBacklog(topic), 1);
        consumer.acknowledgeAsync(ids.subList(2, 3)).get(10, TimeUnit.SECONDS);
        assertEquals(getBacklog(topic), 0);
    }

    @Test(timeOut = 60000)
    public void testReceiptOfCumulativeAckBelowLastOne() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Consumer<Integer> consumer = subscribeWithReceipts(topic, true);
        List<MessageId> ids = sendAndReceive(topic, consumer, false);

        consumer.acknowledgeCumulativeAsync(ids.get(1)).get(10, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertEquals(getBacklog(topic), 1));
        consumer.acknowledgeCumulativeAsync(ids.get(0)).get(10, TimeUnit.SECONDS);
        consumer.acknowledgeCumulativeAsync(ids.get(2)).get(10, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertEquals(getBacklog(topic), 0));
    }

    private Consumer<Integer> subscribeWithReceipts(String topic, boolean batchIndexAcks) throws Exception {
        return pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .enableBatchIndexAcknowledgment(batchIndexAcks)
                .isAckReceiptEnabled(true)
                .subscribe();
    }

    // Sends 3 messages, in one batch or without batches
    private List<MessageId> sendAndReceive(String topic, Consumer<Integer> consumer, boolean batch) throws Exception {
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .enableBatching(batch)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 3; i++) {
            producer.sendAsync(i);
        }
        producer.flush();
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            ids.add(message.getMessageId());
        }
        return ids;
    }

    private long getBacklog(String topic) throws Exception {
        return admin.topics().getStats(topic, true).getSubscriptions().get("sub").getMsgBacklog();
    }

    @Test
    public void testIndividualAck() throws Exception {
        @Cleanup AckTestData data = prepareDataForAck(newTopicName());
        for (MessageId messageId : data.messageIds) {
            data.consumer.acknowledge(messageId);
        }
        assertEquals(data.interceptor.individualAckedMessageIdList, data.messageIds);
        assertEquals(data.consumer.getStats().getNumAcksSent(), data.size());
        assertTrue(data.consumer.getUnAckedMessageTracker().isEmpty());
    }

    @Test
    public void testIndividualAckList() throws Exception {
        @Cleanup AckTestData data = prepareDataForAck(newTopicName());
        data.consumer.acknowledge(data.messageIds);
        assertEquals(data.interceptor.individualAckedMessageIdList, data.messageIds);
        assertEquals(data.consumer.getStats().getNumAcksSent(), data.size());
        assertTrue(data.consumer.getUnAckedMessageTracker().isEmpty());
    }

    @Test(timeOut = 10000)
    public void testAcknowledgeWithNullMessageId() throws Exception {
        final String topic = newTopicName();
        @Cleanup final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub1")
                .subscribe();
        List<MessageId> messageIdList = null;

        // 1.pass null messageIdList to acknowledgeAsync(messageIdList, txn) will trigger
        // PulsarClientException.InvalidMessageException
        assertThatThrownBy(
                () -> consumer.acknowledgeAsync(messageIdList, null).get()
        )
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Cannot handle messages with null messageIdList")
                .hasCauseInstanceOf(PulsarClientException.InvalidMessageException.class);

        // 2. pass null messageIdList to acknowledge(messageIdList) will trigger PulsarClientException
        assertThatThrownBy(
                () -> consumer.acknowledge(messageIdList)
        ).isInstanceOf(PulsarClientException.class)
                .hasMessage("Cannot handle messages with null messageIdList");

        // 3. pass null messages to acknowledge(messages) will trigger PulsarClientException
        Messages<?> messages = null;
        assertThatThrownBy(
                () -> consumer.acknowledge(messages)
        ).isInstanceOf(PulsarClientException.class)
                .hasMessage("Cannot handle messages with null messages");

        // 4. pass null messageId to acknowledgeCumulativeAsync(messageId, txn) will trigger
        // PulsarClientException.InvalidMessageException
        MessageId messageId = null;
        assertThatThrownBy(
                () -> consumer.acknowledgeCumulativeAsync(messageId, null).get()
        )
                .isInstanceOf(ExecutionException.class)
                .hasMessageContaining("Cannot handle message with null messageId")
                .hasCauseInstanceOf(PulsarClientException.InvalidMessageException.class);

    }


    @Test
    public void testCumulativeAck() throws Exception {
        @Cleanup AckTestData data = prepareDataForAck(newTopicName());
        System.out.println(data.size());
        data.consumer.acknowledgeCumulative(data.messageIds.get(data.size() - 1));
        assertEquals(data.interceptor.cumulativeAckedMessageIdList.get(0),
                data.messageIds.get(data.messageIds.size() - 1));
        assertEquals(data.consumer.getStats().getNumAcksSent(), 2);
        assertTrue(data.consumer.getUnAckedMessageTracker().isEmpty());
    }

    @DataProvider
    public Object[][] cumulative() {
        return new Object[][]{{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "cumulative")
    public void testAckWithoutGroupingWhileReconnecting(boolean cumulative) throws Exception {
        final String topic = newTopicName();
        // Leaves the consumer without a connection for a while after the unload
        @Cleanup
        PulsarClient slowReconnectClient = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .startingBackoffInterval(3, TimeUnit.SECONDS)
                .maxBackoffInterval(3, TimeUnit.SECONDS)
                .build();
        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) slowReconnectClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        producer.send("msg");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);

        admin.topics().unload(topic);
        Awaitility.await().until(() -> !consumer.isConnected());
        // Without a connection, the ack waits for the subscription instead of failing
        if (cumulative) {
            consumer.acknowledgeCumulative(message.getMessageId());
        } else {
            consumer.acknowledge(message.getMessageId());
        }

        Awaitility.await().untilAsserted(() -> {
            assertTrue(consumer.isConnected());
            assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog(), 0);
        });
    }

    @DataProvider
    public Object[][] closeClient() {
        return new Object[][]{{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "closeClient")
    public void testAckReceiptFailsWhenClosedWhileDisconnected(boolean closeClient) throws Exception {
        final String topic = newTopicName();
        // Keeps the consumer without a connection after the unload
        @Cleanup
        PulsarClient slowReconnectClient = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .startingBackoffInterval(60, TimeUnit.SECONDS)
                .maxBackoffInterval(60, TimeUnit.SECONDS)
                .build();
        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) slowReconnectClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(1, TimeUnit.HOURS)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        producer.send("msg");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        CompletableFuture<Void> receipt = consumer.acknowledgeAsync(message);

        admin.topics().unload(topic);
        Awaitility.await().until(() -> !consumer.isConnected());
        assertThat(receipt).isNotDone();
        if (closeClient) {
            slowReconnectClient.close();
        } else {
            consumer.close();
        }

        assertThat(receipt).failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @DataProvider
    public Object[][] ackTypeAndReceipts() {
        return new Object[][]{{false, false}, {true, false}, {false, true}, {true, true}};
    }

    @DataProvider
    public Object[][] ackTypeAndReceiptsAndCloseOnEventLoop() {
        return Arrays.stream(ackTypeAndReceipts())
                .flatMap(row -> Stream.of(false, true).map(onEventLoop -> new Object[]{row[0], row[1], onEventLoop}))
                .toArray(Object[][]::new);
    }

    /**
     * A flush of the grouped acks has taken them, but not written them yet when the consumer closes. The periodic flush
     * runs on an event loop that doesn't have to be that of the connection, so it can be anywhere at that moment.
     */
    @Test(timeOut = 60000, dataProvider = "ackTypeAndReceiptsAndCloseOnEventLoop")
    public void testCloseDuringFlushKeepsAcks(boolean cumulative, boolean receipts, boolean closeOnEventLoop)
            throws Exception {
        final String topic = newTopicName();
        ConsumerImpl<Integer> consumer = subscribeWithoutPeriodicFlush(topic, receipts);
        List<MessageId> ids = sendAndReceive(topic, consumer);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        CountDownLatch resumeFlush = new CountDownLatch(1);
        List<CompletableFuture<Void>> acks = new ArrayList<>();
        CompletableFuture<Void> flush = ackAndHoldFlush(consumer, ids, cumulative, executor, acks, resumeFlush);

        Executor closeExecutor = closeOnEventLoop ? consumer.getClientCnx().ctx().executor() : executor;
        CountDownLatch closing = new CountDownLatch(1);
        CompletableFuture<Void> close = CompletableFuture.completedFuture(null).thenComposeAsync(__ -> {
            closing.countDown();
            return consumer.closeAsync();
        }, closeExecutor);
        assertTrue(closing.await(10, TimeUnit.SECONDS));
        awaitUnlessItWaitsForTheFlush(close);
        resumeFlush.countDown();
        flush.get(10, TimeUnit.SECONDS);
        close.get(10, TimeUnit.SECONDS);

        // Fails if one of the receipts does
        FutureUtil.waitForAll(acks).get(10, TimeUnit.SECONDS);
        assertEquals(receiveAll(topic), List.of(), "acknowledged messages came again");
    }

    @DataProvider
    public Object[][] seekAcknowledgments() {
        return new Object[][] {
                // Subscription type, batching, payload processor
                {SubscriptionType.Exclusive, false, false},
                {SubscriptionType.Shared, false, false},
                {SubscriptionType.Shared, false, true},
                {SubscriptionType.Exclusive, true, false},
                {SubscriptionType.Shared, true, true}
        };
    }

    @Test(timeOut = 60000, dataProvider = "seekAcknowledgments")
    public void testIndividualAckAfterExclusiveSeek(SubscriptionType type, boolean batch, boolean processor)
            throws Exception {
        String topic = newTopicName();
        var builder = pulsarClient.newConsumer(Schema.INT32).topic(topic).subscriptionName("sub")
                .subscriptionType(type).isAckReceiptEnabled(true);
        if (processor) {
            builder.messagePayloadProcessor(MessagePayloadProcessor.DEFAULT);
        }
        @Cleanup
        Consumer<Integer> consumer = builder.subscribe();
        List<MessageId> ids = sendAndReceive(topic, consumer, batch);
        consumer.acknowledge(ids);
        assertThat(getBacklog(topic)).isZero();

        consumer.seek(ids.get(1));
        Message<Integer> last = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(last).isNotNull();
        assertThat(last.getMessageId()).isEqualTo(ids.get(2));
        assertThat(getBacklog(topic)).as("the last message still needs an application ack").isPositive();
        consumer.acknowledge(last);

        var stats = admin.topics().getStats(topic, true).getSubscriptions().get("sub");
        assertThat(List.of(stats.getMsgBacklog(), stats.getUnackedMessages()))
                .as("backlog and unacked messages after individually acknowledging the only replayed message")
                .containsExactly(0L, 0L);
    }

    @Test(timeOut = 60000, dataProvider = "batchIndexAcks")
    public void testSeekToLastBatchIndexAcknowledgesWholeEntry(boolean batchIndexAcks) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Consumer<Integer> consumer = subscribeWithReceipts(topic, batchIndexAcks);
        List<MessageId> ids = sendAndReceive(topic, consumer, true);
        assertThat(getBacklog(topic)).isOne();

        // There is no later message for the application to acknowledge.
        consumer.seek(ids.get(2));
        Awaitility.await().untilAsserted(() -> assertThat(getBacklog(topic)).isZero());
    }

    @Test(timeOut = 60000)
    public void testSeekLeavesMessageDispatchedToAnotherSharedConsumerUnacked() throws Exception {
        String topic = newTopicName();
        var builder = pulsarClient.newConsumer(Schema.INT32).topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).isAckReceiptEnabled(true);
        @Cleanup
        Consumer<Integer> seeker = builder.subscribe();
        List<MessageId> ids = sendAndReceive(topic, seeker, false);
        seeker.acknowledge(ids);
        // Only the other consumer has permits after the seek.
        seeker.pause();
        seeker.seek(ids.get(1));

        @Cleanup
        Consumer<Integer> other = builder.subscribe();
        Message<Integer> boundary = other.receive(10, TimeUnit.SECONDS);
        assertThat(boundary).isNotNull();
        assertThat(boundary.getMessageId()).isEqualTo(ids.get(1));
        Message<Integer> last = other.receive(10, TimeUnit.SECONDS);
        assertThat(last).isNotNull();
        assertThat(last.getMessageId()).isEqualTo(ids.get(2));
        other.acknowledge(last);
        assertThat(getBacklog(topic)).as("the other consumer still holds the seek target").isOne();
        other.acknowledge(boundary);
        assertThat(getBacklog(topic)).isZero();
    }

    /**
     * A flush of the grouped acks has taken them, but not written them yet when the consumer seeks back. The consumer
     * subscribes again on the same connection, so the broker can't tell that the acks are older than the seek.
     */
    @Test(timeOut = 60000, dataProvider = "ackTypeAndReceipts")
    public void testSeekDuringFlushDropsOlderAcks(boolean cumulative, boolean receipts) throws Exception {
        final String topic = newTopicName();
        ConsumerImpl<Integer> consumer = subscribeWithoutPeriodicFlush(topic, receipts);
        seekToStartDuringFlush(topic, consumer, cumulative);
        List<Integer> received = receive(consumer, 3).stream().map(Message::getValue).toList();
        consumer.close();

        // The consumer that did the seek, and the subscription
        assertEquals(List.of(received, receiveAll(topic)), List.of(List.of(0, 1, 2), List.of(0, 1, 2)));
    }

    @Test(timeOut = 60000, dataProvider = "cumulative")
    public void testSeekDuringFlushKeepsLaterAcks(boolean cumulative) throws Exception {
        final String topic = newTopicName();
        ConsumerImpl<Integer> consumer = subscribeWithoutPeriodicFlush(topic, false);
        seekToStartDuringFlush(topic, consumer, cumulative);
        List<Message<Integer>> messages = receive(consumer, 2);
        if (cumulative) {
            consumer.acknowledgeCumulativeAsync(messages.get(1));
        } else {
            messages.forEach(consumer::acknowledgeAsync);
        }
        consumer.close();

        assertEquals(receiveAll(topic), List.of(2));
    }

    @DataProvider
    public Object[][] seekSubscriptions() {
        return new Object[][] {
                {SubscriptionType.Exclusive, false}, {SubscriptionType.Shared, false},
                {SubscriptionType.Exclusive, true}, {SubscriptionType.Shared, true}
        };
    }

    @Test(timeOut = 60000, dataProvider = "seekSubscriptions")
    public void testResetCursorReplaysPreviousSeekPosition(SubscriptionType type, boolean batch) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Consumer<Integer> consumer = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .enableBatchIndexAcknowledgment(true)
                .isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe();
        List<MessageId> ids = sendAndReceive(topic, consumer, batch);
        for (MessageId id : ids) {
            consumer.acknowledge(id);
        }

        consumer.seek(ids.get(1));
        Message<Integer> afterSeek = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(afterSeek).isNotNull();
        assertThat(afterSeek.getMessageId()).as("exclusive seek skips its target").isEqualTo(ids.get(2));
        consumer.acknowledge(afterSeek);

        admin.topics().resetCursor(topic, "sub", ids.get(0));
        for (MessageId id : ids) {
            Message<Integer> replayed = consumer.receive(5, TimeUnit.SECONDS);
            assertThat(replayed).as("replay of %s", id).isNotNull();
            assertThat(replayed.getMessageId()).as("message after cursor reset").isEqualTo(id);
        }
    }

    @Test(timeOut = 60000)
    public void testSeekSurvivesReconnectBeforeDelivery() throws Exception {
        String topic = newTopicName();
        @Cleanup
        ConsumerImpl<Integer> consumer = (ConsumerImpl<Integer>) subscribeWithReceipts(topic, false);
        List<MessageId> ids = sendAndReceive(topic, consumer);
        consumer.pause();
        consumer.seek(ids.get(1));
        Awaitility.await().until(consumer::isConnected);

        // No permits have been sent since the seek. The first delivery still has to skip its target.
        long epoch = consumer.getConnectionHandler().getEpoch();
        admin.topics().unload(topic);
        Awaitility.await().until(() -> consumer.isConnected() && consumer.getConnectionHandler().getEpoch() > epoch);
        consumer.resume();
        Message<Integer> message = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(message.getMessageId()).isEqualTo(ids.get(2));
    }

    // Receives and acknowledges 3 messages, and seeks back while the flush of their acks is held
    private void seekToStartDuringFlush(String topic, ConsumerImpl<Integer> consumer, boolean cumulative)
            throws Exception {
        List<MessageId> ids = sendAndReceive(topic, consumer);
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        CountDownLatch resumeFlush = new CountDownLatch(1);
        CompletableFuture<Void> flush =
                ackAndHoldFlush(consumer, ids, cumulative, executor, new ArrayList<>(), resumeFlush);

        CompletableFuture<Void> seek = consumer.seekAsync(MessageId.earliest);
        awaitUnlessItWaitsForTheFlush(seek);
        if (seek.isDone()) {
            // The seek completes before the consumer has subscribed again, and until then the broker drops the acks
            Awaitility.await().until(consumer::isConnected);
        }
        resumeFlush.countDown();
        flush.get(10, TimeUnit.SECONDS);
        seek.get(10, TimeUnit.SECONDS);
        Awaitility.await().until(consumer::isConnected);
        // The broker has handled the acks before it answers
        consumer.getLastMessageIds();
    }

    private static List<Message<Integer>> receive(Consumer<Integer> consumer, int count) throws Exception {
        List<Message<Integer>> messages = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Message<Integer> message = consumer.receive(5, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            messages.add(message);
        }
        return messages;
    }

    private static void awaitUnlessItWaitsForTheFlush(CompletableFuture<Void> future) throws Exception {
        try {
            future.get(2, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            // It waits for the flush
        }
    }

    // Returns when the flush has taken the acks and is about to use the connection for the first time after that. It
    // goes on after the latch is counted down, or fails after a while
    private CompletableFuture<Void> ackAndHoldFlush(ConsumerImpl<Integer> consumer, List<MessageId> ids,
                                                    boolean cumulative, Executor executor,
                                                    List<CompletableFuture<Void>> acks,
                                                    CountDownLatch resumeFlush) throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        AtomicReference<Thread> flushThread = new AtomicReference<>();
        ClientCnx cnx = consumer.getClientCnx();
        ClientCnx holdingCnx = spy(cnx);
        ChannelHandlerContext holdingCtx = mock(ChannelHandlerContext.class, delegatesTo(cnx.ctx()));
        doReturn(holdingCtx).when(holdingCnx).ctx();
        UnaryOperator<Answer<Object>> hold = answer -> invocation -> {
            if (Thread.currentThread() == flushThread.get()) {
                held.countDown();
                assertTrue(resumeFlush.await(20, TimeUnit.SECONDS), "the test didn't resume the flush");
            }
            return answer.answer(invocation);
        };
        doAnswer(hold.apply(__ -> cnx.ctx().executor())).when(holdingCtx).executor();
        doAnswer(hold.apply(call -> cnx.ctx().write(call.getArgument(0)))).when(holdingCtx).write(any());
        doAnswer(hold.apply(call -> cnx.ctx().write(call.getArgument(0)))).when(holdingCtx).write(any(), any());
        doAnswer(hold.apply(call -> cnx.ctx().writeAndFlush(call.getArgument(0))))
                .when(holdingCtx).writeAndFlush(any());
        doAnswer(hold.apply(InvocationOnMock::callRealMethod))
                .when(holdingCnx).newAckForReceiptWithFuture(any(), anyLong(), any());
        switchCnx(consumer, holdingCnx);
        if (cumulative) {
            acks.add(consumer.acknowledgeCumulativeAsync(ids.get(ids.size() - 1)));
        } else {
            ids.forEach(id -> acks.add(consumer.acknowledgeAsync(id)));
        }
        CompletableFuture<Void> flush = CompletableFuture.runAsync(() -> {
            flushThread.set(Thread.currentThread());
            consumer.getAcknowledgmentsGroupingTracker().flush();
        }, executor);
        assertTrue(held.await(10, TimeUnit.SECONDS));
        switchCnx(consumer, cnx);
        return flush;
    }

    private static void switchCnx(ConsumerImpl<?> consumer, ClientCnx cnx) {
        consumer.setClientCnx(cnx);
        // A spy shares the map of the consumers with its connection, from which the switch removed the consumer
        cnx.registerConsumer(consumer.consumerId, consumer);
    }

    private List<MessageId> sendAndReceive(String topic, Consumer<Integer> consumer) throws Exception {
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .enableBatching(false)
                .create();
        for (int i = 0; i < 3; i++) {
            producer.send(i);
        }
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            ids.add(message.getMessageId());
        }
        return ids;
    }

    // What the subscription has left
    private List<Integer> receiveAll(String topic) throws Exception {
        @Cleanup
        Consumer<Integer> consumer = subscribeWithoutPeriodicFlush(topic, false);
        List<Integer> values = new ArrayList<>();
        Message<Integer> message;
        while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
            values.add(message.getValue());
        }
        return values;
    }

    private ConsumerImpl<Integer> subscribeWithoutPeriodicFlush(String topic, boolean receipts)
            throws PulsarClientException {
        return (ConsumerImpl<Integer>) pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub")
                .acknowledgmentGroupTime(1, TimeUnit.HOURS)
                .isAckReceiptEnabled(receipts)
                .subscribe();
    }

    // Send 1 non-batched message, then send N-1 messages that are in the same batch
    @SuppressWarnings("unchecked")
    private AckTestData prepareDataForAck(String topic) throws PulsarClientException {
        final int numMessages = 10;
        @Cleanup Producer<String> batchProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(numMessages - 1)
                .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                .create();
        @Cleanup Producer<String> nonBatchProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        AckStatsInterceptor interceptor = new AckStatsInterceptor();
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) clientWithStats.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").intercept(interceptor).ackTimeout(10, TimeUnit.SECONDS).subscribe();

        nonBatchProducer.send("msg-0");
        for (int i = 1; i < numMessages; i++) {
            batchProducer.sendAsync("msg-" + i);
        }
        List<MessageId> messageIds = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Message<String> message = consumer.receive(3, TimeUnit.SECONDS);
            assertNotNull(message);
            messageIds.add(message.getMessageId());
        }
        MessageId firstEntryMessageId = messageIds.get(0);
        MessageId secondEntryMessageId = MessageIdAdvUtils.discardBatch(messageIds.get(1));
        // Verify messages 2 to N must be in the same entry
        for (int i = 2; i < messageIds.size(); i++) {
            assertEquals(MessageIdAdvUtils.discardBatch(messageIds.get(i)), secondEntryMessageId);
        }

        assertTrue(interceptor.individualAckedMessageIdList.isEmpty());
        assertTrue(interceptor.cumulativeAckedMessageIdList.isEmpty());
        assertEquals(consumer.getStats().getNumAcksSent(), 0);
        assertNotNull(consumer.getUnAckedMessageTracker().messageIdPartitionMap);
        assertEquals(consumer.getUnAckedMessageTracker().messageIdPartitionMap.keySet(),
                Sets.newHashSet(firstEntryMessageId, secondEntryMessageId));
        return new AckTestData(consumer, interceptor, messageIds);
    }

    // Send 10 messages, the 1st message is a non-batched message, the other messages are in the same batch
    @AllArgsConstructor
    private static class AckTestData implements Closeable {

        private final ConsumerImpl<String> consumer;
        private final AckStatsInterceptor interceptor;
        private final List<MessageId> messageIds;

        public int size() {
            return messageIds.size();
        }

        @Override
        public void close() throws IOException {
            interceptor.close();
            consumer.close();
        }
    }

    private static class AckStatsInterceptor implements ConsumerInterceptor<String> {

        private final List<MessageId> individualAckedMessageIdList = new CopyOnWriteArrayList<>();
        private final List<MessageId> cumulativeAckedMessageIdList = new CopyOnWriteArrayList<>();

        @Override
        public void close() {
            // No ops
        }

        @Override
        public Message<String> beforeConsume(Consumer<String> consumer, Message<String> message) {
            return message;
        }

        @Override
        public void onAcknowledge(Consumer<String> consumer, MessageId messageId, Throwable exception) {
            if (exception != null) {
                log.error()
                        .attr("consumerName", consumer.getConsumerName())
                        .attr("acknowledge", messageId)
                        .log("Failed to acknowledge");
                return;
            }
            individualAckedMessageIdList.add(messageId);
        }

        @Override
        public void onAcknowledgeCumulative(Consumer<String> consumer, MessageId messageId, Throwable exception) {
            if (exception != null) {
                log.error()
                        .attr("consumerName", consumer.getConsumerName())
                        .attr("acknowledge", messageId)
                        .log("Failed to acknowledge");
                return;
            }
            cumulativeAckedMessageIdList.add(messageId);
        }

        @Override
        public void onNegativeAcksSend(Consumer<String> consumer, Set<MessageId> messageIds) {
            // No ops
        }

        @Override
        public void onAckTimeoutSend(Consumer<String> consumer, Set<MessageId> messageIds) {
            // No ops
        }
    }
}
