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
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.common.api.proto.CommandSendReceipt;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-api")
public class ClientDeduplicationTest extends SharedPulsarBaseTest {

    @DataProvider
    public static Object[][] batchingTypes() {
        return new Object[][] {
                { BatcherBuilder.DEFAULT },
                { BatcherBuilder.KEY_BASED }
        };
    }

    @Test(priority = -1)
    public void testNamespaceDeduplicationApi() throws Exception {
        final String namespace = getNamespace();
        assertNull(admin.namespaces().getDeduplicationStatus(namespace));
        admin.namespaces().setDeduplicationStatus(namespace, true);
        Awaitility.await().untilAsserted(() -> assertTrue(admin.namespaces().getDeduplicationStatus(namespace)));
        admin.namespaces().setDeduplicationStatus(namespace, false);
        Awaitility.await().untilAsserted(() -> assertFalse(admin.namespaces().getDeduplicationStatus(namespace)));
        admin.namespaces().removeDeduplicationStatus(namespace);
        Awaitility.await().untilAsserted(() -> assertNull(admin.namespaces().getDeduplicationStatus(namespace)));
    }

    @Test
    public void testProducerSequenceAfterReconnect() throws Exception {
        final String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topic)
                .producerName("my-producer-name");
        Producer<byte[]> producer = producerBuilder.create();

        assertEquals(producer.getLastSequenceId(), -1L);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            assertEquals(producer.getLastSequenceId(), i);
        }

        producer.close();

        producer = producerBuilder.create();
        assertEquals(producer.getLastSequenceId(), 9L);

        for (int i = 10; i < 20; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            assertEquals(producer.getLastSequenceId(), i);
        }

        producer.close();
    }

    @Test
    public void testProducerSequenceAfterRestart() throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topic)
                .producerName("my-producer-name");
        Producer<byte[]> producer = producerBuilder.create();

        assertEquals(producer.getLastSequenceId(), -1L);

        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            assertEquals(producer.getLastSequenceId(), i);
        }

        producer.close();

        // Unload topic to force reload of dedup state
        admin.topics().unload(topic);

        producer = producerBuilder.create();
        assertEquals(producer.getLastSequenceId(), 9L);

        for (int i = 10; i < 20; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            assertEquals(producer.getLastSequenceId(), i);
        }

        producer.close();
    }

    @Test(timeOut = 30000)
    public void testProducerDeduplication() throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        // Set infinite timeout
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topic)
                .producerName("my-producer-name").sendTimeout(0, TimeUnit.SECONDS);
        Producer<byte[]> producer = producerBuilder.create();

        assertEquals(producer.getLastSequenceId(), -1L);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("my-subscription")
                .subscribe();

        producer.newMessage().value("my-message-0".getBytes()).sequenceId(0).send();
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(1).send();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(2).send();

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(1).send();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(2).send();

        producer.close();

        for (int i = 0; i < 3; i++) {
            Message<byte[]> msg = consumer.receive();
            assertEquals(new String(msg.getData()), "my-message-" + i);
            consumer.acknowledge(msg);
        }

        // No other messages should be received
        Message<byte[]> msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        // Unload topic to force reload of dedup state
        admin.topics().unload(topic);

        producer = producerBuilder.create();
        assertEquals(producer.getLastSequenceId(), 2L);

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(1).send();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(2).send();

        msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        producer.close();
    }

    @Test(timeOut = 30000, dataProvider = "batchingTypes")
    public void testProducerDeduplicationWithDiscontinuousSequenceId(BatcherBuilder batcherBuilder) throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        // Set infinite timeout
        ProducerBuilder<byte[]> producerBuilder =
                pulsarClient.newProducer()
                        .topic(topic)
                        .producerName("my-producer-name")
                        .enableBatching(true)
                        .batcherBuilder(batcherBuilder)
                        .batchingMaxMessages(10)
                        .batchingMaxPublishDelay(1L, TimeUnit.HOURS)
                        .sendTimeout(0, TimeUnit.SECONDS);

        Producer<byte[]> producer = producerBuilder.create();

        assertEquals(producer.getLastSequenceId(), -1L);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("my-subscription")
                .subscribe();

        producer.newMessage().value("my-message-0".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(3).sendAsync();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(5).sendAsync();

        producer.flush();

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-0".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(4).sendAsync();
        producer.newMessage().value("my-message-3".getBytes()).sequenceId(6).sendAsync();
        producer.flush();

        for (int i = 0; i < 4; i++) {
            Message<byte[]> msg = consumer.receive(3, TimeUnit.SECONDS);
            assertNotNull(msg);
            assertEquals(new String(msg.getData()), "my-message-" + i);
            consumer.acknowledge(msg);
        }

        // No other messages should be received
        Message<byte[]> msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        producer.close();
        // Unload topic to force reload of dedup state
        admin.topics().unload(topic);

        producer = producerBuilder.create();
        assertEquals(producer.getLastSequenceId(), 6L);

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(4).sendAsync();
        producer.flush();

        msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        producer.close();
    }

    @Test(timeOut = 30000)
    public void testProducerDeduplicationNonBatchAsync() throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        // Set infinite timeout
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topic)
                .producerName("my-producer-name").enableBatching(false).sendTimeout(0, TimeUnit.SECONDS);
        Producer<byte[]> producer = producerBuilder.create();

        assertEquals(producer.getLastSequenceId(), -1L);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("my-subscription")
                .subscribe();

        producer.newMessage().value("my-message-0".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(3).sendAsync();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(5).sendAsync();

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(4).sendAsync();
        producer.close();

        for (int i = 0; i < 3; i++) {
            Message<byte[]> msg = consumer.receive();
            assertEquals(new String(msg.getData()), "my-message-" + i);
            consumer.acknowledge(msg);
        }

        // No other messages should be received
        Message<byte[]> msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        // Unload topic to force reload of dedup state
        admin.topics().unload(topic);

        producer = producerBuilder.create();
        assertEquals(producer.getLastSequenceId(), 5L);

        // Repeat the messages and verify they're not received by consumer
        producer.newMessage().value("my-message-1".getBytes()).sequenceId(2).sendAsync();
        producer.newMessage().value("my-message-2".getBytes()).sequenceId(4).sendAsync();

        msg = consumer.receive(1, TimeUnit.SECONDS);
        assertNull(msg);

        producer.close();
    }

    @Test(timeOut = 30000)
    public void testKeyBasedBatchingOrderWithDistantSequenceIds() throws Exception {
        final String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .batcherBuilder(BatcherBuilder.KEY_BASED)
                .batchingMaxMessages(100)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        // The sequence ids are more than Integer.MAX_VALUE apart
        final long distantSequenceId = 2147483653L;
        producer.newMessage().key("A").value("msg-A").sequenceId(1L).sendAsync();
        producer.newMessage().key("B").value("msg-B").sequenceId(distantSequenceId).sendAsync();
        producer.flush();

        final List<Long> sequenceIdList = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            final Message<String> msg = consumer.receive(3, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            sequenceIdList.add(msg.getSequenceId());
        }
        assertEquals(sequenceIdList, Arrays.asList(1L, distantSequenceId));
    }

    @Test(timeOut = 30000)
    public void testKeyBasedBatchingOrder() throws Exception {
        final String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .batcherBuilder(BatcherBuilder.KEY_BASED)
                .batchingMaxMessages(100)
                .batchingMaxBytes(1024 * 1024 * 5)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        // | key | sequence id list |
        // | :-- | :--------------- |
        // | A | 0, 3, 4 |
        // | B | 1, 2 |
        final List<CompletableFuture<MessageId>> sendFutures = new ArrayList<>();
        sendFutures.add(producer.newMessage().key("A").value("msg-0").sequenceId(0L).sendAsync());
        sendFutures.add(producer.newMessage().key("B").value("msg-1").sequenceId(1L).sendAsync());
        sendFutures.add(producer.newMessage().key("B").value("msg-2").sequenceId(2L).sendAsync());
        sendFutures.add(producer.newMessage().key("A").value("msg-3").sequenceId(3L).sendAsync());
        sendFutures.add(producer.newMessage().key("A").value("msg-4").sequenceId(4L).sendAsync());
        // The message order is expected to be [1, 2, 0, 3, 4]. The sequence ids are not ordered strictly, but:
        // 1. The sequence ids for a given key are ordered.
        // 2. The highest sequence ids of batches are ordered.
        producer.flush();

        FutureUtil.waitForAll(sendFutures);
        final List<MessageId> sendMessageIds = sendFutures.stream().map(CompletableFuture::join)
                .collect(Collectors.toList());
        for (int i = 0; i < sendMessageIds.size(); i++) {
            log.info().attr("msg", i).attr("to", sendMessageIds.get(i)).log("Send msg- to");
        }

        final List<Long> sequenceIdList = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            final Message<String> msg = consumer.receive(3, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            log.info().attr("received", msg.getValue()).attr("key", msg.getKey()).attr("seqId", msg.getSequenceId())
                    .attr("msgId", msg.getMessageId()).log("Received, key, seq id, msg id");
            assertNotNull(msg);
            sequenceIdList.add(msg.getSequenceId());
        }
        assertEquals(sequenceIdList, Arrays.asList(1L, 2L, 0L, 3L, 4L));

        for (int i = 0; i < 5; i++) {
            // Currently sending a duplicated message won't throw an exception. Instead, an invalid result is returned.
            final MessageId messageId = producer.newMessage().value("msg").sequenceId(i).send();
            // a duplicated message will send in a single batch, that will perform as a non-batched sending
            assertTrue(messageId instanceof MessageIdImpl);
            assertFalse(messageId instanceof BatchMessageIdImpl);
            final MessageIdImpl messageIdImpl = (MessageIdImpl) messageId;
            assertEquals(messageIdImpl.getLedgerId(), -1L);
            assertEquals(messageIdImpl.getEntryId(), -1L);
        }

        consumer.close();
        producer.close();
    }

    @Test
    public void testUpdateSequenceIdInSyncCodeSegment() throws Exception {
        final String topic = newTopicName();
        int totalMessage = 200;
        int threadSize = 5;
        String subscriptionName = "subscription";
        @Cleanup("shutdownNow")
        ExecutorService executorService = Executors.newFixedThreadPool(threadSize);
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        //build producer/consumer
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .producerName("producer")
                .sendTimeout(0, TimeUnit.SECONDS)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName(subscriptionName)
                .subscribe();

        CountDownLatch countDownLatch = new CountDownLatch(threadSize);
        //Send messages in multiple-thread
        for (int i = 0; i < threadSize; i++) {
            executorService.submit(() -> {
                try {
                    for (int j = 0; j < totalMessage; j++) {
                        //The message will be sent with out-of-order sequence ID.
                        producer.newMessage().sendAsync();
                    }
                } catch (Exception e) {
                    log.error().exception(e).log("Failed to send/ack messages with transaction.");
                } finally {
                    countDownLatch.countDown();
                }
            });
        }
        //wait the all send op is executed and store its futures in the arraylist.
        countDownLatch.await();

        for (int i = 0; i < threadSize * totalMessage; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(msg);
        }
    }

    @DataProvider
    public static Object[][] batchingEnabled() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "batchingEnabled")
    public void testDuplicateBehindPendingMessage(boolean enableBatching) throws Exception {
        final String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);

        AtomicBoolean interceptReceipts = new AtomicBoolean(false);
        AtomicBoolean duplicateReceiptSeen = new AtomicBoolean(false);
        AtomicReference<CommandSendReceipt> heldPendingReceipt = new AtomicReference<>();
        AtomicReference<ProducerImpl<Long>> producerRef = new AtomicReference<>();
        AtomicReference<Integer> pendingCountAfterDuplicateReceipt = new AtomicReference<>();

        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl());
        try (PulsarClient client = InjectedClientCnxClientBuilder.create(clientBuilder,
                (conf, eventLoopGroup) -> new ClientCnx(InstrumentProvider.NOOP, conf, eventLoopGroup) {
                    @Override
                    protected void handleSendReceipt(CommandSendReceipt sendReceipt) {
                        if (interceptReceipts.get()) {
                            // If sequence 11 finishes before duplicate 5 reaches the broker, hold 11's receipt
                            // briefly so 5's real (-1, -1) receipt is always processed while 11 is still pending.
                            if (sendReceipt.getSequenceId() == 11L && !duplicateReceiptSeen.get()) {
                                heldPendingReceipt.set(new CommandSendReceipt().copyFrom(sendReceipt));
                                return;
                            }
                            if (sendReceipt.getSequenceId() == 5L) {
                                super.handleSendReceipt(sendReceipt);
                                pendingCountAfterDuplicateReceipt.set(producerRef.get().getPendingQueueSize());
                                duplicateReceiptSeen.set(true);
                                CommandSendReceipt held = heldPendingReceipt.getAndSet(null);
                                if (held != null) {
                                    super.handleSendReceipt(held);
                                }
                                return;
                            }
                        }
                        super.handleSendReceipt(sendReceipt);
                    }
                });
             Consumer<Long> consumer = client.newConsumer(Schema.INT64)
                     .topic(topic)
                     .subscriptionName("sub")
                     .subscribe();
             Producer<Long> producer = client.newProducer(Schema.INT64)
                     .topic(topic)
                     .enableBatching(enableBatching)
                     .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                     .sendTimeout(0, TimeUnit.SECONDS)
                     .create()) {
            for (long id = 1; id <= 10; id++) {
                if (enableBatching) {
                    producer.newMessage().sequenceId(id).value(id).sendAsync();
                } else {
                    producer.newMessage().sequenceId(id).value(id).send();
                }
            }
            if (enableBatching) {
                producer.flush();
            }

            ProducerImpl<Long> producerImpl = (ProducerImpl<Long>) producer;
            producerRef.set(producerImpl);
            ClientCnx cnx = producerImpl.getClientCnx();
            interceptReceipts.set(true);

            CompletableFuture<MessageId> pending = producer.newMessage().sequenceId(11L).value(11L).sendAsync();
            CompletableFuture<MessageId> duplicate = producer.newMessage().sequenceId(5L).value(5L).sendAsync();
            if (enableBatching) {
                producer.flushAsync();
            }

            assertThat(duplicate).as("duplicate must complete immediately on broker receipt")
                    .succeedsWithin(Duration.ofSeconds(10))
                    .isEqualTo(new MessageIdImpl(-1L, -1L, -1));
            assertThat(pending).as("earlier pending send must complete normally")
                    .succeedsWithin(Duration.ofSeconds(10));
            assertThat(pendingCountAfterDuplicateReceipt.get())
                    .as("only sequence 11 should remain pending right after duplicate 5's receipt")
                    .isEqualTo(1);

            CompletableFuture<MessageId> after = producer.newMessage().sequenceId(12L).value(12L).sendAsync();
            if (enableBatching) {
                producer.flushAsync();
            }
            assertThat(after).as("subsequent send must succeed on the same connection")
                    .succeedsWithin(Duration.ofSeconds(10));
            assertThat(cnx.ctx().channel().isActive()).as("shared connection must remain open").isTrue();
            assertThat(producerImpl.getClientCnx())
                    .as("producer must keep the same connection").isSameAs(cnx);

            List<Long> received = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                Message<Long> msg = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(msg).isNotNull();
                received.add(msg.getValue());
                consumer.acknowledge(msg);
            }
            assertThat(received).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L);
            assertThat(consumer.receive(500, TimeUnit.MILLISECONDS)).isNull();
        }
    }
}
