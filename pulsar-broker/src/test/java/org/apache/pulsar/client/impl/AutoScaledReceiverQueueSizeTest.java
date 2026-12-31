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


import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class AutoScaledReceiverQueueSizeTest extends SharedPulsarBaseTest {

    @Override
    protected boolean checkClientHandlesClosed() {
        return true;
    }

    @Test
    public void testConsumerImpl() throws PulsarClientException {
        String topic = "persistent://" + getNamespace() + "/testConsumerImpl" + System.currentTimeMillis();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .receiverQueueSize(3)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 1);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        producer.send(data);
        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertNotNull(consumer.receive());
        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");

        //this will trigger receiver queue size expanding.
        Assert.assertNull(consumer.receive(0, TimeUnit.MILLISECONDS));

        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 2);
        Assert.assertFalse(consumer.scaleReceiverQueueHint.get());

        for (int i = 0; i < 5; i++) {
            producer.send(data);
            producer.send(data);
            Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
            Assert.assertNotNull(consumer.receive());
            Assert.assertNotNull(consumer.receive());
            // queue maybe full, but no empty receive, so no expanding
            Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 2);
        }

        producer.send(data);
        producer.send(data);
        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertNotNull(consumer.receive());
        Assert.assertNotNull(consumer.receive());
        Assert.assertNull(consumer.receive(0, TimeUnit.MILLISECONDS));
        // queue is full, with empty receive, expanding to max size
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 3);
    }

    @Test
    public void testConsumerImplBatchReceive() throws PulsarClientException {
        String topic = "persistent://" + getNamespace() + "/testConsumerImplBatchReceive" + System.currentTimeMillis();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(5).build())
                .receiverQueueSize(20)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();

        int currentSize = 8;
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), currentSize);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        for (int i = 0; i < 10; i++) { // just run a few times.
            for (int j = 0; j < 5; j++) {
                producer.send(data);
            }
            Awaitility.await().until(() -> consumer.incomingMessages.size() == 5);
            log.info()
                    .attr("i", i)
                    .attr("expandReceiverQueueHint", consumer.scaleReceiverQueueHint.get())
                    .attr("permits", consumer.getAvailablePermits())
                    .log("i= ,expandReceiverQueueHint: ,local permits");
            Assert.assertEquals(consumer.batchReceive().size(), 5);
            Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), currentSize);
            log.info()
                    .attr("getCurrentReceiverQueueSize", consumer.getCurrentReceiverQueueSize())
                    .log("getCurrentReceiverQueueSize");
        }

        //clear local available permits.
        int n = currentSize / 2 - consumer.getAvailablePermits();
        for (int i = 0; i < n; i++) {
            producer.send(data);
            consumer.receive();
        }
        Assert.assertEquals(consumer.getAvailablePermits(), 0);

        for (int i = 0; i < currentSize; i++) {
            producer.send(data);
        }

        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertEquals(consumer.batchReceive().size(), 5);

        //trigger expanding
        consumer.batchReceiveAsync();
        Awaitility.await().until(() -> consumer.getCurrentReceiverQueueSize() == currentSize * 2);
        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
    }

    @Test
    public void testBatchReceiveRespectsReceiverQueueSize() throws Exception {
        String topic = newTopicName();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .receiverQueueSize(10)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(9).build())
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        for (int i = 0; i < 18; i++) {
            producer.send(new byte[1]);
        }

        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 10);
        Assert.assertEquals(consumer.numMessagesInQueue(), 10);
        // After the first batch, holding back four permits would leave only six messages for the next batch.
        Assert.assertEquals(consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS).size(), 9);
        Assert.assertEquals(consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS).size(), 9);

        // Permits can also accumulate while another batch is already waiting.
        var first = consumer.batchReceiveAsync();
        var second = consumer.batchReceiveAsync();
        for (int i = 0; i < 18; i++) {
            producer.send(new byte[1]);
        }
        Assert.assertEquals(first.get(10, TimeUnit.SECONDS).size(), 9);
        Assert.assertEquals(second.get(10, TimeUnit.SECONDS).size(), 9);
    }

    @Test(timeOut = 20000)
    public void testBatchReceiveMaxBytesOnlyGrowsQueue() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        for (int i = 0; i < 100; i++) {
            producer.send(new byte[100]);
        }
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(1000)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(1000).build())
                .subscribe();

        Messages<byte[]> batch = consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS);
        Assert.assertEquals(batch.size(), 10);
    }

    @Test(timeOut = 20000)
    public void testBatchReceiveGrowsPastFirstProducerBatch() throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                .batchingMaxMessages(10).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            sends.add(producer.sendAsync(new byte[100]));
        }
        FutureUtil.waitForAll(sends).get(10, TimeUnit.SECONDS);
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic).subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(5000).build())
                .subscribe();

        // The first permit delivers ten messages. One doubling still leaves the queue full.
        Awaitility.await().until(() -> consumer.numMessagesInQueue() == 10);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 1);
        Assert.assertEquals(consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS).size(), 50);
    }

    @Test(timeOut = 20000)
    public void testPausedBatchReceiveTimesOutWithLargeQueueLimit() throws Exception {
        String topic = newTopicName();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic).subscriptionName("my-sub")
                .receiverQueueSize(Integer.MAX_VALUE)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(1000)
                        .timeout(100, TimeUnit.MILLISECONDS).build())
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        producer.send(new byte[100]);
        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        consumer.pause();

        // Exercise the last doubling with the existing growth hint without queuing a billion messages.
        consumer.setCurrentReceiverQueueSize(1 << 30);
        Assert.assertEquals(consumer.batchReceiveAsync().get(5, TimeUnit.SECONDS).size(), 1);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), Integer.MAX_VALUE);
    }

    @DataProvider
    public Object[][] pauseBeforeDelivery() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "pauseBeforeDelivery", timeOut = 20000)
    public void testPausedBatchReceivePreservesPermitsOnResume(boolean pauseBeforeDelivery) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic).subscriptionName("my-sub")
                .receiverQueueSize(Integer.MAX_VALUE)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(2000)
                        .timeout(2, TimeUnit.SECONDS).build())
                .subscribe();

        // Flush a single producer batch either before pausing or while the batch receive is pending.
        for (int i = 0; i < 10; i++) {
            producer.sendAsync(new byte[100]);
        }
        if (pauseBeforeDelivery) {
            // The broker can still send a batch on the permit granted before the pause.
            Awaitility.await().until(() -> admin.topics().getStats(topic).getSubscriptions().get("my-sub")
                    .getConsumers().get(0).getAvailablePermits() == 1);
        } else {
            producer.flush();
            Awaitility.await().until(() -> consumer.numMessagesInQueue() == 10);
        }

        consumer.pause();
        var batch = consumer.batchReceiveAsync();
        if (pauseBeforeDelivery) {
            Awaitility.await().until(consumer::hasPendingBatchReceive);
            producer.flush();
        }
        Assert.assertEquals(batch.get(5, TimeUnit.SECONDS).size(), 10);
        consumer.resume();
        producer.send(new byte[100]);
        Assert.assertNotNull(consumer.receive(5, TimeUnit.SECONDS), "Held permits: " + consumer.getAvailablePermits());
    }

    @DataProvider
    public Object[][] resumeBeforeBatchReceive() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "resumeBeforeBatchReceive", timeOut = 30000)
    public void testBatchReceiveAfterQueueShrinksWhilePaused(boolean resumeFirst) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) client.newConsumer()
                .topic(topic).subscriptionName("my-sub")
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(3200).build())
                .subscribe();

        // Grow the queue to 32 and return all 32 permits to the broker.
        var first = consumer.batchReceiveAsync();
        for (int i = 0; i < 32; i++) {
            producer.send(new byte[100]);
        }
        Assert.assertEquals(first.get(5, TimeUnit.SECONDS).size(), 32);
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 32);

        // Consume eight messages while paused, then let the remaining broker permits fill 24 slots.
        consumer.pause();
        for (int i = 0; i < 8; i++) {
            producer.send(new byte[100]);
        }
        Awaitility.await().until(() -> consumer.numMessagesInQueue() == 8);
        for (int i = 0; i < 8; i++) {
            Assert.assertNotNull(consumer.receive(5, TimeUnit.SECONDS));
        }
        for (int i = 0; i < 32; i++) {
            producer.send(new byte[100]);
        }
        Awaitility.await().until(() -> consumer.numMessagesInQueue() == 24);
        Assert.assertEquals(consumer.getAvailablePermits(), 8);

        // Cross the client's shrink threshold, then release the memory before resuming.
        MemoryLimitController memory = consumer.getMemoryLimitController().orElseThrow();
        memory.forceReserveMemory(memory.memoryLimit());
        memory.releaseMemory(memory.memoryLimit());
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 16);
        Assert.assertEquals(consumer.getAvailablePermits(), -8);

        if (resumeFirst) {
            consumer.resume();
        }
        var batch = consumer.batchReceiveAsync();
        if (!resumeFirst) {
            Awaitility.await().until(consumer::hasPendingBatchReceive);
            consumer.resume();
        }
        Assert.assertEquals(batch.get(5, TimeUnit.SECONDS).size(), 32);
    }

    @DataProvider(name = "multiTopicsConsumerType")
    public Object[][] multiTopicsConsumerType() {
        return new Object[][] {{"topics"}, {"partitioned"}, {"pattern"}};
    }

    @Test(timeOut = 20000, dataProvider = "multiTopicsConsumerType")
    public void testMultiTopicsBatchReceiveMaxBytesOnlyGrowsQueue(String type) throws Exception {
        String base = newTopicName();
        List<String> topicsToPublish = new ArrayList<>();
        ConsumerBuilder<byte[]> builder = pulsarClient.newConsumer()
                .subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(1000)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(50000).build());
        switch (type) {
            case "topics":
                String topic0 = base + "-0";
                String topic1 = base + "-1";
                topicsToPublish.add(topic0);
                topicsToPublish.add(topic1);
                builder.topic(topic0, topic1);
                break;
            case "partitioned":
                admin.topics().createPartitionedTopic(base, 3);
                topicsToPublish.add(base);
                builder.topic(base);
                break;
            default:
                String patternTopic0 = base + "-0";
                String patternTopic1 = base + "-1";
                topicsToPublish.add(patternTopic0);
                topicsToPublish.add(patternTopic1);
                builder.topicsPattern(base + ".*");
                break;
        }
        for (String topic : topicsToPublish) {
            try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
                for (int i = 0; i < 2000; i++) {
                    producer.send(new byte[100]);
                }
            }
        }
        @Cleanup
        Consumer<byte[]> consumer = builder.subscribe();

        Messages<byte[]> batch = consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS);
        Assert.assertEquals(batch.size(), 500);
    }

    @Test(timeOut = 20000)
    public void testMultiTopicsBatchReceiveResumesPausedConsumerAfterQueueGrows() throws Exception {
        String topic0 = newTopicName();
        String topic1 = newTopicName();
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic0).enableBatching(false).create()) {
            for (int i = 0; i < 2000; i++) {
                producer.send(new byte[100]);
            }
        }
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic0, topic1)
                .subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(1000)
                .autoScaledReceiverQueueSizeEnabled(true)
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(-1).maxNumBytes(60000).build())
                .subscribe();
        MultiTopicsConsumerImpl<?> multiTopicsConsumer = (MultiTopicsConsumerImpl<?>) consumer;
        // The first handoff can pause the child with just two messages in the shared queue. Drain that
        // handoff once the child has enough buffered to fill the queue even after a single doubling.
        Awaitility.await().until(() -> multiTopicsConsumer.pausedConsumers.stream()
                .anyMatch(c -> c.numMessagesInQueue() >= 4));
        for (int i = multiTopicsConsumer.incomingMessages.size(); i > 0; i--) {
            consumer.receive();
        }
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(() -> !multiTopicsConsumer.pausedConsumers.isEmpty()
                        && multiTopicsConsumer.incomingMessages.size() >= 4);

        Messages<byte[]> batch = consumer.batchReceiveAsync().get(10, TimeUnit.SECONDS);
        Assert.assertEquals(batch.size(), 600);
    }

    @Test
    public void testMultiConsumerImpl() throws Exception {
        String topic = "persistent://" + getNamespace() + "/testMultiConsumerImpl" + System.currentTimeMillis();
        admin.topics().createPartitionedTopic(topic, 3);
        @Cleanup
        MultiTopicsConsumerImpl<byte[]> consumer = (MultiTopicsConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .receiverQueueSize(10)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();

        //queue size will be adjusted to partition number.
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 3));

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        for (int i = 0; i < 3; i++) {
            producer.send(data);
        }
        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        for (int i = 0; i < 3; i++) {
            Assert.assertNotNull(consumer.receive());
        }
        Assert.assertTrue(consumer.scaleReceiverQueueHint.get());
        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 3); // queue size no change

        //this will trigger receiver queue size expanding.
        Assert.assertNull(consumer.receive(0, TimeUnit.MILLISECONDS));

        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 6);
        Assert.assertFalse(consumer.scaleReceiverQueueHint.get()); //expandReceiverQueueHint is reset.

        for (int i = 0; i < 5; i++) {
            for (int j = 0; j < 6; j++) {
                producer.send(data);
            }
            for (int j = 0; j < 6; j++) {
                Assert.assertNotNull(consumer.receive());
            }
            log.info()
                    .attr("i", i)
                    .attr("currentReceiverQueueSize", consumer.getCurrentReceiverQueueSize())
                    .attr("expandReceiverQueueHint", consumer.scaleReceiverQueueHint)
                    .log("i= ,currentReceiverQueueSize= ,expandReceiverQueueHint");
            // queue maybe full, but no empty receive, so no expanding
            Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 6);
        }

        for (int j = 0; j < 6; j++) {
            producer.send(data);
        }
        Awaitility.await().until(() -> consumer.scaleReceiverQueueHint.get());
        for (int j = 0; j < 6; j++) {
            Assert.assertNotNull(consumer.receive());
        }
        Assert.assertNull(consumer.receive(0, TimeUnit.MILLISECONDS));
        // queue is full, with empty receive, expanding to max size
        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 10);
    }

    @Test
    public void testMultiConsumerImplBatchReceive() throws PulsarClientException, PulsarAdminException {
        String topic = "persistent://" + getNamespace() + "/testMultiConsumerImplBatchReceive"
                + System.currentTimeMillis();
        admin.topics().createPartitionedTopic(topic, 3);
        @Cleanup
        MultiTopicsConsumerImpl<byte[]> consumer = (MultiTopicsConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .batchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(5).build())
                .receiverQueueSize(20)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();

        //receiver queue size init as 5.
        int currentSize = 5;
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), currentSize);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        for (int i = 0; i < 10; i++) { // just run a few times.
            for (int j = 0; j < 5; j++) {
                producer.send(data);
            }
            log.info()
                    .attr("i", i)
                    .attr("expandReceiverQueueHint", consumer.scaleReceiverQueueHint.get())
                    .attr("permits", consumer.getAvailablePermits())
                    .log("i= ,expandReceiverQueueHint: ,local permits");
            Awaitility.await().until(consumer::hasEnoughMessagesForBatchReceive);
            Assert.assertEquals(consumer.batchReceive().size(), 5);
            Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), currentSize);
            log.info()
                    .attr("getCurrentReceiverQueueSize", consumer.getCurrentReceiverQueueSize())
                    .log("getCurrentReceiverQueueSize");
        }

        for (int i = 0; i < currentSize; i++) {
            producer.send(data);
        }

        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertEquals(consumer.batchReceive().size(), 5);

        //trigger expanding
        consumer.batchReceiveAsync();
        Awaitility.await().until(() -> consumer.getCurrentReceiverQueueSize() == currentSize * 2);
        log.info()
                .attr("queueSize", consumer.getCurrentReceiverQueueSize())
                .log("Current receiver queue size");
    }

    @Test
    public void testNegativeClientMemory() throws Exception {
        final String topicName = "persistent://" + getNamespace() + "/testMemory-"
                + UUID.randomUUID().toString();
        final String subName = "my-sub";

        admin.topics().createPartitionedTopic(topicName, 3);

        // a client of its own, as the check is that this client's memory usage goes back to zero
        @Cleanup
        PulsarClient client = newPulsarClient();
        @Cleanup
        Producer<byte[]> producer = client.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();

        final int messages = 1000;
        List<CompletableFuture<MessageId>> messageIds = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            messageIds.add(producer.newMessage().key(i + "").value(("Message-" + i).getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(messageIds).get();


        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();


        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should greater that 0, current size is");
            Assert.assertTrue(size > 0);
        });


        for (int i = 0; i < messages; i++) {
            consumer.receive();
        }

        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should be 0, current size is");
            Assert.assertEquals(size, 0);
        });


        MemoryLimitController controller = ((PulsarClientImpl) client).getMemoryLimitController();
        Assert.assertEquals(controller.currentUsage(), 0);
        Assert.assertEquals(controller.currentUsagePercent(), 0);
    }

    @Test
    public void testWithoutMemoryLimit() throws PulsarClientException {
        @Cleanup
        PulsarClient clientWithoutMemoryLimit = PulsarClient.builder()
                .memoryLimit(0, SizeUnit.BYTES)
                .serviceUrl(getBrokerServiceUrl())
                .build();

        String topic = "persistent://" + getNamespace() + "/testWithoutMemoryLimit";
        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) clientWithoutMemoryLimit.newConsumer()
                .topic(topic)
                .subscriptionName("my-sub")
                .receiverQueueSize(3)
                .autoScaledReceiverQueueSizeEnabled(true)
                .subscribe();
        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 1);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        producer.send(data);
        Awaitility.await().until(consumer.scaleReceiverQueueHint::get);
        Assert.assertNotNull(consumer.receive());

        // this will trigger a receiver queue size expansion
        Assert.assertNull(consumer.receive(0, TimeUnit.MILLISECONDS));

        Assert.assertEquals(consumer.getCurrentReceiverQueueSize(), 2);
    }
}
