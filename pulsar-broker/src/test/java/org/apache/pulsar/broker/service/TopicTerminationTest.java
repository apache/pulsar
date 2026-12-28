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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.util.HashedWheelTimer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAllowedException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderListener;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicTerminationTest extends SharedPulsarBaseTest {

    private static final String SUBSCRIPTION = "my-sub";

    @DataProvider
    public Object[][] backlogRemoval() {
        return new Object[][] {
                {SubscriptionType.Shared, "clear"},
                {SubscriptionType.Failover, "clear"},
                {SubscriptionType.Exclusive, "skip"},
                {SubscriptionType.Key_Shared, "expire"},
                {SubscriptionType.Shared, "ttl"},
                {SubscriptionType.Shared, "quota"}
        };
    }

    @Test(dataProvider = "backlogRemoval")
    public void testEndAfterBacklogRemoval(SubscriptionType type, String operation) throws Exception {
        String topic = newTopicName();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub").subscriptionType(type).subscribe();
        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        MessageId first = producer.send(new byte[1]);
        MessageId last = producer.send(new byte[1]);
        assertEquals(consumer.receive(5, TimeUnit.SECONDS).getMessageId(), first);
        assertEquals(consumer.receive(5, TimeUnit.SECONDS).getMessageId(), last);
        BrokerService broker = getPulsar().getBrokerService();
        PersistentTopic persistentTopic = (PersistentTopic) broker.getTopicReference(topic).orElseThrow();
        var subscription = persistentTopic.getSubscription("sub");
        Awaitility.await().until(((ManagedCursorImpl) subscription.getCursor())::hasPendingReadRequest);
        admin.topics().terminateTopicAsync(topic).get();
        admin.topics().skipMessages(topic, "sub", 1);
        assertEquals(subscription.getNumberOfEntriesInBacklog(true), 1L);
        assertFalse(consumer.hasReachedEndOfTopic());
        switch (operation) {
            case "clear" -> admin.topics().skipAllMessages(topic, "sub");
            case "skip" -> admin.topics().skipMessages(topic, "sub", 1);
            case "expire" -> admin.topics().expireMessages(topic, "sub", last, false);
            case "ttl" -> Awaitility.await().until(() -> subscription.expireMessages(1));
            case "quota" -> {
                BacklogQuotaType quotaType = BacklogQuotaType.destination_storage;
                persistentTopic.getHierarchyTopicPolicies().getBackLogQuotaMap().get(quotaType).updateTopicValue(
                        BacklogQuota.builder().limitSize(0)
                                .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                                .build(), false);
                broker.getBacklogQuotaManager().handleExceededBacklogQuota(persistentTopic, quotaType, false);
            }
            default -> throw new AssertionError(operation);
        }
        Awaitility.await().until(() -> subscription.getNumberOfEntriesInBacklog(true) == 0);
        Awaitility.await().until(consumer::hasReachedEndOfTopic);
    }

    @Test
    public void testSimpleTermination() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        /* MessageId msgId1 = */producer.send("test-msg-1".getBytes());
        /* MessageId msgId2 = */producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        try {
            producer.send("test-msg-4".getBytes());
            fail("Should have thrown exception");
        } catch (PulsarClientException.TopicTerminatedException e) {
            // Expected
        }
    }

    @Test(groups = "broker")
    public void testCreateProducerOnTerminatedTopic() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        /* MessageId msgId1 = */producer.send("test-msg-1".getBytes());
        /* MessageId msgId2 = */producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        try {
            pulsarClient.newProducer().topic(topicName).create();
            fail("Should have thrown exception");
        } catch (PulsarClientException.TopicTerminatedException e) {
            // Expected
        }
    }

    @Test(groups = "broker")
    public void testCreatingProducerTasksCleanupWhenOnTerminatedTopic() throws Exception {
        String topicName = newTopicName();
        // Use a dedicated PulsarClient so that the timer is not shared with other tests.
        // The original test asserted timer.pendingTimeouts() == 0, which is unreliable
        // when using the shared pulsarClient because other tests' producers/consumers
        // may leave pending timeouts in the shared HashedWheelTimer.
        @Cleanup
        PulsarClient client = newPulsarClient();

        Producer<byte[]> producer = client.newProducer().topic(topicName)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        producer.send("msg-1".getBytes());
        producer.send("msg-2".getBytes());
        MessageId msgId3 = producer.send("msg-3".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);
        producer.close();

        try {
            client.newProducer().topic(topicName).create();
            fail("Should have thrown exception");
        } catch (PulsarClientException.TopicTerminatedException e) {
            // Expected
        }
        HashedWheelTimer timer = (HashedWheelTimer) ((PulsarClientImpl) client).timer();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(timer.pendingTimeouts(), 0));
    }

    @Test(timeOut = 20000)
    public void testTerminateWhilePublishing() throws Exception {
        String topicName = newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .sendTimeout(5, TimeUnit.SECONDS)
            .create();

        CyclicBarrier barrier = new CyclicBarrier(2);
        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        Thread t = new Thread(() -> {
            try {
                barrier.await();
            } catch (InterruptedException | BrokenBarrierException e) {
                ///
            }

            for (int i = 0; i < 1000; i++) {
                futures.add(producer.sendAsync("test".getBytes()));
            }
        });
        t.start();

        barrier.await();

        admin.topics().terminateTopicAsync(topicName).get();

        t.join();

        // Ensure all futures are done. Also, once a future is failed, everything
        // else after that should have failed
        boolean alreadyFailed = false;

        try {
            FutureUtil.waitForAll(futures).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // Ignore for now, check is below
        }

        for (int i = 0; i < 1000; i++) {
            assertTrue(futures.get(i).isDone());
            if (alreadyFailed) {
                assertTrue(futures.get(i).isCompletedExceptionally());
            }

            alreadyFailed = futures.get(i).isCompletedExceptionally();
        }
    }

    /**
     * A send that fails because the topic was terminated must not have been persisted: a producer that re-sends it
     * elsewhere, as the V5 client does to the successors of a sealed segment, would store it twice.
     */
    @Test(timeOut = 30000)
    public void testTerminateWhilePublishingFailsOnlyUnpersistedMessages() throws Exception {
        String topicName = newTopicName();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .sendTimeout(10, TimeUnit.SECONDS)
                .create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        CompletableFuture<MessageId> terminate = null;
        for (int i = 0; !(terminate != null && terminate.isDone()) && i < 100_000; i++) {
            futures.add(producer.sendAsync(String.valueOf(i).getBytes()));
            if (i == 200) {
                terminate = admin.topics().terminateTopicAsync(topicName);
            }
        }
        terminate.get(10, TimeUnit.SECONDS);
        try {
            FutureUtil.waitForAll(futures).get(20, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            // Checked below
        }

        List<Integer> persisted = new ArrayList<>();
        while (!consumer.hasReachedEndOfTopic()) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            persisted.add(Integer.parseInt(new String(msg.getValue())));
            consumer.acknowledge(msg);
        }
        List<Integer> failedButPersisted = persisted.stream()
                .filter(i -> futures.get(i).isCompletedExceptionally())
                .toList();
        assertTrue(failedButPersisted.isEmpty(), "persisted messages reported as failed: " + failedButPersisted
                + " of " + persisted.size() + " persisted, " + futures.size() + " sent");
    }

    @Test(groups = "broker")
    public void testDoubleTerminate() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        /* MessageId msgId1 = */producer.send("test-msg-1".getBytes());
        /* MessageId msgId2 = */producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        // Terminate it again
        lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);
    }

    @Test(groups = "broker")
    public void testTerminatePartitionedTopic() throws Exception {
        String topicName = newTopicName();
        admin.topics().createPartitionedTopic(topicName, 4);

        try {
            admin.topics().terminateTopicAsync(topicName).get();
            fail("Should have failed");
        } catch (ExecutionException ee) {
            assertEquals(ee.getCause().getClass(), NotAllowedException.class);
        }
    }

    @Test(timeOut = 20000)
    public void testSimpleTerminationConsumer() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-sub").subscribe();

        MessageId msgId1 = producer.send("test-msg-1".getBytes());
        MessageId msgId2 = producer.send("test-msg-2".getBytes());

        Message<byte[]> msg1 = consumer.receive();
        assertEquals(msg1.getMessageId(), msgId1);
        consumer.acknowledge(msg1);

        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        assertFalse(consumer.hasReachedEndOfTopic());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        Message<byte[]> msg2 = consumer.receive();
        assertEquals(msg2.getMessageId(), msgId2);
        consumer.acknowledge(msg2);

        Message<byte[]> msg3 = consumer.receive();
        assertEquals(msg3.getMessageId(), msgId3);
        consumer.acknowledge(msg3);

        Message<byte[]> msg4 = consumer.receive(100, TimeUnit.MILLISECONDS);
        assertNull(msg4);

        Awaitility.await().untilAsserted(() -> assertTrue(consumer.hasReachedEndOfTopic()));
    }

    @Test(timeOut = 20000)
    public void testSimpleTerminationMessageListener() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        CountDownLatch latch = new CountDownLatch(1);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-sub").messageListener(new MessageListener<byte[]>() {

                    @Override
                    public void received(Consumer<byte[]> consumer, Message<byte[]> msg) {
                        // do nothing
                    }

                    @Override
                    public void reachedEndOfTopic(Consumer<byte[]> consumer) {
                        latch.countDown();
                        assertTrue(consumer.hasReachedEndOfTopic());
                    }
                }).subscribe();

        /* MessageId msgId1 = */ producer.send("test-msg-1".getBytes());
        /* MessageId msgId2 = */ producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        consumer.acknowledgeCumulative(msgId3);

        Awaitility.await().untilAsserted(() -> assertFalse(consumer.hasReachedEndOfTopic()));

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertTrue(consumer.hasReachedEndOfTopic());
    }

    @Test(timeOut = 20000)
    public void testSimpleTerminationReader() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        MessageId msgId1 = producer.send("test-msg-1".getBytes());
        MessageId msgId2 = producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(topicName).startMessageId(MessageId.earliest).create();

        Message<byte[]> msg1 = reader.readNext();
        assertEquals(msg1.getMessageId(), msgId1);

        Message<byte[]> msg2 = reader.readNext();
        assertEquals(msg2.getMessageId(), msgId2);

        Message<byte[]> msg3 = reader.readNext();
        assertEquals(msg3.getMessageId(), msgId3);

        Message<byte[]> msg4 = reader.readNext(100, TimeUnit.MILLISECONDS);
        assertNull(msg4);

        Awaitility.await().untilAsserted(() -> assertTrue(reader.hasReachedEndOfTopic()));
    }

    @Test(timeOut = 20000)
    public void testSimpleTerminationReaderListener() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        CountDownLatch latch = new CountDownLatch(1);

        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(topicName).startMessageId(MessageId.latest)
                .readerListener(new ReaderListener<byte[]>() {
                    @Override
                    public void received(Reader<byte[]> reader, Message<byte[]> msg) {
                        // do nothing
                    }

                    @Override
                    public void reachedEndOfTopic(Reader<byte[]> reader) {
                        latch.countDown();
                        assertTrue(reader.hasReachedEndOfTopic());
                    }
                }).create();

        /* MessageId msgId1 = */ producer.send("test-msg-1".getBytes());
        /* MessageId msgId2 = */ producer.send("test-msg-2".getBytes());
        MessageId msgId3 = producer.send("test-msg-3".getBytes());

        Awaitility.await().untilAsserted(() -> assertFalse(reader.hasReachedEndOfTopic()));

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId3);

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertTrue(reader.hasReachedEndOfTopic());
    }

    @Test(timeOut = 20000)
    public void testSubscribeOnTerminatedTopic() throws Exception {
        String topicName = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        /* MessageId msgId1 = */ producer.send("test-msg-1".getBytes());
        MessageId msgId2 = producer.send("test-msg-2".getBytes());

        MessageId lastMessageId = admin.topics().terminateTopicAsync(topicName).get();
        assertEquals(lastMessageId, msgId2);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-sub").subscribe();

        Awaitility.await().untilAsserted(() -> assertTrue(consumer.hasReachedEndOfTopic()));
    }

    @Test(timeOut = 20000)
    public void testSubscribeOnTerminatedTopicWithNoMessages() throws Exception {
        String topicName = newTopicName();
        pulsarClient.newProducer().topic(topicName)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        admin.topics().terminateTopicAsync(topicName).get();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("my-sub").subscribe();

        Awaitility.await().untilAsserted(() -> assertTrue(consumer.hasReachedEndOfTopic()));
    }

    @DataProvider
    public Object[][] sharedSubscriptionTypes() {
        return new Object[][] {{SubscriptionType.Shared}, {SubscriptionType.Key_Shared}};
    }

    /**
     * The read that waits for new entries when the topic is terminated stays pending while a consumer is connected, so
     * it can't report the end of the topic to a consumer that joins later.
     */
    @Test(dataProvider = "sharedSubscriptionTypes", timeOut = 30000)
    public void testEndOfTopicForConsumerJoiningAfterTermination(SubscriptionType subscriptionType) throws Exception {
        String topicName = newTopicName();
        EndOfTopicListener listener1 = new EndOfTopicListener();
        @Cleanup
        Consumer<byte[]> consumer1 = subscribe(topicName, subscriptionType, listener1);
        publishAndDrain(topicName);

        admin.topics().terminateTopicAsync(topicName).get();
        Awaitility.await().untilAsserted(() -> assertThat(listener1.notifications).hasValue(1));

        EndOfTopicListener listener2 = new EndOfTopicListener();
        @Cleanup
        Consumer<byte[]> consumer2 = subscribe(topicName, subscriptionType, listener2);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(listener2.notifications)
                .describedAs("notifications of the consumer that joined after the termination").hasValue(1));
        assertThat(consumer2.hasReachedEndOfTopic()).isTrue();

        // A later flow request must not notify a consumer again
        var brokerConsumers = getTopicReference(topicName).get().getSubscription(SUBSCRIPTION).getConsumers();
        assertThat(brokerConsumers).hasSize(2);
        for (var brokerConsumer : brokerConsumers) {
            int permitsBefore = brokerConsumer.getAvailablePermitsForDispatcherRemoval();
            brokerConsumer.flowPermits(1);
            // These permits are only counted once the dispatcher handles the flow request
            Awaitility.await().until(() -> brokerConsumer.getAvailablePermitsForDispatcherRemoval() > permitsBefore);
        }
        assertNotifiedOnce(listener1, listener2);

        // An acknowledgment that finds the backlog empty notifies all consumers. It can reach a joining consumer
        // after that consumer was notified on its flow request.
        PersistentTopic topic = (PersistentTopic) getTopicReference(topicName).get();
        topic.getSubscription(SUBSCRIPTION).acknowledgeMessageAsync(
                List.of(topic.getManagedLedger().getLastConfirmedEntry()), AckType.Individual, Map.of()).get();
        assertNotifiedOnce(listener1, listener2);
    }

    @Test(dataProvider = "sharedSubscriptionTypes", timeOut = 30000)
    public void testEndOfTopicForConsumerJoiningDuringTermination(SubscriptionType subscriptionType) throws Exception {
        String topicName = newTopicName();
        EndOfTopicListener listener1 = new EndOfTopicListener();
        @Cleanup
        Consumer<byte[]> consumer1 = subscribe(topicName, subscriptionType, listener1);
        publishAndDrain(topicName);

        // The termination completes on the executor of the managed ledger
        PersistentTopic topic = (PersistentTopic) getTopicReference(topicName).get();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) topic.getManagedLedger();
        CountDownLatch completeTermination = new CountDownLatch(1);
        ledger.getExecutor().execute(() -> Uninterruptibles.awaitUninterruptibly(completeTermination));
        try {
            CompletableFuture<MessageId> termination = admin.topics().terminateTopicAsync(topicName);
            Awaitility.await().until(ledger::isTerminated);

            EndOfTopicListener listener2 = new EndOfTopicListener();
            @Cleanup
            Consumer<byte[]> consumer2 = subscribe(topicName, subscriptionType, listener2);
            // Wait until the dispatcher has handled the flow requests of both consumers
            Awaitility.await().untilAsserted(() -> assertThat(topic.getSubscription(SUBSCRIPTION).getConsumers())
                    .hasSize(2)
                    .allMatch(consumer -> consumer.getAvailablePermitsForDispatcherRemoval() > 0));
            assertThat(termination).isNotDone();
            // Messages can still be written until the termination has completed, so it is too early to tell the end
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(listener2.notifications).hasValue(0));

            completeTermination.countDown();
            termination.get();
            assertNotifiedOnce(listener1, listener2);
        } finally {
            completeTermination.countDown();
        }
    }

    private Consumer<byte[]> subscribe(String topicName, SubscriptionType subscriptionType,
                                       EndOfTopicListener listener) throws PulsarClientException {
        return pulsarClient.newConsumer().topic(topicName)
                .subscriptionName(SUBSCRIPTION)
                .subscriptionType(subscriptionType)
                .messageListener(listener)
                .subscribe();
    }

    /**
     * Publishes a message and waits until it is acknowledged and the dispatcher waits for new entries.
     */
    private void publishAndDrain(String topicName) throws Exception {
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.send("test-msg".getBytes());

        PersistentTopic topic = (PersistentTopic) getTopicReference(topicName).get();
        Awaitility.await().untilAsserted(() -> {
            assertThat(topic.getSubscription(SUBSCRIPTION).getNumberOfEntriesInBacklog(true)).isZero();
            assertThat(((ManagedLedgerImpl) topic.getManagedLedger()).getWaitingCursorsCount()).isEqualTo(1);
        });
    }

    private static void assertNotifiedOnce(EndOfTopicListener... listeners) {
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(listeners).allSatisfy(listener -> assertThat(listener.notifications).hasValue(1)));
    }

    private static class EndOfTopicListener implements MessageListener<byte[]> {
        private final AtomicInteger notifications = new AtomicInteger();

        @Override
        public void received(Consumer<byte[]> consumer, Message<byte[]> msg) {
            consumer.acknowledgeAsync(msg);
        }

        @Override
        public void reachedEndOfTopic(Consumer<byte[]> consumer) {
            notifications.incrementAndGet();
        }
    }
}
