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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException.ProducerBusyException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerFencedException;
import org.apache.pulsar.client.api.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.PartitionedProducerImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Commands.ChecksumType;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ExclusiveProducerTest extends SharedPulsarBaseTest {

    @DataProvider(name = "topics")
    public static Object[][] topics() {
        return new Object[][] {
                { "persistent", Boolean.TRUE },
                { "persistent", Boolean.FALSE },
                { "non-persistent", Boolean.TRUE },
                { "non-persistent", Boolean.FALSE },
        };
    }

    @DataProvider(name = "accessMode")
    public static Object[][] accessMode() {
        return new Object[][] {
                // ProducerAccessMode, partitioned
                { ProducerAccessMode.Exclusive, Boolean.TRUE},
                { ProducerAccessMode.Exclusive, Boolean.FALSE },
                { ProducerAccessMode.ExclusiveWithFencing, Boolean.TRUE},
                { ProducerAccessMode.ExclusiveWithFencing, Boolean.FALSE },
                { ProducerAccessMode.WaitForExclusive, Boolean.TRUE },
                { ProducerAccessMode.WaitForExclusive, Boolean.FALSE }
        };
    }

    @DataProvider(name = "fencedAccessMode")
    public static Object[][] fencedAccessMode() {
        return new Object[][] {
                { ProducerAccessMode.Shared },
                { ProducerAccessMode.Exclusive },
                { ProducerAccessMode.ExclusiveWithFencing },
        };
    }

    @Test(dataProvider = "topics")
    public void simpleTest(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);
        simpleTest(topic);
    }

    private void simpleTest(String topic) throws Exception {

        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p1")
                .accessMode(ProducerAccessMode.Exclusive)
                .create();

        try {
            pulsarClient.newProducer(Schema.STRING)
                    .topic(topic)
                    .producerName("p-fail-1")
                    .accessMode(ProducerAccessMode.Exclusive)
                    .create();
            fail("Should have failed");
        } catch (ProducerFencedException e) {
            // Expected
        }

        try {
            pulsarClient.newProducer(Schema.STRING)
                    .topic(topic)
                    .producerName("p-fail-2")
                    .accessMode(ProducerAccessMode.Shared)
                    .create();
            fail("Should have failed");
        } catch (ProducerBusyException e) {
            // Expected
        }

        p1.close();

        // Now producer should be allowed to get in
        @Cleanup
        Producer<String> p2 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p2")
                .accessMode(ProducerAccessMode.Exclusive)
                .create();

        Producer<String> p3 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p3")
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();

        try {
            p2.send("test");
            fail("Should have failed");
        } catch (ProducerFencedException expected) {
        }

        // this should work
        p3.send("test");
        p3.close();

        // test now WaitForExclusive vs ExclusiveWithFencing

        @Cleanup
        PulsarClient pulsarClient2 = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .operationTimeout(2, TimeUnit.SECONDS)
                .build();

        Producer<String> p4 = pulsarClient2.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p4")
                .accessMode(ProducerAccessMode.Exclusive)
                .create();

        p4.send("test");

        // p5 will be waiting for the lock to be released
        CompletableFuture<Producer<String>> p5 = pulsarClient2.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p5")
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        // wait for all the Producers to be enqueued in order to prevent races
        waitForQueuedProducers(topic, 1);

        // p6 fences out all the current producers, even p5
        Producer<String> p6 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p6")
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();

        p6.send("test");

        // p7 is enqueued after p6
        CompletableFuture<Producer<String>> p7 = pulsarClient2.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p7")
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        // this should work, p6 is the owner
        p6.send("test");

        try {
            p4.send("test");
            fail("Should have failed");
        } catch (ProducerFencedException expected) {
        }

        // this should work, p6 is the owner
        p6.send("test");

        // p5 fails
        try {
            p5.get();
            fail("Should have failed");
        } catch (ExecutionException expected) {
            assertTrue(expected.getCause() instanceof ProducerFencedException,
                    "unexpected exception " + expected.getCause());
        }

        // this should work, p6 is the owner
        p6.send("test");

        p6.close();

        // p7 finally acquires the lock
        p7.get().send("test");
        p7.get().close();
    }

    @Test(dataProvider = "topics")
    public void testProducerTasksCleanupWhenUsingExclusiveProducers(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);

        // Use a dedicated client so we can assert zero pending timeouts without interference
        // from operations on the shared client.
        @Cleanup
        PulsarClient dedicatedClient = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .build();

        Producer<String> p1 = dedicatedClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Exclusive)
                .create();

        try {
            dedicatedClient.newProducer(Schema.STRING)
                    .topic(topic)
                    .accessMode(ProducerAccessMode.Exclusive)
                    .create();
            fail("Should have failed");
        } catch (ProducerFencedException e) {
            // Expected
        }

        p1.close();

        HashedWheelTimer timer = (HashedWheelTimer) ((PulsarClientImpl) dedicatedClient).timer();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(timer.pendingTimeouts(), 0));
    }

    @Test(dataProvider = "topics")
    public void testDroppedWaitForExclusiveConnectionDoesNotBlockSharedProducer(String type, boolean partitioned)
            throws Exception {
        String topic = newTopic(type, partitioned);

        @Cleanup
        Producer<String> shared = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Shared)
                .create();

        @Cleanup
        PulsarClient waiterClient = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .build();

        CompletableFuture<Producer<String>> queuedFuture = waiterClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        waitForQueuedProducers(topic, 1);
        assertFalse(queuedFuture.isDone());

        waiterClient.close();

        String queueTopic = admin.topics().getPartitionedTopicMetadata(topic).partitions > 0
                ? TopicName.get(topic).getPartition(0).toString() : topic;
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertEquals(
                ((AbstractTopic) getTopicReference(queueTopic).orElseThrow()).getWaitingProducersCount(), 0));

        @Cleanup
        Producer<String> anotherShared = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Shared)
                .create();
        anotherShared.send("after-waiter-disconnect");
    }

    @Test(dataProvider = "topics")
    public void testSharedProducerCloseWithWaitForExclusiveProducer(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);
        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Shared)
                .create();
        Producer<String> p2 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Shared)
                .create();
        CompletableFuture<Producer<String>> p3Future = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();
        // make sure p3Future is added to waitingExclusiveProducers, behind the broker producers p1 and p2
        waitForQueuedProducers(topic, 1);
        // now p3Future is still pending because p1,p2 are active in shared mode.
        assertFalse(p3Future.isDone());
        p1.close();
        p2.close();
        // close p1,p2 and p3Future should be done and return a producer.
        Awaitility.await().atMost(3, TimeUnit.SECONDS).untilAsserted(() -> {
            assertTrue(p3Future.isDone());
            assertTrue(p3Future.get().isConnected());
        });
        p3Future.get().close();
    }

    @Test(dataProvider = "topics")
    public void existingSharedProducer(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);

        @Cleanup
        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Shared)
                .create();

        try {
            pulsarClient.newProducer(Schema.STRING)
                    .topic(topic)
                    .accessMode(ProducerAccessMode.Exclusive)
                    .create();
            fail("Should have failed");
        } catch (ProducerFencedException e) {
            // Expected
        }
    }

    @Test(dataProvider = "accessMode")
    public void producerReconnection(ProducerAccessMode accessMode, boolean partitioned) throws Exception {
        String topic = newTopic("persistent", partitioned);

        @Cleanup
        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(accessMode)
                .create();

        p1.send("msg-1");

        admin.topics().unload(topic);

        p1.send("msg-2");
    }

    @Test(dataProvider = "accessMode")
    public void producerFenced(ProducerAccessMode accessMode, boolean partitioned) throws Exception {
        String topic = newTopic("persistent", partitioned);

        @Cleanup
        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(accessMode)
                .create();

        p1.send("msg-1");

        // Simulate a producer that takes over and fences p1 through the topic epoch
        if (!partitioned) {
            Topic t = getTopic(topic, false).get().get();
            CompletableFuture<?> f = ((AbstractTopic) t).incrementTopicEpoch(Optional.of(0L));
            f.get();
        } else {
            for (int i = 0; i < 3; i++) {
                String name = TopicName.get(topic).getPartition(i).toString();
                Topic t = getTopic(name, false).get().get();
                CompletableFuture<?> f = ((AbstractTopic) t).incrementTopicEpoch(Optional.of(0L));
                f.get();
            }
        }

        admin.topics().unload(topic);

        try {
            p1.send("msg-2");
            fail("Should have failed");
        } catch (ProducerFencedException e) {
            // Expected
        }
    }

    @Test(dataProvider = "topics")
    public void topicDeleted(String ignored, boolean partitioned) throws Exception {
        String topic = newTopic("persistent", partitioned);

        ProducerBuilder<String> producerBuilder = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.Exclusive);
        if (partitioned) {
            // The send after the deletion can only time out, see below
            producerBuilder.sendTimeout(2, TimeUnit.SECONDS);
        }
        @Cleanup
        Producer<String> p1 = producerBuilder.create();

        p1.send("msg-1");

        // Each connection attempt of a partition's producer increments its epoch
        Map<ProducerImpl<String>, Long> epochs = new HashMap<>();
        if (partitioned) {
            for (ProducerImpl<String> producer : ((PartitionedProducerImpl<String>) p1).getProducers()) {
                epochs.put(producer, producer.getConnectionHandler().getEpoch());
            }
            admin.topics().deletePartitionedTopic(topic, true);
        } else {
            admin.topics().delete(topic, true);
        }

        if (!partitioned) {
            // The producer should be able to publish again on the topic
            p1.send("msg-2");
        } else {
            // The partitioned topic is deleted, the producer should not be able to publish again on the topic.
            // Partitioned metadata is required to publish messages to the topic: once the broker has refused to
            // reconnect each partition's producer, a send can only time out.
            epochs.forEach((producer, epochBeforeDeletion) -> Awaitility.await().untilAsserted(() -> {
                // A reconnection was attempted, and failed: it left the producer without a cnx
                assertTrue(producer.getConnectionHandler().getEpoch() > epochBeforeDeletion);
                assertNull(producer.getClientCnx());
            }));
            assertThrows(TimeoutException.class, () -> p1.send("msg-2"));
        }
    }

    @Test(dataProvider = "topics")
    public void waitForExclusiveTest(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);

        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p1")
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .create();

        CompletableFuture<Producer<String>> fp2 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p2")
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        // This wait is made to ensure P2 is enqueued before P3. Because of the lookups
        // there's no strict guarantee they would be attempted in the same order otherwise
        waitForQueuedProducers(topic, 1);

        CompletableFuture<Producer<String>> fp3 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .producerName("p3")
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        waitForQueuedProducers(topic, 2);
        // The second producer should get queued
        assertFalse(fp2.isDone());
        assertFalse(fp3.isDone());

        p1.close();

        // Now P2 should get created
        Producer<String> p2 = fp2.get(1, TimeUnit.SECONDS);

        assertFalse(fp3.isDone());

        p2.close();

        // Now P3 should get created
        Producer<String> p3 = fp3.get(1, TimeUnit.SECONDS);
        p3.close();
    }

    @Test(dataProvider = "topics")
    public void waitForExclusiveWithClientTimeout(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .operationTimeout(1, TimeUnit.SECONDS)
                .build();

        Producer<String> p1 = client.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .create();

        CompletableFuture<Producer<String>> fp2 = client.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.WaitForExclusive)
                .createAsync();

        // Wait enough time to have caused an operation timeout on p2
        Thread.sleep(2000);

        // There should be timeout error, since the broker should reply immediately
        // with the instruction to wait
        assertFalse(fp2.isDone());

        p1.close();

        // Now P2 should get created
        fp2.get(1, TimeUnit.SECONDS);
    }

    @Test(dataProvider = "topics")
    public void exclusiveWithConsumers(String type, boolean partitioned) throws Exception {
        String topic = newTopic(type, partitioned);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("test")
                .subscribe();

        simpleTest(topic);
    }

    /**
     * Waits until the broker has queued {@code count} WaitForExclusive producers on the topic. A partitioned producer
     * waits on its first partition only, and creates its producers on the other partitions once it holds that one.
     */
    private void waitForQueuedProducers(String topic, int count) throws Exception {
        String queueTopic = admin.topics().getPartitionedTopicMetadata(topic).partitions > 0
                ? TopicName.get(topic).getPartition(0).toString() : topic;
        Awaitility.await().pollDelay(0, TimeUnit.MILLISECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(
                        ((AbstractTopic) getTopicReference(queueTopic).orElseThrow()).getWaitingProducersCount(),
                        count));
    }

    @Test
    public void testFencingDoesNotDeadlockWithConcurrentProducerClose() throws Exception {
        String topic = newTopic("persistent", false);
        @Cleanup
        Producer<String> p1 = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();
        AbstractTopic brokerTopic = (AbstractTopic) getTopicReference(topic).orElseThrow();
        var brokerP1 = brokerTopic.getProducers().get(p1.getProducerName());

        @Cleanup("shutdownNow")
        ExecutorService fencingThread = Executors.newSingleThreadExecutor();
        CompletableFuture<CompletableFuture<Void>> closing = new CompletableFuture<>();
        Thread closingThread = new Thread(() -> closing.complete(brokerP1.close(true)), "test-closing-producer");
        closingThread.setDaemon(true);

        // The test thread holds the topic lock, so that a regression fails the timed get instead of leaving a real
        // deadlock behind, which would block the broker shared with the other tests.
        brokerTopic.lock.writeLock().lock();
        try {
            closingThread.start();
            Awaitility.await().until(() -> brokerTopic.lock.hasQueuedThread(closingThread));
            // What AbstractTopic#incrementTopicEpochIfNeeded does when fencing out p1 with the topic lock held
            fencingThread.submit(() -> brokerP1.fence()).get(5, TimeUnit.SECONDS);
        } finally {
            brokerTopic.lock.writeLock().unlock();
        }
        closing.get(10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
    }

    @Test(dataProvider = "fencedAccessMode")
    public void testFencingKeepsConnectionOfFencedProducer(ProducerAccessMode fencedAccessMode) throws Exception {
        String fencedTopic = newTopic("persistent", false);
        String otherTopic = newTopic("persistent", false);

        @Cleanup
        PulsarClient fencedClient = newPulsarClient();
        ProducerImpl<String> fenced = (ProducerImpl<String>) fencedClient.newProducer(Schema.STRING)
                .topic(fencedTopic)
                .accessMode(fencedAccessMode)
                .enableBatching(false)
                .create();
        ProducerImpl<String> otherProducer = (ProducerImpl<String>) fencedClient.newProducer(Schema.STRING)
                .topic(otherTopic)
                .enableBatching(false)
                .create();
        ConsumerImpl<String> otherConsumer = (ConsumerImpl<String>) fencedClient.newConsumer(Schema.STRING)
                .topic(otherTopic)
                .subscriptionName("sub")
                .subscribe();
        fenced.send("before-fencing");

        ClientCnx cnx = fenced.getClientCnx();
        assertThat(otherProducer.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
        assertThat(otherConsumer.getClientCnx()).as("connection of the consumer on the other topic").isSameAs(cnx);
        AbstractTopic brokerTopic = (AbstractTopic) getTopicReference(fencedTopic).orElseThrow();
        long fencedProducerId = brokerTopic.getProducers().get(fenced.getProducerName()).getProducerId();

        @Cleanup
        PulsarClient fencingClient = newPulsarClient();
        @Cleanup
        Producer<String> fencing = fencingClient.newProducer(Schema.STRING)
                .topic(fencedTopic)
                .accessMode(ProducerAccessMode.ExclusiveWithFencing)
                .create();
        var brokerFencing = brokerTopic.getProducers().get(fencing.getProducerName());
        assertThat(brokerFencing).as("producer that fenced").isNotNull();

        Awaitility.await().untilAsserted(() ->
                assertThat(fenced.isConnected()).as("fenced producer is connected").isFalse());
        if (fencedAccessMode != ProducerAccessMode.Shared) {
            // The send fails when the broker has rejected the reconnect of the fenced producer
            assertThatThrownBy(() -> fenced.send("after-fencing"))
                    .as("send of the fenced producer")
                    .isInstanceOf(ProducerFencedException.class);
        }
        assertThat(brokerTopic.getProducers().get(fencing.getProducerName()))
                .as("producer that fenced, after the reconnect of the fenced producer")
                .isSameAs(brokerFencing);
        fencing.send("after-fencing");

        // Stands in for a message that the fenced producer sent before it received the close command
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName(fenced.getProducerName())
                .setSequenceId(1)
                .setPublishTime(System.currentTimeMillis());
        ByteBufPair inFlightSend = Commands.newSend(fencedProducerId, 1, 1, ChecksumType.None, metadata,
                Unpooled.wrappedBuffer("in-flight".getBytes(StandardCharsets.UTF_8)));
        cnx.ctx().writeAndFlush(inFlightSend).get(10, TimeUnit.SECONDS);

        // The broker handles the messages of a connection in order, so it has handled the message above when the
        // message below arrives
        otherProducer.send("after-fencing");
        Message<String> received = otherConsumer.receive(10, TimeUnit.SECONDS);
        assertThat(received).as("message on the other topic after the fencing").isNotNull();
        assertThat(received.getValue()).as("value of the message on the other topic").isEqualTo("after-fencing");
        assertThat(cnx.ctx().channel().isActive()).as("connection of the fenced producer is active").isTrue();
        assertThat(otherProducer.getClientCnx()).as("connection of the producer on the other topic").isSameAs(cnx);
        assertThat(otherConsumer.getClientCnx()).as("connection of the consumer on the other topic").isSameAs(cnx);
    }

    @Test
    public void testWaitForExclusiveProducerThatLostTheTopicIsNotPromotedAgain() throws Exception {
        String topic = newTopic("persistent", false);
        @Cleanup
        PulsarClient p1Client = newPulsarClient();
        ProducerImpl<String> p1 = (ProducerImpl<String>) p1Client.newProducer(Schema.STRING).topic(topic)
                .producerName("p1").accessMode(ProducerAccessMode.WaitForExclusive).enableBatching(false).create();
        p1.send("p1-1");
        @Cleanup
        PulsarClient p2Client = newPulsarClient();
        CompletableFuture<Producer<String>> fp2 = p2Client.newProducer(Schema.STRING).topic(topic)
                .producerName("p2").accessMode(ProducerAccessMode.WaitForExclusive).enableBatching(false)
                .createAsync();
        waitForQueuedProducers(topic, 1);

        // p1 loses its connection and the topic, and reconnects on its own
        p1.getClientCnx().ctx().channel().close();
        CompletableFuture<MessageId> p1Send = p1.sendAsync("p1-2");
        Producer<String> p2 = fp2.get(10, TimeUnit.SECONDS);
        p2.send("p2-1");
        waitForQueuedProducers(topic, 1);
        CompletableFuture<Producer<String>> fp3 = p2Client.newProducer(Schema.STRING).topic(topic)
                .producerName("p3").accessMode(ProducerAccessMode.WaitForExclusive).enableBatching(false)
                .createAsync();
        waitForQueuedProducers(topic, 2);

        p2.close();

        assertThat(p1Send).as("send of p1 after p2 owned the topic")
                .failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(ProducerFencedException.class);
        assertThat(fp3).as("create of p3, which waited behind p1").succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(admin.topics().getStats(topic).getTopicEpoch())
                .as("topic epoch after p1, p2 and p3 got the topic").isEqualTo(2L);
        @Cleanup
        Reader<String> reader = p2Client.newReader(Schema.STRING).topic(topic)
                .startMessageId(MessageId.earliest).create();
        List<String> messages = new ArrayList<>();
        while (reader.hasMessageAvailable()) {
            messages.add(reader.readNext().getValue());
        }
        assertThat(messages).as("messages on the topic").containsExactly("p1-1", "p2-1");
    }

    private String newTopic(String type, boolean isPartitioned) throws Exception {
        String topicSuffix = UUID.randomUUID().toString().substring(0, 8);
        String topic = type + "://" + getNamespace() + "/topic-" + topicSuffix;
        if (isPartitioned) {
            admin.topics().createPartitionedTopic(topic, 3);
        }

        return topic;
    }
}
