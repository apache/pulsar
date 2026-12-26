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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Multimap;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.Replicator;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The tests share one broker: each one uses topics and namespaces of its own, and leaves the broker's configuration,
 * services and clusters as they were. {@link PersistentTopicOwnBrokerTest} has the tests that change them or restart
 * the broker.
 */
@CustomLog
@Test(groups = "broker")
public class PersistentTopicTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Override protected void doInitConf() throws Exception {
        super.doInitConf();
        this.conf.setManagedLedgerCursorBackloggedThreshold(10);
    }

    /**
     * Test validates that broker cleans up topic which failed to unload while bundle unloading.
     *
     * @throws Exception
     */
    @Test
    public void testCleanFailedUnloadTopic() throws Exception {
        final String topicName = "persistent://prop/ns-abc/failedUnload-" + UUID.randomUUID();

        // 1. producer connect
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition).create();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        assertNotNull(topicRef);

        ManagedLedger ml = topicRef.ledger;
        LedgerHandle ledger = mock(LedgerHandle.class);
        Field handleField = ml.getClass().getDeclaredField("currentLedger");
        handleField.setAccessible(true);
        handleField.set(ml, ledger);
        doNothing().when(ledger).asyncClose(any(), any());

        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        pulsar.getNamespaceService().unloadNamespaceBundle(bundle, 5, TimeUnit.SECONDS).get();

        retryStrategically((test) -> !pulsar.getBrokerService().getTopicReference(topicName).isPresent(), 5, 500);
        assertFalse(pulsar.getBrokerService().getTopicReference(topicName).isPresent());

        producer.close();
    }

    /**
     * Test validates if topic's dispatcher is stuck then broker can doscover and unblock it.
     *
     * @throws Exception
     */
    @Test
    public void testUnblockStuckSubscription() throws Exception {
        final String topicName = "persistent://prop/ns-abc/stuckSubscriptionTopic-" + UUID.randomUUID();
        final String sharedSubName = "shared";
        final String failoverSubName = "failOver";

        Consumer<String> consumer1 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Shared).subscriptionName(sharedSubName).subscribe();
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Failover).subscriptionName(failoverSubName).subscribe();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription sharedSub = topic.getSubscription(sharedSubName);
        PersistentSubscription failOverSub = topic.getSubscription(failoverSubName);

        PersistentDispatcherMultipleConsumers sharedDispatcher = (PersistentDispatcherMultipleConsumers) sharedSub
                .getDispatcher();
        PersistentDispatcherSingleActiveConsumer failOverDispatcher =
                (PersistentDispatcherSingleActiveConsumer) failOverSub.getDispatcher();

        // build backlog
        consumer1.close();
        consumer2.close();

        // block sub to read messages
        sharedDispatcher.havePendingRead = true;
        failOverDispatcher.havePendingRead = true;

        producer.newMessage().value("test").eventTime(5).send();
        producer.newMessage().value("test").eventTime(5).send();

        consumer1 = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName(sharedSubName).subscribe();
        consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionType(SubscriptionType.Failover)
                .subscriptionName(failoverSubName).subscribe();
        Message<String> msg = consumer1.receive(2, TimeUnit.SECONDS);
        assertNull(msg);
        msg = consumer2.receive(2, TimeUnit.SECONDS);
        assertNull(msg);

        // allow reads but dispatchers are still blocked
        sharedDispatcher.havePendingRead = false;
        failOverDispatcher.havePendingRead = false;

        // run task to unblock stuck dispatcher: first iteration sets the lastReadPosition and next iteration will
        // unblock the dispatcher read because read-position has not been moved since last iteration.
        sharedSub.checkAndUnblockIfStuck();
        failOverDispatcher.checkAndUnblockIfStuck();
        assertTrue(sharedSub.checkAndUnblockIfStuck());
        assertTrue(failOverDispatcher.checkAndUnblockIfStuck());

        msg = consumer1.receive(5, TimeUnit.SECONDS);
        assertNotNull(msg);
        msg = consumer2.receive(5, TimeUnit.SECONDS);
        assertNotNull(msg);

        org.apache.pulsar.broker.service.Consumer sharedConsumer = sharedDispatcher.getConsumers().get(0);
        Field blockField = org.apache.pulsar.broker.service.Consumer.class
                .getDeclaredField("blockedConsumerOnUnackedMsgs");
        blockField.setAccessible(true);
        blockField.set(sharedConsumer, true);
        producer.newMessage().value("test").eventTime(5).send();
        assertFalse(sharedSub.checkAndUnblockIfStuck());
    }

    @Test
    public void testHasBacklogTracksRealProduceConsumeAckOrders() throws Exception {
        int messageCount = 20;
        // Exercise the broker-facing Subscription.hasBacklog path with real producers, consumers, batching,
        // and deterministic acknowledgement orders instead of only validating the managed-cursor unit state.
        List<int[]> ackOrders = List.of(
                IntStream.range(0, messageCount).toArray(),
                IntStream.iterate(messageCount - 1, i -> i - 1).limit(messageCount).toArray(),
                IntStream.concat(IntStream.range(0, messageCount).filter(i -> i % 2 == 0),
                        IntStream.range(0, messageCount).filter(i -> i % 2 != 0)).toArray(),
                IntStream.concat(IntStream.range(0, messageCount).filter(i -> i % 2 != 0),
                        IntStream.range(0, messageCount).filter(i -> i % 2 == 0)).toArray(),
                IntStream.range(0, messageCount).map(i -> (i * 7 + 3) % messageCount).toArray());
        for (boolean batchingEnabled : List.of(false, true)) {
            for (int[] ackOrder : ackOrders) {
                assertHasBacklogTracksRealProduceConsumeAcks(batchingEnabled, messageCount, ackOrder);
            }
        }
    }

    private void assertHasBacklogTracksRealProduceConsumeAcks(boolean batchingEnabled, int messageCount, int[] ackOrder)
            throws Exception {
        final String topicName = "persistent://prop/ns-abc/hasBacklogRealProduceConsume-"
                + batchingEnabled + "-" + UUID.randomUUID();
        final String subName = "sub";

        // Each acknowledgment is sent at once and returns when the broker has applied it, so the backlog state is
        // checked after every one of them
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName(subName)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();

        ProducerBuilder<String> producerBuilder = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(batchingEnabled)
                .messageRoutingMode(MessageRoutingMode.SinglePartition);
        if (batchingEnabled) {
            producerBuilder.batchingMaxMessages(5)
                    .batchingMaxPublishDelay(1, TimeUnit.HOURS);
        }
        @Cleanup
        Producer<String> producer = producerBuilder.create();

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription subscription = topic.getSubscription(subName);
        assertNotNull(subscription);
        assertBacklogStateMatchesCounts(subscription, false);

        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            sends.add(producer.sendAsync("msg-" + i));
        }
        producer.flush();
        CompletableFuture.allOf(sends.toArray(new CompletableFuture[0])).get(5, TimeUnit.SECONDS);

        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            messages.add(message);
        }

        Awaitility.await().pollDelay(Duration.ZERO)
                .untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, true));

        for (int i = 0; i < ackOrder.length; i++) {
            consumer.acknowledge(messages.get(ackOrder[i]));
            boolean hasBacklog = i < ackOrder.length - 1;
            Awaitility.await().pollDelay(Duration.ZERO)
                    .untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, hasBacklog));
        }
    }

    private static void assertBacklogStateMatchesCounts(PersistentSubscription subscription, boolean expected) {
        long preciseBacklog = subscription.getNumberOfEntriesInBacklog(true);
        boolean hasPreciseBacklog = subscription.hasBacklog(true);
        assertEquals(hasPreciseBacklog, preciseBacklog > 0);
        assertEquals(hasPreciseBacklog, expected);

        long impreciseBacklog = subscription.getNumberOfEntriesInBacklog(false);
        assertEquals(subscription.hasBacklog(false), impreciseBacklog > 0);
    }

    @Test
    public void testHasBacklogTracksRealSubscriptionLifecycleOperations() throws Exception {
        // Cover broker operations that move the cursor without normal consumer acknowledgements.
        final String topicName = "persistent://prop/ns-abc/hasBacklogLifecycle-" + UUID.randomUUID();
        final String subName = "sub";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        admin.topics().createSubscription(topicName, subName, MessageId.earliest);

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription subscription = topic.getSubscription(subName);
        assertNotNull(subscription);
        assertBacklogStateMatchesCounts(subscription, false);

        for (int i = 0; i < 10; i++) {
            producer.send("msg-" + i);
        }
        Awaitility.await().untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, true));

        ManagedCursor cursor = subscription.getCursor();
        ManagedLedger managedLedger = cursor.getManagedLedger();
        Position initialMarkDelete = cursor.getMarkDeletedPosition();
        Position fifthPosition = managedLedger.getPositionAfterN(initialMarkDelete, 5, PositionBound.startExcluded);

        subscription.skipMessages(3).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, true));

        subscription.resetCursor(initialMarkDelete).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, true));

        assertTrue(subscription.expireMessages(fifthPosition));
        Awaitility.await().untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, true));

        subscription.clearBacklog().get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertBacklogStateMatchesCounts(subscription, false));
    }

    @Test
    public void testAccumulativeStats() throws Exception {
        final String topicName = "persistent://prop/ns-abc/aTopic-" + UUID.randomUUID();
        final String sharedSubName = "shared";
        final String failoverSubName = "failOver";

        Consumer<String> consumer1 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Shared).subscriptionName(sharedSubName).subscribe();
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Failover).subscriptionName(failoverSubName).subscribe();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();

        // stats are at zero before any activity
        TopicStats stats = topic.getStats(false, false, false);
        assertEquals(stats.getBytesInCounter(), 0);
        assertEquals(stats.getMsgInCounter(), 0);
        assertEquals(stats.getBytesOutCounter(), 0);
        assertEquals(stats.getMsgOutCounter(), 0);

        producer.newMessage().value("test").eventTime(5).send();

        Message<String> msg = consumer1.receive();
        assertNotNull(msg);
        msg = consumer2.receive();
        assertNotNull(msg);

        // The broker counts a message out once its write to the connection completes, which can be after the client
        // received it: wait until both subscriptions' deliveries are counted
        Awaitility.await().untilAsserted(() -> {
            TopicStats current = topic.getStats(false, false, false);
            assertEquals(current.getMsgOutCounter(), 2);
            assertEquals(current.getBytesOutCounter(), 2 * current.getBytesInCounter());
        });

        // send/receive result in non-zero stats
        TopicStats statsBeforeUnsubscribe = topic.getStats(false, false, false);
        assertTrue(statsBeforeUnsubscribe.getBytesInCounter() > 0);
        assertTrue(statsBeforeUnsubscribe.getMsgInCounter() > 0);
        assertTrue(statsBeforeUnsubscribe.getBytesOutCounter() > 0);
        assertTrue(statsBeforeUnsubscribe.getMsgOutCounter() > 0);

        consumer1.unsubscribe();
        consumer2.unsubscribe();
        producer.close();
        topic.getProducers().values().forEach(topic::removeProducer);
        assertEquals(topic.getProducers().size(), 0);

        // consumer unsubscribe/producer removal does not result in stats loss
        TopicStats statsAfterUnsubscribe = topic.getStats(false, false, false);
        assertEquals(statsAfterUnsubscribe.getBytesInCounter(), statsBeforeUnsubscribe.getBytesInCounter());
        assertEquals(statsAfterUnsubscribe.getMsgInCounter(), statsBeforeUnsubscribe.getMsgInCounter());
        assertEquals(statsAfterUnsubscribe.getBytesOutCounter(), statsBeforeUnsubscribe.getBytesOutCounter());
        assertEquals(statsAfterUnsubscribe.getMsgOutCounter(), statsBeforeUnsubscribe.getMsgOutCounter());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPersistentPartitionedTopicUnload() throws Exception {
        final String ns = "prop/ns-" + UUID.randomUUID();
        final String topicName = "persistent://" + ns + "/failedUnload";
        final int partitions = 5;
        final int producers = 1;
        // ensure that the number of bundle is greater than 1
        final int bundles = 2;

        admin.namespaces().createNamespace(ns, bundles);
        admin.topics().createPartitionedTopic(topicName, partitions);

        List<Producer> producerSet = new ArrayList<>();
        for (int i = 0; i < producers; i++) {
            producerSet.add(pulsarClient.newProducer(Schema.STRING).topic(topicName).create());
        }

        assertFalse(pulsar.getBrokerService().getTopics().containsKey(topicName));
        pulsar.getBrokerService().getTopicIfExists(topicName).get();
        // The map topics should only contain partitions, does not contain partitioned topic.
        assertFalse(pulsar.getBrokerService().getTopics().containsKey(topicName));

        // ref of partitioned-topic name should be empty
        assertFalse(pulsar.getBrokerService().getTopicReference(topicName).isPresent());

        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topicName));
        pulsar.getNamespaceService().unloadNamespaceBundle(bundle, 5, TimeUnit.SECONDS).get();

        for (Producer<byte[]> producer : producerSet) {
            producer.close();
        }
    }

    @DataProvider(name = "closeWithoutWaitingClientDisconnectInFirstBatch")
    public Object[][] closeWithoutWaitingClientDisconnectInFirstBatch() {
        return new Object[][]{
                new Object[] {true},
                new Object[] {false},
        };
    }

    @Test(dataProvider = "closeWithoutWaitingClientDisconnectInFirstBatch")
    public void testConcurrentClose(boolean closeWithoutWaitingClientDisconnectInFirstBatch) throws Exception {
        final String ns = "prop/ns-" + UUID.randomUUID();
        final String topicName = "persistent://" + ns + "/concurrentClose";
        admin.namespaces().createNamespace(ns, 1);
        admin.topics().createNonPartitionedTopic(topicName);
        final Topic topic = pulsar.getBrokerService().getTopicIfExists(topicName).get().get();
        List<CompletableFuture<Void>> futureList =
                make2ConcurrentBatchesOfClose(topic, 10, closeWithoutWaitingClientDisconnectInFirstBatch);
        Map<Integer, List<CompletableFuture<Void>>> futureMap =
                futureList.stream().collect(Collectors.groupingBy(Objects::hashCode));
        /**
         * The first call: get the return value of "topic.close".
         * The other 19 calls: get the cached value which related {@link PersistentTopic#closeFutures}.
         */
        assertTrue(futureMap.size() <= 3);
        for (List<?> list : futureMap.values()){
            if (list.size() == 1){
                // This is the first call, the future is the return value of `topic.close`.
            } else {
                // Two types future list: wait client close or not.
                assertTrue(list.size() >= 9 && list.size() <= 10);
            }
        }
    }

    private List<CompletableFuture<Void>> make2ConcurrentBatchesOfClose(Topic topic, int tryTimes,
                                                              boolean closeWithoutWaitingClientDisconnectInFirstBatch){
        final List<CompletableFuture<Void>> futureList = Collections.synchronizedList(new ArrayList<>());
        final List<Thread> taskList = new ArrayList<>();
        CountDownLatch allTaskBeginLatch = new CountDownLatch(1);
        // Call a batch of close.
        for (int i = 0; i < tryTimes; i++) {
            Thread thread = new Thread(() -> {
                try {
                    allTaskBeginLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                futureList.add(topic.close(closeWithoutWaitingClientDisconnectInFirstBatch));
            });
            thread.start();
            taskList.add(thread);
        }
        // Call another batch of close.
        for (int i = 0; i < tryTimes; i++) {
            Thread thread = new Thread(() -> {
                try {
                    allTaskBeginLatch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                futureList.add(topic.close(!closeWithoutWaitingClientDisconnectInFirstBatch));
            });
            thread.start();
            taskList.add(thread);
        }
        // Wait close task executed.
        allTaskBeginLatch.countDown();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(()->{
            for (Thread thread : taskList){
                if (thread.isAlive()){
                    return false;
                }
            }
            return true;
        });
        return futureList;
    }

    @DataProvider(name = "exposeTopicLevelMetrics")
    public Object[][] exposeTopicLevelMetrics() {
        return new Object[][]{
                new Object[] {true},
                new Object[] {false},
        };
    }

    @Test(dataProvider = "exposeTopicLevelMetrics")
    public void testDelayedDeliveryTrackerMemoryUsageMetric(boolean exposeTopicLevelMetrics) throws Exception {
        PulsarClient client = pulsar.getClient();
        String namespace = "prop/autoNs-" + UUID.randomUUID();
        String topic = "persistent://" + namespace + "/test_delayed_message_metric";
        admin.namespaces().createNamespace(namespace);

        final int messages = 100;

        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        String subName = "test_sub";
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .messageListener((MessageListener<String>) (consumer1, msg) -> {
                    try {
                        consumer1.acknowledge(msg);
                    } catch (PulsarClientException e) {
                        e.printStackTrace();
                    }
                })
                .subscribe();
        for (int a = 0; a < messages; a++) {
            producer.newMessage()
                    .value(UUID.randomUUID().toString())
                    .deliverAfter(30, TimeUnit.SECONDS)
                    .sendAsync();
        }
        producer.flush();

        // the dispatcher has read every message and holds it in the delayed delivery tracker's index
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().getStats(topic).getSubscriptions().get(subName).getMsgDelayed(), messages));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, exposeTopicLevelMetrics, true, true, output);
        String metricsStr = output.toString(StandardCharsets.UTF_8);

        Multimap<String, Metric> metricsMap = parseMetrics(metricsStr);
        Collection<Metric> metrics = metricsMap.get("pulsar_delayed_message_index_size_bytes");
        Collection<Metric> subMetrics = metricsMap.get("pulsar_subscription_delayed_message_index_size_bytes");
        assertFalse(metrics.isEmpty());
        if (exposeTopicLevelMetrics) {
            assertFalse(subMetrics.isEmpty());
        } else {
            assertTrue(subMetrics.isEmpty());
        }

        int topicLevelNum = 0;
        int namespaceLevelNum = 0;
        int subscriptionLevelNum = 0;
        for (Metric metric : metrics) {
            if (exposeTopicLevelMetrics && metric.tags.get("topic").equals(topic)) {
                Assert.assertTrue(metric.value > 0);
                topicLevelNum++;
            } else if (!exposeTopicLevelMetrics && metric.tags.get("namespace").equals(namespace)) {
                Assert.assertTrue(metric.value > 0);
                namespaceLevelNum++;
            }
        }
        if (exposeTopicLevelMetrics) {
            for (Metric metric : subMetrics) {
                if (metric.tags.get("topic").equals(topic)
                        && subName.equals(metric.tags.get("subscription"))) {
                    Assert.assertTrue(metric.value > 0);
                    subscriptionLevelNum++;
                }
            }
        }

        if (exposeTopicLevelMetrics) {
            Assert.assertTrue(topicLevelNum > 0);
            Assert.assertTrue(subscriptionLevelNum > 0);
            Assert.assertEquals(0, namespaceLevelNum);
        } else {
            Assert.assertTrue(namespaceLevelNum > 0);
            Assert.assertEquals(topicLevelNum, 0);
        }

        TopicStats stats = admin.topics().getStats(topic);
        assertTrue(stats.getSubscriptions().get("test_sub").getDelayedMessageIndexSizeInBytes() > 0);
        assertTrue(stats.getDelayedMessageIndexSizeInBytes() > 0);
    }

    @Test
    public void testUpdateCursorLastActive() throws Exception {
        final String topicName = "persistent://prop/ns-abc/aTopic-" + UUID.randomUUID();
        final String sharedSubName = "shared";
        final String failoverSubName = "failOver";

        long beforeAddConsumerTimestamp = System.currentTimeMillis();
        Thread.sleep(1);
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Shared).subscriptionName(sharedSubName)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionType(SubscriptionType.Failover).subscriptionName(failoverSubName)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();

        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription persistentSubscription =  topic.getSubscription(sharedSubName);
        PersistentSubscription persistentSubscription2 =  topic.getSubscription(failoverSubName);

        // `addConsumer` should update last active
        assertTrue(persistentSubscription.getCursor().getLastActive() > beforeAddConsumerTimestamp);
        assertTrue(persistentSubscription2.getCursor().getLastActive() > beforeAddConsumerTimestamp);

        long beforeAckTimestamp = System.currentTimeMillis();
        Thread.sleep(1);
        producer.newMessage().value("test").send();
        Message<String> msg = consumer.receive();
        assertNotNull(msg);
        consumer.acknowledge(msg);
        msg = consumer2.receive();
        assertNotNull(msg);
        consumer2.acknowledge(msg);

        // Make sure ack commands have been sent to broker
        Awaitility.waitAtMost(5, TimeUnit.SECONDS)
                .until(() -> persistentSubscription.getCursor().getLastActive() > beforeAckTimestamp);
        Awaitility.waitAtMost(5, TimeUnit.SECONDS)
                .until(() -> persistentSubscription2.getCursor().getLastActive() > beforeAckTimestamp);

        // `acknowledgeMessage` should update last active
        assertTrue(persistentSubscription.getCursor().getLastActive() > beforeAckTimestamp);
        assertTrue(persistentSubscription2.getCursor().getLastActive() > beforeAckTimestamp);

        long beforeRemoveConsumerTimestamp = System.currentTimeMillis();
        Thread.sleep(1);
        consumer.unsubscribe();
        consumer2.unsubscribe();
        producer.close();

        // `removeConsumer` should update last active
        assertTrue(persistentSubscription.getCursor().getLastActive() > beforeRemoveConsumerTimestamp);
        assertTrue(persistentSubscription2.getCursor().getLastActive() > beforeRemoveConsumerTimestamp);
    }

    @Test
    public void testCreateNonExistentPartitions() throws PulsarAdminException, PulsarClientException {
        final String topicName = "persistent://prop/ns-abc/testCreateNonExistentPartitions-" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(topicName, 4);
        TopicName partition = TopicName.get(topicName).getPartition(4);
        try {
            @Cleanup
            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic(partition.toString())
                    .create();
            fail("unexpected behaviour");
        } catch (PulsarClientException.NotFoundException ex) {
        }
        Assert.assertEquals(admin.topics().getPartitionedTopicMetadata(topicName).partitions, 4);
    }

    @Test
    public void testSubscriptionBacklogStatsUseOverriddenManagedLedger() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doReturn(new ManagedLedgerConfig()).when(ledger).getConfig();
        doReturn(Collections.emptyMap()).when(ledger).getProperties();
        ManagedLedger overriddenLedger = mock(ManagedLedger.class);
        PersistentTopic topic = new PersistentTopic(
                "persistent://prop/ns-abc/testBacklogStatsLedgerOverride-" + UUID.randomUUID(), ledger,
                pulsar.getBrokerService()) {
            @Override
            public ManagedLedger getManagedLedger() {
                return overriddenLedger;
            }
        };
        Position firstPosition = PositionFactory.create(1, 2);
        Position secondPosition = PositionFactory.create(1, 2);
        doReturn(123L).when(overriddenLedger).getEstimatedBacklogSize(same(firstPosition));
        doReturn(456L).when(overriddenLedger).getEstimatedBacklogSize(same(secondPosition));
        topic.getSubscriptions().put("first", newStatsSubscription(topic, "first", firstPosition));
        topic.getSubscriptions().put("second", newStatsSubscription(topic, "second", secondPosition));

        TopicStats stats = topic.asyncGetStats(GetStatsOptions.builder()
                .subscriptionBacklogSize(true).excludeLastPublishTime(true).build()).get(3, TimeUnit.SECONDS);

        assertThat(stats.getSubscriptions().get("first").getBacklogSize())
                .as("equal positions keep the custom ledger estimate for each subscription").isEqualTo(123L);
        assertThat(stats.getSubscriptions().get("second").getBacklogSize()).isEqualTo(456L);
    }

    @Test
    public void testSubscriptionBacklogStatsKeepSubscriptionMapKeys() throws Exception {
        String topicName = "persistent://prop/ns-abc/testBacklogStatsMapKeys-" + UUID.randomUUID();
        @Cleanup
        ManagedLedger ledger = pulsar.getDefaultManagedLedgerFactory()
                .open(TopicName.get(topicName).getPersistenceNamingEncoding(), new ManagedLedgerConfig());
        assertThat(ledger).isExactlyInstanceOf(ManagedLedgerImpl.class);
        PersistentTopic topic = new PersistentTopic(topicName, ledger, pulsar.getBrokerService());
        Position position = ledger.getLastConfirmedEntry();
        topic.getSubscriptions().put("first-map-key", newStatsSubscription(topic, "first-name", position));
        topic.getSubscriptions().put("second-map-key", newStatsSubscription(topic, "second-name", position));
        topic.getSubscriptions().put("missing-map-key", newStatsSubscription(topic, "missing-name", null));
        ManagedCursor customCursor = mock(ManagedCursor.class);
        doReturn("custom-name").when(customCursor).getName();
        doThrow(new AssertionError("Custom stats owns its position")).when(customCursor).getMarkDeletedPosition();
        topic.getSubscriptions().put("custom-map-key", new PersistentSubscription(
                topic, "custom-name", customCursor, false) {
            @Override
            public CompletableFuture<SubscriptionStatsImpl> getStatsAsync(GetStatsOptions options) {
                SubscriptionStatsImpl stats = new SubscriptionStatsImpl();
                stats.backlogSize = 123L;
                return CompletableFuture.completedFuture(stats);
            }
        });

        TopicStats stats = topic.asyncGetStats(GetStatsOptions.builder()
                .subscriptionBacklogSize(true).excludeLastPublishTime(true).build()).get(3, TimeUnit.SECONDS);

        assertThat(stats.getSubscriptions()).as("batch stats retain the original subscription map keys")
                .containsOnlyKeys("first-map-key", "second-map-key", "missing-map-key", "custom-map-key");
        assertThat(stats.getSubscriptions().get("missing-map-key").getBacklogSize()).isZero();
        assertThat(stats.getSubscriptions().get("custom-map-key").getBacklogSize()).isEqualTo(123L);
    }

    private PersistentSubscription newStatsSubscription(PersistentTopic topic, String name, Position position) {
        ManagedCursor cursor = mock(ManagedCursor.class);
        doReturn(Codec.encode(name)).when(cursor).getName();
        doReturn(position).when(cursor).getMarkDeletedPosition();
        return new PersistentSubscription(topic, name, cursor, false);
    }

    @Test
    public void testClusterMigrationWithBacklogPropagatesLedgerMigrationResult() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doReturn(new ManagedLedgerConfig()).when(ledger).getConfig();
        String topicName = "persistent://prop/ns-abc/migration-" + UUID.randomUUID();
        PersistentTopic topic = spy(new PersistentTopic(topicName, ledger, pulsar.getBrokerService()));
        ClusterUrl destination = new ClusterUrl(null, null, "pulsar://destination:6650", null);
        doReturn(CompletableFuture.completedFuture(Optional.of(destination))).when(topic).getMigratedClusterUrlAsync();
        Replicator replicator = mock(Replicator.class);
        doReturn(true).when(replicator).hasBacklog();
        topic.getReplicators().put("remote", replicator);

        CompletableFuture<Position> migration = new CompletableFuture<>();
        doReturn(migration).when(ledger).asyncMigrate();
        CompletableFuture<Void> check = topic.checkClusterMigration();
        assertThat(check).as("the ledger migration is still pending").isNotDone();
        ManagedLedgerException failure = new ManagedLedgerException("failed to terminate ledger");
        migration.completeExceptionally(failure);
        assertThatThrownBy(() -> check.get(3, TimeUnit.SECONDS)).cause().isSameAs(failure);

        CompletableFuture<Position> retryMigration = new CompletableFuture<>();
        doReturn(retryMigration).when(ledger).asyncMigrate();
        CompletableFuture<Void> retryCheck = topic.checkClusterMigration();
        assertThat(retryCheck).as("the second check waits for the ledger retry").isNotDone();
        retryMigration.complete(PositionFactory.LATEST);
        retryCheck.get(3, TimeUnit.SECONDS);

        doReturn(false).when(replicator).hasBacklog();
        assertThat(topic.shouldProducerMigrate()).as("resource initialization needs another check").isFalse();
    }

    @Test
    public void testRemoveSubscriptionKeepsReplacementWithSameName() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doReturn(new ManagedLedgerConfig()).when(ledger).getConfig();
        doReturn(Collections.emptyMap()).when(ledger).getProperties();
        PersistentTopic topic = new PersistentTopic(
                "persistent://prop/ns-abc/testRemoveSubscription-" + UUID.randomUUID(), ledger,
                pulsar.getBrokerService());
        String subscriptionName = "shared-subscription";
        PersistentSubscription expected = mock(PersistentSubscription.class);
        PersistentSubscription replacement = mock(PersistentSubscription.class);
        doReturn(CompletableFuture.completedFuture(new SubscriptionStatsImpl()))
                .when(expected).getStatsAsync(any());
        doReturn(CompletableFuture.completedFuture(new SubscriptionStatsImpl()))
                .when(replacement).getStatsAsync(any());
        topic.getSubscriptions().put(subscriptionName, replacement);

        topic.removeSubscription(subscriptionName, expected).get(3, TimeUnit.SECONDS);

        assertThat(topic.getSubscriptions().get(subscriptionName)).isSameAs(replacement);
    }

    @Test
    public void testAsyncNonDurableCursorDeleteFailureKeepsSubscriptionMapped() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doReturn(new ManagedLedgerConfig()).when(ledger).getConfig();
        doReturn(Collections.emptyMap()).when(ledger).getProperties();
        PersistentTopic topic = new PersistentTopic(
                "persistent://prop/ns-abc/testAsyncCursorDeleteFailure-" + UUID.randomUUID(), ledger,
                pulsar.getBrokerService());
        String subscriptionName = "shared-subscription";
        PersistentSubscription expected = mock(PersistentSubscription.class);
        ManagedCursor cursor = mock(ManagedCursor.class);
        doReturn(cursor).when(expected).getCursor();
        doReturn(subscriptionName).when(cursor).getName();
        doReturn(CompletableFuture.completedFuture(new SubscriptionStatsImpl()))
                .when(expected).getStatsAsync(any());
        topic.getSubscriptions().put(subscriptionName, expected);
        ManagedLedgerException failure = new ManagedLedgerException("cursor deletion failed");
        doAnswer(invocation -> {
            AsyncCallbacks.DeleteCursorCallback callback = invocation.getArgument(1);
            callback.deleteCursorFailed(failure, null);
            return null;
        }).when(ledger).asyncDeleteCursor(any(), any(), any());

        ExecutionException thrown = null;
        try {
            topic.removeNonDurableSubscription(subscriptionName, expected).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException exception) {
            thrown = exception;
        }
        assertThat(thrown).isNotNull();
        assertThat(thrown.getCause()).isSameAs(failure);
        assertThat(topic.getSubscriptions().get(subscriptionName)).isSameAs(expected);
    }

    @Test
    public void testSynchronousNonDurableCursorDeleteFailureKeepsSubscriptionMapped() throws Exception {
        ManagedLedger ledger = mock(ManagedLedger.class);
        doReturn(new ManagedLedgerConfig()).when(ledger).getConfig();
        doReturn(Collections.emptyMap()).when(ledger).getProperties();
        PersistentTopic topic = new PersistentTopic(
                "persistent://prop/ns-abc/testSyncCursorDeleteFailure-" + UUID.randomUUID(), ledger,
                pulsar.getBrokerService());
        String subscriptionName = "shared-subscription";
        PersistentSubscription expected = mock(PersistentSubscription.class);
        ManagedCursor cursor = mock(ManagedCursor.class);
        doReturn(cursor).when(expected).getCursor();
        doReturn(subscriptionName).when(cursor).getName();
        doReturn(CompletableFuture.completedFuture(new SubscriptionStatsImpl()))
                .when(expected).getStatsAsync(any());
        topic.getSubscriptions().put(subscriptionName, expected);
        IllegalStateException failure = new IllegalStateException("cursor deletion failed synchronously");
        doThrow(failure).when(ledger).asyncDeleteCursor(any(), any(), any());

        ExecutionException thrown = null;
        try {
            topic.removeNonDurableSubscription(subscriptionName, expected).get(3, TimeUnit.SECONDS);
        } catch (ExecutionException exception) {
            thrown = exception;
        }
        assertThat(thrown).isNotNull();
        assertThat(thrown.getCause()).isSameAs(failure);
        assertThat(topic.getSubscriptions().get(subscriptionName)).isSameAs(expected);
    }

    @Test
    public void testCursorGetConfigAfterTopicPoliciesChanged() throws Exception {
        final String topicName = "persistent://prop/ns-abc/" + UUID.randomUUID();
        final String subName = "test_sub";

        @Cleanup
        Consumer<byte[]> subscribe = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName).subscribe();
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).join().get();
        PersistentSubscription subscription = persistentTopic.getSubscription(subName);

        int maxConsumers = 100;
        admin.topicPolicies().setMaxConsumers(topicName, 100);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topicPolicies().getMaxConsumers(topicName, false), maxConsumers);
        });

        ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
        assertEquals(cursor.getConfig(), persistentTopic.getManagedLedger().getConfig());

        subscribe.close();
        admin.topics().delete(topicName);
    }

    @DataProvider
    public Object[][] concurrentDurableCreations() {
        return new Object[][] {{false, false}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "concurrentDurableCreations")
    public void testNonDurableSubscriptionRejectedDuringDurableCursorInitialization(boolean createDuplicate,
                                                                                    boolean cancelDuplicate)
            throws Exception {
        String topicName = "persistent://prop/ns-abc/concurrent-subscription-creation-" + UUID.randomUUID();
        String subscriptionName = "mixed-subscription";
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                .getOrCreateTopic(topicName).get(30, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) topic.getManagedLedger();
        CountDownLatch executorPaused = new CountDownLatch(1);
        CountDownLatch resumeExecutor = new CountDownLatch(1);
        // Hold the real metadata completion before the cursor is added to the ledger's cache.
        CompletableFuture<Void> pause = CompletableFuture.runAsync(() -> {
            executorPaused.countDown();
            try {
                assertThat(resumeExecutor.await(60, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }, ledger.getScheduledExecutor().chooseThread(ledger.getName()));
        Consumer<byte[]> nonDurableConsumer = null;
        try {
            assertThat(executorPaused.await(30, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<?> durableCreation = topic.createSubscription(subscriptionName,
                    CommandSubscribe.InitialPosition.Earliest, false, Collections.emptyMap());
            CompletableFuture<?> duplicate = null;
            if (createDuplicate) {
                duplicate = topic.createSubscription(subscriptionName,
                        CommandSubscribe.InitialPosition.Earliest, false, Collections.emptyMap());
                if (cancelDuplicate) {
                    assertThat(duplicate.cancel(false)).isTrue();
                }
            }
            assertThat(durableCreation).isNotDone();
            assertThat(topic.getSubscription(subscriptionName)).isNull();
            assertThat(ledger.getCursors().get(Codec.encode(subscriptionName))).isNull();

            AtomicReference<Throwable> nonDurableFailure = new AtomicReference<>();
            nonDurableConsumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subscriptionName)
                    .subscriptionMode(SubscriptionMode.NonDurable).subscribeAsync().handle((consumer, error) -> {
                        nonDurableFailure.set(FutureUtil.unwrapCompletionException(error));
                        return consumer;
                    }).get(30, TimeUnit.SECONDS);

            resumeExecutor.countDown();
            pause.get(30, TimeUnit.SECONDS);
            Throwable durableFailure = durableCreation.handle((subscription, error) -> error)
                    .get(30, TimeUnit.SECONDS);
            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(nonDurableFailure.get()).as("the pending durable creation reserves the name")
                    .isInstanceOf(PulsarClientException.NotAllowedException.class);
            softly.assertThat(durableFailure).as("the original durable creation must succeed").isNull();
            softly.assertThat(ledger.getCursors().get(Codec.encode(subscriptionName)))
                    .as("the topic and managed ledger must own the same cursor")
                    .isSameAs(topic.getSubscription(subscriptionName).getCursor());
            if (duplicate != null && !cancelDuplicate) {
                softly.assertThat(duplicate.handle((subscription, error) -> subscription).get(30, TimeUnit.SECONDS))
                        .as("concurrent durable requests must share the published subscription")
                        .isSameAs(topic.getSubscription(subscriptionName));
            }
            softly.assertAll();
        } finally {
            resumeExecutor.countDown();
            pause.get(30, TimeUnit.SECONDS);
            if (nonDurableConsumer != null) {
                nonDurableConsumer.close();
            }
        }
    }

    @Test
    public void testNonDurableSubscriptionAllowedAfterDurableCursorInitializationFails() throws Exception {
        String topicName = "persistent://prop/ns-abc/failed-durable-subscription-creation-" + UUID.randomUUID();
        String subscriptionName = "mixed-subscription";
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService()
                .getOrCreateTopic(topicName).get(30, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) topic.getManagedLedger();
        String cursorPath = "/managed-ledgers/" + ledger.getName() + "/" + Codec.encode(subscriptionName);
        mockZooKeeper.failConditional(KeeperException.Code.BADVERSION,
                (operation, path) -> operation == MockZooKeeper.Op.CREATE && path.equals(cursorPath));

        assertThatThrownBy(() -> topic.createSubscription(subscriptionName,
                CommandSubscribe.InitialPosition.Earliest, false, Collections.emptyMap()).get(30, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(BrokerServiceException.PersistenceException.class);
        assertThat(topic.getSubscription(subscriptionName)).isNull();
        assertThat(ledger.getCursors().get(Codec.encode(subscriptionName))).isNull();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subscriptionName)
                .subscriptionMode(SubscriptionMode.NonDurable).subscribe();
        ManagedCursor cursor = topic.getSubscription(subscriptionName).getCursor();
        assertThat(cursor.isDurable()).isFalse();
        assertThat(ledger.getCursors().get(subscriptionName)).isSameAs(cursor);
    }

    @DataProvider
    public Object[][] topicLoaded() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "topicLoaded")
    public void testFailedDeletionKeepsPermissionsSchemaAndTopicPolicies(boolean loaded) throws Exception {
        String topicName = createTopicWithPermissionsSchemaAndTopicPolicies(loaded);
        String cursorPath = "/managed-ledgers/" + TopicName.get(topicName).getPersistenceNamingEncoding() + "/sub";
        mockZooKeeper.failConditional(KeeperException.Code.BADVERSION,
                (operation, path) -> operation == MockZooKeeper.Op.DELETE && path.equals(cursorPath));

        assertThatThrownBy(() -> admin.topics().delete(topicName, true)).isInstanceOf(PulsarAdminException.class);
        assertThat(persistentTopicExists(topicName)).isTrue();
        assertPermissionsSchemaAndTopicPolicies(topicName, true);

        admin.topics().delete(topicName, true);
        assertThat(persistentTopicExists(topicName)).isFalse();
        assertPermissionsSchemaAndTopicPolicies(topicName, false);
    }

    @Test(dataProvider = "topicLoaded")
    public void testRepeatedDeletionFinishesAfterPermissionsRemovalFails(boolean loaded) throws Exception {
        String topicName = createTopicWithPermissionsSchemaAndTopicPolicies(loaded);
        mockZooKeeperGlobal.failConditional(KeeperException.Code.NOAUTH, (operation, path) ->
                operation == MockZooKeeper.Op.SET && path.equals("/admin/policies/prop/ns-abc"));

        assertThatThrownBy(() -> admin.topics().delete(topicName, true)).isInstanceOf(PulsarAdminException.class);
        assertThat(persistentTopicExists(topicName)).isFalse();
        assertPermissionsSchemaAndTopicPolicies(topicName, true);

        if (loaded) {
            admin.topics().delete(topicName, true);
        } else {
            // The topic itself is gone, but the deletion still has to finish.
            assertThatThrownBy(() -> admin.topics().delete(topicName, true))
                    .isInstanceOf(PulsarAdminException.NotFoundException.class);
        }
        assertThat(pulsar.getBrokerService().getTopicReference(topicName)).isEmpty();
        assertPermissionsSchemaAndTopicPolicies(topicName, false);
    }

    @Test(dataProvider = "topicLoaded")
    public void testTopicIsNotDeletedWhilePoliciesAreReadOnly(boolean loaded) throws Exception {
        String topicName = createTopicWithPermissionsSchemaAndTopicPolicies(loaded);
        pulsar.getConfigurationMetadataStore().put(NamespaceResources.POLICIES_READONLY_FLAG_PATH, new byte[0],
                Optional.empty()).get(30, TimeUnit.SECONDS);
        try {
            assertThatThrownBy(() -> admin.topics().delete(topicName, true)).isInstanceOf(PulsarAdminException.class);
        } finally {
            pulsar.getConfigurationMetadataStore().delete(NamespaceResources.POLICIES_READONLY_FLAG_PATH,
                    Optional.empty()).get(30, TimeUnit.SECONDS);
        }
        assertThat(persistentTopicExists(topicName)).isTrue();
        assertPermissionsSchemaAndTopicPolicies(topicName, true);
    }

    private String createTopicWithPermissionsSchemaAndTopicPolicies(boolean loaded) throws Exception {
        String topicName = "persistent://prop/ns-abc/deletion-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "sub", MessageId.earliest);
        // Don't leave a producer open: it would reconnect after a failed deletion and register the schema again.
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create()) {
            producer.send("message");
        }
        admin.topicPolicies().setRetention(topicName, new RetentionPolicies(100, 100));
        admin.topics().grantPermission(topicName, "test-role", Set.of(AuthAction.consume));
        assertPermissionsSchemaAndTopicPolicies(topicName, true);
        if (!loaded) {
            admin.topics().unload(topicName);
        }
        assertThat(pulsar.getBrokerService().getTopicReference(topicName).isPresent()).isEqualTo(loaded);
        return topicName;
    }

    private void assertPermissionsSchemaAndTopicPolicies(String topicName, boolean exist) throws Exception {
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(admin.namespaces().getPolicies("prop/ns-abc").auth_policies.getTopicAuthentication()
                .containsKey(topicName)).as("permissions").isEqualTo(exist);
        softly.assertThat(admin.schemas().getAllSchemas(topicName)).as("schema").hasSize(exist ? 1 : 0);
        softly.assertThat(pulsar.getTopicPoliciesService().getTopicPoliciesAsync(TopicName.get(topicName),
                        TopicPoliciesService.GetType.LOCAL_ONLY).get(30, TimeUnit.SECONDS)
                .map(TopicPolicies::getRetentionPolicies)).as("topic policies")
                .isEqualTo(exist ? Optional.of(new RetentionPolicies(100, 100)) : Optional.empty());
        softly.assertAll();
    }

    private boolean persistentTopicExists(String topicName) throws Exception {
        return pulsar.getPulsarResources().getTopicResources().persistentTopicExists(TopicName.get(topicName))
                .get(30, TimeUnit.SECONDS);
    }

    @DataProvider(name = "forceDeletion")
    public Object[][] forceDeletion() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "forceDeletion")
    public void testSubscriptionInServiceAfterFailedDeletion(boolean force) throws Exception {
        String topicName = "persistent://prop/ns-abc/failed-subscription-deletion-" + UUID.randomUUID();
        String subscriptionName = "sub";
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subscriptionName).subscriptionType(SubscriptionType.Shared)
                .isAckReceiptEnabled(true);
        @Cleanup
        Consumer<String> consumerBeforeDeletion = consumerBuilder.subscribe();
        if (!force) {
            // Only a forced deletion disconnects the consumers
            consumerBeforeDeletion.close();
        }

        String cursorPath = "/managed-ledgers/" + TopicName.get(topicName).getPersistenceNamingEncoding() + "/"
                + Codec.encode(subscriptionName);
        mockZooKeeper.failConditional(KeeperException.Code.BADVERSION,
                (operation, path) -> operation == MockZooKeeper.Op.DELETE && path.equals(cursorPath));
        assertThatThrownBy(() -> admin.topics().deleteSubscription(topicName, subscriptionName, force))
                .isInstanceOf(PulsarAdminException.class);
        assertThat(admin.topics().getSubscriptions(topicName)).containsExactly(subscriptionName);

        // The consumer that a forced deletion disconnected reconnects
        @Cleanup
        Consumer<String> consumer = force ? consumerBeforeDeletion : consumerBuilder.subscribe();
        producer.send("first");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).as("message received after the failed deletion").isNotNull();
        assertThat(message.getValue()).isEqualTo("first");
        consumer.acknowledge(message);

        // The acknowledgment is persisted: the message is not delivered again when the topic is loaded again
        admin.topics().unload(topicName);
        producer.send("second");
        message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).as("message received after the topic was unloaded").isNotNull();
        assertThat(message.getValue()).isEqualTo("second");

        admin.topics().deleteSubscription(topicName, subscriptionName, true);
        assertThat(admin.topics().getSubscriptions(topicName)).isEmpty();
    }

    @Test
    public void testAddWaitingCursorsForNonDurable() throws Exception {
        final String ns = "prop/ns-test-" + UUID.randomUUID();
        admin.namespaces().createNamespace(ns, 2);
        final String topicName = "persistent://" + ns + "/testAddWaitingCursors";
        admin.topics().createNonPartitionedTopic(topicName);
        final Optional<Topic> topic = pulsar.getBrokerService().getTopic(topicName, false).join();
        assertNotNull(topic.get());
        PersistentTopic persistentTopic = (PersistentTopic) topic.get();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        final ManagedCursor spyCursor = spy(ledger.newNonDurableCursor(PositionFactory.LATEST, "sub-2"));
        doAnswer((invocation) -> {
            Thread.sleep(5_000);
            invocation.callRealMethod();
            return null;
        }).when(spyCursor).asyncReadEntriesOrWait(any(int.class), any(long.class),
                any(AsyncCallbacks.ReadEntriesCallback.class), any(Object.class), any(Position.class));
        Field cursorField = ManagedLedgerImpl.class.getDeclaredField("cursors");
        cursorField.setAccessible(true);
        ManagedCursorContainer container = (ManagedCursorContainer) cursorField.get(ledger);
        container.removeCursor("sub-2");
        container.add(spyCursor, null);
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName("sub-2").subscribe();
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();
        producer.send("test");
        producer.close();
        final Message<String> receive = consumer.receive();
        assertEquals("test", receive.getValue());
        consumer.close();
        Awaitility.await()
                .pollDelay(5, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertEquals(ledger.getWaitingCursorsCount(), 0);
        });
    }

    @Test
    public void testAddWaitingCursorsForNonDurable2() throws Exception {
        final String ns = "prop/ns-test-" + UUID.randomUUID();
        admin.namespaces().createNamespace(ns, 2);
        final String topicName = "persistent://" + ns + "/testAddWaitingCursors2";
        admin.topics().createNonPartitionedTopic(topicName);
        pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionMode(SubscriptionMode.Durable)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("sub-1").subscribe().close();
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        for (int i = 0; i < 100; i++) {
            producer.sendAsync("test-" + i);
        }
        @Cleanup
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName("sub-2").subscribe();
        final PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        final ManagedLedgerImpl ledger = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        receiveAndAcknowledge(consumer, 100);
        // the non-durable cursor has read every entry, and waits for new ones
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getWaitingCursorsCount(), 1));
        assertEquals(persistentTopic.getStats(false, false, false).getSubscriptions().get("sub-2")
                .getMsgOutCounter(), 100);
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));

        for (int i = 0; i < 100; i++) {
            producer.sendAsync("test-" + i);
        }
        receiveAndAcknowledge(consumer, 100);
        // everything was dispatched once, nothing more comes
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getWaitingCursorsCount(), 1));
        assertEquals(persistentTopic.getStats(false, false, false).getSubscriptions().get("sub-2")
                .getMsgOutCounter(), 200);
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));
    }

    private static void receiveAndAcknowledge(Consumer<String> consumer, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            final Message<String> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(msg);
            consumer.acknowledge(msg);
        }
    }
}
