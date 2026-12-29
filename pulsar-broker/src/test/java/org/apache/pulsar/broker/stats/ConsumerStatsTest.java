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
package org.apache.pulsar.broker.stats;

import static org.apache.pulsar.broker.BrokerTestUtil.newUniqueName;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.INTEGER;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.AssertJUnit.assertEquals;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import java.io.ByteArrayOutputStream;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentMessageExpiryMonitor;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterProducerTest;
import org.apache.pulsar.broker.service.plugin.EntryFilterWithClassLoader;
import org.apache.pulsar.client.admin.GetStatsOptions;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.policies.data.ConsumerStats;
import org.apache.pulsar.common.policies.data.DrainingHash;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.assertj.core.groups.Tuple;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class ConsumerStatsTest extends ProducerConsumerBase {

    // The test methods share the broker and use topics of their own. After a failed method, the next one gets a new
    // broker (TestRetrySupport).
    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration conf = super.getDefaultConf();
        conf.setAcknowledgmentAtBatchIndexLevelEnabled(true);
        conf.setMaxUnackedMessagesPerConsumer(0);
        // wait for shutdown of the broker, this prevents flakiness which could be caused by metrics being
        // unregistered asynchronously. This impacts the execution of the next test method if this would be happening.
        conf.setBrokerShutdownTimeoutMs(5000L);
        // only the tests update the rates, so the periodic stats task can't reset the rates they check
        conf.setStatsUpdateInitialDelayInSecs(100000000);
        conf.setStatsUpdateFrequencyInSecs(100000000);
        return conf;
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testConsumerStatsOnZeroMaxUnackedMessagesPerConsumer() throws PulsarClientException,
            InterruptedException, PulsarAdminException {
        Assert.assertEquals(pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer(), 0);
        final String topicName = "persistent://my-property/my-ns/testConsumerStatsOnZeroMaxUnackedMessagesPerConsumer";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("sub")
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();

        final int messages = 10;
        for (int i = 0; i < messages; i++) {
            producer.send(("message-" + i).getBytes());
        }

        List<Message<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < messages; i++) {
            // don't ack messages here
            Message<byte[]> receive = consumer.receive(3, TimeUnit.SECONDS);
            assertNotNull(receive);
            received.add(receive);
        }

        Assert.assertEquals(received.size(), messages);

        TopicStats stats = admin.topics().getStats(topicName);
        Assert.assertEquals(stats.getSubscriptions().size(), 1);
        Assert.assertEquals(stats.getSubscriptions().entrySet().iterator().next()
                .getValue().getConsumers().size(), 1);
        Assert.assertFalse(stats.getSubscriptions().entrySet().iterator().next()
                .getValue().getConsumers().get(0).isBlockedConsumerOnUnackedMsgs());
        Assert.assertEquals(stats.getSubscriptions().entrySet().iterator().next()
                .getValue().getConsumers().get(0).getUnackedMessages(), messages);

        received.forEach(n -> {
            try {
                consumer.acknowledge(n);
            } catch (PulsarClientException e) {
                throw new RuntimeException(e);
            }
        });

        Awaitility.await().untilAsserted(() -> {
            TopicStats topicStats = admin.topics().getStats(topicName);
            Assert.assertFalse(topicStats.getSubscriptions().entrySet().iterator().next()
                    .getValue().getConsumers().get(0).isBlockedConsumerOnUnackedMsgs());
            Assert.assertEquals(topicStats.getSubscriptions().entrySet().iterator().next()
                    .getValue().getConsumers().get(0).getUnackedMessages(), 0);
        });
    }

    @Test
    public void testAckStatsOnPartitionedTopicForExclusiveSubscription() throws PulsarAdminException,
            PulsarClientException, InterruptedException {
        final String topic = "persistent://my-property/my-ns/testAckStatsOnPartitionedTopicForExclusiveSubscription";
        admin.topics().createPartitionedTopic(topic, 3);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscriptionName("sub")
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .create();

        final int messages = 10;
        for (int i = 0; i < messages; i++) {
            producer.send(("message-" + i).getBytes());
        }

        int received = 0;
        for (int i = 0; i < messages; i++) {
            consumer.acknowledge(consumer.receive());
            received++;
        }
        Assert.assertEquals(messages, received);

        // wait acknowledge send
        Thread.sleep(2000);

        for (int i = 0; i < 3; i++) {
            TopicStats stats = admin.topics().getStats(topic + "-partition-" + i);
            Assert.assertEquals(stats.getSubscriptions().size(), 1);
            Assert.assertEquals(stats.getSubscriptions().entrySet().iterator().next()
                    .getValue().getConsumers().size(), 1);
            Assert.assertEquals(stats.getSubscriptions().entrySet().iterator().next()
                    .getValue().getConsumers().get(0).getUnackedMessages(), 0);
        }
    }

    @Test
    public void testUpdateStatsForActiveConsumerAndSubscription() throws Exception {
        final String topicName = "persistent://public/default/testUpdateStatsForActiveConsumerAndSubscription";
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-subscription")
                .subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        Assert.assertNotNull(topicRef);
        Assert.assertEquals(topicRef.getSubscriptions().size(), 1);
        List<org.apache.pulsar.broker.service.Consumer> consumers = topicRef.getSubscriptions()
                .get("my-subscription").getConsumers();
        Assert.assertEquals(consumers.size(), 1);
        ConsumerStatsImpl consumerStats = new ConsumerStatsImpl();
        consumerStats.msgOutCounter = 10;
        consumerStats.bytesOutCounter = 1280;
        consumers.get(0).updateStats(consumerStats);
        ConsumerStats updatedStats = consumers.get(0).getStats();

        Assert.assertEquals(updatedStats.getMsgOutCounter(), 10);
        Assert.assertEquals(updatedStats.getBytesOutCounter(), 1280);
    }

    @DataProvider(name = "sharedSubscriptionTypes")
    public Object[][] sharedSubscriptionTypes() {
        return new Object[][]{
                {SubscriptionType.Shared},
                {SubscriptionType.Key_Shared}
        };
    }

    @Test(dataProvider = "sharedSubscriptionTypes")
    public void testConsumerStatsOutput(SubscriptionType subscriptionType) throws Exception {
        Set<String> expectedFields = Sets.newHashSet(
                "msgRateOut",
                "msgThroughputOut",
                "bytesOutCounter",
                "msgOutCounter",
                "messageAckRate",
                "msgRateRedeliver",
                "chunkedMessageRate",
                "consumerName",
                "availablePermits",
                "unackedMessages",
                "avgMessagesPerEntry",
                "blockedConsumerOnUnackedMsgs",
                "lastAckedTime",
                "lastAckedTimestamp",
                "lastConsumedTime",
                "lastConsumedTimestamp",
                "firstMessagesSentTimestamp",
                "firstConsumedFlowTimestamp",
                "lastConsumedFlowTimestamp",
                "metadata",
                "address",
                "connectedSince",
                "clientVersion",
                "drainingHashesCount",
                "drainingHashesClearedTotal",
                "drainingHashesUnackedMessages"
        );
        if (subscriptionType == SubscriptionType.Key_Shared) {
            expectedFields.addAll(List.of(
                    "drainingHashes",
                    "keyHashRangeArrays"
            ));
        }
        final String topicName = newUniqueName("persistent://my-property/my-ns/testConsumerStatsOutput");
        final String subName = "my-subscription";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(subscriptionType)
                .subscriptionName(subName)
                .subscribe();

        String topicStatsUri =
                String.format("%s/admin/v2/%s/stats", pulsar.getWebServiceAddress(), topicName.replace("://", "/"));
        String topicStatsJson = BrokerTestUtil.getJsonResourceAsString(topicStatsUri);
        ObjectMapper mapper = ObjectMapperFactory.create();
        JsonNode node = mapper.readTree(topicStatsJson).get("subscriptions").get(subName).get("consumers").get(0);
        assertThat(node.fieldNames()).toIterable().containsExactlyInAnyOrderElementsOf(expectedFields);
    }

    @Test
    public void testKeySharedStatsWithoutConsumersDontComputeKeyHashRanges() throws Exception {
        final String topicName = newUniqueName("persistent://my-property/my-ns/testKeySharedStatsWithoutConsumers");
        final String subName = "my-subscription";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscriptionName(subName)
                .subscribe();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        org.apache.pulsar.broker.service.Consumer brokerConsumer =
                topicRef.getSubscription(subName).getConsumers().get(0);
        TopicStats withoutConsumers = admin.topics().getStats(topicName,
                GetStatsOptions.builder().excludeConsumers(true).build());
        assertThat(withoutConsumers.getSubscriptions().get(subName).getConsumers()).isEmpty();
        // the consumer's stats, which only the stats with the consumers show, didn't get the key hash ranges
        assertThat(brokerConsumer.getStats().keyHashRangeArrays).isNull();

        TopicStats withConsumers = admin.topics().getStats(topicName);
        assertThat(withConsumers.getSubscriptions().get(subName).getConsumers().get(0).getKeyHashRangeArrays())
                .isNotEmpty();
    }

    @Test
    public void testLastConsumerFlowTimestamp() throws PulsarClientException, PulsarAdminException {
        final String topicName = newUniqueName("persistent://my-property/my-ns/testLastConsumerFlowTimestamp");
        final String subName = "my-subscription";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName(subName)
                .subscribe();

        TopicStats stats = admin.topics().getStats(topicName);
        ConsumerStats consumerStats = stats.getSubscriptions()
                .get(subName).getConsumers().get(0);
        Assert.assertTrue(consumerStats.getLastConsumedFlowTimestamp() > 0);
    }

    @Test
    public void testPersistentTopicMessageAckRateMetricTopicLevel() throws Exception {
        String topicName = "persistent://public/default/msg_ack_rate" + UUID.randomUUID();
        testMessageAckRateMetric(topicName, true);
    }

    @Test
    public void testPersistentTopicMessageAckRateMetricNamespaceLevel() throws Exception {
        String topicName = "persistent://public/default/msg_ack_rate" + UUID.randomUUID();
        testMessageAckRateMetric(topicName, false);
    }

    private void testMessageAckRateMetric(String topicName, boolean exposeTopicLevelMetrics)
            throws Exception {
        final int messages = 1000;
        String subName = "test_sub";
        CountDownLatch latch = new CountDownLatch(messages);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                .enableBatching(true).batchingMaxMessages(10).create();

        MessageListener<String> listener = (consumer, msg) -> {
            try {
                consumer.acknowledge(msg);
                latch.countDown();
            } catch (PulsarClientException e) {
                //ignore
            }
        };
        @Cleanup
        Consumer<String> c1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .messageListener(listener)
                .subscribe();
        @Cleanup
        Consumer<String> c2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .messageListener(listener)
                .subscribe();

        String namespace = TopicName.get(topicName).getNamespace();

        for (int i = 0; i < messages; i++) {
            producer.sendAsync(UUID.randomUUID().toString());
        }
        producer.flush();

        latch.await(20, TimeUnit.SECONDS);
        TimeUnit.SECONDS.sleep(1);

        Topic topic = pulsar.getBrokerService().getTopic(topicName, false).get().get();
        Subscription subscription = topic.getSubscription(subName);
        List<org.apache.pulsar.broker.service.Consumer> consumers = subscription.getConsumers();
        Assert.assertEquals(consumers.size(), 2);
        org.apache.pulsar.broker.service.Consumer consumer1 = consumers.get(0);
        org.apache.pulsar.broker.service.Consumer consumer2 = consumers.get(1);
        consumer1.updateRates();
        consumer2.updateRates();

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, exposeTopicLevelMetrics, true, true, output);
        String metricStr = output.toString(StandardCharsets.UTF_8);

        Multimap<String, Metric> metricsMap = parseMetrics(metricStr);
        Collection<Metric> ackRateMetric = metricsMap.get("pulsar_consumer_msg_ack_rate");

        String rateOutMetricName = exposeTopicLevelMetrics ? "pulsar_consumer_msg_rate_out" : "pulsar_rate_out";
        Collection<Metric> rateOutMetric = metricsMap.get(rateOutMetricName);
        Assert.assertTrue(ackRateMetric.size() > 0);
        Assert.assertTrue(rateOutMetric.size() > 0);

        if (exposeTopicLevelMetrics) {
            String consumer1Name = consumer1.consumerName();
            String consumer2Name = consumer2.consumerName();
            double totalAckRate = ackRateMetric.stream()
                    .filter(metric -> metric.tags.get("consumer_name").equals(consumer1Name)
                            || metric.tags.get("consumer_name").equals(consumer2Name))
                    .mapToDouble(metric -> metric.value).sum();
            double totalRateOut = rateOutMetric.stream()
                    .filter(metric -> metric.tags.get("consumer_name").equals(consumer1Name)
                            || metric.tags.get("consumer_name").equals(consumer2Name))
                    .mapToDouble(metric -> metric.value).sum();

            Assert.assertTrue(totalAckRate > 0D);
            Assert.assertTrue(totalRateOut > 0D);
            Assert.assertEquals(totalAckRate, totalRateOut, totalRateOut * 0.1D);
        } else {
            double totalAckRate = ackRateMetric.stream()
                    .filter(metric -> namespace.equals(metric.tags.get("namespace")))
                    .mapToDouble(metric -> metric.value).sum();
            double totalRateOut = rateOutMetric.stream()
                    .filter(metric -> namespace.equals(metric.tags.get("namespace")))
                    .mapToDouble(metric -> metric.value).sum();

            Assert.assertTrue(totalAckRate > 0D);
            Assert.assertTrue(totalRateOut > 0D);
            Assert.assertEquals(totalAckRate, totalRateOut, totalRateOut * 0.1D);
        }
    }

    @Test
    public void testNewConsumerRateIsNotInflatedByItsInitialBurst() throws Exception {
        final String topicName = newUniqueName("persistent://my-property/my-ns/new-consumer-rate");
        final int messages = 100;
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();
        for (int i = 0; i < messages; i++) {
            producer.send(new byte[1024]);
        }
        admin.topics().createSubscription(topicName, "sub", MessageId.earliest);
        // reload the topic, so that it is as young as the consumer
        admin.topics().unload(topicName);

        // like the compaction reader, a new consumer receives a burst as soon as it sends its flow permits
        long consumerCreationLowerBound = System.nanoTime();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("sub")
                .subscribe();
        org.apache.pulsar.broker.service.Consumer brokerConsumer = pulsar.getBrokerService()
                .getTopicReference(topicName).orElseThrow().getSubscription("sub").getConsumers().get(0);
        Awaitility.await().until(() -> brokerConsumer.getMsgOutCounter() == messages);
        pulsar.getBrokerService().updateRates();
        double maxPeriodSeconds = Math.max((System.nanoTime() - consumerCreationLowerBound) / 1e9, 1);

        // a per-second rate can't exceed what the consumer received during the period
        long bytes = brokerConsumer.getBytesOutCounter();
        ConsumerStatsImpl stats = brokerConsumer.getStats();
        assertThat(stats.msgRateOut).as("msgRateOut")
                .isBetween(messages / maxPeriodSeconds, (double) messages);
        assertThat(stats.msgThroughputOut).as("msgThroughputOut")
                .isBetween(bytes / maxPeriodSeconds, (double) bytes);
    }

    @Test
    public void testAvgMessagesPerEntry() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        final String topic = "persistent://public/default/testFilterState";
        String subName = "sub";

        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .producerName("producer1")
                .enableBatching(true).topic(topic)
                .batchingMaxMessages(20)
                .batchingMaxPublishDelay(5, TimeUnit.SECONDS)
                .batchingMaxBytes(Integer.MAX_VALUE)
                .create();
        // The first messages deliver: 20 msgs.
        // Average of "messages per batch" is "1".
        for (int i = 0; i < 20; i++) {
            producer.send("first-message");
        }
        // The second messages deliver: 20 msgs.
        // Average of "messages per batch" is "Math.round(1 * 0.9 + 20 * 0.1) = 2.9 ～ 3".
        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            futures.add(producer.sendAsync("message"));
        }
        FutureUtil.waitForAll(futures);
        producer.close();

        Producer<String> producer2 = pulsarClient.newProducer(Schema.STRING)
                .producerName("producer2")
                .enableBatching(false).topic(topic)
                .create();
        producer2.newMessage().value("producer2-message").send();
        producer2.close();

        // mock entry filters
        NarClassLoader narClassLoader = mock(NarClassLoader.class);
        EntryFilter filter = new EntryFilterProducerTest();
        EntryFilterWithClassLoader
                loader = spyWithClassAndConstructorArgs(EntryFilterWithClassLoader.class, filter,
                narClassLoader, false);
        Pair<String, List<EntryFilter>> entryFilters = Pair.of("filter", List.of(loader));

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        Field field1 = topicRef.getClass().getSuperclass().getDeclaredField("entryFilters");
        field1.setAccessible(true);
        field1.set(topicRef, entryFilters);

        Map<String, String> metadataConsumer = new HashMap<>();
        metadataConsumer.put("matchValueAccept", "producer1");
        metadataConsumer.put("matchValueReschedule", "producer2");
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .properties(metadataConsumer)
                .receiverQueueSize(20)
                .subscriptionName(subName).subscriptionInitialPosition(
                        SubscriptionInitialPosition.Earliest).subscribe();

        for (int i = 0; i < 40; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertNotEquals(message.getValue(), "producer2-message");
            consumer.acknowledge(message);
        }
        // The filter reschedules producer2's message each time it reads it. Once it was read again, after the
        // reschedule delay, nothing more comes.
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().getStats(topic).getSubscriptions()
                .get(subName).getFilterRescheduledMsgCount()).isGreaterThanOrEqualTo(2));
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));

        ConsumerStats consumerStats =
                admin.topics().getStats(topic).getSubscriptions().get(subName).getConsumers().get(0);

        assertEquals(40, consumerStats.getMsgOutCounter());

        // The first messages deliver: 20 msgs.
        // Average of "messages per batch" is "1".
        // The second messages deliver: 20 msgs.
        // Average of "messages per batch" is "Math.round(1 * 0.9 + 20 * 0.1) = 2.9 ～ 3".
        int avgMessagesPerEntry = consumerStats.getAvgMessagesPerEntry();
        assertEquals(3, avgMessagesPerEntry);
        // the test methods share the broker (a failed method gets a new one)
        conf.setAllowOverrideEntryFilters(false);
    }

    @Test()
    public void testNonPersistentTopicSharedSubscriptionUnackedMessages() throws Exception {
        final String topicName = "non-persistent://my-property/my-ns/my-topic" + UUID.randomUUID();
        final String subName = "my-sub";

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        for (int i = 0; i < 5; i++) {
            producer.send(("message-" + i).getBytes());
        }
        for (int i = 0; i < 5; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            consumer.acknowledge(msg);
        }
        TimeUnit.SECONDS.sleep(1);

        TopicStats topicStats = admin.topics().getStats(topicName);
        assertEquals(1, topicStats.getSubscriptions().size());
        List<? extends ConsumerStats> consumers = topicStats.getSubscriptions().get(subName).getConsumers();
        assertEquals(1, consumers.size());
        assertEquals(0, consumers.get(0).getUnackedMessages());
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testKeySharedDrainingHashesConsumerStats() throws Exception {
        String topic = newUniqueName("testKeySharedDrainingHashesConsumerStats");
        String subscriptionName = "sub";
        int numberOfKeys = 10;

        // Create a producer for the topic
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .enableBatching(false)
                .create();

        // Create the first consumer (c1) for the topic
        @Cleanup
        Consumer<Integer> c1 = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .consumerName("c1")
                .receiverQueueSize(100)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();

        // Get the dispatcher and selector for the topic
        StickyKeyDispatcher dispatcher = getDispatcher(topic, subscriptionName);
        StickyKeyConsumerSelector selector = dispatcher.getSelector();

        // Send 20 messages with keys cycling from 0 to numberOfKeys-1
        for (int i = 0; i < 20; i++) {
            String key = String.valueOf(i % numberOfKeys);
            int stickyKeyHash = selector.makeStickyKeyHash(key.getBytes(StandardCharsets.UTF_8));
            log.info().attr("withValue", key).attr("key", i).attr("hash", stickyKeyHash)
                    .log("Sending message with value key hash");
            producer.newMessage()
                    .key(key)
                    .value(i)
                    .send();
        }

        // Wait until all the already published messages have been pre-fetched by c1
        PendingAcksMap c1PendingAcks = dispatcher.getConsumers().get(0).getPendingAcks();
        Awaitility.await().ignoreExceptions().until(() -> c1PendingAcks.size() == 20);

        // Add a new consumer (c2) for the topic
        @Cleanup
        Consumer<Integer> c2 = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .consumerName("c2")
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();

        // Get the subscription stats and consumer stats
        SubscriptionStats subscriptionStats = admin.topics().getStats(topic).getSubscriptions().get(subscriptionName);
        ConsumerStats c1Stats = subscriptionStats.getConsumers().get(0);
        ConsumerStats c2Stats = subscriptionStats.getConsumers().get(1);

        Set<Integer> c2HashesByStats = new HashSet<>();
        Set<Integer> c2HashesByDispatcher = new HashSet<>();
        Map<Integer, Integer> c1DrainingHashesExpected = new HashMap<>();

        int expectedDrainingHashesUnackMessages = 0;
        // Determine which hashes are assigned to c2 and which are draining from c1
        // run for the same keys as the sent messages
        for (int i = 0; i < 20; i++) {
            // use the same key as in the sent messages
            String key = String.valueOf(i % numberOfKeys);
            int hash = selector.makeStickyKeyHash(key.getBytes(StandardCharsets.UTF_8));
            // Validate that the hash is assigned to c2 in stats
            if ("c2".equals(findConsumerNameForHash(subscriptionStats, hash))) {
                c2HashesByStats.add(hash);
            }
            // use the selector to determine the expected draining hashes for c1
            org.apache.pulsar.broker.service.Consumer selected = selector.select(hash);
            if ("c2".equals(selected.consumerName())) {
                c2HashesByDispatcher.add(hash);
                c1DrainingHashesExpected.compute(hash, (k, v) -> v == null ? 1 : v + 1);
                expectedDrainingHashesUnackMessages++;
            }
        }

        // Validate that the hashes assigned to c2 match between stats and dispatcher
        assertThat(c2HashesByStats).containsExactlyInAnyOrderElementsOf(c2HashesByDispatcher);

        // Validate the draining hashes for c1
        assertThat(c1Stats.getDrainingHashes()).extracting(DrainingHash::getHash)
                .containsExactlyInAnyOrderElementsOf(c2HashesByStats);
        assertThat(c1Stats.getDrainingHashes()).extracting(DrainingHash::getHash, DrainingHash::getUnackMsgs)
                .containsExactlyInAnyOrderElementsOf(c1DrainingHashesExpected.entrySet().stream()
                        .map(e -> Tuple.tuple(e.getKey(), e.getValue())).toList());

        // Validate that c2 has no draining hashes
        assertThat(c2Stats.getDrainingHashes()).isEmpty();

        // Validate counters
        assertThat(subscriptionStats.getDrainingHashesCount()).isEqualTo(c2HashesByStats.size());
        assertThat(subscriptionStats.getDrainingHashesUnackedMessages()).isEqualTo(expectedDrainingHashesUnackMessages);
        assertThat(subscriptionStats.getDrainingHashesClearedTotal()).isZero();
        assertThat(c1Stats.getDrainingHashesCount()).isEqualTo(c2HashesByStats.size());
        assertThat(c1Stats.getDrainingHashesClearedTotal()).isEqualTo(0);
        assertThat(c1Stats.getDrainingHashesUnackedMessages()).isEqualTo(expectedDrainingHashesUnackMessages);
        assertThat(c2Stats.getDrainingHashesCount()).isEqualTo(0);
        assertThat(c2Stats.getDrainingHashesClearedTotal()).isEqualTo(0);
        assertThat(c2Stats.getDrainingHashesUnackedMessages()).isEqualTo(0);

        var brokerConsumer = dispatcher.getConsumers().get(0);
        var scalarStats = brokerConsumer.getStatsWithoutDrainingHashes();
        var initialFullStats = brokerConsumer.getStats();
        assertThat(initialFullStats.getDrainingHashes()).isNotEmpty();
        assertThat(scalarStats.getDrainingHashes()).as("draining hashes retained by the scalar cache").isNullOrEmpty();
        var detailsUpdater = brokerConsumer.getDrainingHashesConsumerStatsUpdater();
        AtomicInteger detailReads = new AtomicInteger();
        brokerConsumer.setDrainingHashesConsumerStatsUpdater((consumer, stats) -> {
            detailReads.incrementAndGet();
            detailsUpdater.accept(consumer, stats);
        });
        assertThat(c1DrainingHashesExpected).isNotEmpty();
        pulsar.getBrokerService().updateRates();
        assertThat(detailReads.get()).as("periodic broker stats").isZero();
        for (boolean includeConsumerMetrics : new boolean[]{false, true}) {
            assertKeySharedPrometheusMetrics(topic, includeConsumerMetrics);
            assertThat(detailReads.get()).as("scrape with consumer metrics %s", includeConsumerMetrics).isZero();
        }
        assertSubscriptionDrainingHashTotals(topic, subscriptionName, c1DrainingHashesExpected.size(),
                expectedDrainingHashesUnackMessages, 0);
        assertThat(detailReads.get()).as("subscription totals").isZero();

        // Send another 20 messages
        for (int i = 0; i < 20; i++) {
            producer.newMessage()
                    .key(String.valueOf(i % numberOfKeys))
                    .value(i)
                    .send();
        }

        // Validate blocked attempts for c1
        Awaitility.await().ignoreExceptions().untilAsserted(() -> {
            SubscriptionStats stats = admin.topics().getStats(topic).getSubscriptions().get(subscriptionName);
            assertThat(stats.getConsumers().get(0).getDrainingHashes()).isNotEmpty().allSatisfy(dh -> {
                assertThat(dh).extracting(DrainingHash::getBlockedAttempts)
                        .asInstanceOf(INTEGER)
                        .isGreaterThan(0);
            });
        });
        assertThat(detailReads.get()).as("full admin stats").isPositive();
        brokerConsumer.setDrainingHashesConsumerStatsUpdater(detailsUpdater);

        // Acknowledge messages that were sent before c2 joined, to clear all draining hashes
        for (int i = 0; i < 20; i++) {
            Message<Integer> message = c1.receive(1, TimeUnit.SECONDS);
            log.info().attr("withValue", message.getValue()).attr("key", message.getKey())
                    .log("Acking message with value key");
            c1.acknowledge(message);

            if (i == 18) {
                // Validate that there is one draining hash left
                Awaitility.await().pollInterval(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3))
                        .untilAsserted(() -> {
                            SubscriptionStats stats =
                                    admin.topics().getStats(topic).getSubscriptions().get(subscriptionName);
                            assertThat(stats.getConsumers().get(0)).satisfies(consumerStats -> {
                                assertThat(consumerStats)
                                        .describedAs("Consumer stats should have one draining hash %s", consumerStats)
                                        .extracting(ConsumerStats::getDrainingHashes)
                                        .asList().hasSize(1);
                            });
                        });
            }

            if (i == 19) {
                // Validate that there are no draining hashes left
                Awaitility.await().pollInterval(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3))
                        .untilAsserted(() -> {
                            SubscriptionStats stats =
                                    admin.topics().getStats(topic).getSubscriptions().get(subscriptionName);
                            assertThat(stats.getConsumers().get(0)).satisfies(consumerStats -> {
                                assertThat(consumerStats).extracting(ConsumerStats::getDrainingHashes)
                                        .asList().isEmpty();
                            });
                        });
            }
        }

        // Get the subscription stats and consumer stats
        subscriptionStats = admin.topics().getStats(topic).getSubscriptions().get(subscriptionName);
        c1Stats = subscriptionStats.getConsumers().get(0);
        c2Stats = subscriptionStats.getConsumers().get(1);

        // Validate counters
        assertThat(c1Stats.getDrainingHashesCount()).isEqualTo(0);
        assertThat(c1Stats.getDrainingHashesClearedTotal()).isEqualTo(c2HashesByStats.size());
        assertThat(c1Stats.getDrainingHashesUnackedMessages()).isEqualTo(0);
        assertThat(c2Stats.getDrainingHashesCount()).isEqualTo(0);
        assertThat(c2Stats.getDrainingHashesClearedTotal()).isEqualTo(0);
        assertThat(c2Stats.getDrainingHashesUnackedMessages()).isEqualTo(0);

        assertSubscriptionDrainingHashTotals(topic, subscriptionName, 0, 0, c2HashesByStats.size());
        assertThat(initialFullStats.getDrainingHashes()).extracting(DrainingHash::getHash)
                .containsExactlyInAnyOrderElementsOf(c2HashesByStats);
    }

    private void assertSubscriptionDrainingHashTotals(String topic, String subscription, int count,
                                                      int unackedMessages, long clearedTotal) throws Exception {
        var options = GetStatsOptions.builder().excludeConsumers(true).build();
        SubscriptionStats stats = admin.topics().getStats(topic, options).getSubscriptions().get(subscription);
        assertThat(stats.getConsumers()).isEmpty();
        assertThat(stats.getDrainingHashesCount()).isEqualTo(count);
        assertThat(stats.getDrainingHashesUnackedMessages()).isEqualTo(unackedMessages);
        assertThat(stats.getDrainingHashesClearedTotal()).isEqualTo(clearedTotal);
    }

    private void assertKeySharedPrometheusMetrics(String topic, boolean includeConsumers) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, includeConsumers, false, output);
        var metrics = parseMetrics(output.toString(StandardCharsets.UTF_8));
        String topicName = TopicName.get(topic).toString();
        assertThat(metrics.get("pulsar_subscription_consumers_count"))
                .filteredOn(m -> topicName.equals(m.tags.get("topic"))).extracting(m -> m.value).containsExactly(2.0);
        assertThat(metrics.get("pulsar_subscription_unacked_messages"))
                .filteredOn(m -> topicName.equals(m.tags.get("topic"))).extracting(m -> m.value).containsExactly(20.0);
        var consumerMetrics = metrics.get("pulsar_consumer_unacked_messages").stream()
                .filter(m -> topicName.equals(m.tags.get("topic"))).toList();
        if (includeConsumers) {
            assertThat(consumerMetrics).extracting(m -> m.tags.get("consumer_name"), m -> m.value)
                    .containsExactlyInAnyOrder(Tuple.tuple("c1", 20.0), Tuple.tuple("c2", 0.0));
        } else {
            assertThat(consumerMetrics).isEmpty();
        }
    }

    @DataProvider(name = "subscriptionTypes")
    public Object[][] subscriptionTypes() {
        return new Object[][]{
                {SubscriptionType.Shared},
                {SubscriptionType.Key_Shared}
        };
    }

    @Test(dataProvider = "subscriptionTypes")
    public void testUnackedCountNonBatchAfterExpire(SubscriptionType subType) throws Exception {
        String topic = newTopicName();
        String sub = "sub";
        int numMessages = 10;

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).enableBatching(false).create();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic).subscriptionName(sub)
                .subscriptionType(subType)
                .subscribe();

        for (int i = 0; i < numMessages; i++) {
            producer.send(("msg-" + i).getBytes());
        }

        org.apache.pulsar.broker.service.Consumer svcConsumer =
                getTheUniqueServiceConsumer(topic, sub);
        List<Message<byte[]>> messages = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            Assert.assertNotNull(msg, "Expected to receive message " + i);
            messages.add(msg);
        }

        Awaitility.await().untilAsserted(() ->
                assertEquals(numMessages, svcConsumer.getUnackedMessages()));

        expireAndVerifyPendingAcks(topic, sub, subType, consumer, svcConsumer, messages);
    }

    /**
     * The cursor can invoke the expiry mark-delete failure callback while holding its pending mark-delete lock, and
     * dispatch holds the dispatcher's lock while acknowledging rejected entries on the cursor. The pending acks
     * cleanup takes the dispatcher's lock, so it must not run inside that cursor callback, or the two paths can
     * deadlock. The test holds the dispatcher's lock itself and checks the thread that waits for it.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testExpiryFailureCleanupDoesNotWaitForDispatcherInsideCursorCallback(SubscriptionType subType)
            throws Exception {
        String topic = newTopicName();
        String sub = "sub";
        int numMessages = 10;

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).enableBatching(false).create();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic).subscriptionName(sub)
                .subscriptionType(subType)
                .subscribe();

        // see testPendingAcksReleasedWhenPersistingExpiryMarkDeleteFails for why the last message isn't expired
        MessageIdAdv expiredMessageId = null;
        for (int i = 0; i < numMessages; i++) {
            MessageId messageId = producer.send(("msg-" + i).getBytes());
            if (i == numMessages - 2) {
                expiredMessageId = (MessageIdAdv) messageId;
            }
        }

        org.apache.pulsar.broker.service.Consumer svcConsumer = getTheUniqueServiceConsumer(topic, sub);
        Awaitility.await().untilAsserted(() -> assertEquals(numMessages, svcConsumer.getUnackedMessages()));

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        PersistentSubscription subscription = persistentTopic.getSubscription(sub);
        Position expiredPosition =
                PositionFactory.create(expiredMessageId.getLedgerId(), expiredMessageId.getEntryId());
        Object dispatcherMonitor = subscription.getDispatcher();
        long testThreadId = Thread.currentThread().threadId();

        ThreadInfo cleanupThread;
        synchronized (dispatcherMonitor) {
            pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.BookieHandleNotAvailableException);
            subscription.getExpiryMonitor().findEntryComplete(expiredPosition, null);

            // the cleanup blocks on the dispatcher's lock held here, whichever thread runs it
            cleanupThread = Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() ->
                    Arrays.stream(ManagementFactory.getThreadMXBean().dumpAllThreads(true, false))
                            .filter(threadInfo -> threadInfo.getLockOwnerId() == testThreadId)
                            .filter(threadInfo -> Arrays.stream(threadInfo.getStackTrace()).anyMatch(frame ->
                                    frame.getClassName().startsWith(PersistentMessageExpiryMonitor.class.getName())))
                            .findFirst()
                            .orElse(null), Objects::nonNull);
        }

        assertThat(cleanupThread.getStackTrace())
                .as("stack of thread %s waiting for the dispatcher's lock", cleanupThread.getThreadName())
                .noneMatch(frame -> frame.getClassName().startsWith(ManagedCursorImpl.class.getName()));
        assertThat(cleanupThread.getLockedMonitors())
                .as("monitors held by thread %s waiting for the dispatcher's lock", cleanupThread.getThreadName())
                .noneMatch(monitor -> monitor.getClassName().equals(ArrayDeque.class.getName()));
        verifyPendingAcksAfterExpiryFailure(subType, consumer, svcConsumer, numMessages);
    }

    /**
     * The cursor moves its mark-delete position in memory before persisting it and keeps that position when persisting
     * fails, and later expiry checks for the same position return early. The failure callback must therefore release
     * Shared pending acks up to that position while preserving in-flight Key_Shared deliveries.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testPendingAcksReleasedWhenPersistingExpiryMarkDeleteFails(SubscriptionType subType) throws Exception {
        String topic = newTopicName();
        String sub = "sub";
        int numMessages = 10;

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).enableBatching(false).create();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic).subscriptionName(sub)
                .subscriptionType(subType)
                .subscribe();

        // the last message stays unexpired: the cursor persists a position without later messages to the metadata
        // store when it has no metadata ledger, and that wouldn't fail below
        MessageIdAdv expiredMessageId = null;
        for (int i = 0; i < numMessages; i++) {
            MessageId messageId = producer.send(("msg-" + i).getBytes());
            if (i == numMessages - 2) {
                expiredMessageId = (MessageIdAdv) messageId;
            }
        }

        org.apache.pulsar.broker.service.Consumer svcConsumer = getTheUniqueServiceConsumer(topic, sub);
        Awaitility.await().untilAsserted(() -> assertEquals(numMessages, svcConsumer.getUnackedMessages()));

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        PersistentSubscription subscription = persistentTopic.getSubscription(sub);
        Position expiredPosition =
                PositionFactory.create(expiredMessageId.getLedgerId(), expiredMessageId.getEntryId());

        // the cursor has no metadata ledger yet, so the mark-delete below fails when creating it fails
        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.BookieHandleNotAvailableException);
        subscription.getExpiryMonitor().findEntryComplete(expiredPosition, null);

        assertThat(subscription.getCursor().getMarkDeletedPosition()).isEqualTo(expiredPosition);
        verifyPendingAcksAfterExpiryFailure(subType, consumer, svcConsumer, numMessages);
        // the success callback records expired messages, so this shows that the failure callback ran instead
        assertThat(subscription.getExpiryMonitor().getTotalMessageExpired()).isZero();
    }

    @Test(dataProvider = "subscriptionTypes")
    public void testUnackedCountBatchAfterExpire(SubscriptionType subType) throws Exception {
        String topic = newTopicName();
        String sub = "sub";
        int numMessages = 10;

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .batchingMaxMessages(20)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .enableBatching(true)
                .create();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic).subscriptionName(sub)
                .subscriptionType(subType)
                .subscribe();

        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().value(("batch-" + i).getBytes()).sendAsync();
        }
        producer.flush();

        List<Message<byte[]>> messages = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            Assert.assertNotNull(msg, "Expected to receive message " + i);
            messages.add(msg);
        }

        org.apache.pulsar.broker.service.Consumer svcConsumer =
                getTheUniqueServiceConsumer(topic, sub);

        Awaitility.await().untilAsserted(() ->
                assertEquals(numMessages, svcConsumer.getUnackedMessages()));

        expireAndVerifyPendingAcks(topic, sub, subType, consumer, svcConsumer, messages);
    }

    @Test(dataProvider = "subscriptionTypes")
    public void testUnackedCountBatchPartialAckAfterExpire(SubscriptionType subType) throws Exception {
        String topic = newTopicName();
        String sub = "sub";
        int numMessages = 10;
        int ackCount = 5;

        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .batchingMaxMessages(20)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .enableBatching(true)
                .create();
        @Cleanup Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(sub)
                .enableBatchIndexAcknowledgment(true)
                .subscriptionType(subType)
                .subscribe();

        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().value(("batch-" + i).getBytes()).sendAsync();
        }
        producer.flush();

        List<Message<byte[]>> messages = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            Assert.assertNotNull(msg, "Expected to receive message " + i);
            messages.add(msg);
        }

        org.apache.pulsar.broker.service.Consumer svcConsumer =
                getTheUniqueServiceConsumer(topic, sub);

        Awaitility.await().untilAsserted(() ->
                assertEquals(numMessages, svcConsumer.getUnackedMessages()));

        // Partially ack — ack 5 of 10 batch indexes
        for (int i = 0; i < ackCount; i++) {
            consumer.acknowledge(messages.get(i));
        }
        Awaitility.await().untilAsserted(() ->
                assertEquals(numMessages - ackCount, svcConsumer.getUnackedMessages()));

        expireAndVerifyPendingAcks(topic, sub, subType, consumer, svcConsumer,
                messages.subList(ackCount, numMessages));
    }

    private void verifyPendingAcksAfterExpiryFailure(SubscriptionType subType, Consumer<byte[]> consumer,
            org.apache.pulsar.broker.service.Consumer svcConsumer, int numMessages) throws Exception {
        int expected = subType == SubscriptionType.Key_Shared ? numMessages : 1;
        assertPendingAcks(svcConsumer, expected, expected);
        if (subType == SubscriptionType.Key_Shared) {
            for (int i = 0; i < numMessages; i++) {
                consumer.acknowledge(consumer.receive(2, TimeUnit.SECONDS));
            }
            assertPendingAcks(svcConsumer, 0, 0);
        }
    }

    private void expireAndVerifyPendingAcks(String topic, String sub, SubscriptionType subType,
            Consumer<byte[]> consumer, org.apache.pulsar.broker.service.Consumer svcConsumer,
            List<Message<byte[]>> outstanding) throws Exception {
        PersistentTopic pTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        PersistentSubscription subscription = pTopic.getSubscription(sub);
        long entries = svcConsumer.getPendingAcks().size();
        Thread.sleep(1100);
        subscription.expireMessagesAsync(1).get();
        Awaitility.await().untilAsserted(() ->
                assertThat(subscription.getCursor().getNumberOfEntriesInBacklog(true)).isZero());

        if (subType == SubscriptionType.Key_Shared) {
            assertPendingAcks(svcConsumer, entries, outstanding.size());
            for (Message<byte[]> message : outstanding) {
                consumer.acknowledge(message);
            }
        }
        assertPendingAcks(svcConsumer, 0, 0);
    }

    private void assertPendingAcks(org.apache.pulsar.broker.service.Consumer consumer, long entries, int unacked) {
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(consumer.getPendingAcks().size()).isEqualTo(entries);
            assertThat(consumer.getUnackedMessages()).isEqualTo(unacked);
        });
    }

    private org.apache.pulsar.broker.service.Consumer getTheUniqueServiceConsumer(String topic, String sub) {
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join().get();
        AbstractPersistentDispatcherMultipleConsumers dispatcher =
                (AbstractPersistentDispatcherMultipleConsumers) persistentTopic.getSubscription(sub).getDispatcher();
        return dispatcher.getConsumers().iterator().next();
    }

    private String findConsumerNameForHash(SubscriptionStats subscriptionStats, int hash) {
        return findConsumerForHash(subscriptionStats, hash).map(ConsumerStats::getConsumerName).orElse(null);
    }

    private Optional<? extends ConsumerStats> findConsumerForHash(SubscriptionStats subscriptionStats, int hash) {
        return subscriptionStats.getConsumers().stream()
                .filter(consumerStats -> consumerStats.getKeyHashRangeArrays().stream()
                        .anyMatch(hashRanges -> hashRanges[0] <= hash && hashRanges[1] >= hash))
                .findFirst();
    }

    @SneakyThrows
    private StickyKeyDispatcher getDispatcher(String topic, String subscription) {
        return (StickyKeyDispatcher) pulsar.getBrokerService().getTopicIfExists(topic).get()
                .get().getSubscription(subscription).getDispatcher();
    }
}
