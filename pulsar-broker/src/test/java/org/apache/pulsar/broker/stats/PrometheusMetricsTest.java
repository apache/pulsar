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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.base.Splitter;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;
import io.jsonwebtoken.SignatureAlgorithm;
import io.prometheus.client.Collector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.crypto.SecretKey;
import javax.naming.AuthenticationException;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationProviderToken;
import org.apache.pulsar.broker.authentication.metrics.AuthenticationMetricsToken;
import org.apache.pulsar.broker.authentication.utils.AuthTokenUtils;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateData;
import org.apache.pulsar.broker.loadbalance.extensions.manager.UnloadManager;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerWrapper;
import org.apache.pulsar.broker.service.AbstractBaseDispatcher;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.DispatcherPendingBytesTestUtil;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentMessageExpiryMonitor;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.ReplicatedSubscriptionsController;
import org.apache.pulsar.broker.service.persistent.ReplicatedSubscriptionsSnapshotBuilder;
import org.apache.pulsar.broker.service.scalable.ScalableTopicMetrics;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsGenerator;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.PulsarCompactionServiceFactory;
import org.apache.zookeeper.CreateMode;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class PrometheusMetricsTest extends BrokerTestBase {
    // These methods start the broker themselves, with a configuration of their own.
    private static final Set<String> METHODS_STARTING_OWN_BROKER = Set.of(
            "testPublishRateLimitedTimes",
            "testBrokerMetrics",
            "testStorageReadCacheMissesRate",
            "testBundlesMetricsWithExtensibleLoadManager",
            "testDuplicateMetricTypeDefinitions");

    @BeforeMethod(alwaysRun = true)
    public void startBroker(Method method) throws Exception {
        if (!METHODS_STARTING_OWN_BROKER.contains(method.getName())) {
            setup();
        }
    }

    @SuppressWarnings("deprecation")
    @Override
    protected void setup() throws Exception {
        super.baseSetup();
        AuthenticationMetricsToken.reset();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration conf = super.getDefaultConf();
        conf.setTopicLevelPoliciesEnabled(false);
        conf.setSystemTopicEnabled(false);
        // wait for shutdown of the broker, this prevents flakiness which could be caused by metrics being
        // unregistered asynchronously. This impacts the execution of the next test method if this would be happening.
        conf.setBrokerShutdownTimeoutMs(5000L);
        return conf;
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testDynamicMetricsConfiguration() throws Exception {
        String topic = "persistent://my-property/my-ns/dynamic-metrics";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                     .producerName("dynamic-producer").create();
             Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                     .subscriptionName("dynamic-subscription").consumerName("dynamic-consumer").subscribe()) {
            producer.send(new byte[] {1});
            consumer.acknowledge(consumer.receive(10, TimeUnit.SECONDS));
            PrometheusMetricsClient metricsClient = new PrometheusMetricsClient("localhost",
                    pulsar.getListenPortHTTP().orElseThrow());
            for (boolean enabled : new boolean[] {false, true, false}) {
                admin.brokers().updateDynamicConfiguration("exposeTopicLevelMetricsInPrometheus",
                        Boolean.toString(enabled));
                admin.brokers().updateDynamicConfiguration("exposeConsumerLevelMetricsInPrometheus",
                        Boolean.toString(enabled));
                admin.brokers().updateDynamicConfiguration("exposeProducerLevelMetricsInPrometheus",
                        Boolean.toString(enabled));
                Awaitility.await().untilAsserted(() -> {
                    Collection<Metric> metrics = metricsClient.getMetrics().getNameToDataPoints().values();
                    assertThat(metrics.stream().anyMatch(metric -> topic.equals(metric.tags.get("topic"))))
                            .isEqualTo(enabled);
                    assertThat(metrics.stream().anyMatch(metric ->
                            "dynamic-producer".equals(metric.tags.get("producer_name")))).isEqualTo(enabled);
                    assertThat(metrics.stream().anyMatch(metric ->
                            "dynamic-consumer".equals(metric.tags.get("consumer_name")))).isEqualTo(enabled);
                });
            }
        }
    }

    @Test
    public void testPublishRateLimitedTimes() throws Exception {
        conf.setMaxPublishRatePerTopicInMessages(1);
        conf.setMaxPublishRatePerTopicInBytes(1);
        conf.setBrokerPublisherThrottlingMaxMessageRate(100000);
        conf.setBrokerPublisherThrottlingMaxByteRate(10000000);
        conf.setStatsUpdateFrequencyInSecs(100000000);
        setup();
        String ns1 = "prop/ns-abc1" + UUID.randomUUID();
        admin.namespaces().createNamespace(ns1, 1);
        String topicName = "persistent://" + ns1 + "/metrics" + UUID.randomUUID();
        String topicName2 = "persistent://" + ns1 + "/metrics" + UUID.randomUUID();
        String topicName3 = "persistent://" + ns1 + "/metrics" + UUID.randomUUID();
        // Use another connection
        @Cleanup
        PulsarClient client2 = newPulsarClient(lookupUrl.toString(), 0);

        Producer<byte[]> producer = pulsarClient.newProducer().producerName("my-pub").enableBatching(false)
                .topic(topicName).create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().producerName("my-pub-2").enableBatching(false)
                .topic(topicName2).create();
        Producer<byte[]> producer3 = client2.newProducer().producerName("my-pub-2").enableBatching(false)
                .topic(topicName3).create();
        producer.sendAsync(new byte[11]);

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, false).get().get();
        Field field = AbstractTopic.class.getDeclaredField("publishRateLimitedTimes");
        field.setAccessible(true);
        Awaitility.await().untilAsserted(() -> {
            long value = (long) field.get(persistentTopic);
            assertEquals(value, 1);
        });
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertTrue(metrics.containsKey("pulsar_publish_rate_limit_times"));
        metrics.get("pulsar_publish_rate_limit_times").forEach(item -> {
            if (ns1.equals(item.tags.get("namespace"))) {
                if (item.tags.get("topic").equals(topicName)) {
                    assertEquals(item.value, 1);
                    return;
                } else if (item.tags.get("topic").equals(topicName2)) {
                    assertEquals(item.value, 1);
                    return;
                } else if (item.tags.get("topic").equals(topicName3)) {
                    // We only trigger the rate limiting of the topic, so if the topic is not using
                    // the same connection, the rate limiting times will be 0
                    assertEquals(item.value, 0);
                    return;
                }
                fail("should not fail");
            }
        });
        // Stats updater will reset the stats
        pulsar.getBrokerService().updateRates();
        Awaitility.await().untilAsserted(() -> {
            long value = (long) field.get(persistentTopic);
            assertEquals(value, 0);
        });

        @Cleanup
        ByteArrayOutputStream statsOut2 = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut2);
        String metricsStr2 = statsOut2.toString();
        Multimap<String, Metric> metrics2 = parseMetrics(metricsStr2);
        assertTrue(metrics2.containsKey("pulsar_publish_rate_limit_times"));
        metrics2.get("pulsar_publish_rate_limit_times").forEach(item -> {
            if (ns1.equals(item.tags.get("namespace"))) {
                assertEquals(item.value, 0);
            }
        });

        // At 1 byte/s, the message (with its metadata) throttles the connection of producer and producer2 for ~40 s,
        // and a throttled connection reads no command, so closing them would wait for it. A new publish rate rebuilds
        // the rate limiter, which unthrottles the connection at once.
        admin.namespaces().setPublishRate(ns1, new PublishRate(1000, 1024 * 1024));
        producer.close();
        producer2.close();
        producer3.close();
    }

    @Test
    public void testBrokerMetrics() throws Exception {
        conf.setAdditionalSystemCursorNames(Set.of("test-cursor"));
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setSystemTopicEnabled(true);
        setup();

        admin.tenants().createTenant("test-tenant",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace("test-tenant/test-ns", 4);
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://test-tenant/test-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://test-tenant/test-ns/my-topic2").create();
        // system topic
        Producer<byte[]> p3 = pulsarClient.newProducer().topic(
                "persistent://test-tenant/test-ns/__test-topic").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://test-tenant/test-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        // additional system cursor
        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://test-tenant/test-ns/my-topic2")
                .subscriptionName("test-cursor")
                .subscribe();

        Consumer<byte[]> c3 = pulsarClient.newConsumer()
                .topic("persistent://test-tenant/test-ns/__test-topic")
                .subscriptionName("test-v1")
                .subscribe();

        final int messages = 10;
        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
            p3.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
            c3.acknowledge(c3.receive());
        }

        // unsubscribe to test remove cursor impact on metric
        c1.unsubscribe();
        c2.unsubscribe();

        admin.topicPolicies().setRetention("persistent://test-tenant/test-ns/my-topic2",
                        new RetentionPolicies(60, 1024));

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        List<Metric> bytesOutTotal = (List<Metric>) metrics.get("pulsar_broker_out_bytes_total");
        List<Metric> bytesInTotal = (List<Metric>) metrics.get("pulsar_broker_in_bytes_total");
        List<Metric> topicLevelBytesOutTotal = (List<Metric>) metrics.get("pulsar_out_bytes_total");

        assertEquals(bytesOutTotal.size(), 2);
        assertEquals(bytesInTotal.size(), 2);
        assertEquals(topicLevelBytesOutTotal.size(), 3);

        double systemOutBytes = 0.0;
        double userOutBytes = 0.0;
        double systemInBytes = 0.0;
        double userInBytes = 0.0;

        for (Metric metric : bytesOutTotal) {
            if (metric.tags.get("system_subscription").equals("true")) {
                systemOutBytes = metric.value;
            } else {
                userOutBytes = metric.value;
            }
        }

        for (Metric metric : bytesInTotal) {
            if (metric.tags.get("system_topic").equals("true")) {
                systemInBytes = metric.value;
            } else {
                userInBytes = metric.value;
            }
        }

        double systemCursorOutBytes = 0.0;
        for (Metric metric : topicLevelBytesOutTotal) {
            if (metric.tags.get("subscription").startsWith(SystemTopicNames.SYSTEM_READER_PREFIX)) {
                systemCursorOutBytes = metric.value;
            }
        }

        assertEquals(systemCursorOutBytes, systemInBytes);
        assertEquals(userOutBytes / 2, systemOutBytes - systemCursorOutBytes);
        assertEquals(userOutBytes + systemOutBytes, userInBytes + systemInBytes);
    }

    @Test
    public void testMetricsTopicCount() throws Exception {
        String ns1 = "prop/ns-abc1";
        String ns2 = "prop/ns-abc2";
        admin.namespaces().createNamespace(ns1);
        admin.namespaces().createNamespace(ns2);
        String baseTopic1 = "persistent://" + ns1 + "/testMetricsTopicCount";
        String baseTopic2 = "persistent://" + ns2 + "/testMetricsTopicCount";
        for (int i = 0; i < 6; i++) {
            admin.topics().createNonPartitionedTopic(baseTopic1 + UUID.randomUUID());
        }
        for (int i = 0; i < 3; i++) {
            admin.topics().createNonPartitionedTopic(baseTopic2 + UUID.randomUUID());
        }
        Thread.sleep(ASYNC_EVENT_COMPLETION_WAIT);
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        Collection<Metric> metric = metrics.get("pulsar_topics_count");
        metric.forEach(item -> {
            if (ns1.equals(item.tags.get("namespace"))) {
                assertEquals(item.value, 6.0);
            }
            if (ns2.equals(item.tags.get("namespace"))) {
                assertEquals(item.value, 3.0);
            }
        });
        Collection<Metric> pulsarTopicLoadTimesMetrics = metrics.get("pulsar_topic_load_times");
        Collection<Metric> pulsarTopicLoadTimesCountMetrics = metrics.get("pulsar_topic_load_times_count");
        assertEquals(pulsarTopicLoadTimesMetrics.size(), 6);
        assertEquals(pulsarTopicLoadTimesCountMetrics.size(), 1);
        Collection<Metric> topicLoadTimeP999Metrics = metrics.get("pulsar_topic_load_time_99_9_percentile_ms");
        Collection<Metric> topicLoadTimeFailedCountMetrics = metrics.get("pulsar_topic_load_failed_count");
        assertEquals(topicLoadTimeP999Metrics.size(), 1);
        assertEquals(topicLoadTimeFailedCountMetrics.size(), 1);
    }

    @Test
    public void testMetricsAvgMsgSize2() throws Exception {
        String ns1 = "prop/ns-abc1";
        admin.namespaces().createNamespace(ns1, 1);
        String baseTopic1 = "persistent://" + ns1 + "/testMetricsTopicCount";
        String topicName = baseTopic1 + UUID.randomUUID();
        Producer producer = pulsarClient.newProducer().producerName("my-pub")
                .topic(topicName).create();
        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topicName, false).get().get();
        org.apache.pulsar.broker.service.Producer producerInServer = persistentTopic.getProducers().get("my-pub");
        producerInServer.getStats().msgRateIn = 10;
        producerInServer.getStats().msgThroughputIn = 100;
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, true, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertTrue(metrics.containsKey("pulsar_average_msg_size"));
        assertEquals(metrics.get("pulsar_average_msg_size").size(), 1);
        Collection<Metric> avgMsgSizes = metrics.get("pulsar_average_msg_size");
        avgMsgSizes.forEach(item -> {
            if (ns1.equals(item.tags.get("namespace"))) {
                assertEquals(item.value, 10);
            }
        });
        producer.close();
    }

    @Test
    public void testPerTopicStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        Comparator<Metric> byTopic = Comparator.comparing(m -> m.tags.getOrDefault("topic", ""));

        // There should be 2 metrics with different tags for each topic
        List<Metric> cm = new ArrayList<>(metrics.get("pulsar_storage_write_latency_le_1"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");

        cm = new ArrayList<>(metrics.get("pulsar_producers_count"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");

        cm = new ArrayList<>(metrics.get("pulsar_topic_load_times_count"));
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        cm = new ArrayList<>(metrics.get("topic_load_failed_total"));
        assertEquals(cm.size(), 14);
        cm.forEach(metric -> {
            assertEquals(metric.tags.get("cluster"), "test");
            assertTrue(metric.tags.containsKey("reason"));
        });

        cm = new ArrayList<>(metrics.get("pulsar_in_bytes_total"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");

        cm = new ArrayList<>(metrics.get("pulsar_in_messages_total"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");

        cm = new ArrayList<>(metrics.get("pulsar_out_bytes_total"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("subscription"), "test");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("subscription"), "test");

        cm = new ArrayList<>(metrics.get("pulsar_out_messages_total"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("subscription"), "test");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("subscription"), "test");

        p1.close();
        p2.close();
        c1.close();
        c2.close();
    }

    @Test
    public void testPerBrokerStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        Collection<Metric> brokerMetrics = metrics.get("pulsar_broker_topics_count");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_subscriptions_count");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_producers_count");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_consumers_count");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_rate_in");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_rate_out");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_throughput_in");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_throughput_out");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_storage_size");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_storage_logical_size");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_storage_write_rate");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_storage_read_rate");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        brokerMetrics = metrics.get("pulsar_broker_msg_backlog");
        assertEquals(brokerMetrics.size(), 1);
        assertEquals(brokerMetrics.stream().toList().get(0).tags.get("cluster"), "test");

        p1.close();
        p2.close();
        c1.close();
        c2.close();
    }

    /**
     * Test that the total message and byte counts for a topic are not reset when a consumer disconnects.
     *
     * @throws Exception
     */
    @Test
    public void testPerTopicStatsReconnect() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        final int messages = 5;
        final int pulsarMessageOverhead = 31; // Number of extra bytes pulsar adds to each message
        final int messageSizeBytes = "my-message-n".getBytes().length + pulsarMessageOverhead;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
        }

        c1.close();

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
        }

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        for (int i = 0; i < messages; i++) {
            c2.acknowledge(c2.receive());
        }

        p1.close();
        c2.close();

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        List<Metric> cm = (List<Metric>) metrics.get("pulsar_in_bytes_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, (messageSizeBytes * messages * 2));
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_in_messages_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, (messages * 2));
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_out_bytes_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, (messageSizeBytes * messages * 2));
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("subscription"), "test");

        cm = (List<Metric>) metrics.get("pulsar_out_messages_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, (messages * 2));
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("subscription"), "test");
    }

    @DataProvider(name = "cacheEnable")
    public static Object[][] cacheEnable() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    @Test(dataProvider = "cacheEnable")
    public void testStorageReadCacheMissesRate(boolean cacheEnable) throws Exception {
        conf.setManagedLedgerStatsPeriodSeconds(Integer.MAX_VALUE);
        conf.setManagedLedgerCacheEvictionTimeThresholdMillis(Long.MAX_VALUE);
        conf.setCacheEvictionByMarkDeletedPosition(true);
        if (cacheEnable) {
            conf.setManagedLedgerCacheSizeMB(1);
        } else {
            conf.setManagedLedgerCacheSizeMB(0);
        }
        setup();
        String ns = "prop/ns-abc1";
        admin.namespaces().createNamespace(ns);
        String topic = "persistent://" + ns + "/testStorageReadCacheMissesRate" + UUID.randomUUID();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().enableBatching(false).topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("test")
                .receiverQueueSize(0)
                .subscribe();
        byte[] msg = new byte[2 * 1024 * 1024];
        new Random().nextBytes(msg);
        // Block any cache evictions since the test will be flaky unless the test can control when the cache is evicted.
        Runnable triggerPendingCacheEviction = ((ManagedLedgerFactoryImpl) pulsar.getDefaultManagedLedgerFactory())
                .blockPendingCacheEvictions();
        log.info("Sending first message");
        producer.send(msg);
        log.info("Receiving first message");
        Message<byte[]> message = consumer.receive();
        log.info("Sending second message");
        producer.send(msg);
        // trigger pending cache evictions
        triggerPendingCacheEviction.run();
        consumer.acknowledge(message);
        log.info("Receiving second message");
        // when cacheEnable, the second msg will read cache miss
        message = consumer.receive();
        consumer.acknowledge(message);

        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().get();
        ManagedLedgerImpl managedLedger = ((ManagedLedgerImpl) persistentTopic.getManagedLedger());
        managedLedger.getMbean().refreshStats(1, TimeUnit.SECONDS);

        // includeTopicMetric true
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> System.out.println(e.getKey() + ": " + e.getValue()));

        List<Metric> cm = (List<Metric>) metrics.get("pulsar_storage_read_cache_misses_rate");
        assertEquals(cm.size(), 1);
        if (cacheEnable) {
            assertEquals(cm.get(0).value, 1.0);
        } else {
            assertEquals(cm.get(0).value, 2.0);
        }

        assertEquals(cm.get(0).tags.get("topic"), topic);
        assertEquals(cm.get(0).tags.get("namespace"), ns);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        List<Metric> brokerMetric = (List<Metric>) metrics.get("pulsar_broker_storage_read_cache_misses_rate");
        assertEquals(brokerMetric.size(), 1);
        if (cacheEnable) {
            assertEquals(brokerMetric.get(0).value, 1.0);
        } else {
            assertEquals(brokerMetric.get(0).value, 2.0);
        }

        assertEquals(brokerMetric.get(0).tags.get("cluster"), "test");
        assertNull(brokerMetric.get(0).tags.get("namespace"));
        assertNull(brokerMetric.get(0).tags.get("topic"));

        // includeTopicMetric false
        ByteArrayOutputStream statsOut2 = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut2);
        String metricsStr2 = statsOut2.toString();
        Multimap<String, Metric> metrics2 = parseMetrics(metricsStr2);

        metrics2.entries().forEach(e -> System.out.println(e.getKey() + ": " + e.getValue()));

        List<Metric> cm2 = (List<Metric>) metrics2.get("pulsar_storage_read_cache_misses_rate");
        assertEquals(cm2.size(), 1);
        if (cacheEnable) {
            assertEquals(cm2.get(0).value, 1.0);
        } else {
            assertEquals(cm2.get(0).value, 2.0);
        }

        assertNull(cm2.get(0).tags.get("topic"));
        assertEquals(cm2.get(0).tags.get("namespace"), ns);
        assertEquals(cm2.get(0).tags.get("cluster"), "test");

        List<Metric> brokerMetric2 = (List<Metric>) metrics.get("pulsar_broker_storage_read_cache_misses_rate");
        assertEquals(brokerMetric2.size(), 1);
        if (cacheEnable) {
            assertEquals(brokerMetric2.get(0).value, 1.0);
        } else {
            assertEquals(brokerMetric2.get(0).value, 2.0);
        }
        assertEquals(brokerMetric2.get(0).tags.get("cluster"), "test");
        assertNull(brokerMetric2.get(0).tags.get("namespace"));
        assertNull(brokerMetric2.get(0).tags.get("topic"));

        // test ManagedLedgerMetrics
        List<Metric> mlMetric = ((List<Metric>) metrics.get("pulsar_ml_ReadEntriesOpsCacheMissesRate"));
        assertEquals(mlMetric.size(), 1);
        if (cacheEnable) {
            assertEquals(mlMetric.get(0).value, 1.0);
        } else {
            assertEquals(mlMetric.get(0).value, 2.0);
        }
        assertEquals(mlMetric.get(0).tags.get("cluster"), "test");
        assertEquals(mlMetric.get(0).tags.get("namespace"), ns + "/persistent");
    }

    @Test
    public void testPerTopicExpiredStat() throws Exception {
        String ns = "prop/ns-abc1";
        admin.namespaces().createNamespace(ns);
        String topic1 = "persistent://" + ns + "/testPerTopicExpiredStat1";
        String topic2 = "persistent://" + ns + "/testPerTopicExpiredStat2";
        List<String> topicList = Arrays.asList(topic2, topic1);
        Producer<byte[]> p1 = pulsarClient.newProducer().topic(topic1).create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic(topic2).create();
        final String subName = "test";
        for (String topic : topicList) {
            pulsarClient.newConsumer()
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscribe().close();
        }

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        p1.close();
        p2.close();
        // Let the message expire
        for (String topic : topicList) {
            // The TTL value can not be set to a negative value, the mininum value is 1.
            PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicIfExists(topic).get().get();
            persistentTopic.getBrokerService().getPulsar().getConfiguration().setTtlDurationDefaultInSeconds(1);
            persistentTopic.getHierarchyTopicPolicies().getMessageTTLInSeconds().updateBrokerValue(1);
        }
        // Wait 2 seconds to expire message.
        Thread.sleep(2000);
        pulsar.getBrokerService().forEachTopic(Topic::checkMessageExpiry);
        //wait for checkMessageExpiry
        PersistentSubscription sub = (PersistentSubscription)
                pulsar.getBrokerService().getTopicIfExists(topic1).get().get().getSubscription(subName);
        PersistentSubscription sub2 = (PersistentSubscription)
                pulsar.getBrokerService().getTopicIfExists(topic2).get().get().getSubscription(subName);
        Awaitility.await().until(() -> sub.getExpiryMonitor().getTotalMessageExpired() != 0);
        Awaitility.await().until(() -> sub2.getExpiryMonitor().getTotalMessageExpired() != 0);
        sub.getExpiryMonitor().updateRates();
        sub2.getExpiryMonitor().updateRates();
        Awaitility.await().until(() -> sub.getExpiredMessageRate() != 0.0);
        Awaitility.await().until(() -> sub2.getExpiredMessageRate() != 0.0);

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        // There should be 2 metrics with different tags for each topic
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_subscription_last_expire_timestamp");
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("topic"), topic2);
        assertEquals(cm.get(0).tags.get("namespace"), ns);
        assertEquals(cm.get(1).tags.get("topic"), topic1);
        assertEquals(cm.get(1).tags.get("namespace"), ns);

        //check value
        Field field = PersistentSubscription.class.getDeclaredField("lastExpireTimestamp");
        field.setAccessible(true);
        for (int i = 0; i < topicList.size(); i++) {
            PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                    .getTopicIfExists(topicList.get(i)).get().get().getSubscription(subName);
            assertEquals((long) field.get(subscription), (long) cm.get(i).value);
        }

        cm = (List<Metric>) metrics.get("pulsar_subscription_msg_rate_expired");
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("topic"), topic2);
        assertEquals(cm.get(0).tags.get("namespace"), ns);
        assertEquals(cm.get(1).tags.get("topic"), topic1);
        assertEquals(cm.get(1).tags.get("namespace"), ns);
        //check value
        field = PersistentSubscription.class.getDeclaredField("expiryMonitor");
        field.setAccessible(true);
        for (int i = 0; i < topicList.size(); i++) {
            PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                    .getTopicIfExists(topicList.get(i)).get().get().getSubscription(subName);
            PersistentMessageExpiryMonitor monitor = (PersistentMessageExpiryMonitor) field.get(subscription);
            BigDecimal bigDecimal = BigDecimal.valueOf(monitor.getMessageExpiryRate());
            bigDecimal = bigDecimal.setScale(3, RoundingMode.DOWN);
            assertEquals(bigDecimal.doubleValue(), cm.get(i).value);
        }

        cm = (List<Metric>) metrics.get("pulsar_subscription_total_msg_expired");
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("topic"), topic2);
        assertEquals(cm.get(0).tags.get("namespace"), ns);
        assertEquals(cm.get(1).tags.get("topic"), topic1);
        assertEquals(cm.get(1).tags.get("namespace"), ns);
        //check value
        for (int i = 0; i < topicList.size(); i++) {
            assertEquals(messages, (long) cm.get(i).value);
        }

    }

    @Test
    public void testBundlesMetrics() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;
        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
        }

        // Mock another broker to make split task work.
        String mockedBroker = "/loadbalance/brokers/127.0.0.1:0";
        mockZooKeeper.create(mockedBroker, new byte[]{0}, Collections.emptyList(), CreateMode.EPHEMERAL);

        pulsar.getBrokerService().updateRates();
        Awaitility.await().until(() -> !pulsar.getBrokerService().getBundleStats().isEmpty());
        ModularLoadManagerWrapper loadManager = (ModularLoadManagerWrapper) pulsar.getLoadManager().get();
        loadManager.getLoadManager().updateLocalBrokerData();
        // Force registration of UnloadManager load balance stats
        for (var latencyMetric : UnloadManager.LatencyMetric.values()) {
            var serviceUnit = "serviceUnit";
            var brokerLookupAddress = "lookupAddress";
            var serviceUnitStateData = mock(ServiceUnitStateData.class);
            when(serviceUnitStateData.sourceBroker()).thenReturn(brokerLookupAddress);
            when(serviceUnitStateData.dstBroker()).thenReturn(brokerLookupAddress);
            latencyMetric.beginMeasurement(serviceUnit, brokerLookupAddress, serviceUnitStateData);
            latencyMetric.endMeasurement(serviceUnit);
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertTrue(metrics.containsKey("pulsar_bundle_msg_rate_in"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_rate_out"));
        assertTrue(metrics.containsKey("pulsar_bundle_topics_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_consumer_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_producer_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_throughput_in"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_throughput_out"));

        assertTrue(metrics.containsKey("pulsar_lb_cpu_usage"));
        assertTrue(metrics.containsKey("pulsar_lb_memory_usage"));
        assertTrue(metrics.containsKey("pulsar_lb_directMemory_usage"));
        assertTrue(metrics.containsKey("pulsar_lb_bandwidth_in_usage"));
        assertTrue(metrics.containsKey("pulsar_lb_bandwidth_out_usage"));

        assertTrue(metrics.containsKey("pulsar_lb_bundles_split_total"));

        assertTrue(metrics.containsKey("brk_lb_unload_latency_ms_bucket"));
        assertTrue(metrics.containsKey("brk_lb_release_latency_ms_bucket"));
        assertTrue(metrics.containsKey("brk_lb_assign_latency_ms_bucket"));
        assertTrue(metrics.containsKey("brk_lb_disconnect_latency_ms_bucket"));

        // cleanup.
        mockZooKeeper.delete(mockedBroker, 0);
    }

    @Test
    public void testBundlesMetricsWithExtensibleLoadManager() throws Exception {
        conf.setLoadManagerClassName(ExtensibleLoadManagerImpl.class.getName());
        conf.setExposeBundlesMetricsInPrometheus(true);
        setup();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/elm-bundle-metrics")
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/elm-bundle-metrics")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;
        for (int i = 0; i < messages; i++) {
            producer.send(("my-message-" + i).getBytes());
        }
        for (int i = 0; i < messages; i++) {
            consumer.acknowledge(consumer.receive());
        }

        pulsar.getBrokerService().updateRates();
        Awaitility.await().until(() -> !pulsar.getBrokerService().getBundleStats().isEmpty());

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        Multimap<String, Metric> metrics = parseMetrics(statsOut.toString());

        assertTrue(metrics.containsKey("pulsar_bundle_msg_rate_in"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_rate_out"));
        assertTrue(metrics.containsKey("pulsar_bundle_topics_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_consumer_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_producer_count"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_throughput_in"));
        assertTrue(metrics.containsKey("pulsar_bundle_msg_throughput_out"));

        conf.setExposeBundlesMetricsInPrometheus(false);
        statsOut.reset();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        Multimap<String, Metric> metricsDisabled = parseMetrics(statsOut.toString());

        assertFalse(metricsDisabled.containsKey("pulsar_bundle_msg_rate_in"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_msg_rate_out"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_topics_count"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_consumer_count"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_producer_count"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_msg_throughput_in"));
        assertFalse(metricsDisabled.containsKey("pulsar_bundle_msg_throughput_out"));
    }

    @Test
    public void testNonPersistentSubMetrics() throws Exception {
        Producer<byte[]> p1 =
                pulsarClient.newProducer().topic("non-persistent://my-property/my-ns/my-topic1").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("non-persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        final int messages = 100;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertTrue(metrics.containsKey("pulsar_subscription_back_log"));
        assertTrue(metrics.containsKey("pulsar_subscription_back_log_no_delayed"));
        assertTrue(metrics.containsKey("pulsar_subscription_msg_throughput_out"));
        assertTrue(metrics.containsKey("pulsar_throughput_out"));
        assertTrue(metrics.containsKey("pulsar_subscription_msg_rate_redeliver"));
        assertTrue(metrics.containsKey("pulsar_subscription_unacked_messages"));
        assertTrue(metrics.containsKey("pulsar_subscription_blocked_on_unacked_messages"));
        assertTrue(metrics.containsKey("pulsar_subscription_msg_rate_out"));
        assertTrue(metrics.containsKey("pulsar_out_bytes_total"));
        assertTrue(metrics.containsKey("pulsar_out_messages_total"));
        assertTrue(metrics.containsKey("pulsar_subscription_last_expire_timestamp"));
        assertTrue(metrics.containsKey("pulsar_subscription_msg_drop_rate"));
        assertTrue(metrics.containsKey("pulsar_subscription_consumers_count"));
    }

    @Test
    public void testPerNamespaceStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        // There should be 1 metric aggregated per namespace
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_storage_write_latency_le_1");
        assertEquals(cm.size(), 1);
        assertNull(cm.get(0).tags.get("topic"));
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_producers_count");
        assertEquals(cm.size(), 1);
        assertNull(cm.get(0).tags.get("topic"));
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_in_bytes_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_in_messages_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_out_bytes_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        cm = (List<Metric>) metrics.get("pulsar_out_messages_total");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");

        p1.close();
        p2.close();
        c1.close();
        c2.close();
    }

    @Test
    public void testPerProducerStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1")
                .producerName("producer1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2")
                .producerName("producer2").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("Test")
                .subscribe();

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2")
                .subscriptionName("Test")
                .subscribe();

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, true, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        Comparator<Metric> byTopic = Comparator.comparing(m -> m.tags.getOrDefault("topic", ""));

        List<Metric> cm = new ArrayList<>(metrics.get("pulsar_producer_msg_rate_in"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("producer_name"), "producer1");
        assertEquals(cm.get(0).tags.get("producer_id"), "0");

        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("producer_name"), "producer2");
        assertEquals(cm.get(1).tags.get("producer_id"), "1");

        cm = new ArrayList<>(metrics.get("pulsar_producer_msg_throughput_in"));
        assertEquals(cm.size(), 2);
        cm.sort(byTopic);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("producer_name"), "producer1");
        assertEquals(cm.get(0).tags.get("producer_id"), "0");

        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(1).tags.get("producer_name"), "producer2");
        assertEquals(cm.get(1).tags.get("producer_id"), "1");

        p1.close();
        p2.close();
        c1.close();
        c2.close();
    }

    @Test
    public void testPerConsumerStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2").create();

        Consumer<byte[]> c1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("test")
                .subscribe();

        Consumer<byte[]> c2 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2")
                .subscriptionName("test")
                .subscribe();

        final int messages = 10;

        for (int i = 0; i < messages; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        for (int i = 0; i < messages; i++) {
            c1.acknowledge(c1.receive());
            c2.acknowledge(c2.receive());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, true, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e -> {
            System.out.println(e.getKey() + ": " + e.getValue());
        });

        // Sort by topic, then by consumer_id presence (subscription-level first, then consumer-level)
        Comparator<Metric> byTopicAndConsumer = Comparator
                .comparing((Metric m) -> m.tags.getOrDefault("topic", ""))
                .thenComparing(m -> m.tags.getOrDefault("consumer_id", ""));

        // There should be 1 metric aggregated per namespace
        List<Metric> cm = new ArrayList<>(metrics.get("pulsar_out_bytes_total"));
        assertEquals(cm.size(), 4);
        cm.sort(byTopicAndConsumer);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("subscription"), "test");

        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(1).tags.get("subscription"), "test");
        assertEquals(cm.get(1).tags.get("consumer_id"), "0");
        assertEquals(cm.get(1).tags.get("consumer_address"), "127.0.0.1");
        assertNull(cm.get(0).tags.get("consumer_address"));

        assertEquals(cm.get(2).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(2).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(2).tags.get("subscription"), "test");

        assertEquals(cm.get(3).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(3).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(3).tags.get("subscription"), "test");
        assertEquals(cm.get(3).tags.get("consumer_id"), "1");
        assertEquals(cm.get(3).tags.get("consumer_address"), "127.0.0.1");

        cm = new ArrayList<>(metrics.get("pulsar_out_messages_total"));
        assertEquals(cm.size(), 4);
        cm.sort(byTopicAndConsumer);
        assertEquals(cm.get(0).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(0).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(0).tags.get("subscription"), "test");

        assertEquals(cm.get(1).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(1).tags.get("topic"), "persistent://my-property/my-ns/my-topic1");
        assertEquals(cm.get(1).tags.get("subscription"), "test");
        assertEquals(cm.get(1).tags.get("consumer_id"), "0");

        assertEquals(cm.get(2).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(2).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(2).tags.get("subscription"), "test");

        assertEquals(cm.get(3).tags.get("namespace"), "my-property/my-ns");
        assertEquals(cm.get(3).tags.get("topic"), "persistent://my-property/my-ns/my-topic2");
        assertEquals(cm.get(3).tags.get("subscription"), "test");
        assertEquals(cm.get(3).tags.get("consumer_id"), "1");

        p1.close();
        p2.close();
        c1.close();
        c2.close();
    }

    @Test
    public void testManagedLedgerMetricsAreScraped() throws Exception {
        // The offloader stats and the managed ledger read limiter live in the Prometheus Java client 1.x
        // registry; the broker scrape must still expose them under the legacy names with the cluster label. The
        // offloader families only exist once a topic has recorded something, the limiter gauges are static.
        String topic = "persistent://my-property/my-ns/offloaded";
        pulsar.getOffloaderStats().recordOffloadError(topic);
        pulsar.getOffloaderStats().recordReadLedgerLatency(topic, 5, TimeUnit.MILLISECONDS);

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        assertThat(metricsStr).contains("# TYPE brk_ledgeroffloader_offload_error_total counter\n")
                .contains("# TYPE brk_ledgeroffloader_read_ledger_latency summary\n")
                .contains("# TYPE pulsar_ml_reads_inflight_bytes gauge\n");
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        Metric offloadError = metrics.get("brk_ledgeroffloader_offload_error_total").iterator().next();
        assertEquals(offloadError.tags.get("cluster"), "test");
        assertEquals(offloadError.tags.get("namespace"), "my-property/my-ns");
        assertEquals(offloadError.value, 1.0);
        Metric latencyCount = metrics.get("brk_ledgeroffloader_read_ledger_latency_count").iterator().next();
        assertEquals(latencyCount.tags.get("namespace"), "my-property/my-ns");
        assertEquals(latencyCount.value, 1.0);
        for (String family : List.of("pulsar_ml_reads_inflight_bytes", "pulsar_ml_reads_available_inflight_bytes")) {
            Collection<Metric> samples = metrics.get(family);
            assertEquals(samples.size(), 1, family);
            assertEquals(samples.iterator().next().tags.get("cluster"), "test", family);
        }
        // One observation: every configured quantile is exposed and reads as that observation, which is the sum.
        double latencySum = metrics.get("brk_ledgeroffloader_read_ledger_latency_sum").iterator().next().value;
        Map<String, Double> quantiles = metrics.get("brk_ledgeroffloader_read_ledger_latency").stream()
                .collect(Collectors.toMap(m -> m.tags.get("quantile"), m -> m.value));
        assertEquals(quantiles, Map.of("0.5", latencySum, "0.95", latencySum, "0.99", latencySum,
                "1.0", latencySum));

        // close() takes every offloader family off the registry again.
        pulsar.getOffloaderStats().close();
        assertEquals(PrometheusRegistry.defaultRegistry
                .scrape(name -> name.startsWith("brk_ledgeroffloader_")).size(), 0);
    }

    @Test
    public void testWebExecutorAndResourceGroupMetricsAreScraped() throws Exception {
        // The web executor gauges and the resource group counters live in the Prometheus Java client 1.x registry;
        // the broker scrape must still expose them under the legacy names with the cluster label.
        // WebExecutorStats is a JVM-wide singleton whose gauges are unregistered by the first WebService close in
        // this JVM and never re-registered, so this broker owns them only if no broker was closed before it. The
        // 1.x registry tells which case applies: when it holds a family the scrape must carry exactly one series
        // with the cluster label, otherwise none. WebExecutorStatsTest covers the gauge values and close().
        String rgName = "metrics-rg-" + UUID.randomUUID();
        ResourceGroup rgConfig = new ResourceGroup();
        rgConfig.setPublishRateInMsgs(1000);
        admin.resourcegroups().createResourceGroup(rgName, rgConfig);
        Awaitility.await().untilAsserted(() ->
                assertThat(pulsar.getResourceGroupServiceManager().resourceGroupGet(rgName)).isNotNull());
        try {
            rgConfig.setPublishRateInMsgs(2000);
            admin.resourcegroups().updateResourceGroup(rgName, rgConfig);
            // The update is applied by the metadata listener asynchronously.
            Awaitility.await().untilAsserted(() -> {
                ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
                PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
                String metricsStr = statsOut.toString();
                assertThat(metricsStr).contains("# TYPE pulsar_resource_group_updates_total counter\n");
                Multimap<String, Metric> metrics = parseMetrics(metricsStr);
                // The counters are static, so groups touched by earlier tests in this JVM keep their series.
                List<Metric> updates = metrics.get("pulsar_resource_group_updates_total").stream()
                        .filter(m -> rgName.equals(m.tags.get("ResourceGroup")))
                        .collect(Collectors.toList());
                assertEquals(updates.size(), 1);
                assertEquals(updates.get(0).tags.get("cluster"), "test");
                assertEquals(updates.get(0).value, 1.0);
                for (String family : List.of("pulsar_web_executor_max_threads",
                        "pulsar_web_executor_min_threads",
                        "pulsar_web_executor_idle_threads",
                        "pulsar_web_executor_active_threads",
                        "pulsar_web_executor_current_threads")) {
                    boolean registered = PrometheusRegistry.defaultRegistry.scrape(family::equals).size() > 0;
                    List<Metric> samples = new ArrayList<>(metrics.get(family));
                    assertEquals(samples.size(), registered ? 1 : 0, family);
                    if (registered) {
                        assertEquals(samples.get(0).tags.get("cluster"), "test", family);
                        assertTrue(samples.get(0).value >= 0, family);
                    }
                }
            });
        } finally {
            admin.resourcegroups().deleteResourceGroup(rgName);
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getResourceGroupServiceManager().resourceGroupGet(rgName)).isNull());
        }
    }

    @Test
    public void testBrokerCommonMetricsAreScraped() throws Exception {
        // The Jetty statistics and the topic list limiter live in the Prometheus Java client 1.x registry; the
        // broker scrape must still expose them under the legacy names with the cluster label. Jetty counters are
        // emitted at zero, so they are present without any HTTP traffic.
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        assertThat(metricsStr).contains("# TYPE jetty_requests_total counter\n")
                .contains("# TYPE jetty_requests_active gauge\n")
                .contains("# TYPE pulsar_broker_topic_list_heap_wait_time_ms summary\n");
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        for (String family : List.of("jetty_requests_total", "jetty_responses_bytes_total", "jetty_stats_seconds",
                "pulsar_broker_topic_list_heap_memory_limit_bytes", "pulsar_broker_topic_list_direct_queue_size",
                "pulsar_broker_topic_list_heap_timeout_total")) {
            Collection<Metric> samples = metrics.get(family);
            assertEquals(samples.size(), 1, family);
            assertEquals(samples.iterator().next().tags.get("cluster"), "test", family);
        }
        Set<String> codes = new HashSet<>();
        for (Metric m : metrics.get("jetty_responses_total")) {
            assertEquals(m.tags.get("cluster"), "test");
            codes.add(m.tags.get("code"));
        }
        assertEquals(codes, Set.of("1xx", "2xx", "3xx", "4xx", "5xx"));
    }

    @Test
    public void testPublishLatencySummaryCountsPublishesAndKeepsItsQuantiles() throws Exception {
        double publishesBefore = requiredSingleValue(parseMetrics(scrape()), "pulsar_broker_publish_latency_count");
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/publish-latency-summary").create();
        producer.send("message".getBytes());

        String metricsStr = scrape();
        assertThat(metricsStr).contains("# TYPE pulsar_broker_publish_latency summary\n");
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertThat(requiredSingleValue(metrics, "pulsar_broker_publish_latency_count"))
                .isGreaterThan(publishesBefore);
        assertThat(requiredSingleValue(metrics, "pulsar_broker_publish_latency_sum")).isPositive();
        assertThat(metrics.get("pulsar_broker_publish_latency"))
                .allSatisfy(quantileSample -> assertThat(quantileSample.tags).containsEntry("cluster", "test"))
                .extracting(quantileSample -> quantileSample.tags.get("quantile"))
                .containsExactlyInAnyOrder("0.0", "0.5", "0.95", "0.99", "0.999", "0.9999", "1.0");
    }

    @Test
    public void testBrokerServiceGaugesAndBacklogQuotaHistogramAreScraped() throws Exception {
        String metricsStr = scrape();
        assertThat(metricsStr)
                .contains("# TYPE pulsar_broker_lookup_pending_requests gauge\n")
                .contains("# TYPE pulsar_broker_topic_load_pending_requests gauge\n")
                .contains("# TYPE pulsar_broker_throttled_connections gauge\n")
                .contains("# TYPE pulsar_storage_backlog_quota_check_duration_seconds histogram\n");
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        for (String family : List.of("pulsar_broker_lookup_pending_requests",
                "pulsar_broker_topic_load_pending_requests", "pulsar_broker_throttled_connections",
                "pulsar_storage_backlog_quota_check_duration_seconds_count")) {
            assertThat(requiredSingleValue(metrics, family)).as(family).isNotNegative();
        }
        assertThat(metrics.get("pulsar_storage_backlog_quota_check_duration_seconds_bucket"))
                .extracting(bucket -> bucket.tags.get("le"))
                .containsExactlyInAnyOrder("5.0", "10.0", "30.0", "60.0", "300.0", "+Inf");
    }

    /** Checks for duplicate type definitions for a metric in the Prometheus metrics output. If the Prometheus parser
     finds a TYPE definition for the same metric more than once, it errors out:
     https://github.com/prometheus/prometheus/blob/f04b1b5559a80a4fd1745cf891ce392a056460c9/vendor/github.com/
     prometheus/common/expfmt/text_parse.go#L499-L502
     This can happen when including topic metrics,
     since the same metric is reported multiple times with different labels. For example:

     # TYPE pulsar_subscriptions_count gauge
     pulsar_subscriptions_count{cluster="standalone"} 0
     pulsar_subscriptions_count{cluster="standalone",namespace="public/functions",
     topic="persistent://public/functions/metadata"} 1.0
     pulsar_subscriptions_count{cluster="standalone",namespace="public/functions",
     topic="persistent://public/functions/coordinate"} 1.0
     pulsar_subscriptions_count{cluster="standalone",namespace="public/functions",
     topic="persistent://public/functions/assignments"} 1.0

     **/
    // Running the test twice to make sure types are present when generated multiple times
    @Test(invocationCount = 2)
    public void testDuplicateMetricTypeDefinitions() throws Exception {
        conf.setTransactionCoordinatorEnabled(true);
        conf.setTransactionLogBatchedWriteEnabled(true);
        conf.setTransactionPendingAckBatchedWriteEnabled(true);
        setup();

        Set<String> allPrometheusSuffixString = allPrometheusSuffixEnums();
        Producer<byte[]> p1 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2").create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Map<String, String> typeDefs = new HashMap<>();
        Map<String, String> metricNames = new HashMap<>();

        Pattern typePattern = Pattern.compile("^#\\s+TYPE\\s+(\\w+)\\s+(\\w+)");
        Pattern metricNamePattern = Pattern.compile("^(\\w+)\\{.+");

        Splitter.on("\n").split(metricsStr).forEach(line -> {
            if (line.isEmpty()) {
                return;
            }
            if (line.startsWith("#")) {
                // Check for duplicate type definitions
                Matcher typeMatcher = typePattern.matcher(line);
                checkArgument(typeMatcher.matches());
                String metricName = typeMatcher.group(1);
                String type = typeMatcher.group(2);

                // From https://github.com/prometheus/docs/blob/master/content/docs/instrumenting/exposition_formats.md
                // "Only one TYPE line may exist for a given metric name."
                if (!typeDefs.containsKey(metricName)) {
                    typeDefs.put(metricName, type);
                } else {
                    fail("Duplicate type definition found for TYPE definition " + metricName);
                    System.out.println(metricsStr);

                }
                // From https://github.com/prometheus/docs/blob/master/content/docs/instrumenting/exposition_formats.md
                // "The TYPE line for a metric name must appear before the first sample is reported
                // for that metric name."
                if (metricNames.containsKey(metricName)) {
                    System.out.println(metricsStr);
                    fail("TYPE definition for " + metricName + " appears after first sample");

                }
            } else {
                Matcher metricMatcher = metricNamePattern.matcher(line);
                checkArgument(metricMatcher.matches());
                String metricName = metricMatcher.group(1);
                metricNames.put(metricName, metricName);
            }
        });

        // Metrics with no type definition
        for (String metricName : metricNames.keySet()) {

            if (!typeDefs.containsKey(metricName)) {
                // This may be OK if this is a _sum or _count metric from a summary
                boolean isNorm = false;
                for (String suffix : allPrometheusSuffixString){
                    if (metricName.endsWith(suffix)){
                        String summaryMetricName = metricName.substring(0, metricName.indexOf(suffix));
                        if (!typeDefs.containsKey(summaryMetricName)) {
                            fail("Metric " + metricName + " does not have a corresponding summary type definition");
                        }
                        isNorm = true;
                        break;
                    }
                }
                if (!isNorm){
                    fail("Metric " + metricName + " does not have a type definition");
                }

            }
        }

        p1.close();
        p2.close();

        conf.setTransactionCoordinatorEnabled(false);
        conf.setTransactionLogBatchedWriteEnabled(false);
        conf.setTransactionPendingAckBatchedWriteEnabled(false);
    }

    @Test
    public void testScalableTopicMetricsAreScraped() throws Exception {
        // The scalable topic metrics (watch sessions and requests, controllers, consumers, segment owners) live in
        // the Prometheus Java client 1.x registry; the broker scrape must still expose them under the legacy names
        // with the cluster label. A broker starts all four collectors; the request histogram only gets a series
        // once a scalable-topic request completes, so one is recorded directly. The collectors are shared per
        // registry and aggregate per cluster, and other test classes in this JVM may leave brokers of other
        // clusters registered on the default registry, so only this broker's cluster is asserted.
        double lookupsBefore = lookupSuccessCount(parseMetrics(scrapeScalableMetrics()));
        pulsar.getBrokerService().getScalableTopicMetrics()
                .startRequest(ScalableTopicMetrics.RequestType.LOOKUP).success();

        String metricsStr = scrapeScalableMetrics();
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_request_duration_seconds histogram\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_watch_session_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_watch_update_total counter\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_controller_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_segment_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_consumer_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_segment_blocked_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_rebalance_total counter\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_leaderless_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_segment_unwritable_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_entry_bucket_draining_count gauge\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_entry_bucket_violation_total counter\n");
        assertThat(metricsStr).contains("# TYPE pulsar_scalable_topic_segment_load_report_total counter\n");
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        double lookups = lookupSuccessCount(metrics);
        assertEquals(lookups, lookupsBefore + 1.0);
        List<Metric> requestBuckets = testCluster(metrics, "pulsar_scalable_topic_request_duration_seconds_bucket")
                .stream()
                .filter(m -> "lookup".equals(m.tags.get("request_type"))
                        && "success".equals(m.tags.get("operation_status")))
                .collect(Collectors.toList());
        assertEquals(requestBuckets.size(), 12);
        assertTrue(requestBuckets.stream().anyMatch(m -> "+Inf".equals(m.tags.get("le")) && m.value == lookups));

        List<Metric> sessions = testCluster(metrics, "pulsar_scalable_topic_watch_session_count");
        assertEquals(sessions.size(), 2);
        for (Metric session : sessions) {
            assertTrue(Set.of("topic", "namespace").contains(session.tags.get("watch_type")));
            assertEquals(session.value, 0.0);
        }
        List<Metric> updates = testCluster(metrics, "pulsar_scalable_topic_watch_update_total");
        assertEquals(updates.size(), 2);
        assertTrue(updates.stream().allMatch(m -> Set.of("success", "failure").contains(
                m.tags.get("operation_status"))));

        List<Metric> controllers = testCluster(metrics, "pulsar_scalable_topic_controller_count");
        assertEquals(controllers.size(), 1);
        assertEquals(controllers.get(0).value, 0.0);
        List<Metric> segments = testCluster(metrics, "pulsar_scalable_topic_segment_count");
        assertEquals(segments.size(), 2);
        assertTrue(segments.stream().allMatch(m -> Set.of("active", "sealed").contains(
                m.tags.get("segment_state"))));

        List<Metric> consumers = testCluster(metrics, "pulsar_scalable_topic_consumer_count");
        assertEquals(consumers.size(), 3);
        assertTrue(consumers.stream().allMatch(m -> Set.of("active", "idle", "disconnected").contains(
                m.tags.get("consumer_state"))));
        List<Metric> blocked = testCluster(metrics, "pulsar_scalable_topic_segment_blocked_count");
        assertEquals(blocked.size(), 1);
        List<Metric> rebalances = testCluster(metrics, "pulsar_scalable_topic_rebalance_total");
        assertEquals(rebalances.size(), 5);
        assertTrue(rebalances.stream().allMatch(m -> m.tags.containsKey("rebalance_reason")));

        for (String family : List.of("pulsar_scalable_topic_leaderless_count",
                "pulsar_scalable_topic_segment_unwritable_count",
                "pulsar_scalable_topic_entry_bucket_draining_count")) {
            List<Metric> samples = testCluster(metrics, family);
            assertEquals(samples.size(), 1, family);
            assertEquals(samples.get(0).value, 0.0, family);
        }
        List<Metric> violations = testCluster(metrics, "pulsar_scalable_topic_entry_bucket_violation_total");
        assertEquals(violations.size(), 2);
        assertTrue(violations.stream().allMatch(m -> Set.of("straddling", "unstamped_batch").contains(
                m.tags.get("entry_bucket_violation"))));
        List<Metric> loadReports = testCluster(metrics, "pulsar_scalable_topic_segment_load_report_total");
        assertEquals(loadReports.size(), 3);
        assertTrue(loadReports.stream().allMatch(m -> Set.of("written", "unchanged", "failed").contains(
                m.tags.get("load_report_result"))));
    }

    private String scrapeScalableMetrics() throws IOException {
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        return statsOut.toString();
    }

    /** The samples of one family that belong to this broker's cluster. */
    private static List<Metric> testCluster(Multimap<String, Metric> metrics, String family) {
        return metrics.get(family).stream()
                .filter(m -> "test".equals(m.tags.get("cluster")))
                .collect(Collectors.toList());
    }

    /** The lookup/success request count of this broker's cluster, zero while the series does not exist yet. */
    private static double lookupSuccessCount(Multimap<String, Metric> metrics) {
        List<Metric> counts = testCluster(metrics, "pulsar_scalable_topic_request_duration_seconds_count").stream()
                .filter(m -> "lookup".equals(m.tags.get("request_type"))
                        && "success".equals(m.tags.get("operation_status")))
                .collect(Collectors.toList());
        assertTrue(counts.size() <= 1, "one lookup/success series per cluster");
        return counts.isEmpty() ? 0.0 : counts.get(0).value;
    }

    @Test
    public void testTransactionClientAndReplicatedSubscriptionMetricsAreScraped() throws Exception {
        // The transaction buffer client stats, the pending ack handle stats and the replicated subscription
        // metrics live in the Prometheus Java client 1.x registry; the broker scrape must still expose them under
        // the legacy names with the cluster label.
        cleanup();
        conf.setTransactionCoordinatorEnabled(true);
        setup();
        try {
            admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                    new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
            admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
            createTransactionCoordinatorAssign();
            String topic = "persistent://my-property/my-ns/txn-metrics-" + UUID.randomUUID();
            String subName = "txn-metrics-sub";
            admin.topics().createNonPartitionedTopic(topic);
            @Cleanup
            PulsarClient txnClient = PulsarClient.builder().serviceUrl(lookupUrl.toString())
                    .enableTransaction(true).build();
            @Cleanup
            Consumer<byte[]> consumer = txnClient.newConsumer().topic(topic).subscriptionName(subName).subscribe();
            @Cleanup
            Producer<byte[]> producer = txnClient.newProducer().topic(topic).create();
            producer.send("before-txn".getBytes());
            Transaction txn = txnClient.newTransaction().withTransactionTimeout(10, TimeUnit.SECONDS).build().get();
            Message<byte[]> msg = consumer.receive(10, TimeUnit.SECONDS);
            assertTrue(msg != null);
            consumer.acknowledgeAsync(msg.getMessageId(), txn).get();
            producer.newMessage(txn).value("in-txn".getBytes()).send();
            txn.commit().get();
            // The replicated subscription families register when their classes initialize, which a broker does
            // when its first replicated subscriptions controller starts; a controller needs a second cluster.
            Class.forName(ReplicatedSubscriptionsController.class.getName());
            Class.forName(ReplicatedSubscriptionsSnapshotBuilder.class.getName());

            // The transaction buffer client and pending ack handle record the commit when the end-of-transaction
            // responses arrive, after the client's commit future completes.
            Awaitility.await().untilAsserted(() -> {
                ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
                PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
                String metricsStr = statsOut.toString();
                assertThat(metricsStr).contains("# TYPE pulsar_txn_tb_client_commit_latency summary\n");
                assertThat(metricsStr).contains("# TYPE pulsar_txn_tb_client_pending_requests gauge\n");
                assertThat(metricsStr).contains("# TYPE pulsar_txn_tp_committed_count_total counter\n");
                assertThat(metricsStr).contains("# TYPE pulsar_txn_tp_commit_latency summary\n");
                assertThat(metricsStr).contains("# TYPE pulsar_replicated_subscriptions_pending_snapshots gauge\n");
                assertThat(metricsStr)
                        .contains("# TYPE pulsar_replicated_subscriptions_timedout_snapshots_total counter\n");
                assertThat(metricsStr).contains("# TYPE pulsar_replicated_subscriptions_snapshot_ms summary\n");
                Multimap<String, Metric> metrics = parseMetrics(metricsStr);

                // The commit on the topic and the commit on the subscription both record under the topic label.
                List<Metric> commitLatencyCount = metrics.get("pulsar_txn_tb_client_commit_latency_count").stream()
                        .filter(m -> topic.equals(m.tags.get("topic")))
                        .collect(Collectors.toList());
                assertEquals(commitLatencyCount.size(), 1);
                assertEquals(commitLatencyCount.get(0).tags.get("cluster"), "test");
                assertEquals(commitLatencyCount.get(0).tags.get("namespace"), "my-property/my-ns");
                assertEquals(commitLatencyCount.get(0).value, 2.0);

                // Only the series shape is checked here; the gauge needs the handler's queue to back up, which
                // TransactionBufferClientTest#testTransactionBufferPendingRequests drives with a mocked handler.
                List<Metric> pending = new ArrayList<>(metrics.get("pulsar_txn_tb_client_pending_requests"));
                assertEquals(pending.size(), 1);
                assertEquals(pending.get(0).tags.get("cluster"), "test");
                assertEquals(pending.get(0).value, 0.0);

                List<Metric> committed = metrics.get("pulsar_txn_tp_committed_count_total").stream()
                        .filter(m -> topic.equals(m.tags.get("topic")))
                        .collect(Collectors.toList());
                assertEquals(committed.size(), 1);
                assertEquals(committed.get(0).tags.get("cluster"), "test");
                assertEquals(committed.get(0).tags.get("subscription"), subName);
                assertEquals(committed.get(0).tags.get("status"), "succeed");
                assertEquals(committed.get(0).value, 1.0);

                List<Metric> tpLatencyCount = metrics.get("pulsar_txn_tp_commit_latency_count").stream()
                        .filter(m -> topic.equals(m.tags.get("topic")))
                        .collect(Collectors.toList());
                assertEquals(tpLatencyCount.size(), 1);
                assertEquals(tpLatencyCount.get(0).tags.get("subscription"), subName);
                assertEquals(tpLatencyCount.get(0).value, 1.0);

                // The quantile series are scraped under the family name itself; each summary keeps its own set.
                assertEquals(quantilesOf(metrics.get("pulsar_txn_tb_client_commit_latency"), topic),
                        Set.of(0.5, 0.75, 0.95, 0.99, 0.999, 0.9999, 1.0));
                assertEquals(quantilesOf(metrics.get("pulsar_txn_tp_commit_latency"), topic),
                        Set.of(0.5, 0.9, 0.99, 0.999));

                // Static and never touched here: only their presence and the cluster label matter.
                for (String family : List.of("pulsar_replicated_subscriptions_pending_snapshots",
                        "pulsar_replicated_subscriptions_timedout_snapshots_total",
                        "pulsar_replicated_subscriptions_snapshot_ms_count")) {
                    List<Metric> samples = new ArrayList<>(metrics.get(family));
                    assertEquals(samples.size(), 1, family);
                    assertEquals(samples.get(0).tags.get("cluster"), "test", family);
                }
            });
        } finally {
            conf.setTransactionCoordinatorEnabled(false);
        }
    }

    /** The quantile label values of a summary's series for one topic, as numbers so the text format is irrelevant. */
    private static Set<Double> quantilesOf(Collection<Metric> samples, String topic) {
        return samples.stream()
                .filter(m -> topic.equals(m.tags.get("topic")))
                .map(m -> Double.valueOf(m.tags.get("quantile")))
                .collect(Collectors.toSet());
    }

    /***
     * this method will return ["_sum", "_info", "_bucket", "_count", "_total", "_created", "_gsum", "_gcount"].
     */
    public static Set<String> allPrometheusSuffixEnums(){
        HashSet<String> result = new HashSet<>();
        final String metricsName = "123";
        for (Collector.Type type : Collector.Type.values()){
            Collector.MetricFamilySamples metricFamilySamples =
                    new Collector.MetricFamilySamples(metricsName, type, "", new ArrayList<>());
            result.addAll(Arrays.asList(metricFamilySamples.getNames()));
        }
        return result.stream()
                .map(str -> str.substring(metricsName.length()))
                .filter(str -> StringUtils.isNotBlank(str))
                .collect(Collectors.toSet());
    }

    @Test
    public void testManagedLedgerCacheStats() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2").create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e ->
                System.out.println(e.getKey() + ": " + e.getValue())
        );

        List<Metric> cm = (List<Metric>) metrics.get("pulsar_ml_cache_evictions");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        cm = (List<Metric>) metrics.get("pulsar_ml_cache_hits_rate");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        p1.close();
        p2.close();
    }

    @Test
    public void testManagedLedgerStats() throws Exception {
        admin.namespaces().createNamespace("my-property/my-ns2");
        admin.namespaces().setNamespaceReplicationClusters("my-property/my-ns2", Sets.newHashSet("test"), false);

        Producer<byte[]> p1 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2").create();
        Producer<byte[]> p3 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns2/my-topic1").create();
        Producer<byte[]> p4 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns2/my-topic2").create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
            p3.send(message.getBytes());
            p4.send(message.getBytes());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e ->
                System.out.println(e.getKey() + ": " + e.getValue())
        );

        Map<String, String> typeDefs = new HashMap<>();
        Map<String, String> metricNames = new HashMap<>();

        Pattern typePattern = Pattern.compile("^#\\s+TYPE\\s+(\\w+)\\s+(\\w+)");
        Pattern metricNamePattern = Pattern.compile("^(\\w+)\\{.+");

        Splitter.on("\n").split(metricsStr).forEach(line -> {
            if (line.isEmpty()) {
                return;
            }
            if (line.startsWith("#")) {
                // Check for duplicate type definitions
                Matcher typeMatcher = typePattern.matcher(line);
                checkArgument(typeMatcher.matches());
                String metricName = typeMatcher.group(1);
                String type = typeMatcher.group(2);

                // From https://github.com/prometheus/docs/blob/master/content/docs/instrumenting/exposition_formats.md
                // "Only one TYPE line may exist for a given metric name."
                if (!typeDefs.containsKey(metricName)) {
                    typeDefs.put(metricName, type);
                } else {
                    fail("Duplicate type definition found for TYPE definition " + metricName);
                }
                // From https://github.com/prometheus/docs/blob/master/content/docs/instrumenting/exposition_formats.md
                // "The TYPE line for a metric name must appear before the first sample is reported
                // for that metric name."
                if (metricNames.containsKey(metricName)) {
                    fail("TYPE definition for " + metricName + " appears after first sample");
                }
            } else {
                Matcher metricMatcher = metricNamePattern.matcher(line);
                checkArgument(metricMatcher.matches());
                String metricName = metricMatcher.group(1);
                metricNames.put(metricName, metricName);
            }
        });

        List<Metric> cm = (List<Metric>) metrics.get("pulsar_ml_AddEntryBytesRate");
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        String ns = cm.get(0).tags.get("namespace");
        assertTrue(ns.equals("my-property/my-ns/persistent") || ns.equals("my-property/my-ns2/persistent"));

        cm = (List<Metric>) metrics.get("pulsar_ml_AddEntryMessagesRate");
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        ns = cm.get(0).tags.get("namespace");
        assertTrue(ns.equals("my-property/my-ns/persistent") || ns.equals("my-property/my-ns2/persistent"));

        p1.close();
        p2.close();
        p3.close();
        p4.close();
    }

    @Test
    public void testManagedLedgerBookieClientStats() throws Exception {
        @Cleanup
        Producer<byte[]> p1 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1").create();

        @Cleanup
        Producer<byte[]> p2 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2").create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        metrics.entries().forEach(e ->
                System.out.println(e.getKey() + ": " + e.getValue())
        );

        List<Metric> cm = (List<Metric>) metrics.get(
                keyNameBySubstrings(metrics,
                        "pulsar_managedLedger_client", "bookkeeper_ml_scheduler_threads"));
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        cm = (List<Metric>) metrics.get(
                keyNameBySubstrings(metrics,
                        "pulsar_managedLedger_client", "bookkeeper_ml_scheduler_task_execution_sum"));
        assertEquals(cm.size(), 2);
        assertEquals(cm.get(0).tags.get("cluster"), "test");

        cm = (List<Metric>) metrics.get(
                keyNameBySubstrings(metrics,
                        "pulsar_managedLedger_client", "bookkeeper_ml_scheduler_max_queue_size"));
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
    }

    private static String keyNameBySubstrings(Multimap<String, Metric> metrics, String... substrings) {
        for (String key: metrics.keys()) {
            boolean found = true;
            for (String s: substrings) {
                if (!key.contains(s)) {
                    found = false;
                    break;
                }
            }
            if (found) {
                return key;
            }
        }
        return null;
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testAuthMetrics() throws IOException, AuthenticationException {
        SecretKey secretKey = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);

        AuthenticationProviderToken provider = new AuthenticationProviderToken();

        Properties properties = new Properties();
        properties.setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(secretKey));

        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(conf).build());

        try {
            provider.authenticate(new AuthenticationDataSource() {
            });
            fail("Should have failed");
        } catch (AuthenticationException e) {
            // expected, no credential passed
        }

        String token = AuthTokenUtils.createToken(secretKey, "subject", Optional.empty());

        // Pulsar protocol auth
        String subject = provider.authenticate(new AuthenticationDataSource() {
            @Override
            public boolean hasDataFromCommand() {
                return true;
            }

            @Override
            public String getCommandData() {
                return token;
            }
        });

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_authentication_success_total");
        boolean haveSucceed = false;
        for (Metric metric : cm) {
            if (Objects.equals(metric.tags.get("auth_method"), "token")
                    && Objects.equals(metric.tags.get("provider_name"), provider.getClass().getSimpleName())) {
                haveSucceed = true;
            }
        }
        Assert.assertTrue(haveSucceed);

        cm = (List<Metric>) metrics.get("pulsar_authentication_failures_total");

        boolean haveFailed = false;
        for (Metric metric : cm) {
            if (Objects.equals(metric.tags.get("auth_method"), "token")
                    && Objects.equals(metric.tags.get("reason"),
                    AuthenticationProviderToken.ErrorCode.INVALID_AUTH_DATA.name())
                    && Objects.equals(metric.tags.get("provider_name"), provider.getClass().getSimpleName())) {
                haveFailed = true;
            }
        }
        Assert.assertTrue(haveFailed);
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testExpiredTokenMetrics() throws Exception {
        SecretKey secretKey = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);

        AuthenticationProviderToken provider = new AuthenticationProviderToken();

        Properties properties = new Properties();
        properties.setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(secretKey));

        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(conf).build());

        Date expiredDate = new Date(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1));
        String expiredToken = AuthTokenUtils.createToken(secretKey, "subject", Optional.of(expiredDate));

        try {
            provider.authenticate(new AuthenticationDataSource() {
                @Override
                public boolean hasDataFromCommand() {
                    return true;
                }

                @Override
                public String getCommandData() {
                    return expiredToken;
                }
            });
            fail("Should have failed");
        } catch (AuthenticationException e) {
            // expected, token was expired
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_expired_token_total");
        assertEquals(cm.size(), 1);

        provider.close();
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testExpiringTokenMetrics() throws Exception {
        SecretKey secretKey = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);

        @Cleanup
        AuthenticationProviderToken provider = new AuthenticationProviderToken();

        Properties properties = new Properties();
        properties.setProperty("tokenSecretKey", AuthTokenUtils.encodeKeyBase64(secretKey));

        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setProperties(properties);
        provider.initialize(AuthenticationProvider.Context.builder().config(conf).build());

        int[] tokenRemainTime = new int[]{3, 7, 40, 100, 400};

        for (int remainTime : tokenRemainTime) {
            Date expiredDate = new Date(System.currentTimeMillis() + TimeUnit.MINUTES.toMillis(remainTime));
            String expiringToken = AuthTokenUtils.createToken(secretKey, "subject", Optional.of(expiredDate));
            provider.authenticate(new AuthenticationDataSource() {
                @Override
                public boolean hasDataFromCommand() {
                    return true;
                }

                @Override
                public String getCommandData() {
                    return expiringToken;
                }
            });
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        Metric countMetric = ((List<Metric>) metrics.get("pulsar_expiring_token_minutes_count")).get(0);
        assertEquals(countMetric.value, tokenRemainTime.length);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_expiring_token_minutes_bucket");
        var buckets = cm.stream().map(m -> m.tags.get("le")).collect(Collectors.toSet());
        assertThat(buckets).isEqualTo(Set.of("5.0", "10.0", "60.0", "240.0", "1440.0", "10080.0",
                "20160.0", "43200.0", "129600.0", "259200.0", "388800.0", "525600.0", "+Inf"));
        cm.forEach((e) -> {
            var expectedValue = switch(e.tags.get("le")) {
                case "5.0" -> 1;
                case "10.0" -> 2;
                case "60.0" -> 3;
                case "240.0" -> 4;
                default -> 5;
            };
            assertEquals(e.value, expectedValue);
        });
    }

    @Test
    public void testParsingWithPositiveInfinityValue() {
        Multimap<String, Metric> metrics =
                parseMetrics("pulsar_broker_publish_latency{cluster=\"test\",quantile=\"0.0\"} +Inf");
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_broker_publish_latency");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        assertEquals(cm.get(0).tags.get("quantile"), "0.0");
        assertEquals(cm.get(0).value, Double.POSITIVE_INFINITY);
    }

    @Test
    public void testParsingWithNegativeInfinityValue() {
        Multimap<String, Metric> metrics =
                parseMetrics("pulsar_broker_publish_latency{cluster=\"test\",quantile=\"0.0\"} -Inf");
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_broker_publish_latency");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        assertEquals(cm.get(0).tags.get("quantile"), "0.0");
        assertEquals(cm.get(0).value, Double.NEGATIVE_INFINITY);
    }

    @Test
    public void testManagedCursorPersistStats() throws Exception {
        final String subName = "my-sub";
        final String topicName = "persistent://my-property/my-ns/my-topic1";
        final int messageSize = 10;

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .subscriptionName(subName)
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();
        for (int i = 0; i < messageSize; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            consumer.acknowledge(consumer.receive().getMessageId());
        }

        // enable ExposeManagedCursorMetricsInPrometheus
        pulsar.getConfiguration().setExposeManagedCursorMetricsInPrometheus(true);
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Multimap<String, Metric> metrics = parseMetrics(metricsStr);

        List<Metric> cm = (List<Metric>) metrics.get("pulsar_ml_cursor_persistLedgerSucceed");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        assertEquals(cm.get(0).tags.get("cursor_name"), subName);

        // disable ExposeManagedCursorMetricsInPrometheus
        pulsar.getConfiguration().setExposeManagedCursorMetricsInPrometheus(false);
        ByteArrayOutputStream statsOut2 = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut2);
        String metricsStr2 = statsOut2.toString();
        Multimap<String, Metric> metrics2 = parseMetrics(metricsStr2);
        List<Metric> cm2 = (List<Metric>) metrics2.get("pulsar_ml_cursor_persistLedgerSucceed");
        assertEquals(cm2.size(), 0);

        producer.close();
        consumer.close();
    }

    @Test
    public void testBrokerConnection() throws Exception {
        final String topicName = "persistent://my-property/my-ns/my-topic1";

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_connection_created_total_count");
        compareBrokerConnectionStateCount(cm, 1.0);

        cm = (List<Metric>) metrics.get("pulsar_connection_create_success_count");
        compareBrokerConnectionStateCount(cm, 1.0);

        cm = (List<Metric>) metrics.get("pulsar_connection_closed_total_count");
        compareBrokerConnectionStateCount(cm, 0.0);

        cm = (List<Metric>) metrics.get("pulsar_active_connections");
        compareBrokerConnectionStateCount(cm, 1.0);

        pulsarClient.close();
        statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        metricsStr = statsOut.toString();

        metrics = parseMetrics(metricsStr);
        cm = (List<Metric>) metrics.get("pulsar_connection_closed_total_count");
        compareBrokerConnectionStateCount(cm, 1.0);

        pulsar.getConfiguration().setAuthenticationEnabled(true);

        replacePulsarClient(PulsarClient.builder().serviceUrl(lookupUrl.toString())
                .operationTimeout(1, TimeUnit.MILLISECONDS));

        try {
            pulsarClient.newProducer()
                    .topic(topicName)
                    .create();
            fail();
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.AuthenticationException);
        }

        pulsarClient.close();
        statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        metricsStr = statsOut.toString();

        metrics = parseMetrics(metricsStr);
        cm = (List<Metric>) metrics.get("pulsar_connection_closed_total_count");
        compareBrokerConnectionStateCount(cm, 2.0);

        cm = (List<Metric>) metrics.get("pulsar_connection_create_fail_count");
        compareBrokerConnectionStateCount(cm, 1.0);

        cm = (List<Metric>) metrics.get("pulsar_connection_create_success_count");
        compareBrokerConnectionStateCount(cm, 1.0);

        cm = (List<Metric>) metrics.get("pulsar_active_connections");
        compareBrokerConnectionStateCount(cm, 0.0);

        cm = (List<Metric>) metrics.get("pulsar_connection_created_total_count");
        compareBrokerConnectionStateCount(cm, 2.0);
    }

    @Test
    public void testBrokerHealthCheckMetric() throws Exception {
        conf.setHealthCheckMetricsUpdateTimeInSeconds(60);
        BrokerService brokerService = pulsar.getBrokerService();
        brokerService.checkHealth().get();
        brokerService.updateRates();
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_health");
        compareBrokerConnectionStateCount(cm, 1);
    }

    private void compareBrokerConnectionStateCount(List<Metric> cm, double count) {
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).tags.get("cluster"), "test");
        assertEquals(cm.get(0).tags.get("broker"), "localhost");
        assertEquals(cm.get(0).value, count);
    }

    @Test
    public void testCaffeineCacheMetricsAreScraped() throws Exception {
        // The cache collector lives in the Prometheus Java client 1.x registry; the broker scrape must still
        // expose it under the legacy names, with the cluster label, for every cache the broker registers.
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();
        // The 1.x writer names counters with _total; the simpleclient writer emitted "caffeine_cache_hit counter".
        assertThat(metricsStr).contains("# TYPE caffeine_cache_hit_total counter\n")
                .doesNotContain("# TYPE caffeine_cache_hit counter\n")
                .contains("# TYPE caffeine_cache_eviction_weight gauge\n")
                .doesNotContain("caffeine_cache_eviction_weight_total")
                .doesNotContain("caffeine_cache_weighted_size")
                .contains("# TYPE caffeine_cache_load_duration_seconds summary\n");
        for (String type : List.of("caffeine_cache_hit_total counter", "caffeine_cache_miss_total counter",
                "caffeine_cache_requests_total counter", "caffeine_cache_eviction_total counter",
                "caffeine_cache_eviction_weight gauge", "caffeine_cache_estimated_size gauge",
                "caffeine_cache_loads_total counter", "caffeine_cache_load_failure_total counter",
                "caffeine_cache_load_duration_seconds summary")) {
            assertEquals(StringUtils.countMatches(metricsStr, "# TYPE " + type + "\n"), 1, type);
        }
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        for (String family : List.of("caffeine_cache_hit_total", "caffeine_cache_miss_total",
                "caffeine_cache_requests_total", "caffeine_cache_eviction_total",
                "caffeine_cache_eviction_weight", "caffeine_cache_estimated_size",
                "caffeine_cache_loads_total", "caffeine_cache_load_failure_total",
                "caffeine_cache_load_duration_seconds_count")) {
            Collection<Metric> samples = metrics.get(family);
            assertThat(samples).as(family).extracting(m -> m.tags.get("cache")).contains("bundles", "owned-bundles");
            assertThat(samples).as(family).allSatisfy(m -> assertEquals(m.tags.get("cluster"), "test"));
        }
        // The loading caches have been exercised by broker start-up, so their load statistics are non-zero.
        for (String family : List.of("caffeine_cache_requests_total", "caffeine_cache_loads_total",
                "caffeine_cache_load_duration_seconds_count")) {
            assertThat(metrics.get(family)).as(family).filteredOn(m -> "bundles".equals(m.tags.get("cache")))
                    .isNotEmpty().allSatisfy(m -> assertThat(m.value).as(family).isGreaterThan(0));
        }
    }

    @Test
    public void testBrokerOperabilityMetricsAreScraped() throws Exception {
        // The topic load summary and the operability counters live in the Prometheus Java client 1.x registry;
        // the broker scrape must still expose them under the legacy names with the cluster label.
        // The summary is per broker but the registry is per JVM: when an earlier test left a broker open, its
        // summary is the registered one and this broker's observations never reach the scrape (first broker wins,
        // as with simpleclient). The scraped count is therefore only checked when this broker owns the family.
        admin.topics().createNonPartitionedTopic("persistent://my-property/my-ns/operability-" + UUID.randomUUID());
        BrokerOperabilityMetrics operability = pulsar.getBrokerService().getPulsarStats().getBrokerOperabilityMetrics();
        DimensionStats topicLoadStats = operability.getTopicLoadStats();
        // Every stats update clears the summary, so the record, the snapshot and the scrape are retried as a unit.
        Awaitility.await().untilAsserted(() -> {
            operability.recordTopicLoadTimeValue(5);
            assertTrue(topicLoadStats.getSnapshot().getDimensionCount() >= 1);
            ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
            PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
            String metricsStr = statsOut.toString();
            assertThat(metricsStr).contains("# TYPE pulsar_topic_load_times summary\n");
            assertThat(metricsStr).contains("# TYPE topic_load_failed_total counter\n");
            assertThat(metricsStr).contains("# TYPE pulsar_broker_non_recoverable_ledgers_skipped_total counter\n");
            assertThat(metricsStr).contains("# TYPE pulsar_broker_non_recoverable_entries_skipped_total counter\n");
            Multimap<String, Metric> metrics = parseMetrics(metricsStr);

            List<Metric> quantiles = new ArrayList<>(metrics.get("pulsar_topic_load_times"));
            assertEquals(quantiles.size(), 6);
            for (Metric m : quantiles) {
                assertEquals(m.tags.get("cluster"), "test");
                assertTrue(m.tags.containsKey("quantile"));
            }
            List<Metric> count = new ArrayList<>(metrics.get("pulsar_topic_load_times_count"));
            assertEquals(count.size(), 1);
            assertEquals(count.get(0).tags.get("cluster"), "test");
            if (topicLoadStats.isRegistered()) {
                assertTrue(count.get(0).value >= 1, "expected at least one topic load, got " + count.get(0).value);
            }
            List<Metric> sum = new ArrayList<>(metrics.get("pulsar_topic_load_times_sum"));
            assertEquals(sum.size(), 1);
            assertEquals(sum.get(0).tags.get("cluster"), "test");

            List<Metric> failed = new ArrayList<>(metrics.get("topic_load_failed_total"));
            assertEquals(failed.size(), BrokerOperabilityMetrics.TopicLoadFailureReason.values().length);
            for (Metric m : failed) {
                assertEquals(m.tags.get("cluster"), "test");
                assertTrue(m.tags.containsKey("reason"));
            }
            for (String family : List.of("pulsar_broker_non_recoverable_ledgers_skipped_total",
                    "pulsar_broker_non_recoverable_entries_skipped_total")) {
                List<Metric> cm = new ArrayList<>(metrics.get(family));
                assertEquals(cm.size(), 1, family);
                assertEquals(cm.get(0).tags.get("cluster"), "test", family);
            }
        });
    }

    @Test
    void testParseMetrics() throws IOException {
        String sampleMetrics = IOUtils.toString(getClass().getClassLoader()
                .getResourceAsStream("prometheus_metrics_sample.txt"), StandardCharsets.UTF_8);
        parseMetrics(sampleMetrics);
    }

    @Test
    public void testCompaction() throws Exception {
        final String topicName = "persistent://my-property/my-ns/my-compaction1";

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        List<Metric> cm = (List<Metric>) metrics.get("pulsar_compaction_removed_event_count");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_succeed_count");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_failed_count");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_duration_time_in_mills");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_read_throughput");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_write_throughput");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_compacted_entries_count");
        assertEquals(cm.size(), 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_compacted_entries_size");
        assertEquals(cm.size(), 0);
        //
        final int numMessages = 1000;
        final int maxKeys = 10;
        Random r = new Random(0);
        for (int j = 0; j < numMessages; j++) {
            int keyIndex = r.nextInt(maxKeys);
            String key = "key" + keyIndex;
            byte[] data = ("my-message-" + key + "-" + j).getBytes();
            producer.newMessage()
                    .key(key)
                    .value(data)
                    .send();
        }
        Compactor compactor = ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor();
        compactor.compact(topicName).get();
        statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, statsOut);
        metricsStr = statsOut.toString();
        metrics = parseMetrics(metricsStr);
        cm = (List<Metric>) metrics.get("pulsar_compaction_removed_event_count");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, 990);
        cm = (List<Metric>) metrics.get("pulsar_compaction_succeed_count");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, 1);
        cm = (List<Metric>) metrics.get("pulsar_compaction_failed_count");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_duration_time_in_mills");
        assertEquals(cm.size(), 1);
        assertTrue(cm.get(0).value > 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_read_throughput");
        assertEquals(cm.size(), 1);
        assertTrue(cm.get(0).value > 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_write_throughput");
        assertEquals(cm.size(), 1);
        assertTrue(cm.get(0).value > 0);
        cm = (List<Metric>) metrics.get("pulsar_compaction_compacted_entries_count");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, 10);
        cm = (List<Metric>) metrics.get("pulsar_compaction_compacted_entries_size");
        assertEquals(cm.size(), 1);
        assertEquals(cm.get(0).value, 840);

        pulsarClient.close();
    }

    @Test
    public void testMetricsWithCache() throws Throwable {
        ServiceConfiguration configuration = pulsar.getConfiguration();
        configuration.setManagedLedgerStatsPeriodSeconds(2);
        configuration.setMetricsBufferResponse(true);
        configuration.setClusterName(configClusterName);

        // create a mock clock to control the time
        AtomicLong currentTimeMillis = new AtomicLong(System.currentTimeMillis());
        Clock clock = mock();
        when(clock.millis()).thenAnswer(invocation -> currentTimeMillis.get());

        @Cleanup
        PrometheusMetricsGenerator prometheusMetricsGenerator =
                new PrometheusMetricsGenerator(pulsar, true, false, false,
                        false, clock);
        String previousMetrics = null;
        for (int a = 0; a < 4; a++) {
            ByteArrayOutputStream statsOut1 = new ByteArrayOutputStream();
            PrometheusMetricsTestUtil.generate(prometheusMetricsGenerator, statsOut1, null);
            ByteArrayOutputStream statsOut2 = new ByteArrayOutputStream();
            PrometheusMetricsTestUtil.generate(prometheusMetricsGenerator, statsOut2, null);

            String metricsStr1 = statsOut1.toString();
            String metricsStr2 = statsOut2.toString();
            assertTrue(metricsStr1.length() > 1000);
            assertEquals(metricsStr1, metricsStr2);
            assertNotEquals(metricsStr1, previousMetrics);
            previousMetrics = metricsStr1;
            // move time forward
            currentTimeMillis.addAndGet(TimeUnit.SECONDS.toMillis(2));
        }
    }

    @Test
    public void testSplitTopicAndPartitionLabel() throws Exception {
        String ns1 = "prop/ns-abc1";
        String ns2 = "prop/ns-abc2";
        admin.namespaces().createNamespace(ns1);
        admin.namespaces().createNamespace(ns2);
        String baseTopic1 = "persistent://" + ns1 + "/testMetricsTopicCount";
        String baseTopic2 = "persistent://" + ns2 + "/testMetricsTopicCount";
        for (int i = 0; i < 6; i++) {
            admin.topics().createNonPartitionedTopic(baseTopic1 + UUID.randomUUID());
        }
        for (int i = 0; i < 3; i++) {
            admin.topics().createPartitionedTopic(baseTopic2 + UUID.randomUUID(), 3);
        }
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topicsPattern("persistent://" + ns1 + "/.*")
                .subscriptionName("sub")
                .subscribe();
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
                .topicsPattern("persistent://" + ns2 + "/.*")
                .subscriptionName("sub")
                .subscribe();
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false, false, true,  statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        Collection<Metric> metric = metrics.get("pulsar_consumers_count");
        assertTrue(metric.size() >= 15);
        metric.forEach(item -> {
            if (ns1.equals(item.tags.get("namespace"))) {
                assertEquals(item.tags.get("partition"), "-1");
            }
            if (ns2.equals(item.tags.get("namespace"))) {
                System.out.println(item);
                assertTrue(Integer.parseInt(item.tags.get("partition")) >= 0);
            }
        });
        consumer1.close();
        consumer2.close();
    }

    @Test
    public void testMetricsGroupedByTypeDefinitions() throws Exception {
        Producer<byte[]> p1 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1").create();
        Producer<byte[]> p2 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2").create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            p1.send(message.getBytes());
            p2.send(message.getBytes());
        }

        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        String metricsStr = statsOut.toString();

        Pattern typePattern = Pattern.compile("^#\\s+TYPE\\s+(\\w+)\\s+(\\w+)");
        Pattern metricNamePattern = Pattern.compile("^(\\w+)\\{.+");

        AtomicReference<String> currentMetric = new AtomicReference<>();
        Splitter.on("\n").split(metricsStr).forEach(line -> {
            if (line.isEmpty()) {
                return;
            }
            if (line.startsWith("#")) {
                // Get the current type definition
                Matcher typeMatcher = typePattern.matcher(line);
                checkArgument(typeMatcher.matches());
                String metricName = typeMatcher.group(1);
                currentMetric.set(metricName);
            } else {
                Matcher metricMatcher = metricNamePattern.matcher(line);
                checkArgument(metricMatcher.matches());
                String metricName = metricMatcher.group(1);

                if (metricName.endsWith("_bucket")) {
                    metricName = metricName.substring(0, metricName.indexOf("_bucket"));
                } else if (metricName.endsWith("_count") && !currentMetric.get().endsWith("_count")) {
                    metricName = metricName.substring(0, metricName.indexOf("_count"));
                } else if (metricName.endsWith("_sum") && !currentMetric.get().endsWith("_sum")) {
                    metricName = metricName.substring(0, metricName.indexOf("_sum"));
                } else if (metricName.endsWith("_total") && !currentMetric.get().endsWith("_total")) {
                    metricName = metricName.substring(0, metricName.indexOf("_total"));
                } else if (metricName.endsWith("_created") && !currentMetric.get().endsWith("_created")) {
                    metricName = metricName.substring(0, metricName.indexOf("_created"));
                }

                if (!metricName.equals(currentMetric.get())) {
                    System.out.println(metricsStr);
                    fail("Metric not grouped under its type definition: " + line);
                }

            }
        });

        p1.close();
        p2.close();
    }

    @Test
    public void testEscapeLabelValue() throws Exception {
        String ns1 = "prop/ns-abc1";
        admin.namespaces().createNamespace(ns1);
        String topic = "persistent://" + ns1 + "/\"mytopic";
        admin.topics().createNonPartitionedTopic(topic);

        @Cleanup
        final Consumer<?> consumer = pulsarClient.newConsumer()
                .subscriptionName("sub")
                .topic(topic)
                .subscribe();
        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, false,
                false, statsOut);
        String metricsStr = statsOut.toString();
        final List<String> subCountLines = metricsStr.lines()
                .filter(line -> line.startsWith("pulsar_subscriptions_count"))
                .collect(Collectors.toList());
        System.out.println(subCountLines);
        assertEquals(subCountLines.size(), 1);
        assertEquals(subCountLines.get(0),
                "pulsar_subscriptions_count{cluster=\"test\",namespace=\"prop/ns-abc1\","
                        + "topic=\"persistent://prop/ns-abc1/\\\"mytopic\"} 1");
    }

    @Test
    public void testLookupAndSchemaMetricsAreScraped() throws Exception {
        // The lookup counters, the schema registry counters and summaries, the unload latency histograms and the
        // pending dispatch bytes gauge live in the Prometheus Java client 1.x registry; the broker scrape must
        // still expose them under the legacy names with the cluster label.
        String namespace = "my-property/my-ns";
        String topic = "persistent://" + namespace + "/lookup-schema-metrics-" + UUID.randomUUID();
        Multimap<String, Metric> before = parseMetrics(scrape());
        double answersBefore = singleValue(before, "pulsar_broker_lookup_answers_total", null);
        double putsBefore = singleValue(before, "pulsar_schema_put_ops_latency_count", namespace);
        double compatibleBefore = singleValue(before, "pulsar_schema_compatible_total", namespace);

        // The producer looks the topic up and registers its schema; the consumer looks it up again and has its
        // schema checked against the stored one, which lists the stored schemas and records the result.
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscribe();
        producer.send("schema-metrics");
        assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "schema-metrics");
        // The latency histograms are static, so other tests in the same JVM leave their broker's samples behind;
        // a broker label unique to this test keeps the assertions on the samples recorded here.
        String broker = "lookup-schema-metrics-" + UUID.randomUUID();
        for (var latencyMetric : UnloadManager.LatencyMetric.values()) {
            var serviceUnitStateData = mock(ServiceUnitStateData.class);
            when(serviceUnitStateData.sourceBroker()).thenReturn(broker);
            when(serviceUnitStateData.dstBroker()).thenReturn(broker);
            latencyMetric.beginMeasurement("serviceUnit", broker, serviceUnitStateData);
            latencyMetric.endMeasurement("serviceUnit");
        }

        String metricsStr = scrape();
        for (String family : List.of("pulsar_broker_lookup_redirects_total counter",
                "pulsar_broker_lookup_failures_total counter",
                "pulsar_broker_lookup_answers_total counter",
                "pulsar_schema_put_ops_latency summary",
                "pulsar_schema_get_ops_latency summary",
                "pulsar_schema_compatible_total counter",
                "brk_lb_unload_latency_ms histogram",
                "brk_lb_assign_latency_ms histogram",
                "brk_lb_release_latency_ms histogram",
                "brk_lb_disconnect_latency_ms histogram",
                "pulsar_broker_pending_bytes_to_dispatch gauge")) {
            assertTrue(metricsStr.contains("# TYPE " + family + "\n"), family);
        }
        Multimap<String, Metric> metrics = parseMetrics(metricsStr);
        assertTrue(singleValue(metrics, "pulsar_broker_lookup_answers_total", null) > answersBefore);
        assertEquals(singleValue(metrics, "pulsar_schema_put_ops_latency_count", namespace), putsBefore + 1);
        assertEquals(singleValue(metrics, "pulsar_schema_compatible_total", namespace), compatibleBefore + 1);
        List<Metric> quantiles = metrics.get("pulsar_schema_put_ops_latency").stream()
                .filter(m -> namespace.equals(m.tags.get("namespace")))
                .collect(Collectors.toList());
        assertEquals(quantiles.stream().map(m -> m.tags.get("quantile")).collect(Collectors.toList()),
                List.of("0.5", "0.75", "0.95", "0.99", "0.999", "0.9999", "1.0"));
        List<Metric> buckets = metrics.get("brk_lb_unload_latency_ms_bucket").stream()
                .filter(m -> broker.equals(m.tags.get("broker")) && "bundleUnloading".equals(m.tags.get("metric")))
                .collect(Collectors.toList());
        assertEquals(buckets.stream().map(m -> m.tags.get("le")).collect(Collectors.toList()),
                List.of("1.0", "10.0", "100.0", "200.0", "1000.0", "+Inf"));
        assertEquals(buckets.get(0).tags.get("cluster"), "test");
        // The gauge reads a static adder every dispatcher updates around a read batch. The subscription's
        // dispatcher moves it by a known amount here, so a sample that is missing or stuck at a constant fails.
        double pendingBefore = requiredSingleValue(metrics, "pulsar_broker_pending_bytes_to_dispatch");
        AbstractBaseDispatcher dispatcher = (AbstractBaseDispatcher) ((PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get()).getSubscription("sub").getDispatcher();
        long pendingDelta = 123_456L;
        DispatcherPendingBytesTestUtil.add(dispatcher, pendingDelta);
        try {
            assertEquals(requiredSingleValue(parseMetrics(scrape()), "pulsar_broker_pending_bytes_to_dispatch"),
                    pendingBefore + pendingDelta);
        } finally {
            DispatcherPendingBytesTestUtil.add(dispatcher, -pendingDelta);
        }
        assertEquals(requiredSingleValue(parseMetrics(scrape()), "pulsar_broker_pending_bytes_to_dispatch"),
                pendingBefore);
    }

    /** The value of the only sample of the unlabeled {@code name}, which must be present with the cluster label. */
    private static double requiredSingleValue(Multimap<String, Metric> metrics, String name) {
        List<Metric> samples = new ArrayList<>(metrics.get(name));
        assertEquals(samples.size(), 1, name);
        assertEquals(samples.get(0).tags.get("cluster"), "test", name);
        return samples.get(0).value;
    }

    private String scrape() throws IOException {
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, false, false, statsOut);
        return statsOut.toString();
    }

    /** The value of the only sample of {@code name} with the cluster label and, when given, the namespace. */
    private static double singleValue(Multimap<String, Metric> metrics, String name, String namespace) {
        List<Metric> samples = metrics.get(name).stream()
                .filter(m -> namespace == null || namespace.equals(m.tags.get("namespace")))
                .collect(Collectors.toList());
        if (samples.isEmpty()) {
            return 0;
        }
        assertEquals(samples.size(), 1, name);
        assertEquals(samples.get(0).tags.get("cluster"), "test", name);
        return samples.get(0).value;
    }

}
