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

import static java.util.Map.entry;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.broker.service.BacklogQuotaManager.computeEntriesToEvict;
import static org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil.assertMetricLongGaugeValue;
import static org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil.assertMetricLongSumValue;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.destination_storage;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.message_age;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.AssertionsForClassTypes.within;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Sets;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.net.URI;
import java.net.URL;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorContainer;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil;
import org.apache.pulsar.broker.stats.OpenTelemetryTopicStats;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metrics;
import org.apache.pulsar.client.admin.GetStatsOptions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.impl.BacklogQuotaImpl;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class BacklogQuotaManagerTest {

    public static final String CLUSTER_NAME = "usc";
    PulsarService pulsar;
    ServiceConfiguration config;

    URL adminUrl;
    PulsarAdmin admin;

    LocalBookkeeperEnsemble bkEnsemble;
    PrometheusMetricsClient prometheusMetricsClient;
    InMemoryMetricReader openTelemetryMetricReader;

    private static final int TIME_TO_CHECK_BACKLOG_QUOTA = 2;
    private static final int MAX_ENTRIES_PER_LEDGER = 5;

    /**
     * see {@link MockedPulsarServiceBaseTest#deleteNamespaceWithRetry(String, boolean, PulsarAdmin)}.
     */
    protected void deleteNamespaceWithRetry(String ns, boolean force)
            throws Exception {
        MockedPulsarServiceBaseTest.deleteNamespaceWithRetry(ns, force, admin);
    }

    /**
     * see {@link MockedPulsarServiceBaseTest#deleteNamespaceWithRetry(String, boolean, PulsarAdmin)}.
     */
    protected void deleteNamespaceWithRetry(String ns, boolean force, PulsarAdmin admin)
            throws Exception {
        MockedPulsarServiceBaseTest.deleteNamespaceWithRetry(ns, force, admin);
    }

    @DataProvider(name = "backlogQuotaSizeGB")
    public Object[][] backlogQuotaSizeGB() {
        return new Object[][] { { true }, { false } };
    }

    @BeforeClass
    void setup() throws Exception {
        try {
            // start local bookie and zookeeper
            bkEnsemble = new LocalBookkeeperEnsemble(3, 0);
            bkEnsemble.start();

            // start pulsar service
            config = new ServiceConfiguration();
            config.setMetadataStoreUrl("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort());
            config.setAdvertisedAddress("localhost");
            config.setWebServicePort(Optional.of(0));
            config.setClusterName(CLUSTER_NAME);
            config.setBrokerShutdownTimeoutMs(0L);
            config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
            config.setBrokerServicePort(Optional.of(0));
            config.setAuthorizationEnabled(false);
            config.setAuthenticationEnabled(false);
            config.setBacklogQuotaCheckIntervalInSeconds(TIME_TO_CHECK_BACKLOG_QUOTA);
            config.setManagedLedgerMaxEntriesPerLedger(MAX_ENTRIES_PER_LEDGER);
            config.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
            config.setManagedLedgerDefaultMarkDeleteRateLimit(1000);
            config.setAllowAutoTopicCreationType(TopicType.NON_PARTITIONED);
            config.setSystemTopicEnabled(true);
            config.setTopicLevelPoliciesEnabled(true);
            config.setForceDeleteNamespaceAllowed(true);

            openTelemetryMetricReader = InMemoryMetricReader.create();
            pulsar = new PulsarService(config, new WorkerConfig(), Optional.empty(), exitCode -> {
            }, BrokerOpenTelemetryTestUtil.getOpenTelemetrySdkBuilderConsumer(openTelemetryMetricReader));
            pulsar.start();

            adminUrl = URI.create("http://127.0.0.1" + ":" + pulsar.getListenPortHTTP().get()).toURL();
            admin = PulsarAdmin.builder().serviceHttpUrl(adminUrl.toString()).build();
            prometheusMetricsClient = new PrometheusMetricsClient("127.0.0.1", pulsar.getListenPortHTTP().get());

            admin.clusters().createCluster("usc", ClusterData.builder().serviceUrl(adminUrl.toString()).build());
            admin.tenants().createTenant("prop",
                    new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("usc")));
        } catch (Throwable t) {
            log.error().exception(t).log("Error setting up broker test");
            fail("Broker test setup failed");
        }
    }

    @AfterClass(alwaysRun = true)
    void shutdown() throws Exception {
        try {
            if (admin != null) {
                admin.close();
                admin = null;
            }
            if (pulsar != null) {
                pulsar.close();
                pulsar = null;
            }
            if (bkEnsemble != null) {
                bkEnsemble.stop();
                bkEnsemble = null;
            }
        } catch (Throwable t) {
            log.error().exception(t).log("Error cleaning up broker test setup state");
            fail("Broker test cleanup failed");
        }
    }

    @BeforeMethod(alwaysRun = true)
    void createNamespaces() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
        config.setExposeSubscriptionBacklogAgeInPrometheus(false);
        config.setAutoSkipNonRecoverableData(false);
        config.setManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis(60_000);
        createNamespaceForTest("prop/ns-quota");
        createNamespaceForTest("prop/quotahold");
        createNamespaceForTest("prop/quotaholdasync");
    }

    /**
     * If a previous test's @AfterMethod timed out before the namespace was fully removed, the
     * leftover would otherwise cascade as HTTP 409 here and fail every subsequent test.
     * Force-delete and retry so each test starts with clean namespace state.
     */
    private void createNamespaceForTest(String ns) throws Exception {
        try {
            admin.namespaces().createNamespace(ns);
        } catch (PulsarAdminException.ConflictException e) {
            log.warn().attr("namespace", ns)
                    .log("Namespace already exists from previous test — force-deleting and recreating");
            deleteNamespaceWithRetry(ns, true);
            admin.namespaces().createNamespace(ns);
        }
        admin.namespaces().setNamespaceReplicationClusters(ns, Sets.newHashSet("usc"), false);
    }

    @AfterMethod(alwaysRun = true)
    void clearNamespaces() throws Exception {
        deleteNamespaceWithRetry("prop/ns-quota", true);
        deleteNamespaceWithRetry("prop/quotahold", true);
        deleteNamespaceWithRetry("prop/quotaholdasync", true);
    }

    private void rolloverStats() {
        pulsar.getBrokerService().updateRates();
    }

    /**
     * Readers should not affect backlog quota.
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testBacklogQuotaWithReader() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build());
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic1" + UUID.randomUUID();
            final int numMsgs = 20;

            Reader<byte[]> reader = client.newReader().topic(topic1).receiverQueueSize(1)
                    .startMessageId(MessageId.latest).create();

            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                content[0] = (byte) (content[0] + 1);
                producer.send(content);
            }

            admin.brokers().backlogQuotaCheck();

            rolloverStats();

            // With no durable subscription, the full ledgers are trimmed in the background, which moves the reader
            Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
                TopicStats stats = getTopicStats(topic1);

                // overall backlogSize should be zero because we only have readers
                assertEquals(stats.getBacklogSize(), 0, "backlog size is [" + stats.getBacklogSize() + "]");

                // non-durable mes should still
                assertEquals(stats.getSubscriptions().size(), 1);
                long nonDurableSubscriptionBacklog =
                        stats.getSubscriptions().values().iterator().next().getMsgBacklog();
                assertEquals(nonDurableSubscriptionBacklog, 0,
                        "non-durable subscription backlog is [" + nonDurableSubscriptionBacklog + "]");
            });

            MessageIdImpl msgId = null;
            try {
                // try to send over backlog quota and make sure it fails
                for (int i = 0; i < numMsgs; i++) {
                    content[0] = (byte) (content[0] + 1);
                    msgId = (MessageIdImpl) producer.send(content);
                }
            } catch (PulsarClientException ce) {
                fail("Should not have gotten exception: " + ce.getMessage());
            }

            // TODO in theory there shouldn't be any ledgers left if we are using readers.
            //  However, trimming of ledgers are piggy packed onto ledger operations.
            //  So if there isn't new data coming in, trimming never occurs.
            //  We need to trigger trimming on a schedule to actually delete all remaining ledgers
            MessageIdImpl finalMsgId = msgId;
            Awaitility.await().untilAsserted(() -> {
                // make sure ledgers are trimmed
                PersistentTopicInternalStats internalStats =
                        admin.topics().getInternalStats(topic1, false);

                // check there is only one ledger left
                assertEquals(internalStats.ledgers.size(), 1);
            });

            // check reader can still read with out error

            assertReaderCanReadAfterBacklogCheck(producer, reader);
        }
    }

    private void assertReaderCanReadAfterBacklogCheck(Producer<byte[]> producer, Reader<byte[]> reader)
            throws PulsarClientException {
        MessageId markerId = producer.send(new byte[1024]);
        Message<byte[]> message;
        do {
            message = reader.readNext(5, SECONDS);
            assertNotNull(message, "Reader did not reach the marker after the backlog check");
        } while (!markerId.equals(message.getMessageId()));
    }

    private TopicStats getTopicStats(String topic1) throws PulsarAdminException {
        return getTopicStats(topic1, true);
    }

    private TopicStats getTopicStats(String topic1, boolean getPreciseBacklog) throws PulsarAdminException {
        TopicStats stats =
                admin.topics().getStats(topic1, GetStatsOptions.builder().getPreciseBacklog(getPreciseBacklog).build());
        return stats;
    }

    private void refreshSubscriptionBacklogAge(String topic) throws Exception {
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);
    }

    @SuppressWarnings("deprecation")

    @Test
    public void testTriggerBacklogQuotaSizeWithReader() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build());
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();) {
            final String topic1 = "persistent://prop/ns-quota/topic1" + UUID.randomUUID();
            final int numMsgs = 20;
            Reader<byte[]> reader = client.newReader().topic(topic1).receiverQueueSize(1)
                    .startMessageId(MessageId.latest).create();

            Producer<byte[]> producer = createProducer(client, topic1);
            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                content[0] = (byte) (content[0] + 1);
                producer.send(content);
            }
            admin.brokers().backlogQuotaCheck();
            rolloverStats();
            // With no durable subscription, the full ledgers are trimmed in the background, which moves the reader
            Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
                TopicStats stats = getTopicStats(topic1);
                // overall backlogSize should be zero because we only have readers
                assertEquals(stats.getBacklogSize(), 0, "backlog size is [" + stats.getBacklogSize() + "]");
                assertEquals(stats.getSubscriptions().size(), 1);
                long nonDurableSubscriptionBacklog =
                        stats.getSubscriptions().values().iterator().next().getMsgBacklog();
                // All the full ledgers should be deleted.
                assertEquals(nonDurableSubscriptionBacklog, 0,
                        "non-durable subscription backlog is [" + nonDurableSubscriptionBacklog + "]");
            });
            MessageIdImpl messageId = null;
            try {
                // try to send over backlog quota and make sure it fails
                for (int i = 0; i < numMsgs; i++) {
                    content[0] = (byte) (content[0] + 1);
                    messageId = (MessageIdImpl) producer.send(content);
                }
            } catch (PulsarClientException ce) {
                fail("Should not have gotten exception: " + ce.getMessage());
            }

            MessageIdImpl finalMessageId = messageId;
            Awaitility.await().untilAsserted(() -> {
                // make sure ledgers are trimmed
                PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic1, false);

                // check there is only one ledger left
                assertEquals(internalStats.ledgers.size(), 1);

                // check if it's the expected ledger id given MAX_ENTRIES_PER_LEDGER
                assertEquals(internalStats.ledgers.get(0).ledgerId, finalMessageId.getLedgerId() + 1);
            });
            // check reader can still read without error

            assertReaderCanReadAfterBacklogCheck(producer, reader);
            producer.close();
            reader.close();
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void backlogsStatsPrecise() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        config.setExposeSubscriptionBacklogAgeInPrometheus(true);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());
        final int sizeLimitBytes = 15 * 1024 * 1024;
        final int timeLimitSeconds = 123;
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitSize(sizeLimitBytes)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                destination_storage);
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitTime(timeLimitSeconds)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                message_age);

        BackdatingClock clientClock = new BackdatingClock();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).clock(clientClock).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "c1";
            final String subName2 = "c2";
            final int numMsgs = 4;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
            Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                // Publish times 3 s apart, so that an age taken from a wrong message shows up in the checks
                clientClock.setOffset(Duration.ofSeconds(3L * (numMsgs - 1 - i)));
                producer.send(content);
            }

            String c1MarkDeletePositionBefore =
                    admin.topics().getInternalStats(topic1).cursors.get(subName1).markDeletePosition;

            // Move subscription 1, one message, such that subscription 2 is the oldest
            //  S2  S1
            //  0   1
            Message<byte[]> oldestMessage = consumer1.receive();
            consumer1.acknowledge(oldestMessage);

            log.info("Subscription 1 moved 1 message. Now subscription 2 is the oldest. Oldest message:"
                    + oldestMessage.getMessageId());

            c1MarkDeletePositionBefore = waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            Metrics metrics = prometheusMetricsClient.getMetrics();
            TopicStats topicStats = getTopicStats(topic1);

            assertThat(topicStats.getBacklogQuotaLimitSize()).isEqualTo(sizeLimitBytes);
            assertThat(topicStats.getBacklogQuotaLimitTime()).isEqualTo(timeLimitSeconds);
            long expectedMessageAgeSeconds =
                    MILLISECONDS.toSeconds(System.currentTimeMillis() - oldestMessage.getPublishTime());
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedMessageAgeSeconds, within(1L));
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedMessageAgeSeconds, within(1L));
            assertThat(topicStats.getSubscriptions().get(subName1).getOldestBacklogMessageAgeSeconds())
                    .isGreaterThanOrEqualTo(0L)
                    .isLessThan(expectedMessageAgeSeconds);

            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("topic", topic1));
            assertThat((long) backlogAgeMetric.value).isCloseTo(expectedMessageAgeSeconds, within(2L));
            Metric subBacklogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_subscription_storage_backlog_age_seconds",
                            Pair.of("topic", topic1), Pair.of("subscription", subName2));
            assertThat(subBacklogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("subscription", subName2),
                    entry("topic", topic1));
            assertThat((long) subBacklogAgeMetric.value).isCloseTo(expectedMessageAgeSeconds, within(2L));

            // Move subscription 2 away from being the oldest mark delete
            //     S2/S1
            //  0   1
            Message<byte[]> firstOldestMessage = consumer2.receive();
            consumer2.acknowledge(firstOldestMessage);
            // We only read and not ack, since we just need its publish-timestamp for later assert
            Message<byte[]> secondOldestMessage = consumer2.receive();

            // Switch subscription 1 to be where subscription 2 was in terms of oldest mark delete
            //  S1  S2
            //  0   1
            consumer1.seek(MessageId.earliest);

            log.info("Subscription 1 moved to be the oldest");

            c1MarkDeletePositionBefore = waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            metrics = prometheusMetricsClient.getMetrics();
            long actualAge = (long) metrics.findByNameAndLabels(
                    "pulsar_storage_backlog_age_seconds", "topic", topic1)
                    .get(0).value;

            expectedMessageAgeSeconds =
                    MILLISECONDS.toSeconds(System.currentTimeMillis() - oldestMessage.getPublishTime());
            assertThat(actualAge).isCloseTo(expectedMessageAgeSeconds, within(2L));

            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName1);

            long entriesReadBefore = getReadEntries(topic1);

            // Move subscription 1 passed subscription 2
            for (int i = 0; i < 3; i++) {
                Message<byte[]> message = consumer1.receive();
                log.info().attr("msgId", message.getMessageId()).log("Subscription 1 about to ack");
                consumer1.acknowledge(message);
            }

            log.info("Subscription 1 moved 3 messages. Now subscription 2 is the oldest");
            waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            // Cache shouldn't be used, since position has changed
            long readEntries = getReadEntries(topic1);
            assertThat(readEntries).isGreaterThan(entriesReadBefore);

            topicStats = getTopicStats(topic1);
            expectedMessageAgeSeconds =
                    MILLISECONDS.toSeconds(System.currentTimeMillis() - secondOldestMessage.getPublishTime());
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isCloseTo(expectedMessageAgeSeconds, within(2L));
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedMessageAgeSeconds, within(2L));

            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            // Cache should be used, since position hasn't changed
            assertThat(getReadEntries(topic1)).isEqualTo(readEntries);

            // Move subscription 1 and 2 to end
            Message<byte[]> msg = consumer1.receive();
            consumer1.acknowledge(msg);
            consumer2.acknowledge(secondOldestMessage);
            for (int i = 0; i < 2; i++) {
                Message<byte[]> message = consumer2.receive();
                log.info().attr("msgId", message.getMessageId()).log("Subscription 2 about to ack");
                consumer2.acknowledge(message);
            }

            log.info("Subscription 1 and 2 moved to end. Now should not backlog");
            waitForMarkDeletePositionToChange(topic1, subName1, c1MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getBacklogSize()).isEqualTo(0);
            assertThat(topicStats.getSubscriptions().get(subName1).getMsgBacklog()).isEqualTo(0);
            assertThat(topicStats.getSubscriptions().get(subName2).getMsgBacklog()).isEqualTo(0);
            assertThat(topicStats.getSubscriptions().get(subName1).getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isNull();

            metrics = prometheusMetricsClient.getMetrics();
            backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("topic", topic1));
            assertThat((long) backlogAgeMetric.value).isEqualTo(-1);

            // producer should create success.
            Producer<byte[]> producer2 = createProducer(client, topic1);
            assertNotNull(producer2);
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void subscriptionBacklogAgeStatsDisabledByDefault() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic-disabled" + UUID.randomUUID();
            final String subName = "c1";

            client.newConsumer().topic(topic1).subscriptionName(subName)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);
            producer.send(new byte[1024]);

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get();
            topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);

            TopicStats topicStats = getTopicStats(topic1);
            assertThat(topicStats.getSubscriptions().get(subName).getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);

            Metrics metrics = prometheusMetricsClient.getMetrics();
            assertThat(metrics.findByNameAndLabels("pulsar_subscription_storage_backlog_age_seconds",
                    Pair.of("topic", topic1), Pair.of("subscription", subName))).isEmpty();
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void subscriptionBacklogAgeSkipsNonDurableReader() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        config.setExposeSubscriptionBacklogAgeInPrometheus(true);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic-reader" + UUID.randomUUID();
            final String subName = "c1";

            client.newConsumer().topic(topic1).subscriptionName(subName)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            client.newReader().topic(topic1).startMessageId(MessageId.earliest).create();
            Producer<byte[]> producer = createProducer(client, topic1);
            producer.send(new byte[1024]);

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get();
            topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);

            TopicStats topicStats = getTopicStats(topic1);
            assertThat(topicStats.getSubscriptions().get(subName).getOldestBacklogMessageAgeSeconds())
                    .isGreaterThanOrEqualTo(0L);

            Map.Entry<String, ? extends SubscriptionStats> readerStats = topicStats.getSubscriptions().entrySet()
                    .stream()
                    .filter(entry -> !entry.getValue().isDurable())
                    .findFirst()
                    .orElseThrow();
            assertThat(readerStats.getValue().getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);

            Metrics metrics = prometheusMetricsClient.getMetrics();
            assertThat(metrics.findByNameAndLabels("pulsar_subscription_storage_backlog_age_seconds",
                    Pair.of("topic", topic1), Pair.of("subscription", readerStats.getKey()))).isEmpty();
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void subscriptionBacklogAgeCacheRemovedAfterSubscriptionDeleteAndRecreate() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        config.setExposeSubscriptionBacklogAgeInPrometheus(true);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic-recreated" + UUID.randomUUID();
            final String subName1 = "c1";
            final String subName2 = "c2";

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            client.newConsumer().topic(topic1).subscriptionName(subName2)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);
            producer.send(new byte[1024]);

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get();
            topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);

            TopicStats topicStats = getTopicStats(topic1);
            assertThat(topicStats.getSubscriptions().get(subName1).getOldestBacklogMessageAgeSeconds())
                    .isGreaterThanOrEqualTo(0L);
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isGreaterThanOrEqualTo(0L);

            consumer1.unsubscribe();
            topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);

            client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            topicRef.updateSubscriptionOldPositionInfo().get(5, SECONDS);

            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getSubscriptions().get(subName1).getMsgBacklog()).isEqualTo(0);
            assertThat(topicStats.getSubscriptions().get(subName1).getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isGreaterThanOrEqualTo(0L);
        }
    }

    @SuppressWarnings("deprecation")

    @Test
    public void backlogsStatsPreciseWithNoBacklog() throws PulsarAdminException,
            PulsarClientException, InterruptedException {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        config.setExposePreciseBacklogInPrometheus(true);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());
        final int timeLimitSeconds = 2;
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitTime(timeLimitSeconds)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                message_age);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .maxBackoffInterval(5, SECONDS)
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "c1";
            final int numMsgs = 4;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                MessageId send = producer.send(content);
                System.out.println(i + ":msg:" + MILLISECONDS.toSeconds(System.currentTimeMillis()));
            }

            // Move subscription 1 to end
            long lastPublishTime = 0;
            for (int i = 0; i < numMsgs; i++) {
                Message<byte[]> message1 = consumer1.receive();
                consumer1.acknowledge(message1);
                lastPublishTime = message1.getPublishTime();
            }

            // Wait for the acks, and for the messages to be older than the limit, so that a check counting acked
            // messages would show up below. Then a quota check.
            long publishTime = lastPublishTime;
            Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
                assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0);
                assertTrue(System.currentTimeMillis() - publishTime > SECONDS.toMillis(timeLimitSeconds));
            });
            admin.brokers().backlogQuotaCheck();

            Metrics metrics = prometheusMetricsClient.getMetrics();
            TopicStats topicStats = getTopicStats(topic1);

            assertThat(topicStats.getBacklogQuotaLimitTime()).isEqualTo(timeLimitSeconds);
            assertThat(topicStats.getBacklogSize()).isEqualTo(0);
            assertThat(topicStats.getSubscriptions().get(subName1).getMsgBacklog()).isEqualTo(0);
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isNull();

            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("topic", topic1));
            assertThat((long) backlogAgeMetric.value).isEqualTo(-1);

            // producer should create success.
            Producer<byte[]> producer2 = createProducer(client, topic1);
            assertNotNull(producer2);
        }
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
        config.setExposePreciseBacklogInPrometheus(false);
    }
    @SuppressWarnings("deprecation")

    @Test
    public void backlogsAgeMetricsPreciseWithoutBacklogQuota() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());

        BackdatingClock clientClock = new BackdatingClock();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).clock(clientClock).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "c1";
            final String subName2 = "c2";
            final int numMsgs = 4;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                // Publish times 3 s apart, so that an age taken from a wrong message shows up in the checks
                clientClock.setOffset(Duration.ofSeconds(3L * (numMsgs - 1 - i)));
                producer.send(content);
            }

            String c1MarkDeletePositionBefore =
                    admin.topics().getInternalStats(topic1).cursors.get(subName1).markDeletePosition;

            // Move subscription 1, one message, such that subscription 2 is the oldest
            //  S2  S1
            //  0   1
            Message<byte[]> oldestMessage = consumer1.receive();
            consumer1.acknowledge(oldestMessage);
            log.info("Subscription 1 moved 1 message. Now subscription 2 is the oldest. Oldest message:"
                    + oldestMessage.getMessageId());

            c1MarkDeletePositionBefore = waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            Awaitility.await().pollDelay(Duration.ZERO).pollInterval(250, MILLISECONDS)
                    .atMost(TIME_TO_CHECK_BACKLOG_QUOTA * 3, SECONDS).untilAsserted(() -> {
                        TopicStats latestStats = getTopicStats(topic1);
                        long expectedAgeSeconds =
                                MILLISECONDS.toSeconds(System.currentTimeMillis() - oldestMessage.getPublishTime());
                        assertThat(latestStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
                        assertThat(latestStats.getOldestBacklogMessageAgeSeconds())
                                .isCloseTo(expectedAgeSeconds, within(1L));
                    });

            Metrics metrics = prometheusMetricsClient.getMetrics();
            TopicStats topicStats = getTopicStats(topic1);

            long expectedMessageAgeSeconds =
                    MILLISECONDS.toSeconds(System.currentTimeMillis() - oldestMessage.getPublishTime());
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedMessageAgeSeconds, within(1L));

            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("topic", topic1));
            assertThat((long) backlogAgeMetric.value).isCloseTo(expectedMessageAgeSeconds, within(2L));
        }
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
    }
    @SuppressWarnings("deprecation")

    @Test
    public void backlogsAgeMetricsNoPreciseWithoutBacklogQuota() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "c1";
            final int numMsgs = 7;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            // 1. Send messages
            // The manager ledger max entries is 5, so we can send 7 messages to make sure we have multiple ledgers
            // When send msg 4, the ledger closed.
            // Second:     0  1  2  3  4     5   6
            // msg idx:   [0  1  2  3  4]   [5   6]
            for (int i = 0; i < numMsgs; i++) {
                if (i > 0) {
                    Thread.sleep(1000);
                }
                MessageId send = producer.send(content);
            }

            // 2. Receive msg-0 and ack it.
            String c1MarkDeletePositionBefore =
                    admin.topics().getInternalStats(topic1).cursors.get(subName1).markDeletePosition;
            Message<byte[]> oldestMessage = consumer1.receive();
            consumer1.acknowledge(oldestMessage);
            c1MarkDeletePositionBefore = waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            log.info().attr("msgId", oldestMessage.getMessageId()).log("Moved subscription 1, by 1 message");

            // 3. Expected the oldestBacklogMessageAgeSeconds is based on the close time of the first ledger, which
            // holds the mark-delete position. The broker computes the age when it serves each request, and the first
            // metrics scrape pays for RestAssured's startup, which can take seconds: bound the age by each request's
            // start and end.
            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get();
            long ledgerCloseTime = topicRef.getManagedLedger().getLedgersInfo()
                    .get(((MessageIdImpl) oldestMessage.getMessageId()).getLedgerId()).getTimestamp();
            topicRef.updateOldPositionInfo();
            long requestStart = System.currentTimeMillis();
            TopicStats topicStats = getTopicStats(topic1);
            long requestEnd = System.currentTimeMillis();
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isBetween(
                    MILLISECONDS.toSeconds(requestStart - ledgerCloseTime),
                    MILLISECONDS.toSeconds(requestEnd - ledgerCloseTime));
            requestStart = System.currentTimeMillis();
            Metrics metrics = prometheusMetricsClient.getMetrics();
            requestEnd = System.currentTimeMillis();
            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.tags).containsExactly(
                    entry("cluster", CLUSTER_NAME),
                    entry("namespace", namespace),
                    entry("topic", topic1));
            assertThat((long) backlogAgeMetric.value).isBetween(
                    MILLISECONDS.toSeconds(requestStart - ledgerCloseTime),
                    MILLISECONDS.toSeconds(requestEnd - ledgerCloseTime));

            // 4. Move consumer to `end - 1`, then OldestBacklogMessageAgeSeconds should be `-1`, because the
            // second ledger is not closed yet.
            for (int i = 1; i < numMsgs - 1; i++) {
                Message<byte[]> msg = consumer1.receive();
                consumer1.acknowledge(msg);
            }
            waitForMarkDeletePositionToChange(topic1, subName1, c1MarkDeletePositionBefore);
            ManagedCursorContainer cursors = (ManagedCursorContainer) topicRef.getManagedLedger().getCursors();
            ManagedCursor subCursor = cursors.get(subName1);
            Awaitility.await().pollInterval(100, MILLISECONDS).atMost(5, SECONDS).until(
                    () -> subCursor.getMarkDeletedPosition().equals(subCursor.getPersistentMarkDeletedPosition()));
            topicRef.updateOldPositionInfo();
            topicStats = getTopicStats(topic1, true);
            assertThat(topicStats.getSubscriptions().get(subName1).getMsgBacklog())
                    .isEqualTo(1L);
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds())
                    .isEqualTo(-1L);
        }
    }

    private long getReadEntries(String topic1) {
        return ((PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get())
                .getManagedLedger().getStats().getEntriesReadTotalCount();
    }
    @SuppressWarnings("deprecation")

    @Test
    public void backlogsStatsNotPrecise() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
        config.setExposeSubscriptionBacklogAgeInPrometheus(true);
        config.setManagedLedgerMaxEntriesPerLedger(6);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());
        final int sizeLimitBytes = 15 * 1024 * 1024;
        final int timeLimitSeconds = 123;
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitSize(sizeLimitBytes)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                destination_storage);
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitTime(timeLimitSeconds)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                message_age);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "brandNewC1";
            final String subName2 = "brandNewC2";
            final int numMsgs = 5;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
            Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                Thread.sleep(500);
                producer.send(content);
            }

            String c1MarkDeletePositionBefore =
                    admin.topics().getInternalStats(topic1).cursors.get(subName1).markDeletePosition;

            consumer1.acknowledge(consumer1.receive());
            log.info("Moved subscription 1, by 1 message");
            c1MarkDeletePositionBefore = waitForMarkDeletePositionToChange(topic1, subName1,
                    c1MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);

            TopicStats topicStats = getTopicStats(topic1);

            // We have only one ledger, and it is not closed yet, so we can't tell the age until it is closed
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isNull();

            Metrics metrics = prometheusMetricsClient.getMetrics();
            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.value).isEqualTo(-1);

            unloadAndLoadTopic(topic1, producer);
            long unloadTime = System.currentTimeMillis();

            Awaitility.await().pollDelay(Duration.ZERO).pollInterval(250, MILLISECONDS)
                    .atMost(TIME_TO_CHECK_BACKLOG_QUOTA * 3, SECONDS).untilAsserted(() -> {
                        TopicStats latestStats = getTopicStats(topic1);
                        long expectedAgeSeconds = MILLISECONDS.toSeconds(System.currentTimeMillis() - unloadTime);
                        assertThat(latestStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
                        assertThat(latestStats.getOldestBacklogMessageAgeSeconds())
                                .isCloseTo(expectedAgeSeconds, within(1L));
                    });
            refreshSubscriptionBacklogAge(topic1);

            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
            // age is measured against the ledger closing time
            long expectedAge = MILLISECONDS.toSeconds(System.currentTimeMillis() - unloadTime);
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isCloseTo(expectedAge, within(1L));
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedAge, within(1L));

            String c2MarkDeletePositionBefore =
                    admin.topics().getInternalStats(topic1).cursors.get(subName2).markDeletePosition;
            Message<byte[]> message;
            for (int i = 0; i < numMsgs - 1; i++) {
                consumer1.acknowledge(consumer1.receive());
                message = consumer2.receive();
                consumer2.acknowledge(message);
            }
            // At this point subscription 2 is the oldest

            waitForMarkDeletePositionToChange(topic1, subName1, c1MarkDeletePositionBefore);
            waitForMarkDeletePositionToChange(topic1, subName2, c2MarkDeletePositionBefore);
            refreshOldestPositionInfo(topic1);
            refreshSubscriptionBacklogAge(topic1);

            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName2);
            expectedAge = MILLISECONDS.toSeconds(System.currentTimeMillis() - unloadTime);
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isCloseTo(expectedAge, within(1L));
            assertThat(topicStats.getSubscriptions().get(subName2).getOldestBacklogMessageAgeSeconds())
                    .isCloseTo(expectedAge, within(1L));

            // Unsubscribe consume1 and consumer2
            consumer1.unsubscribe();
            consumer2.unsubscribe();
            refreshOldestPositionInfo(topic1);
            topicStats = getTopicStats(topic1);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isNull();
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);

            config.setManagedLedgerMaxEntriesPerLedger(MAX_ENTRIES_PER_LEDGER);
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void backlogsStatsNotPreciseWithNoBacklog() throws PulsarAdminException,
            PulsarClientException, InterruptedException {
        config.setPreciseTimeBasedBacklogQuotaCheck(false);
        config.setExposePreciseBacklogInPrometheus(false);
        config.setManagedLedgerMaxEntriesPerLedger(6);
        final String namespace = "prop/ns-quota";
        assertEquals(admin.namespaces().getBacklogQuotaMap(namespace), new HashMap<>());
        final int timeLimitSeconds = 2;
        admin.namespaces().setBacklogQuota(
                namespace,
                BacklogQuota.builder()
                        .limitTime(timeLimitSeconds)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(),
                message_age);

        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .maxBackoffInterval(3, SECONDS)
                .statsInterval(0, SECONDS).build()) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();

            final String subName1 = "brandNewC1";
            final int numMsgs = 5;

            Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1)
                    .acknowledgmentGroupTime(0, SECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
            Producer<byte[]> producer = createProducer(client, topic1);

            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                producer.send(content);
            }

            log.info("Moved subscription 1 to end");
            for (int i = 0; i < numMsgs; i++) {
                consumer1.acknowledge(consumer1.receive());
            }

            // A quota check once the acks are in. The messages' age doesn't matter: without precise checks, an age
            // comes from a closed ledger, and they are all in the open one.
            Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() ->
                    assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0));
            admin.brokers().backlogQuotaCheck();

            // backlog and backlogAceSeconds should be 0
            TopicStats topicStats = getTopicStats(topic1, false);
            Metrics metrics = prometheusMetricsClient.getMetrics();
            assertEquals(topicStats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
            assertThat(topicStats.getOldestBacklogMessageSubscriptionName()).isNull();
            assertThat(topicStats.getOldestBacklogMessageAgeSeconds()).isEqualTo(-1);
            Metric backlogAgeMetric =
                    metrics.findSingleMetricByNameAndLabels("pulsar_storage_backlog_age_seconds",
                            Pair.of("topic", topic1));
            assertThat(backlogAgeMetric.value).isEqualTo(-1);

            // producer should create success.
            Producer<byte[]> producer2 = createProducer(client, topic1);
            assertNotNull(producer2);

            config.setManagedLedgerMaxEntriesPerLedger(MAX_ENTRIES_PER_LEDGER);
        }
    }

    @SuppressWarnings("unchecked")
    private void unloadAndLoadTopic(String topic, Producer producer) throws PulsarAdminException,
            PulsarClientException {
        admin.topics().unload(topic);
        // This will load the topic
        producer.send("Bla".getBytes());
        Awaitility.await().pollInterval(100, MILLISECONDS).atMost(5, SECONDS)
                .until(() -> admin.topics().getInternalStats(topic).numberOfEntries > 0);
    }

    private void refreshOldestPositionInfo(String topic) throws Exception {
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        // Wait for the target topic's update, then exercise the unchanged-position cache on a second update.
        topicRef.updateOldPositionInfo().get(5, SECONDS);
        topicRef.updateOldPositionInfo().get(5, SECONDS);
    }

    /**
     * Run quota checks until one disconnects the producer, which can't reconnect while the quota is exceeded.
     */
    private void waitForQuotaCheckToDisconnect(Producer<?> producer) {
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertFalse(producer.isConnected());
        });
    }

    private void waitForQuotaToAllowProducer(String topic, String subscription) {
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        Awaitility.await().pollInterval(100, MILLISECONDS).atMost(10, SECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertEquals(getTopicStats(topic).getSubscriptions().get(subscription).getMsgBacklog(), 0);
            // A lagging deduplication cursor must not keep producer creation blocked by the size quota.
            assertFalse(topicRef.isSizeBacklogExceeded());
        });
    }

    /**
     * @return The new mark delete position
     */
    private String waitForMarkDeletePositionToChange(String topic,
                                                     String subscriptionName,
                                                     String previousMarkDeletePosition) {
        return waitForMarkDeletePositionToChange(topic, subscriptionName, previousMarkDeletePosition,
                Duration.ZERO, Duration.ofMillis(100));
    }

    private String waitForMarkDeletePositionToChange(String topic,
                                                     String subscriptionName,
                                                     String previousMarkDeletePosition,
                                                     Duration pollDelay,
                                                     Duration pollInterval) {
        return Awaitility.await().pollDelay(pollDelay).pollInterval(pollInterval).atMost(5, SECONDS).until(
            () -> admin.topics().getInternalStats(topic).cursors.get(subscriptionName).markDeletePosition,
            markDeletePosition -> markDeletePosition != null && !markDeletePosition.equals(previousMarkDeletePosition));
    }

    /**
     * Time based backlog quota won't affect reader since broker doesn't keep track of consuming position for reader
     * and can't do message age check against the quota.
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testTriggerBacklogTimeQuotaWithReader() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build());
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();) {
            final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();
            final int numMsgs = 9;
            Reader<byte[]> reader = client.newReader().topic(topic1).receiverQueueSize(1)
                    .startMessageId(MessageId.latest).create();
            Producer<byte[]> producer = createProducer(client, topic1);
            byte[] content = new byte[1024];
            for (int i = 0; i < numMsgs; i++) {
                content[0] = (byte) (content[0] + 1);
                producer.send(content);
            }
            Thread.sleep(TIME_TO_CHECK_BACKLOG_QUOTA * 1000);
            admin.brokers().backlogQuotaCheck();
            rolloverStats();
            TopicStats stats = getTopicStats(topic1);
            // overall backlogSize should be zero because we only have readers
            assertEquals(stats.getBacklogSize(), 0, "backlog size is [" + stats.getBacklogSize() + "]");
            // non-durable mes should still
            assertEquals(stats.getSubscriptions().size(), 1);
            long nonDurableSubscriptionBacklog = stats.getSubscriptions().values().iterator().next().getMsgBacklog();
            // non-durable subscription won't trigger the check for time based backlog quota
            // and cause back pressure action to be token. Since broker don't keep track consuming position for reader.
            assertEquals(nonDurableSubscriptionBacklog, numMsgs,
                    "non-durable subscription backlog is [" + nonDurableSubscriptionBacklog + "]");

            Awaitility.await()
                    .pollDelay(Duration.ofSeconds(TIME_TO_CHECK_BACKLOG_QUOTA))
                    .pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                // make sure ledgers are trimmed
                PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic1, false);

                // check that there are 2 ledgers
                assertEquals(internalStats.ledgers.size(), 2);
            });

            try {
                // try to send over backlog quota and make sure it fails
                for (int i = 0; i < numMsgs; i++) {
                    content[0] = (byte) (content[0] + 1);
                    producer.send(content);
                }
            } catch (PulsarClientException ce) {
                fail("Should not have gotten exception: " + ce.getMessage());
            }

            // check reader can still read without error
            assertReaderCanReadAfterBacklogCheck(producer, reader);
            producer.close();
            reader.close();
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConsumerBacklogEvictionSizeQuota() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        var backlogSizeLimit = 10 * 1024;
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();

        final String topic1 = BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic2");
        final String subName1 = "c1";
        final String subName2 = "c2";
        final int numMsgs = 20;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        // Set the quota only once the whole backlog is written. Otherwise a periodic quota check that runs during
        // the loop evicts, and the remaining messages push the backlog over the limit again for a second eviction.
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(backlogSizeLimit)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());

        // If the quota hasn't reached the topic yet when this check runs, the next periodic check evicts.
        admin.brokers().backlogQuotaCheck();
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            assertTrue(getTopicStats(topic1).getBacklogSize() < backlogSizeLimit);
            assertThat(evictionCountMetric("prop/ns-quota", topic1, "size")).isEqualTo(1);
        });
        rolloverStats();

        TopicStats stats = getTopicStats(topic1);
        assertTrue(stats.getBacklogSize() < 10 * 1024, "Storage size is [" + stats.getStorageSize() + "]");
        assertThat(evictionCountMetric("prop/ns-quota", topic1, "size")).isEqualTo(1);
        assertThat(evictionCountMetric("size")).isEqualTo(1);

        var attributes = Attributes.builder()
                .put(OpenTelemetryAttributes.PULSAR_DOMAIN, "persistent")
                .put(OpenTelemetryAttributes.PULSAR_TENANT, "prop")
                .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, "prop/ns-quota")
                .put(OpenTelemetryAttributes.PULSAR_TOPIC, topic1)
                .build();
        var metrics = openTelemetryMetricReader.collectAllMetrics();
        assertMetricLongSumValue(metrics, OpenTelemetryTopicStats.BACKLOG_QUOTA_LIMIT_SIZE, attributes,
                backlogSizeLimit);
        assertMetricLongSumValue(metrics, OpenTelemetryTopicStats.BACKLOG_EVICTION_COUNTER, Attributes.builder()
                        .putAll(attributes)
                        .put(OpenTelemetryAttributes.PULSAR_BACKLOG_QUOTA_TYPE, "size")
                        .build(),
                1);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConsumerBacklogEvictionTimeQuotaPrecise() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();

        final String topic1 = "persistent://prop/ns-quota/topic3" + UUID.randomUUID();
        final String subName1 = "c1";
        final String subName2 = "c2";
        final int numMsgs = 9;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 9);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 9);

        // The first check of the backlog monitor task after the messages are older than the limit evicts them. No
        // check is triggered here: the eviction completes asynchronously, and another check before that would count
        // a second eviction.
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            TopicStats latestStats = getTopicStats(topic1);
            assertEquals(latestStats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
            assertEquals(latestStats.getSubscriptions().get(subName2).getMsgBacklog(), 0);
        });
        rolloverStats();

        stats = getTopicStats(topic1);
        // All messages for both subscription should be cleaned up from backlog by backlog monitor task.
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 0);
        assertThat(evictionCountMetric("prop/ns-quota", topic1, "time")).isEqualTo(1);
        assertThat(evictionCountMetric("time")).isEqualTo(1);
    }

    @Test(timeOut = 60000)
    public void testConsumerBacklogEvictionTimeQuotaPreciseAfterOldestLedgerLost() throws Exception {
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        config.setExposeSubscriptionBacklogAgeInPrometheus(true);
        config.setAutoSkipNonRecoverableData(true);
        // The ledgers of this test close now, while their messages claim to be hours old. The search for expired
        // messages must not use the close time of a ledger to limit which ledgers it reads.
        config.setManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis(-1);
        final String topic = BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/lost-ledger");
        final String subName = "c1";
        admin.topics().createNonPartitionedTopic(topic);
        // No consumer is connected: its reads would skip the lost ledger
        admin.topics().createSubscription(topic, subName, MessageId.earliest);
        BackdatingClock clientClock = new BackdatingClock();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).clock(clientClock).build()) {
            Producer<byte[]> producer = createProducer(client, topic);
            // the messages of the first ledger are two hours old, and those of the second one an hour
            clientClock.setOffset(Duration.ofHours(2));
            MessageIdAdv lost = null;
            for (int i = 0; i < MAX_ENTRIES_PER_LEDGER; i++) {
                lost = (MessageIdAdv) producer.send(new byte[1024]);
            }
            clientClock.setOffset(Duration.ofHours(1));
            MessageIdAdv remaining = (MessageIdAdv) producer.send(new byte[1024]);
            assertThat(remaining.getLedgerId()).isNotEqualTo(lost.getLedgerId());
            producer.close();
            admin.topics().unload(topic);
            pulsar.getBookKeeperClient().deleteLedger(lost.getLedgerId());
        }

        // The age is the one of the first message that can be read
        assertEquals(getTopicStats(topic).getSubscriptions().get(subName).getMsgBacklog(), MAX_ENTRIES_PER_LEDGER + 1);
        refreshOldestPositionInfo(topic);
        refreshSubscriptionBacklogAge(topic);
        TopicStats stats = getTopicStats(topic);
        long expectedAgeSeconds = Duration.ofHours(1).toSeconds();
        assertThat(stats.getOldestBacklogMessageAgeSeconds()).isCloseTo(expectedAgeSeconds, within(30L));
        assertThat(stats.getOldestBacklogMessageSubscriptionName()).isEqualTo(subName);
        assertThat(stats.getSubscriptions().get(subName).getOldestBacklogMessageAgeSeconds())
                .isCloseTo(expectedAgeSeconds, within(30L));

        // It exceeds the quota, so that the backlog is evicted
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime((int) Duration.ofMinutes(30).toSeconds())
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertEquals(getTopicStats(topic).getSubscriptions().get(subName).getMsgBacklog(), 0);
        });
    }

    @SuppressWarnings("SameParameterValue")
    private long evictionCountMetric(String namespace, String topic, String quotaType) {
        Metrics metrics = prometheusMetricsClient.getMetrics();
        Metric topicEvictionsTotal = metrics.findSingleMetricByNameAndLabels(
                "pulsar_storage_backlog_quota_exceeded_evictions_total",
                Pair.of("topic", topic),
                Pair.of("quota_type",  quotaType),
                Pair.of("namespace", namespace),
                Pair.of("cluster", CLUSTER_NAME));
        return (long) topicEvictionsTotal.value;
    }

    private long evictionCountMetric(String quotaType) {
        Metrics metrics = prometheusMetricsClient.getMetrics();
        Metric topicEvictionsTotal = metrics.findSingleMetricByNameAndLabels(
                "pulsar_broker_storage_backlog_quota_exceeded_evictions_total",
                Pair.of("quota_type",  quotaType),
                Pair.of("cluster", CLUSTER_NAME));
        return (long) topicEvictionsTotal.value;
    }


    @SuppressWarnings("deprecation")
    @Test(timeOut = 60000)
    public void testConsumerBacklogEvictionTimeQuota() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        var backlogTimeLimit = TIME_TO_CHECK_BACKLOG_QUOTA;
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();

        final String topic1 = BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic3");
        final String subName1 = "c1";
        final String subName2 = "c2";
        final int numMsgs = 14;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 14);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 14);

        PersistentTopic topic1Reference = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic1).get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) topic1Reference.getManagedLedger();
        Position slowConsumerReadPos = ml.getSlowestConsumer().getReadPosition();

        // Set the quota only once both full ledgers are older than the limit, so that one check evicts both. They are
        // closed at different times: with the quota set before, a check that comes between the times they reach the
        // limit evicts one of them, and the next check the other one, which counts two evictions.
        Awaitility.await().pollInterval(100, MILLISECONDS).until(() -> {
            List<LedgerInfo> closedLedgers = ml.getLedgersInfoAsList().stream()
                    .filter(ledger -> ledger.getTimestamp() > 0)
                    .toList();
            return closedLedgers.size() == 2 && closedLedgers.stream().allMatch(ledger ->
                    System.currentTimeMillis() - ledger.getTimestamp() > SECONDS.toMillis(backlogTimeLimit));
        });

        // A check sets the backlog age. The eviction leaves it, but the next check resets it, as the oldest
        // message is then in the open ledger: check it before the eviction.
        admin.brokers().backlogQuotaCheck();
        var attributes = Attributes.builder()
                .put(OpenTelemetryAttributes.PULSAR_DOMAIN, "persistent")
                .put(OpenTelemetryAttributes.PULSAR_TENANT, "prop")
                .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, "prop/ns-quota")
                .put(OpenTelemetryAttributes.PULSAR_TOPIC, topic1)
                .build();
        assertMetricLongGaugeValue(openTelemetryMetricReader.collectAllMetrics(),
                OpenTelemetryTopicStats.BACKLOG_QUOTA_AGE, attributes,
                value -> assertThat(value).isGreaterThanOrEqualTo(backlogTimeLimit));

        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(backlogTimeLimit)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        rolloverStats();

        // Messages on first 2 ledgers should be expired, backlog is number of
        // message in current ledger.
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            TopicStats stats2 = getTopicStats(topic1);
            assertEquals(stats2.getSubscriptions().get(subName1).getMsgBacklog(), ml.getCurrentLedgerEntries());
            assertEquals(stats2.getSubscriptions().get(subName2).getMsgBacklog(), ml.getCurrentLedgerEntries());
        });

        assertEquals(ml.getSlowestConsumer().getReadPosition(), slowConsumerReadPos);

        var metrics = openTelemetryMetricReader.collectAllMetrics();
        assertMetricLongGaugeValue(metrics, OpenTelemetryTopicStats.BACKLOG_QUOTA_LIMIT_TIME, attributes,
                backlogTimeLimit);
        assertMetricLongSumValue(metrics, OpenTelemetryTopicStats.BACKLOG_EVICTION_COUNTER, Attributes.builder()
                        .putAll(attributes)
                        .put(OpenTelemetryAttributes.PULSAR_BACKLOG_QUOTA_TYPE, "time")
                        .build(),
                1);
    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 60000)
    public void testConsumerBacklogEvictionTimeQuotaWithPartEviction() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(5) // set limit time as 5 seconds
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();

        final String topic1 = "persistent://prop/ns-quota/topic3" + UUID.randomUUID();
        final String subName1 = "c1";
        final String subName2 = "c2";
        int numMsgs = 5;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 5);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 5);

        // Sleep 5000 mills for first 5 messages.
        Thread.sleep(5000L);
        numMsgs = 9;
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        // The ledger of the first 5 messages is now older than the limit, while the others are not.
        rolloverStats();

        // The first 5 messages should be expired due to limit time is 5 seconds, and the last 9 message should not.
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            TopicStats stats2 = getTopicStats(topic1);
            assertEquals(stats2.getSubscriptions().get(subName1).getMsgBacklog(), 9);
            assertEquals(stats2.getSubscriptions().get(subName2).getMsgBacklog(), 9);
        });
    }


    @SuppressWarnings("deprecation")
    @Test
    public void testConsumerBacklogEvictionTimeQuotaWithEmptyLedger() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();

        final String topic = "persistent://prop/ns-quota/topic4" + UUID.randomUUID();
        final String subName = "c1";

        Consumer<byte[]> consumer = client.newConsumer().topic(topic).subscriptionName(subName).subscribe();
        Producer<byte[]> producer = createProducer(client, topic);
        producer.send(new byte[1024]);
        consumer.receive();

        admin.topics().unload(topic);

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic);
            assertEquals(internalStats.ledgers.size(), 2);
            assertEquals(internalStats.ledgers.get(1).entries, 0);
        });

        TopicStats stats = getTopicStats(topic);
        assertEquals(stats.getSubscriptions().get(subName).getMsgBacklog(), 1);

        rolloverStats();

        // A quota check evicts the message once it is older than the limit.
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            // Moving the cursor to nextLedgerId:-1 allows the consumed ledger to be trimmed.
            PersistentTopicInternalStats latestInternalStats = admin.topics().getInternalStats(topic);
            assertEquals(latestInternalStats.ledgers.size(), 1);
            assertEquals(latestInternalStats.ledgers.get(0).entries, 0);
            TopicStats latestStats = getTopicStats(topic);
            assertEquals(latestStats.getSubscriptions().get(subName).getMsgBacklog(), 0);
        });
    }

    @Test
    public void testConsumerBacklogEvictionWithAckSizeQuota() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).build();

        final String topic1 = "persistent://prop/ns-quota/topic11" + UUID.randomUUID();
        final String subName1 = "c11";
        final String subName2 = "c21";
        final int numMsgs = 20;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            // only one consumer acknowledges the message
            consumer1.acknowledge(consumer1.receive());
            consumer2.receive();
        }

        admin.brokers().backlogQuotaCheck();
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            TopicStats latestStats = getTopicStats(topic1);
            assertEquals(latestStats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
            assertTrue(latestStats.getBacklogSize() <= 10 * 1024);
        });
        rolloverStats();

        TopicStats stats = getTopicStats(topic1);
        assertTrue(stats.getBacklogSize() <= 10 * 1024, "Storage size is [" + stats.getStorageSize() + "]");
    }

    @Test
    public void testConsumerBacklogEvictionWithAckTimeQuotaPrecise() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).build();

        final String topic1 = "persistent://prop/ns-quota/topic12" + UUID.randomUUID();
        final String subName1 = "c11";
        final String subName2 = "c21";
        final int numMsgs = 9;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];

        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 9);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 9);

        consumer1.redeliverUnacknowledgedMessages();
        for (int i = 0; i < numMsgs; i++) {
            // only one consumer acknowledges the message
            consumer1.acknowledge(consumer1.receive());
        }

        // The messages are not older than the limit yet, so nothing is evicted before these checks
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() ->
                assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0));
        rolloverStats();
        stats = getTopicStats(topic1);
        // sub1 has empty backlog as it acked all messages
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 9);

        // A quota check evicts sub2's backlog once the messages are older than the limit
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertEquals(getTopicStats(topic1).getSubscriptions().get(subName2).getMsgBacklog(), 0);
        });
        rolloverStats();

        stats = getTopicStats(topic1);
        // sub2 has empty backlog because it's backlog get cleaned up by backlog quota monitor task
        assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 0);
    }

    private Producer<byte[]> createProducer(PulsarClient client, String topic)
            throws PulsarClientException {
        return client.newProducer()
                .enableBatching(false)
                .sendTimeout(2, SECONDS)
                .topic(topic)
                .create();
    }

    @Test
    public void testConsumerBacklogEvictionWithAckTimeQuota() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).build();

        final String topic1 = "persistent://prop/ns-quota/topic12" + UUID.randomUUID();
        final String subName1 = "c11";
        final String subName2 = "c21";
        final int numMsgs = 14;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];

        List<Message<byte[]>> messagesToAcknowledge = new ArrayList<>();

        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            messagesToAcknowledge.add(consumer1.receive());
            consumer2.receive();
        }

        {
            TopicStats stats = getTopicStats(topic1);
            assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 14);
            assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 14);
        }

        for (int i = 0; i < numMsgs; i++) {
            // pause before acknowledging the 11. message so that 2 first ledgers (5 msgs/ledger) will expire before the
            // last ledger
            if (i == 10) {
                Thread.sleep(TIME_TO_CHECK_BACKLOG_QUOTA * 1000L);
            }
            // only one consumer acknowledges the message
            consumer1.acknowledge(messagesToAcknowledge.get(i));
        }

        Awaitility.await()
                .pollInterval(100, MILLISECONDS)
                .untilAsserted(() -> {
                    rolloverStats();
                    TopicStats stats = getTopicStats(topic1);
                    // sub1 has empty backlog as it acked all messages
                    assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
                    assertEquals(stats.getSubscriptions().get(subName2).getMsgBacklog(), 14);
                });

        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(2 * TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);

        // A quota check evicts the first 2 ledgers once they are older than the limit
        Awaitility.await()
                .pollInterval(100, MILLISECONDS)
                .atMost(Duration.ofSeconds(4 * TIME_TO_CHECK_BACKLOG_QUOTA))
                .untilAsserted(() -> {
                    admin.brokers().backlogQuotaCheck();
                    // Messages on first 2 ledgers should be expired, backlog is number of
                    // message in current ledger which should be 4.
                    long msgBacklog =
                            getTopicStats(topic1)
                                    .getSubscriptions().get(subName2).getMsgBacklog();
                    assertEquals(msgBacklog, 4, 1);
                });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConcurrentAckAndEviction() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());

        final String topic1 = "persistent://prop/ns-quota/topic12" + UUID.randomUUID();
        final String subName1 = "c12";
        final String subName2 = "c22";
        final int numMsgs = 20;

        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch counter = new CountDownLatch(2);
        final AtomicBoolean gotException = new AtomicBoolean(false);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();
        @Cleanup
        PulsarClient client2 = PulsarClient.builder().serviceUrl(adminUrl.toString()).statsInterval(0, SECONDS)
                .build();
        Consumer<byte[]> consumer1 = client2.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client2.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();

        Thread producerThread = new Thread(() -> {
            try {
                barrier.await();
                Producer<byte[]> producer = createProducer(client, topic1);
                byte[] content = new byte[1024];
                for (int i = 0; i < numMsgs; i++) {
                    producer.send(content);
                }
                producer.close();
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread consumerThread = new Thread(() -> {
            try {
                barrier.await();
                for (int i = 0; i < numMsgs; i++) {
                    // only one consumer acknowledges the message
                    consumer1.acknowledge(consumer1.receive());
                    consumer2.receive();
                }
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        producerThread.start();
        consumerThread.start();

        // test hangs without timeout since there is nothing to consume due to eviction
        counter.await(20, SECONDS);
        assertFalse(gotException.get());
        // A quota check evicts what the backlog has over the limit
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertTrue(getTopicStats(topic1).getBacklogSize() <= 10 * 1024);
        });
        rolloverStats();

        TopicStats stats = getTopicStats(topic1);
        assertTrue(stats.getBacklogSize() <= 10 * 1024, "Storage size is [" + stats.getStorageSize() + "]");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testNoEviction() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());

        final String topic1 = "persistent://prop/ns-quota/topic13" + UUID.randomUUID();
        final String subName1 = "c13";
        final String subName2 = "c23";
        final int numMsgs = 10;

        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch counter = new CountDownLatch(2);
        final AtomicBoolean gotException = new AtomicBoolean(false);
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();

        final Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        final Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        @Cleanup
        final PulsarClient client2 = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();

        Thread producerThread = new Thread(() -> {
            try {
                barrier.await();
                Producer<byte[]> producer = createProducer(client2, topic1);
                byte[] content = new byte[1024];
                for (int i = 0; i < numMsgs; i++) {
                    producer.send(content);
                }
                producer.close();
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread consumerThread = new Thread(() -> {
            try {
                barrier.await();
                for (int i = 0; i < numMsgs; i++) {
                    consumer1.acknowledge(consumer1.receive());
                    consumer2.acknowledge(consumer2.receive());
                }
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        producerThread.start();
        consumerThread.start();
        counter.await();
        assertFalse(gotException.get());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testEvictionMulti() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/ns-quota"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(15 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());

        final String topic1 = "persistent://prop/ns-quota/topic14" + UUID.randomUUID();
        final String subName1 = "c14";
        final String subName2 = "c24";
        final int numMsgs = 10;

        final CyclicBarrier barrier = new CyclicBarrier(4);
        final CountDownLatch counter = new CountDownLatch(4);
        final AtomicBoolean gotException = new AtomicBoolean(false);
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();

        final Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        final Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        @Cleanup
        final PulsarClient client3 = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        @Cleanup
        final PulsarClient client2 = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();

        Thread producerThread1 = new Thread(() -> {
            try {
                barrier.await();
                Producer<byte[]> producer = createProducer(client2, topic1);
                byte[] content = new byte[1024];
                for (int i = 0; i < numMsgs; i++) {
                    producer.send(content);
                }
                producer.close();
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread producerThread2 = new Thread(() -> {
            try {
                barrier.await();
                Producer<byte[]> producer = createProducer(client3, topic1);
                byte[] content = new byte[1024];
                for (int i = 0; i < numMsgs; i++) {
                    producer.send(content);
                }
                producer.close();
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread consumerThread1 = new Thread(() -> {
            try {
                barrier.await();
                for (int i = 0; i < numMsgs * 2; i++) {
                    consumer1.acknowledge(consumer1.receive());
                }
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        Thread consumerThread2 = new Thread(() -> {
            try {
                barrier.await();
                for (int i = 0; i < numMsgs * 2; i++) {
                    consumer2.acknowledge(consumer2.receive());
                }
            } catch (Exception e) {
                gotException.set(true);
            } finally {
                counter.countDown();
            }
        });

        producerThread1.start();
        producerThread2.start();
        consumerThread1.start();
        consumerThread2.start();
        counter.await(20, SECONDS);
        assertFalse(gotException.get());
        // A quota check evicts what the backlog has over the limit
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertTrue(getTopicStats(topic1).getBacklogSize() <= 15 * 1024);
        });
        rolloverStats();

        TopicStats stats = getTopicStats(topic1);
        assertTrue(stats.getBacklogSize() <= 15 * 1024, "Storage size is [" + stats.getStorageSize() + "]");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testAheadProducerOnHold() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_request_hold)
                        .build());
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/hold";
        final String subName1 = "c1hold";
        final int numMsgs = 10;

        Consumer<byte[]> consumer = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();

        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);
        for (int i = 0; i <= numMsgs; i++) {
            try {
                producer.send(content);
                log.info().attr("index", i).log("Sent");
            } catch (PulsarClientException.TimeoutException cte) {
                // producer close may cause a timeout on send
                log.info().attr("index", i).log("Timeout");
            }
        }

        for (int i = 0; i < numMsgs; i++) {
            consumer.receive();
            log.info().attr("index", i).log("Received");
        }

        // A quota check disconnects the producer, which can't reconnect while the backlog is over the limit
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertEquals(getTopicStats(topic1).getPublishers().size(), 0);
        });
        rolloverStats();
        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getPublishers().size(), 0,
                "Number of producers on topic " + topic1 + " are [" + stats.getPublishers().size() + "]");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testAheadProducerOnHoldTimeout() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/holdtimeout";
        final String subName1 = "c1holdtimeout";
        boolean gotException = false;

        client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();

        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);
        for (int i = 0; i < 10; i++) {
            producer.send(content);
        }
        // Set the quota once the backlog is full: a background quota check that runs while the send crossing the
        // quota waits for its ledger to close would disconnect the producer and hold that send until it times out
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_request_hold)
                        .build());

        waitForQuotaCheckToDisconnect(producer);

        try {
            // try to send over backlog quota and make sure it fails
            producer.send(content);
            producer.send(content);
            fail("backlog quota did not exceed");
        } catch (PulsarClientException.TimeoutException te) {
            gotException = true;
        }

        assertTrue(gotException, "timeout did not occur");
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testProducerException() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/except";
        final String subName1 = "c1except";
        boolean gotException = false;

        client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();

        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);
        for (int i = 0; i < 10; i++) {
            producer.send(content);
        }
        // Set the quota once the backlog is full: a background quota check that runs while the send crossing the
        // quota waits for its ledger to close would disconnect the producer and fail that send
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build());

        waitForQuotaCheckToDisconnect(producer);

        try {
            // try to send over backlog quota and make sure it fails
            producer.send(content);
            producer.send(content);
            fail("backlog quota did not exceed");
        } catch (PulsarClientException ce) {
            assertTrue(ce instanceof PulsarClientException.ProducerBlockedQuotaExceededException
                    || ce instanceof PulsarClientException.TimeoutException, ce.getMessage());
            gotException = true;
        }

        assertTrue(gotException, "backlog exceeded exception did not occur");
    }

    @DataProvider(name = "dedupTestSet")
    public static Object[][] dedupTestSet() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    @SuppressWarnings("deprecation")
    @Test(dataProvider = "dedupTestSet")
    public void testProducerExceptionAndThenUnblockSizeQuota(boolean dedupTestSet) throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/exceptandunblock";
        final String subName1 = "c1except";
        boolean gotException = false;

        Consumer<byte[]> consumer = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);

        admin.topicPolicies().setDeduplicationStatus(topic1, dedupTestSet);
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() ->
                assertEquals(getTopicStats(topic1).getDeduplicationStatus(), dedupTestSet ? "Enabled" : "Disabled"));

        for (int i = 0; i < 10; i++) {
            producer.send(content);
        }
        // Set the quota once the backlog is full: a background quota check that runs while the send crossing the
        // quota waits for its ledger to close would disconnect the producer and fail that send
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitSize(10 * 1024)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build());

        Producer<byte[]> blockedProducer = producer;
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            admin.brokers().backlogQuotaCheck();
            assertFalse(blockedProducer.isConnected());
        });

        try {
            // try to send over backlog quota and make sure it fails
            producer.send(content);
            producer.send(content);
            fail("backlog quota did not exceed");
        } catch (PulsarClientException ce) {
            assertTrue(ce instanceof PulsarClientException.ProducerBlockedQuotaExceededException
                    || ce instanceof PulsarClientException.TimeoutException, ce.getMessage());
            gotException = true;
        }

        assertTrue(gotException, "backlog exceeded exception did not occur");
        assertFalse(producer.isConnected());
        // now remove backlog and ensure that producer is unblocked;

        TopicStats stats = getTopicStats(topic1);
        int backlog = (int) stats.getSubscriptions().get(subName1).getMsgBacklog();

        for (int i = 0; i < backlog; i++) {
            Message<?> msg = consumer.receive();
            consumer.acknowledge(msg);
        }
        waitForQuotaToAllowProducer(topic1, subName1);
        // publish should work now
        producer.close();
        producer = createProducer(client, topic1);
        Exception sendException = null;
        gotException = false;
        try {
            for (int i = 0; i < 10; i++) {
                producer.send(content);
                Message<?> msg = consumer.receive();
                consumer.acknowledge(msg);
            }
        } catch (Exception e) {
            gotException = true;
            sendException = e;
        }
        assertFalse(gotException, "unable to publish due to " + sendException);
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() ->
                assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0));
        long lastDisconnectedTimestamp = producer.getLastDisconnectedTimestamp();
        // A deduplication snapshot may still be rate-limited; its cursor must not disconnect this producer.
        admin.brokers().backlogQuotaCheck();

        gotException = false;
        try {
            // try to send over backlog quota and make sure it passes
            producer.send(content);
            producer.send(content);
        } catch (PulsarClientException ce) {
            assertTrue(ce instanceof PulsarClientException.ProducerBlockedQuotaExceededException
                    || ce instanceof PulsarClientException.TimeoutException, ce.getMessage());
            gotException = true;
            sendException = ce;
        }
        assertFalse(gotException, "unable to publish due to " + sendException);
        assertEquals(lastDisconnectedTimestamp, producer.getLastDisconnectedTimestamp());

    }

    @SuppressWarnings("deprecation")
    @Test
    public void testProducerExceptionAndThenUnblockTimeQuotaPrecise() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(), message_age);
        config.setPreciseTimeBasedBacklogQuotaCheck(true);
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/exceptandunblock2";
        final String subName1 = "c1except";
        boolean gotException = false;
        int numMsgs = 9;

        Consumer<byte[]> consumer = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();

        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
        }

        // Once the messages are older than the limit
        waitForQuotaCheckToDisconnect(producer);

        try {
            // try to send over backlog quota and make sure it fails
            producer.send(content);
            fail("backlog quota did not exceed");
        } catch (PulsarClientException ce) {
            assertTrue(ce instanceof PulsarClientException.ProducerBlockedQuotaExceededException
                    || ce instanceof PulsarClientException.TimeoutException, ce.getMessage());
            gotException = true;
        }

        assertTrue(gotException, "backlog exceeded exception did not occur");

        // now remove backlog and ensure that producer is unblocked;
        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), numMsgs);

        for (int i = 0; i < numMsgs; i++) {
            consumer.acknowledge(consumer.receive());
        }

        // The broker checks the quota again when the producer reconnects: it succeeds once the acks are in
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0);
            assertTrue(producer.isConnected());
        });
        rolloverStats();
        stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
        // publish should work now
        Exception sendException = null;
        gotException = false;
        try {
            for (int i = 0; i < 5; i++) {
                producer.send(content);
            }
        } catch (Exception e) {
            gotException = true;
            sendException = e;
        }
        assertFalse(gotException, "unable to publish due to " + sendException);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testProducerExceptionAndThenUnblockTimeQuota() throws Exception {
        assertEquals(admin.namespaces().getBacklogQuotaMap("prop/quotahold"),
                new HashMap<>());
        admin.namespaces().setBacklogQuota("prop/quotahold",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.producer_exception)
                        .build(), message_age);
        @Cleanup
        final PulsarClient client = PulsarClient.builder().serviceUrl(adminUrl.toString())
                .statsInterval(0, SECONDS).build();
        final String topic1 = "persistent://prop/quotahold/exceptandunblock2";
        final String subName1 = "c1except";
        boolean gotException = false;
        int numMsgs = 14;

        Consumer<byte[]> consumer = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();

        byte[] content = new byte[1024];
        Producer<byte[]> producer = createProducer(client, topic1);
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
        }

        // Once the first ledgers are older than the limit
        waitForQuotaCheckToDisconnect(producer);

        try {
            // try to send over backlog quota and make sure it fails
            producer.send(content);
            fail("backlog quota did not exceed");
        } catch (PulsarClientException ce) {
            assertTrue(ce instanceof PulsarClientException.ProducerBlockedQuotaExceededException
                    || ce instanceof PulsarClientException.TimeoutException, ce.getMessage());
            gotException = true;
        }

        assertTrue(gotException, "backlog exceeded exception did not occur");

        // now remove backlog and ensure that producer is unblocked;
        TopicStats stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), numMsgs);

        for (int i = 0; i < numMsgs; i++) {
            consumer.acknowledge(consumer.receive());
        }

        // The broker checks the quota again when the producer reconnects: it succeeds once the acks are in
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() -> {
            assertEquals(getTopicStats(topic1).getSubscriptions().get(subName1).getMsgBacklog(), 0);
            assertTrue(producer.isConnected());
        });
        rolloverStats();
        stats = getTopicStats(topic1);
        assertEquals(stats.getSubscriptions().get(subName1).getMsgBacklog(), 0);
        // publish should work now
        Exception sendException = null;
        gotException = false;
        try {
            for (int i = 0; i < 5; i++) {
                producer.send(content);
            }
        } catch (Exception e) {
            gotException = true;
            sendException = e;
        }
        assertFalse(gotException, "unable to publish due to " + sendException);
    }

    @SuppressWarnings("deprecation")
    @Test(dataProvider = "backlogQuotaSizeGB", priority = 1)
    public void testBacklogQuotaInGB(boolean backlogQuotaSizeGB) throws Exception {

        admin.close();
        pulsar.close();
        long backlogQuotaByte = 10 * 1024;
        if (backlogQuotaSizeGB) {
            config.setBacklogQuotaDefaultLimitGB(((double) backlogQuotaByte) / BacklogQuotaImpl.BYTES_IN_GIGABYTE);
        } else {
            config.setBacklogQuotaDefaultLimitBytes(backlogQuotaByte);
        }
        config.setBacklogQuotaDefaultRetentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction);
        pulsar = new PulsarService(config);
        pulsar.start();
        if (admin != null) {
            admin.close();
        }
        admin = PulsarAdmin.builder().serviceHttpUrl(adminUrl.toString()).build();

        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).statsInterval(0, SECONDS)
                .build();

        final String topic1 = "persistent://prop/ns-quota/topic2" + UUID.randomUUID();
        final String subName1 = "c1";
        final String subName2 = "c2";
        final int numMsgs = 20;

        Consumer<byte[]> consumer1 = client.newConsumer().topic(topic1).subscriptionName(subName1).subscribe();
        Consumer<byte[]> consumer2 = client.newConsumer().topic(topic1).subscriptionName(subName2).subscribe();
        Producer<byte[]> producer = createProducer(client, topic1);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer1.receive();
            consumer2.receive();
        }

        admin.brokers().backlogQuotaCheck();
        Awaitility.await().pollInterval(100, MILLISECONDS).untilAsserted(() ->
                assertTrue(getTopicStats(topic1).getBacklogSize() < backlogQuotaByte));
        rolloverStats();

        TopicStats stats = getTopicStats(topic1);
        assertTrue(stats.getBacklogSize() < 10 * 1024, "Storage size is [" + stats.getStorageSize() + "]");
    }

    private void assertPendingAcks(org.apache.pulsar.broker.service.Consumer consumer, int expected) {
        PendingAcksMap pendingAcks = consumer.getPendingAcks();
        assertThat(pendingAcks).isNotNull();
        assertThat(pendingAcks.size()).isEqualTo(expected);
        assertThat(consumer.getUnackedMessages()).isEqualTo(expected);
    }

    @Test
    public void testSizeBacklogEvictionRaceWithTopicCloseDoesNotSkipEntries() throws Exception {
        @Cleanup
        AutoCloseable pausedQuotaChecks = pauseBacklogQuotaChecks();
        final int msgSize = 1024;
        final int quotaSizeLimit = 10 * 1024;
        final int numMsgs = 20;
        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(adminUrl.toString())
                .build();
        final String topicName =
                BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic-closing-size");
        final String subName = "closing-size-sub";

        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = createProducer(client, topicName);
        byte[] content = new byte[msgSize];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer.receive();
        }
        PersistentTopic topic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription sub = topic.getSubscription(subName);
        Position markDeleteBeforeEviction = sub.getCursor().getMarkDeletedPosition();
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(quotaSizeLimit)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());
        Awaitility.await().untilAsserted(() ->
                assertEquals(topic.getBacklogQuota(destination_storage).getLimitSize(), quotaSizeLimit));

        BlockingBacklogQuotaManager backlogQuotaManager = new BlockingBacklogQuotaManager(pulsar);
        // Use a dedicated executor: the eviction task blocks by design, and running it and topic.close() on the
        // shared ForkJoinPool common pool can leave close() queued behind it when the pool has few free workers.
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> evictionFuture = CompletableFuture.runAsync(
                () -> backlogQuotaManager.handleExceededBacklogQuota(topic, destination_storage, false), executor);
        try {
            backlogQuotaManager.awaitBeforeMutation();
            CompletableFuture<Void> closeFuture;
            // Hold off subscription.close() so the cursor remains writable after topic close starts.
            synchronized (sub) {
                closeFuture = CompletableFuture.supplyAsync(() -> topic.close(false), executor)
                        .thenCompose(future -> future);
                Awaitility.await().untilAsserted(() -> assertTrue(topic.isClosingOrDeleting()));
                assertFalse(((ManagedCursorImpl) sub.getCursor()).isClosed());
                backlogQuotaManager.allowMutationPointToContinue();
                Awaitility.await().until(() -> evictionFuture.isDone()
                        || !sub.getCursor().getMarkDeletedPosition().equals(markDeleteBeforeEviction));
                assertEquals(sub.getCursor().getMarkDeletedPosition(), markDeleteBeforeEviction);
                evictionFuture.get(30, SECONDS);
                assertEquals(topic.getPersistentTopicMetrics().getBacklogQuotaMetrics()
                        .getSizeBasedBacklogQuotaExceededEvictionCount(), 0L);
            }
            closeFuture.get(30, SECONDS);
        } finally {
            backlogQuotaManager.allowMutationPointToContinue();
        }
    }

    @Test
    public void testTimeBacklogEvictionRaceWithTopicCloseDoesNotMarkDelete() throws Exception {
        @Cleanup
        AutoCloseable pausedQuotaChecks = pauseBacklogQuotaChecks();
        final int numMsgs = 14;
        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(adminUrl.toString())
                .build();
        final String topicName =
                BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic-closing-time");
        final String subName = "closing-time-sub";

        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = createProducer(client, topicName);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
            consumer.receive();
        }
        PersistentTopic topic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription sub = topic.getSubscription(subName);
        Position markDeleteBeforeEviction = sub.getCursor().getMarkDeletedPosition();
        Thread.sleep(SECONDS.toMillis(2));
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(1)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);
        Awaitility.await().untilAsserted(() ->
                assertEquals(topic.getBacklogQuota(message_age).getLimitTime(), 1));

        BlockingBacklogQuotaManager backlogQuotaManager = new BlockingBacklogQuotaManager(pulsar);
        // Use a dedicated executor: the eviction task blocks by design, and running it and topic.close() on the
        // shared ForkJoinPool common pool can leave close() queued behind it when the pool has few free workers.
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> evictionFuture = CompletableFuture.runAsync(
                () -> backlogQuotaManager.handleExceededBacklogQuota(topic, message_age, false), executor);
        try {
            backlogQuotaManager.awaitBeforeMutation();
            CompletableFuture<Void> closeFuture;
            // Hold off subscription.close() so the cursor remains writable after topic close starts.
            synchronized (sub) {
                closeFuture = CompletableFuture.supplyAsync(() -> topic.close(false), executor)
                        .thenCompose(future -> future);
                Awaitility.await().untilAsserted(() -> assertTrue(topic.isClosingOrDeleting()));
                assertFalse(((ManagedCursorImpl) sub.getCursor()).isClosed());
                backlogQuotaManager.allowMutationPointToContinue();
                Awaitility.await().until(() -> evictionFuture.isDone()
                        || !sub.getCursor().getMarkDeletedPosition().equals(markDeleteBeforeEviction));
                assertEquals(sub.getCursor().getMarkDeletedPosition(), markDeleteBeforeEviction);
                evictionFuture.get(30, SECONDS);
                assertEquals(topic.getPersistentTopicMetrics().getBacklogQuotaMetrics()
                        .getTimeBasedBacklogQuotaExceededEvictionCount(), 0L);
            }
            closeFuture.get(30, SECONDS);
        } finally {
            backlogQuotaManager.allowMutationPointToContinue();
        }
    }

    private AutoCloseable pauseBacklogQuotaChecks() throws Exception {
        CountDownLatch paused = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Future<?> task = pulsar.getBrokerService().getBacklogQuotaChecker().submit(() -> {
            paused.countDown();
            resume.await();
            return null;
        });
        try {
            assertTrue(paused.await(30, SECONDS));
        } catch (InterruptedException | AssertionError e) {
            resume.countDown();
            throw e;
        }
        return () -> {
            resume.countDown();
            task.get(30, SECONDS);
        };
    }

    private static class BlockingBacklogQuotaManager extends BacklogQuotaManager {
        private final CountDownLatch beforeMutation = new CountDownLatch(1);
        private final CountDownLatch continueMutation = new CountDownLatch(1);
        private final AtomicBoolean blocked = new AtomicBoolean();

        BlockingBacklogQuotaManager(PulsarService pulsar) {
            super(pulsar);
        }

        @Override
        protected void beforeBacklogQuotaCursorMutation(PersistentTopic persistentTopic) {
            if (!blocked.compareAndSet(false, true)) {
                return;
            }
            beforeMutation.countDown();
            try {
                assertTrue(continueMutation.await(30, SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        void awaitBeforeMutation() throws InterruptedException {
            assertTrue(beforeMutation.await(30, SECONDS));
        }

        void allowMutationPointToContinue() {
            continueMutation.countDown();
        }
    }

    @Test
    public void testConsumerBacklogEvictionSizeQuotaPreservesKeySharedPendingAcks() throws Exception {
        final int msgSize = 1024;
        final int quotaSizeLimit = 10 * 1024;
        final int numMsgs = 20;

        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitSize(quotaSizeLimit)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build());

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(adminUrl.toString())
                .build();

        final String topic =
                BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic-pending-acks-size");
        final String subName = "key-shared-sub";

        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = createProducer(client, topic);

        byte[] content = new byte[msgSize];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
        }

        List<MessageId> pending = new ArrayList<>();
        for (int i = 0; i < numMsgs; i++) {
            pending.add(consumer.receive().getMessageId());
        }

        PersistentTopic topicRef =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        PersistentSubscription sub = topicRef.getSubscription(subName);

        org.apache.pulsar.broker.service.Consumer brokerConsumer = sub.getDispatcher().getConsumers().get(0);
        assertThat(sub).isNotNull();
        assertPendingAcks(brokerConsumer, numMsgs);

        int expectedRemaining = numMsgs - computeEntriesToEvict(
                (long) numMsgs * msgSize,
                quotaSizeLimit,
                numMsgs);

        admin.brokers().backlogQuotaCheck();
        Awaitility.await()
                .pollInterval(100, MILLISECONDS)
                .untilAsserted(() -> assertThat(sub.getCursor().getNumberOfEntriesInBacklog(true))
                        .isEqualTo(expectedRemaining));
        assertPendingAcks(brokerConsumer, numMsgs);
        consumer.acknowledge(pending);
        Awaitility.await().untilAsserted(() -> assertPendingAcks(brokerConsumer, 0));
    }

    @Test
    public void testConsumerBacklogEvictionTimeQuotaNotPrecisePreservesKeySharedPendingAcks()
            throws Exception {
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(adminUrl.toString())
                .build();

        final String topic =
                BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic-pending-acks-time");
        final String subName = "key-shared-sub-time";
        final int numMsgs = 14;

        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = createProducer(client, topic);

        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
        }

        List<MessageId> pending = new ArrayList<>();
        for (int i = 0; i < numMsgs; i++) {
            pending.add(consumer.receive().getMessageId());
        }

        PersistentTopic topicRef =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        PersistentSubscription sub = topicRef.getSubscription(subName);

        org.apache.pulsar.broker.service.Consumer brokerConsumer = sub.getDispatcher().getConsumers().get(0);
        assertThat(sub).isNotNull();

        assertPendingAcks(brokerConsumer, numMsgs);

        // Non-precise eviction removes whole closed ledgers only.
        // With MAX_ENTRIES_PER_LEDGER=5 and 14 entries:
        // ledgers are [5, 5, 4]. The last ledger remains open and is not evicted.
        int expectedRemaining = numMsgs % MAX_ENTRIES_PER_LEDGER;

        // A quota check evicts the closed ledgers once they are older than the limit
        Awaitility.await()
                .pollInterval(100, MILLISECONDS)
                .untilAsserted(() -> {
                    admin.brokers().backlogQuotaCheck();
                    assertThat(sub.getCursor().getNumberOfEntriesInBacklog(true)).isEqualTo(expectedRemaining);
                });
        // and a later check leaves the open ledger alone
        admin.brokers().backlogQuotaCheck();
        assertThat(sub.getCursor().getNumberOfEntriesInBacklog(true)).isEqualTo(expectedRemaining);
        assertPendingAcks(brokerConsumer, numMsgs);
        consumer.acknowledge(pending);
        Awaitility.await().untilAsserted(() -> assertPendingAcks(brokerConsumer, 0));
    }

    @Test
    public void testTimeBacklogEvictionNotPreciseKeepsCursorProperties() throws Exception {
        verifyTimeBacklogEvictionNotPreciseKeepsCursorProperties(false);
    }

    @Test
    public void testTimeBacklogEvictionNotPreciseKeepsCursorPropertiesWhenLedgerIsGone() throws Exception {
        verifyTimeBacklogEvictionNotPreciseKeepsCursorProperties(true);
    }

    private void verifyTimeBacklogEvictionNotPreciseKeepsCursorProperties(boolean removeMarkDeleteLedgerInfo)
            throws Exception {
        admin.namespaces().setBacklogQuota("prop/ns-quota",
                BacklogQuota.builder()
                        .limitTime(TIME_TO_CHECK_BACKLOG_QUOTA)
                        .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction)
                        .build(), message_age);

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(adminUrl.toString())
                .build();
        final String topic =
                BrokerTestUtil.newUniqueName("persistent://prop/ns-quota/topic-keep-properties-time");
        final String subName = "keep-properties-sub";
        final int numMsgs = 14;

        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = createProducer(client, topic);
        byte[] content = new byte[1024];
        for (int i = 0; i < numMsgs; i++) {
            producer.send(content);
        }
        MessageIdAdv firstId = (MessageIdAdv) consumer.receive().getMessageId();

        PersistentTopic topicRef =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        ManagedCursor cursor = topicRef.getSubscription(subName).getCursor();
        Map<String, Long> properties = Map.of("a", 1L, "rs", 1L);
        cursor.markDelete(PositionFactory.create(firstId.getLedgerId(), firstId.getEntryId()), properties);
        assertEquals(cursor.getProperties(), properties);
        Position markDeleteBeforeEviction = cursor.getMarkDeletedPosition();
        if (removeMarkDeleteLedgerInfo) {
            // Make the ledger of the mark-delete position unknown to the managed ledger, so the eviction takes the
            // branch that moves the cursor to the next existing ledger.
            assertNotNull(topicRef.getManagedLedger().getLedgersInfo().remove(firstId.getLedgerId()));
        }

        // Non-precise eviction skips whole closed ledgers older than the limit.
        Awaitility.await()
                .pollInterval(100, MILLISECONDS)
                .untilAsserted(() -> {
                    admin.brokers().backlogQuotaCheck();
                    assertTrue(cursor.getMarkDeletedPosition().compareTo(markDeleteBeforeEviction) > 0);
                });
        // The eviction only moves the mark-delete position, the properties must be kept.
        assertEquals(cursor.getProperties(), properties);
    }

    /**
     * A clock behind the system clock by an offset that can change. With precise checks, a backlog's age is the
     * broker's time minus the publish time of its oldest message, which the producer takes from its client's clock:
     * a client with this clock publishes messages that are older than they are.
     */
    private static class BackdatingClock extends Clock {
        private volatile long offsetMillis;

        void setOffset(Duration offset) {
            offsetMillis = offset.toMillis();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public long millis() {
            return System.currentTimeMillis() - offsetMillis;
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis());
        }
    }
}
