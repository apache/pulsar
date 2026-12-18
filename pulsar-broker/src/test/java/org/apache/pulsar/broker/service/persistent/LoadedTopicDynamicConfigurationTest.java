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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.AbstractBaseDispatcher;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.testinterceptor.BrokerTestInterceptor;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class LoadedTopicDynamicConfigurationTest extends BrokerTestBase {

    @Override
    protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
        return spy(brokerService);
    }

    @BeforeMethod
    protected void setup() throws Exception {
        conf.setManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis(10);
        conf.setManagedLedgerBatchReadEnabled(true);
        conf.setManagedLedgerInactiveLedgerRolloverTimeSeconds(0);
        conf.setManagedLedgerInactiveOffloadedLedgerEvictionTimeSeconds(600);
        conf.setManagedLedgerMinimumBacklogCursorsForCaching(0);
        conf.setManagedLedgerMinimumBacklogEntriesForCaching(1000);
        conf.setManagedLedgerMaxBacklogBetweenCursorsForCaching(1000);
        conf.setPreciseDispatcherFlowControl(false);
        conf.setDispatchThrottlingOnBatchMessageEnabled(false);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(3600);
        BrokerTestInterceptor.INSTANCE.configure(conf);
        conf.setEnableShadowTopics(true);
        super.baseSetup();
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        BrokerTestInterceptor.INSTANCE.reset();
        super.internalCleanup();
    }

    @Test
    public void testDynamicClockSkewRefreshesLoadedSubscriptionMonitor() throws Exception {
        String topic = "persistent://prop/ns-abc/dynamic-clock-skew-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);

        PersistentTopic loadedTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join()
                .orElseThrow();
        PersistentSubscription subscription = loadedTopic.getSubscription("sub");
        assertThat(subscription.getExpiryMonitor().getLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(10);

        admin.brokers().updateDynamicConfiguration("managedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis",
                "20");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(20);
            assertThat(subscription.getExpiryMonitor().getLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(20);
        });
    }

    @Test
    public void testDynamicClockSkewRefreshesLoadedShadowReplicatorMonitor() throws Exception {
        String sourceTopicName = "persistent://prop/ns-abc/dynamic-shadow-source-" + UUID.randomUUID();
        String shadowTopicName = "persistent://prop/ns-abc/dynamic-shadow-target-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(sourceTopicName);
        admin.topics().createShadowTopic(shadowTopicName, sourceTopicName);
        admin.topics().setShadowTopics(sourceTopicName, List.of(shadowTopicName));

        PersistentTopic sourceTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(sourceTopicName, false).join()
                .orElseThrow();
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(sourceTopic.getShadowReplicators()).hasSize(1));
        PersistentReplicator replicator = (PersistentReplicator) sourceTopic.getShadowReplicators().values().iterator()
                .next();
        assertThat(replicator.getLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(10);

        admin.brokers().updateDynamicConfiguration("managedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis",
                "20");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getManagedLedgerCursorResetLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(20);
            assertThat(replicator.getLedgerCloseTimestampMaxClockSkewMillis()).isEqualTo(20);
        });
    }

    @Test
    public void testDynamicManagedLedgerSettingsRefreshLoadedLedger() throws Exception {
        String topic = "persistent://prop/ns-abc/dynamic-managed-ledger-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic loadedTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join()
                .orElseThrow();
        var managedLedgerConfig = loadedTopic.getManagedLedger().getConfig();
        assertThat(managedLedgerConfig.isBatchReadEnabled()).isTrue();
        assertThat(managedLedgerConfig.getInactiveLedgerRollOverTimeMs()).isZero();
        assertThat(managedLedgerConfig.getInactiveOffloadedLedgerEvictionTimeMs()).isEqualTo(600_000);
        assertThat(managedLedgerConfig.getMinimumBacklogCursorsForCaching()).isZero();
        assertThat(managedLedgerConfig.getMinimumBacklogEntriesForCaching()).isEqualTo(1000);
        assertThat(managedLedgerConfig.getMaxBacklogBetweenCursorsForCaching()).isEqualTo(1000);

        admin.brokers().updateDynamicConfiguration("managedLedgerBatchReadEnabled", "false");
        admin.brokers().updateDynamicConfiguration("managedLedgerInactiveLedgerRolloverTimeSeconds", "30");
        admin.brokers().updateDynamicConfiguration("managedLedgerInactiveOffloadedLedgerEvictionTimeSeconds", "0");
        admin.brokers().updateDynamicConfiguration("managedLedgerMinimumBacklogCursorsForCaching", "2");
        admin.brokers().updateDynamicConfiguration("managedLedgerMinimumBacklogEntriesForCaching", "2000");
        admin.brokers().updateDynamicConfiguration("managedLedgerMaxBacklogBetweenCursorsForCaching", "500");

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(managedLedgerConfig.isBatchReadEnabled()).isFalse();
            assertThat(managedLedgerConfig.getInactiveLedgerRollOverTimeMs()).isEqualTo(30_000);
            assertThat(managedLedgerConfig.getInactiveOffloadedLedgerEvictionTimeMs()).isZero();
            assertThat(managedLedgerConfig.getMinimumBacklogCursorsForCaching()).isEqualTo(2);
            assertThat(managedLedgerConfig.getMinimumBacklogEntriesForCaching()).isEqualTo(2000);
            assertThat(managedLedgerConfig.getMaxBacklogBetweenCursorsForCaching()).isEqualTo(500);
        });
    }

    @Test
    public void testPersistencePolicyRefreshDoesNotPublishStaleDynamicSettings() throws Exception {
        String topicName = "persistent://prop/ns-abc/dynamic-during-policy-refresh-" + UUID.randomUUID();
        String managedLedgerName = TopicName.get(topicName).getPersistenceNamingEncoding();
        var brokerService = pulsar.getBrokerService();
        BrokerTestInterceptor.INSTANCE.setManagedLedgerDecorator(ledger ->
                ledger.getName().equals(managedLedgerName) ? spy(ledger) : ledger);
        admin.brokers().updateDynamicConfiguration("managedLedgerInactiveLedgerRolloverTimeSeconds", "30");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(conf.getManagedLedgerInactiveLedgerRolloverTimeSeconds()).isEqualTo(30));

        PersistentTopic loadedTopic = (PersistentTopic) brokerService.getTopic(topicName, true).join()
                .orElseThrow();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) loadedTopic.getManagedLedger();
        ManagedLedgerConfig staleConfig = brokerService.getManagedLedgerConfig(TopicName.get(topicName))
                .get(10, TimeUnit.SECONDS);
        assertThat(staleConfig).isNotSameAs(ledger.getConfig());
        assertThat(staleConfig.getInactiveLedgerRollOverTimeMs()).isEqualTo(30_000);

        CompletableFuture<ManagedLedgerConfig> pendingConfig = new CompletableFuture<>();
        doReturn(pendingConfig).when(brokerService).getManagedLedgerConfig(TopicName.get(topicName));
        CompletableFuture<Void> policyUpdate = loadedTopic.checkPersistencePolicies();
        try {
            assertThat(policyUpdate.isDone()).isFalse();
            admin.brokers().updateDynamicConfiguration("managedLedgerInactiveLedgerRolloverTimeSeconds", "0");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(ledger.getConfig().getInactiveLedgerRollOverTimeMs()).isZero());

            CompletableFuture<Integer> rolloverAtPublication = new CompletableFuture<>();
            doAnswer(invocation -> {
                Object result = invocation.callRealMethod();
                // Runtime readers can observe the config as soon as setConfig publishes it, before any later refresh.
                rolloverAtPublication.complete(ledger.getConfig().getInactiveLedgerRollOverTimeMs());
                return result;
            }).when(ledger).setConfig(staleConfig);
            pendingConfig.complete(staleConfig);
            policyUpdate.get(10, TimeUnit.SECONDS);

            assertThat(rolloverAtPublication.get(10, TimeUnit.SECONDS)).isZero();
        } finally {
            pendingConfig.complete(staleConfig);
        }
    }

    @Test
    public void testDynamicBatchMessageThrottlingRefreshesLoadedDispatcher() throws Exception {
        conf.setDispatchThrottlingRatePerSubscriptionInMsg(1000);
        String topic = "persistent://prop/ns-abc/dynamic-batch-throttling-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        PersistentTopic loadedTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join()
                .orElseThrow();
        AbstractBaseDispatcher dispatcher = (AbstractBaseDispatcher) loadedTopic.getSubscription("sub")
                .getDispatcher();
        // With no historical messages-per-entry average, individual-message mode reads one entry at a time.
        assertThat(dispatcher.applyRateLimitsToMessagesAndBytesToRead(20, 1024).getLeft()).isEqualTo(1);

        admin.brokers().updateDynamicConfiguration("dispatchThrottlingOnBatchMessageEnabled", "true");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.isDispatchThrottlingOnBatchMessageEnabled()).isTrue();
            assertThat(dispatcher.applyRateLimitsToMessagesAndBytesToRead(20, 1024).getLeft()).isEqualTo(20);
        });
        admin.brokers().deleteDynamicConfiguration("dispatchThrottlingOnBatchMessageEnabled");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(dispatcher.applyRateLimitsToMessagesAndBytesToRead(20, 1024).getLeft()).isEqualTo(1));
    }

    @Test
    public void testDynamicPreciseDispatcherFlowControlRefreshesLoadedConsumer() throws Exception {
        String topic = "persistent://prop/ns-abc/dynamic-precise-flow-control-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe();
        PersistentTopic loadedTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join()
                .orElseThrow();
        var brokerConsumer = loadedTopic.getSubscription("sub").getConsumers().iterator().next();
        assertThat(brokerConsumer.isPreciseDispatcherFlowControl()).isFalse();

        admin.brokers().updateDynamicConfiguration("preciseDispatcherFlowControl", "true");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.isPreciseDispatcherFlowControl()).isTrue();
            assertThat(brokerConsumer.isPreciseDispatcherFlowControl()).isTrue();
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDynamicUpdatesDuringTopicLoad() throws Exception {
        String topicName = "persistent://prop/ns-abc/dynamic-during-load-" + UUID.randomUUID();
        CompletableFuture<Void> loadGate = new CompletableFuture<>();
        CompletableFuture<PersistentTopic> initialized = new CompletableFuture<>();
        BrokerTestInterceptor.INSTANCE.setPersistentTopicDecorator(topic -> {
            if (!topic.getName().equals(topicName)) {
                return topic;
            }
            PersistentTopic decorated = spy(topic);
            doAnswer(invocation -> {
                CompletableFuture<Void> result = (CompletableFuture<Void>) invocation.callRealMethod();
                return result.thenCompose(__ -> {
                    initialized.complete(decorated);
                    return loadGate;
                });
            }).when(decorated).checkDeduplicationStatus();
            return decorated;
        });

        CompletableFuture<Optional<Topic>> load = pulsar.getBrokerService().getTopic(topicName, true);
        try {
            PersistentTopic loading = initialized.get(10, TimeUnit.SECONDS);
            assertThat(loading.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(3600);
            assertThat(loading.getManagedLedger().getConfig().isBatchReadEnabled()).isTrue();
            assertThat(load.isDone()).isFalse();

            admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsMaxInactiveDurationSeconds", "7200");
            admin.brokers().updateDynamicConfiguration("managedLedgerBatchReadEnabled", "false");
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(conf.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds()).isEqualTo(7200);
                assertThat(conf.isManagedLedgerBatchReadEnabled()).isFalse();
            });
            assertThat(load.isDone()).isFalse();
            loadGate.complete(null);
            PersistentTopic loaded = (PersistentTopic) load.get(10, TimeUnit.SECONDS).orElseThrow();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(loaded.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(7200);
                assertThat(loaded.getManagedLedger().getConfig().isBatchReadEnabled()).isFalse();
            });
        } finally {
            loadGate.complete(null);
        }
    }
}
