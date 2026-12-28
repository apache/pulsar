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
package org.apache.pulsar.broker.admin;

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.admin.AdminApiTest.MockedPulsarService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.resources.NamespaceResources.PartitionedTopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper.Op;
import org.apache.zookeeper.ZooDefs;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class IncrementPartitionsTest extends MockedPulsarServiceBaseTest {

    private MockedPulsarService mockPulsarSetup;

    @Override
    protected BrokerService customizeNewBrokerService(BrokerService brokerService) {
        return BrokerTestUtil.spyWithoutRecordingInvocations(brokerService);
    }

    @BeforeMethod
    @Override
    public void setup() throws Exception {
        conf.setLoadBalancerEnabled(true);
        super.internalSetup();

        // create otherbroker to test redirect on calls that need
        // namespace ownership
        mockPulsarSetup = new MockedPulsarService(this.conf);
        mockPulsarSetup.setup();

        // Setup namespaces
        admin.clusters().createCluster("use", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("use"));
        admin.tenants().createTenant("prop-xyz", tenantInfo);
        admin.namespaces().createNamespace("prop-xyz/use/ns1");

        // Setup v2 namespaces
        setupDefaultTenantAndNamespace();
        // The v2 namespace that the tests added by #27791 use
        admin.tenants().updateTenant("prop-xyz",
                new TenantInfoImpl(Set.of("role1", "role2"), Set.of("use", configClusterName)));
        admin.namespaces().createNamespace("prop-xyz/ns1");
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.internalCleanup();
        mockPulsarSetup.cleanup();
    }

    @Test
    public void testIncrementPartitionsOfTopicOnUnusedTopic() throws Exception {
        final String partitionedTopicName = "persistent://prop-xyz/use/ns1/test-topic";

        admin.topics().createPartitionedTopic(partitionedTopicName, 10);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 10);

        admin.topics().updatePartitionedTopic(partitionedTopicName, 20);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 20);
    }

    @Test
    public void testExpansionRevalidatesAfterMetadataVersionConflict() throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/stale-expansion"));
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        byte[] largerExpansion = ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(new PartitionedTopicMetadata(8));
        CompletableFuture<Void> largerExpansionCommitted = new CompletableFuture<>();
        AtomicBoolean interceptFirstWrite = new AtomicBoolean(true);
        // Commit a newer value after the smaller update has chosen its version. A null error lets ZooKeeper
        // perform its real version check. The nested synchronous setData runs on the same mock executor.
        mockZooKeeperGlobal.failConditional(null, (op, path) -> {
            if (op != Op.SET || PartitionedTopicResources.topicNameFromPath(path).filter(topic::equals).isEmpty()
                    || !interceptFirstWrite.compareAndSet(true, false)) {
                return false;
            }
            try {
                mockZooKeeperGlobal.setData(path, largerExpansion, -1);
                largerExpansionCommitted.complete(null);
            } catch (KeeperException | InterruptedException e) {
                largerExpansionCommitted.completeExceptionally(e);
            }
            return true;
        });

        var smallerExpansion = admin.topics().updatePartitionedTopicAsync(topic.toString(), 4, true, true);
        largerExpansionCommitted.get(10, TimeUnit.SECONDS);
        var failure = expectThrows(ExecutionException.class, () -> smallerExpansion.get(10, TimeUnit.SECONDS));
        assertThat(failure.getCause()).isInstanceOfSatisfying(PulsarAdminException.class,
                error -> assertEquals(error.getStatusCode(), 422));
        var resources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        assertEquals(resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS)
                .orElseThrow().partitions, 8);
    }

    @DataProvider
    public Object[][] concurrentExpansionCounts() {
        return new Object[][]{{4, 8}, {8, 4}};
    }

    @Test(dataProvider = "concurrentExpansionCounts")
    public void testConcurrentExpansionWithDefaultPartitionCheck(int competingCount, int requestedCount)
            throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/concurrent-expansion"));
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        BrokerService brokerService = pulsar.getBrokerService();
        CompletableFuture<Void> resumeRead = new CompletableFuture<>();
        var initialMetadata = pauseFirstPartitionMetadataRead(brokerService, topic, resumeRead);
        try {
            var update = admin.topics().updatePartitionedTopicAsync(topic.toString(), requestedCount);
            assertThat(initialMetadata.get(10, TimeUnit.SECONDS).partitions).isEqualTo(2);
            admin.topics().updatePartitionedTopicAsync(topic.toString(), competingCount).get(10, TimeUnit.SECONDS);
            resumeRead.complete(null);

            if (requestedCount > competingCount) {
                update.get(10, TimeUnit.SECONDS);
            } else {
                var failure = expectThrows(ExecutionException.class, () -> update.get(10, TimeUnit.SECONDS));
                assertThat(failure.getCause()).isInstanceOfSatisfying(PulsarAdminException.class,
                        error -> assertThat(error.getStatusCode()).isEqualTo(422));
            }

            int finalCount = Math.max(competingCount, requestedCount);
            assertThat(admin.topics().getPartitionedTopicMetadata(topic.toString()).partitions).isEqualTo(finalCount);
            assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(
                    topic.getPartition(finalCount - 1)).get(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            resumeRead.complete(null);
            doCallRealMethod().when(brokerService).fetchPartitionedTopicMetadataAsync(topic);
        }
    }

    @Test
    public void testExpansionRejectsOutOfRangePartitionUnlessForced() throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/out-of-range"));
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        TopicName unexpectedPartition = topic.getPartition(2);
        pulsar.getPulsarResources().getTopicResources().createPersistentTopicAsync(unexpectedPartition)
                .get(10, TimeUnit.SECONDS);

        var conflict = expectThrows(PulsarAdminException.ConflictException.class,
                () -> admin.topics().updatePartitionedTopic(topic.toString(), 4));
        assertThat(conflict).hasMessageContaining(unexpectedPartition.toString());
        assertThat(admin.topics().getPartitionedTopicMetadata(topic.toString()).partitions).isEqualTo(2);

        admin.topics().updatePartitionedTopic(topic.toString(), 4, true, true);
        assertThat(admin.topics().getPartitionedTopicMetadata(topic.toString()).partitions).isEqualTo(4);
    }

    @DataProvider
    public Object[][] partitionCountsDuringDeletion() {
        return new Object[][]{{2}, {4}};
    }

    @Test(dataProvider = "partitionCountsDuringDeletion")
    public void testUpdateRejectedAfterDeletionMark(int requestedPartitions) throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/deleting-topic"));
        var resources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        resources.createPartitionedTopicAsync(topic, new PartitionedTopicMetadata(2)).get(10, TimeUnit.SECONDS);
        admin.topics().createNonPartitionedTopic(topic.getPartition(0).toString());
        var topicResources = pulsar.getPulsarResources().getTopicResources();
        assertFalse(topicResources.persistentTopicExists(topic.getPartition(1)).get(10, TimeUnit.SECONDS));

        BrokerService brokerService = pulsar.getBrokerService();
        CompletableFuture<Void> resumeRead = new CompletableFuture<>();
        var initialMetadata = pauseFirstPartitionMetadataRead(brokerService, topic, resumeRead);
        try {
            var update = admin.topics().updatePartitionedTopicAsync(topic.toString(), requestedPartitions,
                    true, true);
            assertFalse(initialMetadata.get(10, TimeUnit.SECONDS).deleted);
            resources.markPartitionedTopicDeletedAsync(topic).get(10, TimeUnit.SECONDS);
            resumeRead.complete(null);

            var failure = expectThrows(ExecutionException.class, () -> update.get(10, TimeUnit.SECONDS));
            assertThat(failure.getCause()).isInstanceOfSatisfying(PulsarAdminException.class,
                    error -> assertEquals(error.getStatusCode(), 409));
            var metadata = resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS)
                    .orElseThrow();
            assertThat(metadata.deleted).isTrue();
            assertEquals(metadata.partitions, 2);
            for (int partitionIndex = 1; partitionIndex < requestedPartitions; partitionIndex++) {
                TopicName partition = topic.getPartition(partitionIndex);
                assertThat(topicResources.persistentTopicExists(partition).get(10, TimeUnit.SECONDS))
                        .as("partition %s", partition).isFalse();
            }
        } finally {
            resumeRead.complete(null);
            doCallRealMethod().when(brokerService).fetchPartitionedTopicMetadataAsync(topic);
            resources.unmarkPartitionedTopicDeletedAsync(topic).get(10, TimeUnit.SECONDS);
        }
    }

    @Test(dataProvider = "partitionCountsDuringDeletion")
    public void testUpdateAfterDeletionMarkIsCleared(int requestedPartitions) throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/unmarked-topic"));
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        var resources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        resources.markPartitionedTopicDeletedAsync(topic).get(10, TimeUnit.SECONDS);
        resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS);

        BrokerService brokerService = pulsar.getBrokerService();
        CompletableFuture<Void> resumeRead = new CompletableFuture<>();
        var initialMetadata = pauseFirstPartitionMetadataRead(brokerService, topic, resumeRead);
        try {
            var update = admin.topics().updatePartitionedTopicAsync(topic.toString(), requestedPartitions, true, true);
            assertThat(initialMetadata.get(10, TimeUnit.SECONDS).deleted).isTrue();
            resources.unmarkPartitionedTopicDeletedAsync(topic).get(10, TimeUnit.SECONDS);
            resumeRead.complete(null);

            update.get(10, TimeUnit.SECONDS);
            var metadata = resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS)
                    .orElseThrow();
            assertFalse(metadata.deleted);
            assertEquals(metadata.partitions, requestedPartitions);
        } finally {
            resumeRead.complete(null);
            doCallRealMethod().when(brokerService).fetchPartitionedTopicMetadataAsync(topic);
        }
    }

    private static CompletableFuture<PartitionedTopicMetadata> pauseFirstPartitionMetadataRead(
            BrokerService brokerService, TopicName topic, CompletableFuture<Void> resumeRead) {
        CompletableFuture<PartitionedTopicMetadata> initialMetadata = new CompletableFuture<>();
        AtomicBoolean firstRead = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (!firstRead.getAndSet(false)) {
                return invocation.callRealMethod();
            }
            @SuppressWarnings("unchecked")
            var snapshot = (CompletableFuture<PartitionedTopicMetadata>) invocation.callRealMethod();
            return snapshot.thenCompose(metadata -> {
                initialMetadata.complete(metadata);
                return resumeRead.thenApply(__ -> metadata);
            });
        }).when(brokerService).fetchPartitionedTopicMetadataAsync(topic);
        return initialMetadata;
    }

    @DataProvider
    public Object[][] recreatedPartitionCounts() {
        return new Object[][]{{8, 422, false}, {1, 409, false}, {1, 409, true}};
    }

    @Test(dataProvider = "recreatedPartitionCounts")
    public void testSamePartitionCountRepairDoesNotOverwriteRecreatedMetadata(int recreatedCount, int statusCode,
                                                                             boolean deletionMarked)
            throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/recreated-topic"));
        String metadataPath = "/admin/partitioned-topics/" + topic.getPersistenceNamingEncoding();
        var resources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        var originalMetadata = new PartitionedTopicMetadata(2, Map.of("key", "original"));
        originalMetadata.deleted = deletionMarked;
        resources.createPartitionedTopicAsync(topic, originalMetadata).get(10, TimeUnit.SECONDS);
        Map<String, String> recreatedProperties = Map.of("key", "recreated");
        byte[] recreatedMetadata = ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(new PartitionedTopicMetadata(recreatedCount, recreatedProperties));
        BrokerService brokerService = pulsar.getBrokerService();
        CompletableFuture<Void> resumeRead = new CompletableFuture<>();
        var initialMetadata = pauseFirstPartitionMetadataRead(brokerService, topic, resumeRead);
        try {
            var repair = admin.topics().updatePartitionedTopicAsync(topic.toString(), 2, true, true);
            var snapshot = initialMetadata.get(10, TimeUnit.SECONDS);
            assertThat(snapshot.partitions).isEqualTo(2);
            assertThat(snapshot.deleted).isEqualTo(deletionMarked);

            CompletableFuture<Void> recreated = new CompletableFuture<>();
            // Replace the znode after the repair's first read. A versioned write against the original
            // znode would still match version zero on the replacement.
            mockZooKeeperGlobal.failConditional(null, (op, path) -> {
                if ((op != Op.SYNC && op != Op.SET) || !metadataPath.equals(path)) {
                    return false;
                }
                try {
                    mockZooKeeperGlobal.delete(path, 0);
                    mockZooKeeperGlobal.create(path, recreatedMetadata, ZooDefs.Ids.OPEN_ACL_UNSAFE,
                            CreateMode.PERSISTENT);
                    recreated.complete(null);
                } catch (KeeperException | InterruptedException e) {
                    recreated.completeExceptionally(e);
                }
                return true;
            });
            resumeRead.complete(null);
            recreated.get(10, TimeUnit.SECONDS);
            repair.handle((ignored, error) -> null).get(10, TimeUnit.SECONDS);

            var metadata = resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS)
                    .orElseThrow();
            assertThat(metadata.partitions).isEqualTo(recreatedCount);
            assertThat(metadata.properties).isEqualTo(recreatedProperties);
            assertThat(mockZooKeeperGlobal.exists(metadataPath, false).getVersion()).isZero();
            assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topic.getPartition(1))
                    .get(10, TimeUnit.SECONDS)).isFalse();
            var failure = expectThrows(ExecutionException.class, () -> repair.get(10, TimeUnit.SECONDS));
            assertThat(failure.getCause()).isInstanceOfSatisfying(PulsarAdminException.class,
                    error -> assertEquals(error.getStatusCode(), statusCode));
        } finally {
            resumeRead.complete(null);
            doCallRealMethod().when(brokerService).fetchPartitionedTopicMetadataAsync(topic);
        }
    }

    @Test
    public void testSamePartitionCountRepairsMissingPartition() throws Exception {
        TopicName topic = TopicName.get(BrokerTestUtil.newUniqueName("persistent://prop-xyz/ns1/repair-partition"));
        String metadataPath = "/admin/partitioned-topics/" + topic.getPersistenceNamingEncoding();
        Map<String, String> properties = Map.of("key", "value");
        var resources = pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources();
        resources.createPartitionedTopicAsync(topic, new PartitionedTopicMetadata(2, properties))
                .get(10, TimeUnit.SECONDS);
        String firstPartition = topic.getPartition(0).toString();
        TopicName missingPartition = topic.getPartition(1);
        admin.topics().createNonPartitionedTopic(firstPartition);
        admin.topics().createSubscription(firstPartition, "subscription", MessageId.earliest);
        var topicResources = pulsar.getPulsarResources().getTopicResources();
        assertThat(topicResources.persistentTopicExists(missingPartition).get(10, TimeUnit.SECONDS)).isFalse();
        int metadataVersion = mockZooKeeperGlobal.exists(metadataPath, false).getVersion();

        admin.topics().updatePartitionedTopic(topic.toString(), 2);

        assertThat(topicResources.persistentTopicExists(missingPartition).get(10, TimeUnit.SECONDS)).isTrue();
        assertThat(admin.topics().getSubscriptions(missingPartition.toString())).containsExactly("subscription");
        var metadata = resources.getPartitionedTopicMetadataAsync(topic, true).get(10, TimeUnit.SECONDS)
                .orElseThrow();
        assertThat(metadata.partitions).isEqualTo(2);
        assertThat(metadata.properties).isEqualTo(properties);
        assertThat(mockZooKeeperGlobal.exists(metadataPath, false).getVersion()).isEqualTo(metadataVersion);
    }

    @Test
    public void testIncrementPartitionsOfTopic() throws Exception {
        final String partitionedTopicName = "persistent://prop-xyz/use/ns1/test-topic-2";

        admin.topics().createPartitionedTopic(partitionedTopicName, 1);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 1);

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(partitionedTopicName).subscriptionName("sub-1")
                    .subscribe();

        admin.topics().updatePartitionedTopic(partitionedTopicName, 2);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 2);

        admin.topics().updatePartitionedTopic(partitionedTopicName, 10);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 10);

        admin.topics().updatePartitionedTopic(partitionedTopicName, 20);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 20);

        AtomicReference<Map<String, ? extends TopicStats>> partitionsStats = new AtomicReference<>();
        Awaitility.await().until(() -> {
            partitionsStats.set(admin.topics().getPartitionedStats(partitionedTopicName, true).getPartitions());
            return partitionsStats.get().size() == 20;
        });
        for (TopicStats topic : partitionsStats.get().values()) {
                assertEquals(topic.getSubscriptions().keySet(), List.of("sub-1"));
        }

        consumer.close();
    }

    @Test
    public void testIncrementPartitionsOfTopicWithSubscriptionProperties() throws Exception {
        final String partitionedTopicName = UUID.randomUUID()
                + "-testIncrementPartitionsOfTopicWithSubscriptionProperties";

        admin.topics().createPartitionedTopic(partitionedTopicName, 1);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 1);

        Map<String, String> properties = new HashMap<>();
        properties.put("method", "testIncrementPartitionsOfTopic");

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(partitionedTopicName)
                .subscriptionName("sub-1")
                .subscriptionProperties(properties)
                .subscribe();

        admin.topics().updatePartitionedTopic(partitionedTopicName, 20);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 20);

        assertEquals(admin.topics().getSubscriptions(
                TopicName.get(partitionedTopicName).getPartition(15).toString()), List.of("sub-1"));
        TopicStats stats = admin.topics()
                .getStats(TopicName.get(partitionedTopicName).getPartition(15).toString());
        Map<String, String> subscriptionProperties = stats.getSubscriptions()
                .get("sub-1").getSubscriptionProperties();
        Assert.assertEquals(properties, subscriptionProperties);
    }

    @Test
    public void testIncrementPartitionsDoesNotCopyInternalCursorProperties() throws Exception {
        String partitionedTopicName = UUID.randomUUID()
                + "-testIncrementPartitionsDoesNotCopyInternalCursorProperties";
        String subscriptionName = "sub-1";
        Map<String, String> subscriptionProperties = Map.of("property", "value");

        admin.topics().createPartitionedTopic(partitionedTopicName, 1);
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(partitionedTopicName)
                .subscriptionName(subscriptionName)
                .subscriptionProperties(subscriptionProperties)
                .subscribe();

        String sourcePartition = TopicName.get(partitionedTopicName).getPartition(0).toString();
        PersistentTopic sourceTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(sourcePartition)
                .orElseThrow();
        String internalProperty = CURSOR_INTERNAL_PROPERTY_PREFIX + "test";
        sourceTopic.getSubscription(subscriptionName).getCursor()
                .putCursorProperty(internalProperty, "internal-value").get();

        admin.topics().updatePartitionedTopic(partitionedTopicName, 2);

        String newPartition = TopicName.get(partitionedTopicName).getPartition(1).toString();
        PersistentTopic newTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(newPartition)
                .orElseThrow();
        Map<String, String> newCursorProperties = newTopic.getSubscription(subscriptionName)
                .getCursor().getCursorProperties();
        assertEquals(newCursorProperties, subscriptionProperties);
        assertFalse(newCursorProperties.containsKey(internalProperty));
    }

    @Test
    public void testIncrementPartitionsWithNoSubscriptions() throws Exception {
        final String partitionedTopicName =
                BrokerTestUtil.newUniqueName("persistent://prop-xyz/use/ns1/test-topic");

        admin.topics().createPartitionedTopic(partitionedTopicName, 1);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 1);

        @Cleanup
        Producer<String> consumer = pulsarClient.newProducer(Schema.STRING)
                .topic(partitionedTopicName)
                .create();

        admin.topics().updatePartitionedTopic(partitionedTopicName, 2);
        //zk update takes some time
        Awaitility.await().untilAsserted(() ->
                assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 2));

        admin.topics().updatePartitionedTopic(partitionedTopicName, 10);
        Awaitility.await().untilAsserted(() ->
                assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 10));

        admin.topics().updatePartitionedTopic(partitionedTopicName, 20);
        Awaitility.await().untilAsserted(() ->
                assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName).partitions, 20));
    }

    @Test
    public void testIncrementPartitionsWithReaders() throws Exception {
        TopicName partitionedTopicName = TopicName.get(
                BrokerTestUtil.newUniqueName("persistent://prop-xyz/use/ns1/test-topic"));

        admin.topics().createPartitionedTopic(partitionedTopicName.toString(), 1);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName.toString()).partitions, 1);

        @Cleanup
        Producer<String> consumer = pulsarClient.newProducer(Schema.STRING)
                .topic(partitionedTopicName.toString())
                .create();

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .topic(partitionedTopicName.getPartition(0).toString())
                .startMessageId(MessageId.earliest)
            .create();

        admin.topics().updatePartitionedTopic(partitionedTopicName.toString(), 2);
        assertEquals(admin.topics().getPartitionedTopicMetadata(partitionedTopicName.toString()).partitions, 2);

        assertEquals(admin.topics().getSubscriptions(partitionedTopicName.getPartition(0).toString()).size(), 1);

        // Partition-1 should not have subscriptions
        assertEquals(admin.topics().getSubscriptions(partitionedTopicName.getPartition(1).toString()),
                Collections.emptyList());
    }
}
