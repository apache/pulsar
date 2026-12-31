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

import static java.lang.Thread.sleep;
import static org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest.retryStrategically;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicMigratedException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.tests.TestRetrySupport;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "cluster-migration")
public class ClusterMigrationTest extends TestRetrySupport {

    protected String methodName;

    String namespace = "pulsar/migrationNs";
    String namespaceNotToMigrate = "pulsar/notToMigrateNs";
    TestBroker broker1, broker2, broker3, broker4;

    URL url1;
    URL urlTls1;
    PulsarService pulsar1;

    PulsarAdmin admin1;

    URL url2;
    URL urlTls2;
    PulsarService pulsar2;
    PulsarAdmin admin2;

    URL url3;
    URL urlTls3;
    PulsarService pulsar3;
    PulsarAdmin admin3;

    URL url4;
    URL urlTls4;
    PulsarService pulsar4;
    PulsarAdmin admin4;

    String loadManagerClassName;

    // The clients share their thread pools, so closing one doesn't wait out the 2 s quiet period of shutting down its
    // own event loop
    PulsarClientSharedResources clientResources;

    @DataProvider(name = "NamespaceMigrationTopicSubscriptionTypes")
    public Object[][] namespaceMigrationSubscriptionTypes() {
        return new Object[][] {
            {SubscriptionType.Shared, true, false},
            {SubscriptionType.Shared, false, true},
            {SubscriptionType.Shared, true, true},
        };
    }

    @DataProvider(name = "loadManagerClassName")
    public static Object[][] loadManagerClassName() {
        return new Object[][]{
                {ModularLoadManagerImpl.class.getName()},
                {ExtensibleLoadManagerImpl.class.getName()}
        };
    }

    @Factory(dataProvider = "loadManagerClassName")
    public ClusterMigrationTest(String loadManagerClassName) {
        this.loadManagerClassName = loadManagerClassName;
    }

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        incrementSetupNumber();

        log.info("--- Starting ReplicatorTestBase::setup ---");

        clientResources = PulsarClientSharedResources.builder().build();
        broker1 = new TestBroker("r1", loadManagerClassName, clientResources);
        broker2 = new TestBroker("r2", loadManagerClassName, clientResources);
        broker3 = new TestBroker("r3", loadManagerClassName, clientResources);
        broker4 = new TestBroker("r4", loadManagerClassName, clientResources);

        pulsar1 = broker1.getPulsarService();
        url1 = URI.create(pulsar1.getWebServiceAddress()).toURL();
        urlTls1 = URI.create(pulsar1.getWebServiceAddressTls()).toURL();
        admin1 = PulsarAdmin.builder().serviceHttpUrl(url1.toString()).build();

        pulsar2 = broker2.getPulsarService();
        url2 = URI.create(pulsar2.getWebServiceAddress()).toURL();
        urlTls2 = URI.create(pulsar2.getWebServiceAddressTls()).toURL();
        admin2 = PulsarAdmin.builder().serviceHttpUrl(url2.toString()).build();

        pulsar3 = broker3.getPulsarService();
        url3 = URI.create(pulsar3.getWebServiceAddress()).toURL();
        urlTls3 = URI.create(pulsar3.getWebServiceAddressTls()).toURL();
        admin3 = PulsarAdmin.builder().serviceHttpUrl(url3.toString()).build();

        pulsar4 = broker4.getPulsarService();
        url4 = URI.create(pulsar4.getWebServiceAddress()).toURL();
        urlTls4 = URI.create(pulsar4.getWebServiceAddressTls()).toURL();
        admin4 = PulsarAdmin.builder().serviceHttpUrl(url4.toString()).build();


        admin1.clusters().createCluster("r1",
                ClusterData.builder().serviceUrl(url1.toString()).serviceUrlTls(urlTls1.toString())
                        .brokerServiceUrl(pulsar1.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar1.getBrokerServiceUrlTls()).build());
        admin3.clusters().createCluster("r1",
                ClusterData.builder().serviceUrl(url1.toString()).serviceUrlTls(urlTls1.toString())
                        .brokerServiceUrl(pulsar1.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar1.getBrokerServiceUrlTls()).build());
        admin2.clusters().createCluster("r2",
                ClusterData.builder().serviceUrl(url2.toString()).serviceUrlTls(urlTls2.toString())
                        .brokerServiceUrl(pulsar2.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar2.getBrokerServiceUrlTls()).build());
        admin4.clusters().createCluster("r2",
                ClusterData.builder().serviceUrl(url2.toString()).serviceUrlTls(urlTls2.toString())
                        .brokerServiceUrl(pulsar2.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar2.getBrokerServiceUrlTls()).build());

        admin1.clusters().createCluster("r3",
                ClusterData.builder().serviceUrl(url3.toString()).serviceUrlTls(urlTls3.toString())
                        .brokerServiceUrl(pulsar3.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar3.getBrokerServiceUrlTls()).build());

        admin3.clusters().createCluster("r3",
                ClusterData.builder().serviceUrl(url3.toString()).serviceUrlTls(urlTls3.toString())
                        .brokerServiceUrl(pulsar3.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar3.getBrokerServiceUrlTls()).build());

        admin2.clusters().createCluster("r4",
                ClusterData.builder().serviceUrl(url4.toString()).serviceUrlTls(urlTls4.toString())
                        .brokerServiceUrl(pulsar4.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar4.getBrokerServiceUrlTls()).build());
        admin4.clusters().createCluster("r4",
                ClusterData.builder().serviceUrl(url4.toString()).serviceUrlTls(urlTls4.toString())
                        .brokerServiceUrl(pulsar4.getBrokerServiceUrl())
                        .brokerServiceUrlTls(pulsar4.getBrokerServiceUrlTls()).build());

        // Setting r3 as replication cluster for r1
        updateTenantInfo(admin1, "pulsar",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"), Sets.newHashSet("r1", "r3")));
        updateTenantInfo(admin3, "pulsar",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"), Sets.newHashSet("r1", "r3")));
        admin1.namespaces().createNamespace(namespace, Sets.newHashSet("r1", "r3"));
        admin3.namespaces().createNamespace(namespace);
        admin1.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("r1", "r3"), false);
        admin1.namespaces().createNamespace(namespaceNotToMigrate, Sets.newHashSet("r1", "r3"));
        admin3.namespaces().createNamespace(namespaceNotToMigrate);
        admin1.namespaces().setNamespaceReplicationClusters(namespaceNotToMigrate, Sets.newHashSet("r1", "r3"), false);

        // Setting r4 as replication cluster for r2
        updateTenantInfo(admin2, "pulsar",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"), Sets.newHashSet("r2", "r4")));
        updateTenantInfo(admin4, "pulsar",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"), Sets.newHashSet("r2", "r4")));
        admin2.namespaces().createNamespace(namespace, Sets.newHashSet("r2", "r4"));
        admin4.namespaces().createNamespace(namespace);
        admin2.namespaces().setNamespaceReplicationClusters(namespace, Sets.newHashSet("r2", "r4"), false);
        admin2.namespaces().createNamespace(namespaceNotToMigrate, Sets.newHashSet("r2", "r4"));
        admin4.namespaces().createNamespace(namespaceNotToMigrate);
        admin2.namespaces().setNamespaceReplicationClusters(namespaceNotToMigrate, Sets.newHashSet("r2", "r4"), false);

        assertEquals(admin1.clusters().getCluster("r1").getServiceUrl(), url1.toString());
        assertEquals(admin2.clusters().getCluster("r2").getServiceUrl(), url2.toString());
        assertEquals(admin3.clusters().getCluster("r3").getServiceUrl(), url3.toString());
        assertEquals(admin4.clusters().getCluster("r4").getServiceUrl(), url4.toString());
        assertEquals(admin1.clusters().getCluster("r1").getBrokerServiceUrl(), pulsar1.getBrokerServiceUrl());
        assertEquals(admin2.clusters().getCluster("r2").getBrokerServiceUrl(), pulsar2.getBrokerServiceUrl());
        assertEquals(admin3.clusters().getCluster("r3").getBrokerServiceUrl(), pulsar3.getBrokerServiceUrl());
        assertEquals(admin4.clusters().getCluster("r4").getBrokerServiceUrl(), pulsar4.getBrokerServiceUrl());

        sleep(100);
        log.info("--- ReplicatorTestBase::setup completed ---");

    }

    protected void updateTenantInfo(PulsarAdmin admin, String tenant, TenantInfoImpl tenantInfo) throws Exception {
        if (!admin.tenants().getTenants().contains(tenant)) {
            admin.tenants().createTenant(tenant, tenantInfo);
        } else {
            admin.tenants().updateTenant(tenant, tenantInfo);
        }
    }

    /**
     * The brokers are shared by the test methods. Undo the migration settings a previous method enabled and pick up
     * the brokers it restarted. After a failed method, {@link TestRetrySupport} replaces the brokers instead.
     */
    @BeforeMethod(alwaysRun = true)
    public void resetMigration() throws Exception {
        pulsar1 = broker1.getPulsarService();
        pulsar2 = broker2.getPulsarService();
        pulsar3 = broker3.getPulsarService();
        pulsar4 = broker4.getPulsarService();
        admin1.clusters().updateClusterMigration("r1", false, new ClusterUrl());
        admin1.namespaces().updateMigrationState(namespace, false);
        pulsar1.getConfig().setClusterMigrationAutoResourceCreation(false);
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    protected void cleanup() throws Exception {
        markCurrentSetupNumberCleaned();
        log.info("--- Shutting down ---");
        // setup() may have failed part way, and TestRetrySupport may call this method again
        for (PulsarAdmin admin : Arrays.asList(admin1, admin2, admin3, admin4)) {
            if (admin != null) {
                admin.close();
            }
        }
        for (TestBroker broker : Arrays.asList(broker1, broker2, broker3, broker4)) {
            if (broker != null) {
                broker.cleanup();
            }
        }
        if (clientResources != null) {
            clientResources.close();
        }
        admin1 = admin2 = admin3 = admin4 = null;
        broker1 = broker2 = broker3 = broker4 = null;
        clientResources = null;
    }

    @BeforeMethod(alwaysRun = true)
    public void beforeMethod(Method m) throws Exception {
        methodName = m.getName();
    }

    @Test
    public void testClusterMigrationWithOnlyNonDurableSubscriptions() throws Exception {
        pulsar1.getConfig().setClusterMigrationAutoResourceCreation(true);
        String namespaceName = createReaderMigrationNamespace();
        String topicName = "persistent://" + namespaceName + "/reader-only";
        String subscriptionName = "reader-sub";
        admin1.topics().createNonPartitionedTopic(topicName);
        assertThat(admin2.topics().getList(namespaceName)).doesNotContain(topicName);
        assertThat(pulsar2.getBrokerService().isAllowAutoTopicCreationAsync(topicName)
                .get(10, TimeUnit.SECONDS)).isTrue();

        @Cleanup
        PulsarClient sourceClient = PulsarClient.builder().serviceUrl(url1.toString())
                .sharedResources(clientResources).build();
        @Cleanup
        Reader<byte[]> reader = sourceClient.newReader().topic(topicName).subscriptionName(subscriptionName)
                .startMessageId(MessageId.earliest).create();
        var sourceSubscriptions = admin1.topics().getStats(topicName).getSubscriptions();
        assertThat(sourceSubscriptions).containsOnlyKeys(subscriptionName);
        assertThat(sourceSubscriptions.get(subscriptionName).isDurable()).isFalse();

        PersistentTopic sourceTopic = (PersistentTopic) pulsar1.getBrokerService()
                .getTopicReference(topicName).orElseThrow();
        ClusterUrl destination = new ClusterUrl(url2.toString(), null, pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, destination);
        awaitProducerMigration(sourceTopic);

        // Wait for the Reader before creating a producer, so only the Reader can create the topic.
        var subscriptions = Awaitility.await().atMost(15, TimeUnit.SECONDS)
                .ignoreException(PulsarAdminException.NotFoundException.class)
                .until(() -> admin2.topics().getStats(topicName).getSubscriptions(),
                        current -> current.containsKey(subscriptionName));
        assertThat(subscriptions).containsOnlyKeys(subscriptionName);
        assertThat(subscriptions.get(subscriptionName).isDurable())
                .as("The Reader must retain its non-durable subscription on the destination").isFalse();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin2.topics().getStats(topicName).getSubscriptions()
                        .get(subscriptionName).getConsumers()).hasSize(1));

        @Cleanup
        PulsarClient destinationClient = PulsarClient.builder().serviceUrl(url2.toString())
                .sharedResources(clientResources).build();
        @Cleanup
        Producer<byte[]> producer = destinationClient.newProducer().topic(topicName).create();
        producer.send("after migration".getBytes());
        Message<byte[]> received = reader.readNext(5, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(received.getData()).isEqualTo("after migration".getBytes());
    }

    @Test
    public void testReaderMigrationWhenDestinationTopicAutoCreationIsDisabled() throws Exception {
        pulsar1.getConfig().setClusterMigrationAutoResourceCreation(true);
        String namespaceName = createReaderMigrationNamespace();
        String topicName = "persistent://" + namespaceName + "/reader-only";
        admin1.topics().createNonPartitionedTopic(topicName);
        admin2.namespaces().setAutoTopicCreation(namespaceName,
                AutoTopicCreationOverride.builder().allowAutoTopicCreation(false).build());
        assertThat(pulsar2.getBrokerService().isAllowAutoTopicCreationAsync(topicName)
                .get(10, TimeUnit.SECONDS)).isFalse();
        assertThat(admin2.topics().getList(namespaceName)).doesNotContain(topicName);

        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(url1.toString())
                .sharedResources(clientResources).build();
        @Cleanup
        Reader<byte[]> reader = client.newReader().topic(topicName).subscriptionName("reader-sub")
                .startMessageId(MessageId.earliest).create();
        assertThat(reader.isConnected()).isTrue();
        var pendingRead = reader.readNextAsync();
        assertThat(pendingRead).isNotDone();

        PersistentTopic sourceTopic = (PersistentTopic) pulsar1.getBrokerService()
                .getTopicReference(topicName).orElseThrow();
        ClusterUrl destination = new ClusterUrl(url2.toString(), null, pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, destination);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(() -> sourceTopic.getMigratedClusterUrlAsync().get(5, TimeUnit.SECONDS).isPresent());
        sourceTopic.checkClusterMigration().get(10, TimeUnit.SECONDS);
        assertThat(sourceTopic.isMigrated()).as("The source topic should complete migration").isTrue();

        // A missing destination topic prevents the same Reader from resubscribing.
        assertThatThrownBy(() -> pendingRead.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
        assertThat(reader.isConnected()).isFalse();
        assertThat(admin2.topics().getList(namespaceName)).doesNotContain(topicName);
    }

    @Test
    public void testPersistentTopicReloadHonorsClusterMigration() throws Exception {
        String sourceNamespaceName = BrokerTestUtil.newUniqueName("pulsar/reload");
        admin1.namespaces().createNamespace(sourceNamespaceName, Set.of("r1"));
        String topicName = "persistent://" + sourceNamespaceName + "/topic";
        admin1.topics().createNonPartitionedTopic(topicName);
        admin1.topics().unload(topicName);
        BrokerService sourceBrokerService = pulsar1.getBrokerService();
        assertThat(sourceBrokerService.getTopic(topicName, false).get(10, TimeUnit.SECONDS))
                .as("topic %s should reload before cluster migration", topicName)
                .isPresent();

        admin1.topics().unload(topicName);
        ClusterUrl destinationClusterUrl = new ClusterUrl(url2.toString(), null, pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, destinationClusterUrl);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> admin1.clusters().getClusterMigration("r1")
                .isMigrated());
        assertThatThrownBy(
                () -> sourceBrokerService.getTopic(topicName, false).get(10, TimeUnit.SECONDS),
                "reload of topic %s should be rejected after cluster migration", topicName)
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TopicMigratedException.class);
    }

    /**
     * Applies the migration to the topics the way the broker's periodic check does, which is disabled in these tests.
     * A check that finds a replication backlog only terminates the topic and holds its producers back until a later
     * check finds the replicator caught up.
     */
    private static void awaitProducerMigration(AbstractTopic... topics) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).ignoreExceptions().untilAsserted(() -> {
            for (AbstractTopic topic : topics) {
                topic.checkClusterMigration().get();
                assertTrue(topic.shouldProducerMigrate(),
                        "The migration still holds back the producers of " + topic.getName());
            }
        });
    }

    /**
     * Test producer/consumer migration: using persistent/non-persistent topic and all types of subscriptions.
     * (1) Producer1 and consumer1 connect to cluster-1
     * (2) Close consumer1 to build backlog and publish messages using producer1
     * (3) Migrate topic to cluster-2
     * (4) Validate producer-1 is connected to cluster-2
     * (5) create consumer1, drain backlog and migrate and reconnect to cluster-2
     * (6) Create new consumer2 with different subscription on cluster-1,
     *     which immediately migrate and reconnect to cluster-2
     * (7) Create producer-2 directly to cluster-2
     * (8) Create producer-3 on cluster-1 which should be redirected to cluster-2
     * (8) Publish messages using producer1, producer2, and producer3
     * (9) Consume all messages by both consumer1 and consumer2
     * (10) Create Producer/consumer on non-migrated cluster and verify their connection with cluster-1
     * (11) Restart Broker-1 and connect producer/consumer on cluster-1
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testClusterMigration() throws Exception {
        log.info("--- Starting ReplicatorTest::testClusterMigration ---");
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");

        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-1 producer/consumer
        Producer<byte[]> producer1 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> consumer1 = client1.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s1").subscribe();
        AbstractTopic topic1 = (AbstractTopic) pulsar1.getBrokerService().getTopic(topicName, false).getNow(null).get();
        retryStrategically((test) -> !topic1.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !topic1.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(topic1.getProducers().isEmpty());
        assertFalse(topic1.getSubscriptions().isEmpty());

        // build backlog
        consumer1.close();
        int n = 5;
        for (int i = 0; i < n; i++) {
            producer1.send("test1".getBytes());
        }

        @Cleanup
        PulsarClient client2 = PulsarClient.builder().serviceUrl(url2.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-2 producer/consumer
        Producer<byte[]> producer2 = client2.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster2-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic topic2 = (AbstractTopic) pulsar2.getBrokerService().getTopic(topicName, false).getNow(null).get();
        assertFalse(topic2.getProducers().isEmpty());

        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, migratedUrl);
        assertEquals(admin1.clusters().getClusterMigration("r1").getMigratedClusterUrl(), migratedUrl);

        awaitProducerMigration(topic1);

        log.info("before sending message");
        sleep(1000);
        producer1.sendAsync("test1".getBytes());

        // producer is disconnected from cluster-1
        retryStrategically((test) -> topic1.getProducers().isEmpty(), 10, 500);
        log.info("before asserting");
        assertTrue(topic1.getProducers().isEmpty());

        // create 3rd producer on cluster-1 which should be redirected to cluster-2
        Producer<byte[]> producer3 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-2").messageRoutingMode(MessageRoutingMode.SinglePartition).create();

        // producer is connected with cluster-2
        retryStrategically((test) -> topic2.getProducers().size() == 3, 10, 500);
        assertTrue(topic2.getProducers().size() == 3);

        // try to consume backlog messages from cluster-1
        consumer1 = client1.newConsumer().topic(topicName).subscriptionName("s1").subscribe();
        for (int i = 0; i < n; i++) {
            Message<byte[]> msg = consumer1.receive();
            assertEquals(msg.getData(), "test1".getBytes());
            consumer1.acknowledge(msg);
        }
        // after consuming all messages, consumer should have disconnected
        // from cluster-1 and reconnect with cluster-2
        retryStrategically((test) -> !topic2.getSubscriptions().isEmpty(), 10, 500);
        assertFalse(topic2.getSubscriptions().isEmpty());

        topic1.checkClusterMigration().get();
        final var replicators = topic1.getReplicators();
        replicators.forEach((r, replicator) -> {
            assertFalse(replicator.isConnected());
        });

        assertTrue(topic1.getSubscriptions().isEmpty());

        // not also create a new consumer which should also reconnect to cluster-2
        Consumer<byte[]> consumer2 = client1.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s2").subscribe();
        retryStrategically((test) -> topic2.getSubscription("s2") != null, 10, 500);
        assertFalse(topic2.getSubscription("s2").getConsumers().isEmpty());

        // new sub on migration topic must be redirected immediately
        Consumer<byte[]> consumerM = client1.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("sM").subscribe();
        assertFalse(pulsar2.getBrokerService().getTopicReference(topicName).get().getSubscription("sM").getConsumers()
                .isEmpty());
        consumerM.close();

        // migrate topic after creating subscription
        String newTopicName = topicName + "-new";
        consumerM = client1.newConsumer().topic(newTopicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("sM").subscribe();
        retryStrategically((t) -> pulsar2.getBrokerService().getTopicReference(newTopicName).isPresent(), 5, 100);
        pulsar2.getBrokerService().getTopicReference(newTopicName).get().checkClusterMigration().get();
        retryStrategically((t) ->
        pulsar2.getBrokerService().getTopicReference(newTopicName).isPresent()
        && pulsar2.getBrokerService().getTopicReference(newTopicName).get().getSubscription("sM")
                .getConsumers().isEmpty(), 5, 100);
        assertFalse(pulsar2.getBrokerService().getTopicReference(newTopicName).get()
                .getSubscription("sM").getConsumers()
                .isEmpty());
        consumerM.close();

        // publish messages to cluster-2 and consume them
        for (int i = 0; i < n; i++) {
            producer1.send("test2".getBytes());
            producer2.send("test2".getBytes());
            producer3.send("test2".getBytes());
        }
        log.info("Successfully published messages by migrated producers");
        // Ack the messages: restarting broker-1 below fails the subscribe request that consumer2 sent there before
        // it was redirected, and the client then subscribes consumer2 again, which redelivers its unacked messages.
        for (int i = 0; i < n * 3; i++) {
            Message<byte[]> msg1 = consumer1.receive(2, TimeUnit.SECONDS);
            assertEquals(msg1.getData(), "test2".getBytes());
            consumer1.acknowledge(msg1);
            Message<byte[]> msg2 = consumer2.receive(2, TimeUnit.SECONDS);
            assertEquals(msg2.getData(), "test2".getBytes());
            consumer2.acknowledge(msg2);
        }

        // create non-migrated topic which should connect to cluster-1
        String diffTopic = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");
        Consumer<byte[]> consumerDiff = client1.newConsumer().topic(diffTopic).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s1-d").subscribe();
        Producer<byte[]> producerDiff = client1.newProducer().topic(diffTopic).enableBatching(false)
                .producerName("cluster1-d").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic topicDiff = (AbstractTopic) pulsar2.getBrokerService().getTopic(diffTopic, false)
                .getNow(null).get();
        assertNotNull(topicDiff);
        for (int i = 0; i < n; i++) {
            producerDiff.send("diff".getBytes());
            assertEquals(consumerDiff.receive(2, TimeUnit.SECONDS).getData(), "diff".getBytes());
        }

        // restart broker-1
        broker1.restart();
        Producer<byte[]> producer4 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-4").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> consumer3 = client1.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s3").subscribe();
        retryStrategically((test) -> topic2.getProducers().size() == 4, 10, 500);
        assertTrue(topic2.getProducers().size() == 4);
        retryStrategically((test) -> topic2.getSubscription("s3") != null, 10, 500);
        assertFalse(topic2.getSubscription("s3").getConsumers().isEmpty());
        for (int i = 0; i < n; i++) {
            producer4.send("test3".getBytes());
            assertEquals(consumer1.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
            assertEquals(consumer2.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
            assertEquals(consumer3.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
        }

        client1.close();
        client2.close();
        log.info("Successfully consumed messages by migrated consumers");
    }

    /**
     * A consumer and a producer created on a migrated cluster are redirected to the new cluster without an answer to
     * their subscribe and producer requests, which stay pending on the connection to the old cluster. When that
     * connection closes and fails those requests, the consumer and the producer, already connected to the new
     * cluster, must stay connected: a consumer that subscribes again drops the messages in its receiver queue.
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testRedirectedConsumerAndProducerIgnoreTheirFirstAttempt() throws Exception {
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");

        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .build();
        // Load the topic on broker-1, through the connection that all of client1's handlers share
        ProducerImpl<byte[]> producer1 = (ProducerImpl<byte[]>) client1.newProducer().topic(topicName).create();
        ClientCnx cnx1 = producer1.getClientCnx();
        AbstractTopic topic1 = (AbstractTopic) pulsar1.getBrokerService().getTopic(topicName, false).getNow(null).get();

        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, migratedUrl);
        Awaitility.await().ignoreExceptions().untilAsserted(() -> {
            topic1.checkClusterMigration().get();
            assertTrue(topic1.isMigrated());
        });

        Consumer<byte[]> consumer = client1.newConsumer().topic(topicName).subscriptionName("s1").subscribe();
        Producer<byte[]> producer = client1.newProducer().topic(topicName).create();
        int n = 5;
        for (int i = 0; i < n; i++) {
            producer.send(("msg-" + i).getBytes());
        }
        Awaitility.await().untilAsserted(
                () -> assertEquals(((ConsumerImpl<byte[]>) consumer).numMessagesInQueue(), n));

        // Close cnx1 from its event loop, so that the task submitted next runs after the disconnection is handled
        cnx1.ctx().executor().submit(() -> cnx1.ctx().channel().close()).get();
        cnx1.ctx().executor().submit(() -> { }).get();

        assertTrue(consumer.isConnected(), "The consumer reconnected for its first subscribe attempt");
        assertTrue(producer.isConnected(), "The producer reconnected for its first attempt");
        for (int i = 0; i < n; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(msg, "Message " + i + " was dropped from the receiver queue");
            assertEquals(msg.getData(), ("msg-" + i).getBytes());
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testClusterMigrationWithReplicationBacklog() throws Exception {
        log.info("--- Starting ReplicatorTest::testClusterMigrationWithReplicationBacklog ---");
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");

        // The producers retry while the replication backlog holds back their migration: cap the backoff so that they
        // reach the green cluster soon after the backlog drains
        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .maxBackoffInterval(1, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        @Cleanup
        PulsarClient client3 = PulsarClient.builder().serviceUrl(url3.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-1 producer/consumer
        Producer<byte[]> producer1 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> consumer1 = client1.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s1").subscribe();

        // cluster-3 consumer
        Consumer<byte[]> consumer3 = client3.newConsumer().topic(topicName).subscriptionType(SubscriptionType.Shared)
                .subscriptionName("s1").subscribe();
        AbstractTopic topic1 = (AbstractTopic) pulsar1.getBrokerService().getTopic(topicName, false).getNow(null).get();

        Awaitility.await()
                .untilAsserted(() -> assertFalse(topic1.getProducers().isEmpty()));
        Awaitility.await()
                .untilAsserted(() -> assertFalse(topic1.getSubscriptions().isEmpty()));

        // build backlog
        consumer1.close();
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(topic1.getReplicators().size(), 1));

        // stop service in the replication cluster to build replication backlog
        broker3.stop();
        Awaitility.await()
                .untilAsserted(() -> assertNull(broker3.getPulsarService()));

        // publish messages into topic in "r1" cluster
        int n = 5;
        for (int i = 0; i < n; i++) {
            producer1.send("test1".getBytes());
        }
        Awaitility.await()
                .untilAsserted(() -> assertTrue(topic1.isReplicationBacklogExist()));

        @Cleanup
        PulsarClient client2 = PulsarClient.builder().serviceUrl(url2.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-2 producer/consumer
        Producer<byte[]> producer2 = client2.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster2-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic topic2 = (AbstractTopic) pulsar2.getBrokerService().getTopic(topicName, false).getNow(null).get();
        log.info().attr("topic", topic2.getName()).log("Name of topic 2");
        assertFalse(topic2.getProducers().isEmpty());

        Awaitility.await().atMost(20, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(topic2.getReplicators().size(), 1));
        log.info("replicators should be ready");

        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), pulsar2.getBrokerServiceUrlTls());
        admin1.clusters().updateClusterMigration("r1", true, migratedUrl);
        log.info("update cluster migration called");

        Awaitility.await().untilAsserted(() -> {
            topic1.checkClusterMigration().get();
            assertTrue(topic1.isMigrated());
        });

        producer1.sendAsync("test1".getBytes());

        // producer is disconnected from cluster-1
        Awaitility.await()
                .untilAsserted(() -> assertTrue(topic1.getProducers().isEmpty()));

        // verify that the disconnected producer is not redirected
        // to replication cluster since there is replication backlog.
        assertEquals(topic2.getProducers().size(), 1);

        // Restart the service in cluster "r3".
        broker3.restart();
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(() -> assertNotNull(broker3.getPulsarService()));
        pulsar3 = broker3.getPulsarService();

        // verify that the replication backlog drains once service in cluster "r3" is restarted.
        // The replicator from r1 needs to reconnect to the restarted broker3, which may take time
        // as the new broker's load manager channel needs to be fully initialized.
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(() -> assertFalse(topic1.isReplicationBacklogExist()));

        // verify that the producer1 is now connected to migrated cluster "r2" since backlog is cleared.
        topic1.checkClusterMigration().get();

        // verify that the producer1 is now connected to migrated cluster "r2" since backlog is cleared.
        // The producer reconnection uses exponential backoff after TopicMigratedException, so
        // it may take a while for the producer to reconnect to the migrated cluster.
        Awaitility.await().atMost(90, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(topic2.getProducers().size(), 2));

        client1.close();
        client2.close();
        client3.close();
    }

    /**
     * This test validates that blue cluster first creates list of subscriptions into green cluster so, green cluster
     * will not lose the data if producer migrates.
     *
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testClusterMigrationWithResourceCreated() throws Exception {
        log.info("--- Starting testClusterMigrationWithResourceCreated ---");

        String tenant = "pulsar2";
        String namespace = tenant + "/migration";
        String greenClusterName = pulsar2.getConfig().getClusterName();
        ensureMigrationClusters();

        admin1.tenants().createTenant(tenant, new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"),
                Sets.newHashSet("r1", greenClusterName)));
        // broker should handle already tenant creation
        admin2.tenants().createTenant(tenant, new TenantInfoImpl(Sets.newHashSet("appid1", "appid2", "appid3"),
                Sets.newHashSet("r1", greenClusterName)));
        admin1.namespaces().createNamespace(namespace, Sets.newHashSet("r1", greenClusterName));

        final String topicName = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/migrationTopic");

        broker1.getPulsarService().getConfig().setClusterMigrationAutoResourceCreation(true);
        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-1 producer/consumer
        Producer<byte[]> producer1 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        // create subscriptions
        admin1.topics().createSubscription(topicName, "s1", MessageId.earliest);
        admin1.topics().createSubscription(topicName, "s2", MessageId.earliest);
        String readerSubscription = "reader-sub";
        Reader<byte[]> reader = client1.newReader().topic(topicName).subscriptionName(readerSubscription)
                .startMessageId(MessageId.earliest).create();
        assertThat(admin1.topics().getStats(topicName).getSubscriptions().get(readerSubscription).isDurable())
                .as("Reader subscription %s should be non-durable on the source cluster", readerSubscription)
                .isFalse();

        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), pulsar2.getBrokerServiceUrlTls());
        admin1.clusters().updateClusterMigration("r1", true, migratedUrl);

        PersistentTopic topic1 = (PersistentTopic) pulsar1.getBrokerService().getTopic(topicName, false).getNow(null)
                .get();
        awaitProducerMigration(topic1);

        assertNotNull(admin2.tenants().getTenantInfo(tenant));
        assertNotNull(admin2.namespaces().getPolicies(namespace));
        List<String> subLists = admin2.topics().getSubscriptions(topicName);
        assertTrue(subLists.contains("s1"));
        assertTrue(subLists.contains("s2"));

        var targetSubscriptions = Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(() -> admin2.topics().getStats(topicName).getSubscriptions(),
                        subscriptions -> subscriptions.containsKey(readerSubscription));
        assertThat(targetSubscriptions.get("s1").isDurable())
                .as("Subscription s1 should be durable on the destination cluster")
                .isTrue();
        assertThat(targetSubscriptions.get("s2").isDurable())
                .as("Subscription s2 should be durable on the destination cluster")
                .isTrue();
        assertThat(targetSubscriptions.get(readerSubscription).isDurable())
                .as("Reader subscription %s should remain non-durable after migration", readerSubscription)
                .isFalse();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var subscription = admin2.topics().getStats(topicName).getSubscriptions().get(readerSubscription);
            assertThat(subscription).isNotNull();
            assertThat(subscription.getConsumers()).isNotEmpty();
        });

        int n = 5;
        for (int i = 0; i < n; i++) {
            producer1.send("test1".getBytes());
        }

        Message<byte[]> message = reader.readNext(5, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(message.getData()).isEqualTo("test1".getBytes());
        reader.close();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin2.topics().getSubscriptions(topicName)).doesNotContain(readerSubscription));

        Consumer<byte[]> consumer1 = client1.newConsumer().topic(topicName).subscriptionName("s1").subscribe();
        for (int i = 0; i < n; i++) {
            assertNotNull(consumer1.receive());
        }

        consumer1.close();
        producer1.close();

        // publish to new topic which should be redirected immediately
        String newTopic = topicName + "-new";
        producer1 = client1.newProducer().topic(newTopic).enableBatching(false)
                .producerName("cluster1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        retryStrategically((test) -> {
            try {
                pulsar2.getBrokerService().getTopic(newTopic, false).getNow(null).get();
                return true;
            } catch (Exception e) {
                // ok
            }
            return false;
        }, 10, 500);
        PersistentTopic pulsar2Topic = (PersistentTopic) pulsar2.getBrokerService()
                .getTopic(newTopic, false).getNow(null)
                .get();
        retryStrategically((test) -> {
            try {
                return !pulsar2Topic.getProducers().isEmpty();
            } catch (Exception e) {
                return false;
            }
        }, 10, 500);
        assertFalse(pulsar2Topic.getProducers().isEmpty());
        consumer1 = client1.newConsumer().topic(newTopic).subscriptionName("s1").subscribe();
        retryStrategically((test) -> {
            try {
                return !pulsar2Topic.getSubscription("s1").getConsumers().isEmpty();
            } catch (Exception e) {
                return false;
            }
        }, 10, 500);
        assertFalse(pulsar2Topic.getSubscription("s1").getConsumers().isEmpty());

        client1.close();
    }

    @SuppressWarnings("deprecation")
    @Test(dataProvider = "NamespaceMigrationTopicSubscriptionTypes")
    public void testNamespaceMigration(SubscriptionType subType, boolean isClusterMigrate, boolean isNamespaceMigrate)
            throws Exception {
        log.info("--- Starting Test::testNamespaceMigration ---");
        // topic for the namespace1 (to be migrated)
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");
        // topic for namespace2 (not to be migrated)
        final String topicName2 = BrokerTestUtil
                .newUniqueName("persistent://" + namespaceNotToMigrate + "/migrationTopic");

        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // blue cluster - namespace1 - producer/consumer
        Producer<byte[]> blueProducerNs11 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("blue-producer-ns1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> blueConsumerNs11 = client1.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("s1").subscribe();
        AbstractTopic blueTopicNs11 = (AbstractTopic) pulsar1.getBrokerService()
                .getTopic(topicName, false).getNow(null).get();
        retryStrategically((test) -> !blueTopicNs11.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !blueTopicNs11.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(blueTopicNs11.getProducers().isEmpty());
        assertFalse(blueTopicNs11.getSubscriptions().isEmpty());

        // blue cluster - namespace2 - producer/consumer
        Producer<byte[]> blueProducerNs21 = client1.newProducer().topic(topicName2).enableBatching(false)
                .producerName("blue-producer-ns2-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> blueConsumerNs21 = client1.newConsumer().topic(topicName2).subscriptionType(subType)
                .subscriptionName("s1").subscribe();
        AbstractTopic blueTopicNs21 = (AbstractTopic) pulsar1.getBrokerService().getTopic(topicName2, false)
                .getNow(null).get();
        retryStrategically((test) -> !blueTopicNs21.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !blueTopicNs21.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(blueTopicNs21.getProducers().isEmpty());
        assertFalse(blueTopicNs21.getSubscriptions().isEmpty());

        // build backlog on the blue cluster
        blueConsumerNs11.close();
        blueConsumerNs21.close();
        int n = 5;
        for (int i = 0; i < n; i++) {
            blueProducerNs11.send("test1".getBytes());
            blueProducerNs21.send("test1".getBytes());
        }

        @Cleanup
        PulsarClient client2 = PulsarClient.builder().serviceUrl(url2.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // green cluster - namespace1 - producer/consumer
        Producer<byte[]> greenProducerNs11 = client2.newProducer().topic(topicName).enableBatching(false)
                .producerName("green-producer-ns1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic greenTopicNs11 = (AbstractTopic) pulsar2.getBrokerService().getTopic(topicName, false)
                .getNow(null).get();
        assertFalse(greenTopicNs11.getProducers().isEmpty());

        // green cluster - namespace2 - producer/consumer
        Producer<byte[]> greenProducerNs21 = client2.newProducer().topic(topicName2).enableBatching(false)
                .producerName("cluster2-nm1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic greenTopicNs21 = (AbstractTopic) pulsar2.getBrokerService()
                .getTopic(topicName2, false).getNow(null).get();
        assertFalse(greenTopicNs21.getProducers().isEmpty());

        // blue - green cluster migration
        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), pulsar2.getBrokerServiceUrlTls());
        admin1.clusters().updateClusterMigration("r1", isClusterMigrate, migratedUrl);
        admin1.namespaces().updateMigrationState(namespace, isNamespaceMigrate);

        if (isClusterMigrate) {
            awaitProducerMigration(blueTopicNs11, blueTopicNs21);
        } else {
            awaitProducerMigration(blueTopicNs11);
        }

        log.info("before sending message");
        sleep(1000);
        blueProducerNs11.sendAsync("test1".getBytes());
        blueProducerNs21.sendAsync("test1".getBytes());

        // producer is disconnected from blue for namespace1 as cluster or namespace migration is enabled
        retryStrategically((test) -> blueTopicNs11.getProducers().isEmpty(), 10, 500);
        assertTrue(blueTopicNs11.getProducers().isEmpty());

        if (isClusterMigrate){
            // producer is disconnected from blue for namespace2 if cluster migration is enabled
            retryStrategically((test) -> blueTopicNs21.getProducers().isEmpty(), 10, 500);
            assertTrue(blueTopicNs21.getProducers().isEmpty());
        } else {
            // producer is not disconnected from blue for namespace2 if namespace migration is disabled
            retryStrategically((test) -> !blueTopicNs21.getProducers().isEmpty(), 10, 500);
            assertTrue(!blueTopicNs21.getProducers().isEmpty());
        }

        // create producer on blue which should be redirected to green
        Producer<byte[]> blueProducerNs12 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("blue-producer-ns1-2").messageRoutingMode(MessageRoutingMode.SinglePartition).create();

        // producer is connected with green
        retryStrategically((test) -> greenTopicNs11.getProducers().size() == 3, 10, 500);
        assertTrue(greenTopicNs11.getProducers().size() == 3);

        // blueProducerNs2_1 should be migrated to green if the cluster migration is enabled
        // should not be migrated if the namespace migration is disabled for namespace2
        if (isClusterMigrate) {
            retryStrategically((test) -> greenTopicNs21.getProducers().size() == 2, 10, 500);
            assertTrue(greenTopicNs21.getProducers().size() == 2);
        } else {
            retryStrategically((test) -> greenTopicNs21.getProducers().size() == 1, 10, 500);
            assertTrue(greenTopicNs21.getProducers().size() == 1);
        }

        // try to consume backlog messages from cluster-1
        blueConsumerNs11 = client1.newConsumer().topic(topicName).subscriptionName("s1").subscribe();
        blueConsumerNs21 = client1.newConsumer().topic(topicName2).subscriptionName("s1").subscribe();
        for (int i = 0; i < n; i++) {
            Message<byte[]> msg = blueConsumerNs11.receive();
            assertEquals(msg.getData(), "test1".getBytes());
            blueConsumerNs11.acknowledge(msg);

            Message<byte[]> msg2 = blueConsumerNs21.receive();
            assertEquals(msg2.getData(), "test1".getBytes());
            blueConsumerNs21.acknowledge(msg2);
        }
        // after consuming all messages, consumer should have disconnected
        // from blue and reconnect with green
        retryStrategically((test) -> !greenTopicNs11.getSubscriptions().isEmpty(), 10, 500);
        assertFalse(greenTopicNs11.getSubscriptions().isEmpty());
        if (isClusterMigrate) {
            retryStrategically((test) -> !greenTopicNs21.getSubscriptions().isEmpty(), 10, 500);
            assertFalse(greenTopicNs21.getSubscriptions().isEmpty());
        } else {
            retryStrategically((test) -> greenTopicNs21.getSubscriptions().isEmpty(), 10, 500);
            assertTrue(greenTopicNs21.getSubscriptions().isEmpty());
        }

        blueTopicNs11.checkClusterMigration().get();
        if (isClusterMigrate) {
            blueTopicNs21.checkClusterMigration().get();
        }

        final var replicators = blueTopicNs11.getReplicators();
        replicators.forEach((r, replicator) -> {
            assertFalse(replicator.isConnected());
        });
        assertTrue(blueTopicNs11.getSubscriptions().isEmpty());

        if (isClusterMigrate) {
            final var replicatorsNm = blueTopicNs21.getReplicators();
            replicatorsNm.forEach((r, replicator) -> {
                assertFalse(replicator.isConnected());
            });
            assertTrue(blueTopicNs21.getSubscriptions().isEmpty());
        } else {
            final var replicatorsNm = blueTopicNs21.getReplicators();
            replicatorsNm.forEach((r, replicator) -> {
                assertTrue(replicator.isConnected());
            });
            assertFalse(blueTopicNs21.getSubscriptions().isEmpty());
        }

        // create a new consumer on blue which should also reconnect to green
        Consumer<byte[]> blueConsumerNs12 = client1.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("s2").subscribe();
        Consumer<byte[]> blueConsumerNs22 = client1.newConsumer().topic(topicName2).subscriptionType(subType)
                .subscriptionName("s2").subscribe();
        retryStrategically((test) -> greenTopicNs11.getSubscription("s2") != null, 10, 500);
        assertFalse(greenTopicNs11.getSubscription("s2").getConsumers().isEmpty());
        if (isClusterMigrate) {
            retryStrategically((test) -> greenTopicNs21.getSubscription("s2") != null, 10, 500);
            assertFalse(greenTopicNs21.getSubscription("s2").getConsumers().isEmpty());
        } else {
            retryStrategically((test) -> greenTopicNs21.getSubscription("s2") == null, 10, 500);
        }

        // new sub on migration topic must be redirected immediately
        Consumer<byte[]> consumerM = client1.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("sM").subscribe();
        assertFalse(pulsar2.getBrokerService().getTopicReference(topicName).get().getSubscription("sM").getConsumers()
                .isEmpty());
        consumerM.close();

        // migrate topic after creating subscription
        String newTopicName = topicName + "-new";
        consumerM = client1.newConsumer().topic(newTopicName).subscriptionType(subType)
                .subscriptionName("sM").subscribe();
        retryStrategically((t) -> pulsar2.getBrokerService().getTopicReference(newTopicName).isPresent(), 5, 100);
        pulsar2.getBrokerService().getTopicReference(newTopicName).get().checkClusterMigration().get();
        retryStrategically((t) ->
                pulsar2.getBrokerService().getTopicReference(newTopicName).isPresent()
                        && pulsar2.getBrokerService().getTopicReference(newTopicName).get().getSubscription("sM")
                                .getConsumers().isEmpty(), 5, 100);
        assertFalse(pulsar2.getBrokerService().getTopicReference(newTopicName).get()
                .getSubscription("sM").getConsumers()
                .isEmpty());
        consumerM.close();

        // publish messages to cluster-2 and consume them
        for (int i = 0; i < n; i++) {
            blueProducerNs11.send("test2".getBytes());
            blueProducerNs12.send("test2".getBytes());
            greenProducerNs11.send("test2".getBytes());
        }
        log.info("Successfully published messages by migrated producers");
        // Ack the messages: restarting broker-1 below fails the subscribe request that blueConsumerNs12 sent there
        // before it was redirected, and the client then subscribes it again, which redelivers its unacked messages.
        for (int i = 0; i < n * 3; i++) {
            Message<byte[]> msg1 = blueConsumerNs11.receive(2, TimeUnit.SECONDS);
            assertEquals(msg1.getData(), "test2".getBytes());
            blueConsumerNs11.acknowledge(msg1);
            Message<byte[]> msg2 = blueConsumerNs12.receive(2, TimeUnit.SECONDS);
            assertEquals(msg2.getData(), "test2".getBytes());
            blueConsumerNs12.acknowledge(msg2);
        }

        // create non-migrated topic which should connect to blue
        String diffTopic = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");
        Consumer<byte[]> consumerDiff = client1.newConsumer().topic(diffTopic).subscriptionType(subType)
                .subscriptionName("s1-d").subscribe();
        Producer<byte[]> producerDiff = client1.newProducer().topic(diffTopic).enableBatching(false)
                .producerName("cluster1-d").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic topicDiff = (AbstractTopic) pulsar2.getBrokerService().getTopic(diffTopic, false)
                .getNow(null).get();
        assertNotNull(topicDiff);
        for (int i = 0; i < n; i++) {
            producerDiff.send("diff".getBytes());
            assertEquals(consumerDiff.receive(2, TimeUnit.SECONDS).getData(), "diff".getBytes());
        }

        // restart broker-1
        broker1.restart();
        Producer<byte[]> producer4 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("cluster1-4").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> consumer3 = client1.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("s3").subscribe();
        retryStrategically((test) -> greenTopicNs11.getProducers().size() == 4, 10, 500);
        assertTrue(greenTopicNs11.getProducers().size() == 4);
        retryStrategically((test) -> greenTopicNs11.getSubscription("s3") != null, 10, 500);
        assertFalse(greenTopicNs11.getSubscription("s3").getConsumers().isEmpty());
        for (int i = 0; i < n; i++) {
            producer4.send("test3".getBytes());
            assertEquals(blueConsumerNs11.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
            assertEquals(blueConsumerNs12.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
            assertEquals(consumer3.receive(2, TimeUnit.SECONDS).getData(), "test3".getBytes());
        }

        log.info("Successfully consumed messages by migrated consumers");

        // clean up
        blueConsumerNs11.close();
        blueConsumerNs12.close();
        blueConsumerNs21.close();
        blueProducerNs11.close();
        blueProducerNs12.close();
        blueProducerNs21.close();
        greenProducerNs11.close();
        greenProducerNs21.close();
        client1.close();
        client2.close();
    }

    @SuppressWarnings("deprecation")
    public void testMigrationWithReader() throws Exception {
        // The reader must receive the green cluster's messages although their ids are lower than the last id it read
        // on the blue cluster (https://github.com/apache/pulsar/pull/23693). Only new clusters give the topic the
        // same ledger id on both, which makes them lower: the shared ones have created different numbers of ledgers.
        cleanup();
        setup();
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");

        @Cleanup
        PulsarClient client1 = PulsarClient.builder()
                .serviceUrl(url1.toString())
                .statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-1 producer/reader
        Producer<byte[]> producer1 = client1.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .producerName("cluster1-1")
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        Reader<byte[]> reader1 = client1.newReader()
                .topic(topicName)
                .startMessageId(MessageId.earliest)
                .subscriptionRolePrefix("s1")
                .create();

        AbstractTopic topic1 = (AbstractTopic) pulsar1.getBrokerService().getTopic(topicName, false).getNow(null).get();
        retryStrategically((test) -> !topic1.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !topic1.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(topic1.getProducers().isEmpty());
        assertFalse(topic1.getSubscriptions().isEmpty());

        // build backlog
        reader1.close();
        int n = 8;
        for (int i = 0; i < n; i++) {
            producer1.send("test1".getBytes());
        }

        @Cleanup
        PulsarClient client2 = PulsarClient.builder()
                .serviceUrl(url2.toString())
                .statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // cluster-2 producer
        Producer<byte[]> producer2 = client2.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .producerName("cluster2-1")
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        AbstractTopic topic2 = (AbstractTopic) pulsar2.getBrokerService().getTopic(topicName, false).getNow(null).get();
        assertFalse(topic2.getProducers().isEmpty());
        assertTrue(topic2.getSubscriptions().isEmpty());

        // migrate topic to cluster-2
        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), null);
        admin1.clusters().updateClusterMigration("r1", true, migratedUrl);
        assertEquals(admin1.clusters().getClusterMigration("r1").getMigratedClusterUrl(), migratedUrl);
        awaitProducerMigration(topic1);

        sleep(1000);
        producer1.sendAsync("test1".getBytes());

        // producer is disconnected from cluster-1
        retryStrategically((test) -> topic1.getProducers().isEmpty(), 10, 500);
        assertTrue(topic1.getProducers().isEmpty());

        // producer is connected with cluster-2
        retryStrategically((test) -> topic2.getProducers().size() == 2, 10, 500);
        assertEquals(topic2.getProducers().size(), 2);

        // try to consume backlog messages from cluster-1
        reader1 = client1.newReader()
                .topic(topicName)
                .startMessageId(MessageId.earliest)
                .subscriptionRolePrefix("s1")
                .create();
        for (int i = 0; i < n; i++) {
            Message<byte[]> msg = reader1.readNext();
            assertEquals(msg.getData(), "test1".getBytes());
        }

        // after consuming all messages, reader should have disconnected from cluster-1 and reconnect with cluster-2
        retryStrategically((test) -> !topic2.getSubscriptions().isEmpty(), 10, 500);
        assertFalse(topic2.getSubscriptions().isEmpty());
        assertTrue(topic1.getSubscriptions().isEmpty());

        n = 4;
        // publish messages to cluster-2 and consume them
        for (int i = 0; i < n; i++) {
            producer1.send("test2".getBytes());
        }

        for (int i = 0; i < n; i++) {
            assertEquals(reader1.readNext(2, TimeUnit.SECONDS).getData(), "test2".getBytes());
        }

        client1.close();
        client2.close();
    }


    @SuppressWarnings("deprecation")
    @Test(dataProvider = "NamespaceMigrationTopicSubscriptionTypes")
    public void testNamespaceMigrationWithReplicationBacklog(SubscriptionType subType, boolean isClusterMigrate,
                                                             boolean isNamespaceMigrate) throws Exception {
        log.info("--- Starting ReplicatorTest::testNamespaceMigrationWithReplicationBacklog ---");
        // topic for namespace1 (to be migrated)
        final String topicName = BrokerTestUtil
                .newUniqueName("persistent://" + namespace + "/migrationTopic");
        // topic for namespace2 (not to be migrated)
        final String topicName2 = BrokerTestUtil
                .newUniqueName("persistent://" + namespaceNotToMigrate + "/migrationTopic");

        // The producers retry while the replication backlog holds back their migration: cap the backoff so that they
        // reach the green cluster soon after the backlog drains
        @Cleanup
        PulsarClient client1 = PulsarClient.builder().serviceUrl(url1.toString()).statsInterval(0, TimeUnit.SECONDS)
                .maxBackoffInterval(1, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        @Cleanup
        PulsarClient client3 = PulsarClient.builder().serviceUrl(url3.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // blue cluster - namespace1 - producer/consumer
        Producer<byte[]> blueProducerNs11 = client1.newProducer().topic(topicName).enableBatching(false)
                .producerName("blue-producer-ns1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> blueConsumerNs11 = client1.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("s1").subscribe();

        // blue cluster - namespace2 - producer/consumer
        Producer<byte[]> blueProducerNs21 = client1.newProducer().topic(topicName2).enableBatching(false)
                .producerName("blue-producer-ns1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        Consumer<byte[]> blueConsumerNs21 = client1.newConsumer().topic(topicName2).subscriptionType(subType)
                .subscriptionName("s1").subscribe();

        // blue cluster replication consumer namespace1
        Consumer<byte[]> blueConsumerReplicationNs1 = client3.newConsumer().topic(topicName).subscriptionType(subType)
                .subscriptionName("s1").subscribe();

        // blue cluster replication consumer namespace2
        Consumer<byte[]> blueConsumerReplicationNs2 = client3.newConsumer().topic(topicName2).subscriptionType(subType)
                .subscriptionName("s1").subscribe();


        AbstractTopic blueTopicNs1 = (AbstractTopic) pulsar1.getBrokerService()
                .getTopic(topicName, false).getNow(null).get();
        retryStrategically((test) -> !blueTopicNs1.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !blueTopicNs1.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(blueTopicNs1.getProducers().isEmpty());
        assertFalse(blueTopicNs1.getSubscriptions().isEmpty());

        AbstractTopic blueTopicNs2 = (AbstractTopic) pulsar1.getBrokerService()
                .getTopic(topicName2, false).getNow(null).get();
        retryStrategically((test) -> !blueTopicNs2.getProducers().isEmpty(), 5, 500);
        retryStrategically((test) -> !blueTopicNs2.getSubscriptions().isEmpty(), 5, 500);
        assertFalse(blueTopicNs2.getProducers().isEmpty());
        assertFalse(blueTopicNs2.getSubscriptions().isEmpty());

        // build backlog
        blueConsumerNs11.close();
        blueConsumerNs21.close();
        retryStrategically((test) -> blueTopicNs1.getReplicators().size() == 1, 10, 3000);
        assertEquals(blueTopicNs1.getReplicators().size(), 1);
        retryStrategically((test) -> blueTopicNs2.getReplicators().size() == 1, 10, 3000);
        assertEquals(blueTopicNs2.getReplicators().size(), 1);

        // stop service in the replication cluster to build replication backlog
        broker3.stop();
        retryStrategically((test) -> broker3.getPulsarService() == null, 10, 1000);
        assertNull(pulsar3.getBrokerService());

        //publish messages into topic in blue cluster
        int n = 5;
        for (int i = 0; i < n; i++) {
            blueProducerNs11.send("test1".getBytes());
            blueProducerNs21.send("test1".getBytes());
        }
        retryStrategically((test) -> blueTopicNs1.isReplicationBacklogExist(), 10, 1000);
        assertTrue(blueTopicNs1.isReplicationBacklogExist());
        retryStrategically((test) -> blueTopicNs2.isReplicationBacklogExist(), 10, 1000);
        assertTrue(blueTopicNs2.isReplicationBacklogExist());

        @Cleanup
        PulsarClient client2 = PulsarClient.builder().serviceUrl(url2.toString()).statsInterval(0, TimeUnit.SECONDS)
                .sharedResources(clientResources)
                .build();
        // green cluster - namespace1 -  producer/consumer
        Producer<byte[]> greenProducerNs11 = client2.newProducer().topic(topicName).enableBatching(false)
                .producerName("green-producer-ns1-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic greenTopicNs1 = (AbstractTopic) pulsar2.getBrokerService()
                .getTopic(topicName, false).getNow(null).get();
        Producer<byte[]> greenProducerNs21 = client2.newProducer().topic(topicName2).enableBatching(false)
                .producerName("green-producer-ns2-1").messageRoutingMode(MessageRoutingMode.SinglePartition).create();
        AbstractTopic greenTopicNs2 = (AbstractTopic) pulsar2.getBrokerService()
                .getTopic(topicName2, false).getNow(null).get();
        log.info().attr("topic", greenTopicNs1.getName()).log("Name of topic 2");
        assertFalse(greenTopicNs1.getProducers().isEmpty());

        retryStrategically((test) -> greenTopicNs1.getReplicators().size() == 1, 10, 2000);
        log.info("replicators should be ready");

        ClusterUrl migratedUrl = new ClusterUrl(pulsar2.getWebServiceAddress(), pulsar2.getWebServiceAddressTls(),
                pulsar2.getBrokerServiceUrl(), pulsar2.getBrokerServiceUrlTls());
        admin1.clusters().updateClusterMigration("r1", isClusterMigrate, migratedUrl);
        admin1.namespaces().updateMigrationState(namespace, isNamespaceMigrate);
        assertEquals(admin1.namespaces().getPolicies(namespace).migrated, isNamespaceMigrate);
        log.info("update cluster migration called");

        retryStrategically((test) -> {
            try {
                blueTopicNs1.checkClusterMigration().get();
                if (isClusterMigrate) {
                    blueTopicNs2.checkClusterMigration().get();
                }
                return true;
            } catch (Exception e) {
                // ok
            }
            return false;
        }, 10, 500);

        blueTopicNs1.checkClusterMigration().get();
        if (isClusterMigrate) {
            blueTopicNs2.checkClusterMigration().get();
        }

        blueProducerNs11.sendAsync("test1".getBytes());
        blueProducerNs21.sendAsync("test1".getBytes());

        // producer is disconnected from blue
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTrue(blueTopicNs1.getProducers().isEmpty()));
        if (isClusterMigrate) {
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertTrue(blueTopicNs2.getProducers().isEmpty()));
        } else {
            retryStrategically((test) -> !blueTopicNs2.getProducers().isEmpty(), 10, 500);
            assertFalse(blueTopicNs2.getProducers().isEmpty());
        }

        // verify that the disconnected producer is not redirected
        // to replication cluster since there is replication backlog.
        assertEquals(greenTopicNs1.getProducers().size(), 1);

        // Restart the service in cluster "r3".
        broker3.restart();
        retryStrategically((test) -> broker3.getPulsarService() != null, 10, 1000);
        assertNotNull(broker3.getPulsarService());
        pulsar3 = broker3.getPulsarService();

        // verify that the replication backlog drains once service in cluster "r3" is restarted.
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(() -> assertFalse(blueTopicNs1.isReplicationBacklogExist()));
        Awaitility.await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(() -> assertFalse(blueTopicNs2.isReplicationBacklogExist()));

        blueTopicNs1.checkClusterMigration().get();
        blueTopicNs2.checkClusterMigration().get();

        // verify that the producer1 is now is now connected to migrated cluster green since backlog is cleared.
        Awaitility.await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(greenTopicNs1.getProducers().size(), 2));
        if (isClusterMigrate) {
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(greenTopicNs2.getProducers().size(), 2));
        } else {
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(greenTopicNs2.getProducers().size(), 1));
        }

        // clean up
        blueProducerNs11.close();
        blueProducerNs21.close();
        blueConsumerNs11.close();
        blueConsumerNs21.close();
        greenProducerNs11.close();
        greenProducerNs21.close();
        client1.close();
        client2.close();
        client3.close();
    }

    private void ensureMigrationClusters() throws Exception {
        if (!admin1.clusters().getClusters().contains("r2")) {
            admin1.clusters().createCluster("r2",
                    ClusterData.builder().serviceUrl(url2.toString()).serviceUrlTls(urlTls2.toString())
                            .brokerServiceUrl(pulsar2.getBrokerServiceUrl())
                            .brokerServiceUrlTls(pulsar2.getBrokerServiceUrlTls()).build());
        }
        if (!admin2.clusters().getClusters().contains("r1")) {
            admin2.clusters().createCluster("r1",
                    ClusterData.builder().serviceUrl(url1.toString()).serviceUrlTls(urlTls1.toString())
                            .brokerServiceUrl(pulsar1.getBrokerServiceUrl())
                            .brokerServiceUrlTls(pulsar1.getBrokerServiceUrlTls()).build());
        }
    }

    private String createReaderMigrationNamespace() throws Exception {
        ensureMigrationClusters();
        String tenant = BrokerTestUtil.newUniqueName("reader-migration");
        String namespaceName = tenant + "/migration";
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("appid1"), Set.of("r1", "r2"));
        admin1.tenants().createTenant(tenant, tenantInfo);
        admin2.tenants().createTenant(tenant, tenantInfo);
        // Keep replication out of the test so it cannot create the destination topic.
        admin1.namespaces().createNamespace(namespaceName, Set.of("r1"));
        admin2.namespaces().createNamespace(namespaceName, Set.of("r2"));
        return namespaceName;
    }

    static class TestBroker extends MockedPulsarServiceBaseTest {

        private String clusterName;
        private String loadManagerClassName;
        private PulsarClientSharedResources clientResources;

        public TestBroker(String clusterName, String loadManagerClassName,
                          PulsarClientSharedResources clientResources) throws Exception {
            this.clusterName = clusterName;
            this.loadManagerClassName = loadManagerClassName;
            this.clientResources = clientResources;
            setup();
        }

        @Override
        protected void customizeNewPulsarClientBuilder(ClientBuilder clientBuilder) {
            clientBuilder.sharedResources(clientResources);
        }

        @Override
        protected void setup() throws Exception {
            super.setupWithClusterName(clusterName);
        }

        @Override
        protected void doInitConf() throws Exception {
            super.doInitConf();
            this.conf.setLoadManagerClassName(loadManagerClassName);
            this.conf.setWebServicePortTls(Optional.of(0));
            this.conf.setBrokerServicePortTls(Optional.of(0));
            this.conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
            this.conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
            this.conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        }


        public PulsarService getPulsarService() {
            return pulsar;
        }

        public String getClusterName() {
            return configClusterName;
        }

        public void stop() throws Exception {
            stopBroker();
        }

        @Override
        protected void cleanup() throws Exception {
            internalCleanup();
        }

        public void restart() throws Exception {
            restartBroker();
        }

    }
}
