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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.namespace.NamespaceEphemeralData;
import org.apache.pulsar.broker.namespace.ServiceUnitUtils;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.apache.zookeeper.MockZooKeeperSession;
import org.apache.zookeeper.ZooDefs;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The deletion of a topic that stays loaded with a fenced managed ledger. A metadata update that conflicts with
 * another one fences the managed ledger, for example while trimming: either another broker has opened it, or this
 * broker's own update was stored although its answer got lost.
 */
@Test(groups = "broker")
public class DeleteTopicWithFencedLedgerTest extends BrokerTestBase {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        // Only the tests run the check for inactive topics.
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1);
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        conf.setBrokerDeleteInactivePartitionedTopicMetadataEnabled(true);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] withSubscription() {
        return new Object[][] {{false}, {true}};
    }

    @DataProvider
    public Object[][] withSubscriptionAndForce() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "withSubscriptionAndForce", timeOut = 60_000)
    public void testAdminDelete(boolean withSubscription, boolean force) throws Exception {
        String topic = newTopic("prop/ns-abc");
        load(topic, withSubscription).setFenced();

        admin.topics().delete(topic, force);

        assertThat(managedLedgerExists(topic)).isFalse();
        assertThat(pulsar.getBrokerService().getTopics()).doesNotContainKey(topic);
    }

    @Test(timeOut = 60_000)
    public void testDeleteOfTopicInUseIsRefused() throws Exception {
        String topic = newTopic("prop/ns-abc");
        ManagedLedgerImpl ledger = load(topic, true);
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscribe()) {
            ledger.setFenced();

            assertThatThrownBy(() -> admin.topics().delete(topic, false))
                    .isInstanceOf(PulsarAdminException.PreconditionFailedException.class);

            assertThat(consumer.isConnected()).isTrue();
            assertThat(loaded(topic).getManagedLedger()).as("the topic wasn't closed").isSameAs(ledger);
        }
    }

    /** This state comes from a deletion that failed, not from another writer: the deletion is repeated in place. */
    @Test(dataProvider = "withSubscription", timeOut = 60_000)
    public void testDeleteIsRepeatedWhenFencedForDeletion(boolean withSubscription) throws Exception {
        String topic = newTopic("prop/ns-abc");
        ManagedLedgerImpl ledger = load(topic, withSubscription);
        PersistentTopic persistentTopic = loaded(topic);
        String path = "/managed-ledgers/" + TopicName.get(topic).getPersistenceNamingEncoding();
        mockZooKeeper.failConditional(KeeperException.Code.APIERROR,
                (op, opPath) -> op == MockZooKeeper.Op.DELETE && opPath.equals(path));
        assertThat(persistentTopic.deleteForcefully()).failsWithin(TIMEOUT)
                .withThrowableOfType(ExecutionException.class);
        assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.FencedForDeletion);

        assertThat(persistentTopic.deleteForcefully()).succeedsWithin(TIMEOUT);

        assertThat(managedLedgerExists(topic)).isFalse();
    }

    @Test(dataProvider = "withSubscription", timeOut = 60_000)
    public void testDeleteIsRefusedWhenAnotherBrokerOwnsTheBundle(boolean withSubscription) throws Exception {
        String namespace = "prop/ns-" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace, 1);
        String topic = newTopic(namespace);
        load(topic, withSubscription).setFenced();
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(TopicName.get(topic));
        NamespaceEphemeralData anotherBroker = new NamespaceEphemeralData("another-broker:8080",
                "pulsar://another-broker:6650", null, "http://another-broker:8080", null, false);
        // Written in another session: the broker's lock takes a node of its own session for its own.
        String ownerPath = ServiceUnitUtils.path(bundle);
        MockZooKeeperSession otherSession = MockZooKeeperSession.newInstance(mockZooKeeper);
        byte[] owner = ObjectMapperFactory.getMapper().writer().writeValueAsBytes(anotherBroker);
        // The broker's lock can create its node again in between.
        Awaitility.await().atMost(TIMEOUT).ignoreExceptionsInstanceOf(KeeperException.class).until(() -> {
            otherSession.delete(ownerPath, -1);
            otherSession.create(ownerPath, owner, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
            return true;
        });

        CompletableFuture<Void> deletion = pulsar.getBrokerService().deleteTopic(topic, true);

        assertThat(deletion).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class);
        assertThat(managedLedgerExists(topic)).isTrue();
        assertThat(cursorExists(topic)).isEqualTo(withSubscription);
    }

    @Test(dataProvider = "withSubscription", timeOut = 120_000)
    public void testInactiveTopicIsDeleted(boolean withSubscription) throws Exception {
        String topic = newTopic("prop/ns-abc");
        load(topic, withSubscription).setFenced();

        assertDeletedByInactiveTopicCheck(topic);
    }

    /** Only a topic that its deletion has closed is loaded again, not one that is closed for another reason. */
    @Test(timeOut = 60_000)
    public void testInactiveTopicCheckDoesNotLoadClosedTopicAgain() throws Exception {
        String topic = newTopic("prop/ns-abc");
        load(topic, true).setFenced();
        PersistentTopic persistentTopic = loaded(topic);
        persistentTopic.getInactiveTopicPolicies().setMaxInactiveDurationSeconds(0);
        persistentTopic.close().get(10, TimeUnit.SECONDS);

        persistentTopic.checkGC();

        // Longer than the delay of the second attempt to load a topic.
        Awaitility.await().during(Duration.ofSeconds(3)).atMost(TIMEOUT).untilAsserted(() ->
                assertThat(pulsar.getBrokerService().getTopics()).doesNotContainKey(topic));
        assertThat(managedLedgerExists(topic)).isTrue();
    }

    @Test(timeOut = 120_000)
    public void testInactivePartitionIsDeletedWithPartitionedMetadata() throws Exception {
        String topic = "persistent://prop/ns-abc/delete-fenced-" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(topic, 1);
        String partition = TopicName.get(topic).getPartition(0).toString();
        load(partition, true).setFenced();

        assertDeletedByInactiveTopicCheck(partition);
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(admin.topics().getPartitionedTopicList("prop/ns-abc")).doesNotContain(topic));
    }

    /** The other cluster of the namespace goes on using the permissions. */
    @Test(timeOut = 120_000)
    public void testTopicIsDeletedWithoutPermissionsWhenClusterIsRemoved() throws Exception {
        String otherCluster = "other-" + UUID.randomUUID();
        String tenant = "two-clusters-" + UUID.randomUUID();
        admin.clusters().createCluster(otherCluster, ClusterData.builder().serviceUrl("http://other:8080").build());
        admin.tenants().createTenant(tenant, new TenantInfoImpl(Set.of(), Set.of("test", otherCluster)));
        String namespace = tenant + "/ns";
        admin.namespaces().createNamespace(namespace, Set.of("test"));
        String topic = newTopic(namespace);
        ManagedLedgerImpl ledger = load(topic, true);
        pulsar.getPulsarResources().getNamespaceResources().setPolicies(NamespaceName.get(namespace), policies -> {
            policies.auth_policies.getTopicAuthentication().put(topic, Map.of("role", Set.of(AuthAction.consume)));
            policies.replication_clusters = Set.of("test", otherCluster);
            return policies;
        });
        ledger.setFenced();

        admin.topicPolicies(true).setReplicationClusters(topic, List.of(otherCluster));

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(managedLedgerExists(topic)).isFalse();
            assertThat(pulsar.getBrokerService().getTopics()).doesNotContainKey(topic);
        });
        assertThat(admin.namespaces().getPolicies(namespace).auth_policies.getTopicAuthentication())
                .containsKey(topic);
    }

    private void assertDeletedByInactiveTopicCheck(String topic) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(500)).untilAsserted(() -> {
            pulsar.getBrokerService().getTopicReference(topic).ifPresent(Topic::checkGC);
            assertThat(managedLedgerExists(topic)).isFalse();
        });
    }

    private String newTopic(String namespace) throws Exception {
        String topic = "persistent://" + namespace + "/delete-fenced-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        return topic;
    }

    private ManagedLedgerImpl load(String topic, boolean withSubscription) throws Exception {
        if (withSubscription) {
            admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        }
        assertThat(pulsar.getBrokerService().getTopicIfExists(topic).get(10, TimeUnit.SECONDS)).isPresent();
        return (ManagedLedgerImpl) loaded(topic).getManagedLedger();
    }

    private PersistentTopic loaded(String topic) {
        return (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
    }

    private boolean managedLedgerExists(String topic) throws Exception {
        return pulsar.getPulsarResources().getTopicResources().persistentTopicExists(TopicName.get(topic))
                .get(10, TimeUnit.SECONDS);
    }

    private boolean cursorExists(String topic) throws Exception {
        return pulsar.getLocalMetadataStore()
                .exists("/managed-ledgers/" + TopicName.get(topic).getPersistenceNamingEncoding() + "/sub")
                .get(10, TimeUnit.SECONDS);
    }
}
