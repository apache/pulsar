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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class TopicGcWithReplicationBacklogTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeMethod(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterMethod(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @Override
    protected void setConfigDefaults(ServiceConfiguration config, String clusterName,
                                     LocalBookkeeperEnsemble bookkeeperEnsemble, ZookeeperServerTest brokerConfigZk) {
        super.setConfigDefaults(config, clusterName, bookkeeperEnsemble, brokerConfigZk);
        if (cluster1.equals(clusterName)) {
            config.setTopicFactoryClassName(DelayedReplicationTopicFactory.class.getName());
        }
        config.setBrokerDeleteInactiveTopicsEnabled(true); // the default, but the test base turns it off
        config.setBrokerDeleteInactiveTopicsFrequencySeconds(1); // 60 by default
        config.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(3); // 60 by default
    }

    private String createTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/tp");
        admin1.topics().createNonPartitionedTopic(topic);
        waitReplicatorStarted(topic);
        return topic;
    }

    private PersistentTopic source(String topic) throws Exception {
        return (PersistentTopic) broker1.getTopicIfExists(topic).get().get();
    }

    private void stopRemoteBroker() throws Exception {
        // The remote broker goes down. It gets the same ports when it comes back.
        config2.setBrokerServicePort(Optional.of(pulsar2.getBrokerListenPort().get()));
        config2.setWebServicePort(Optional.of(pulsar2.getListenPortHTTP().get()));
        client2.close();
        admin2.close();
        pulsar2.close();
    }

    private void startRemoteBroker() throws Exception {
        pulsar2 = new PulsarService(config2);
        pulsar2.start();
        broker2 = pulsar2.getBrokerService();
        admin2 = PulsarAdmin.builder().serviceHttpUrl(url2.toString()).build();
        client2 = PulsarClient.builder().serviceUrl(url2.toString()).build();
    }

    public static class DelayedReplicationTopicFactory implements TopicFactory {
        @Override
        public <T extends Topic> T create(String topic, ManagedLedger ledger, BrokerService broker, Class<T> type) {
            return type == PersistentTopic.class && topic.endsWith("-delay-registration")
                    ? type.cast(new DelayedReplicationTopic(topic, ledger, broker)) : null;
        }
    }

    private static class DelayedReplicationTopic extends PersistentTopic {
        private final CompletableFuture<ManagedCursor> cursorOpened = new CompletableFuture<>();
        private final CompletableFuture<Void> resume = new CompletableFuture<>();

        DelayedReplicationTopic(String topic, ManagedLedger ledger, BrokerService broker) {
            super(topic, ledger, broker);
        }

        @Override
        protected CompletableFuture<Void> addReplicationCluster(String remoteCluster, ManagedCursor cursor,
                                                                 String localCluster) {
            cursorOpened.complete(cursor);
            return resume.thenCompose(__ -> super.addReplicationCluster(remoteCluster, cursor, localCluster));
        }
    }

    @DataProvider
    public Object[][] deleteModes() {
        return new Object[][]{
                {InactiveTopicDeleteMode.delete_when_no_subscriptions},
                {InactiveTopicDeleteMode.delete_when_subscriptions_caught_up}
        };
    }

    @Test(dataProvider = "deleteModes", timeOut = 180000)
    public void testGcBeforeReplicatorRegistration(InactiveTopicDeleteMode mode) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + nonReplicatedNamespace + "/tp")
                + "-delay-registration";
        config1.setReplicationStartAt("Earliest");
        try (Consumer<String> consumer = client2.newConsumer(Schema.STRING).topic(topic).subscriptionName("s")
                .subscribe()) {
            admin1.topics().createNonPartitionedTopic(topic);
            DelayedReplicationTopic source = (DelayedReplicationTopic) source(topic);
            try {
                ManagedCursor cursor;
                try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
                    InactiveTopicPolicies policies = new InactiveTopicPolicies(mode, 0, true);
                    admin1.namespaces().setInactiveTopicPolicies(nonReplicatedNamespace, policies);
                    Awaitility.await().untilAsserted(() -> assertEquals(source.getInactiveTopicPolicies(), policies));
                    admin1.topicPolicies().setReplicationClusters(topic, List.of(cluster1, cluster2));
                    cursor = source.cursorOpened.get(30, TimeUnit.SECONDS);
                    assertNotNull(producer.send("pending"));
                }
                Awaitility.await().until(() -> source.getProducers().isEmpty());
                assertEquals(cursor.getNumberOfEntriesInBacklog(true), 1L);
                assertTrue(source.getReplicators().isEmpty());
                source.checkGC();
                assertFalse(source.isClosingOrDeleting());
                assertTrue(source.isActive(mode));
            } finally {
                source.resume.complete(null);
            }
            Message<String> message = consumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getValue(), "pending");
        }
    }

    @Test(timeOut = 180000)
    public void messagesReachTheRemoteClusterAfterAnOutage() throws Exception {
        String topic = createTopic();
        stopRemoteBroker();

        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            for (int i = 0; i < 10; i++) {
                producer.send("m" + i);
            }
        }
        assertEquals(source(topic).getReplicators().get(cluster2).getNumberOfEntriesInBacklog(), 10);
        TimeUnit.SECONDS.sleep(10);
        // The inactive topic check must keep the topic and its replication backlog.
        assertEquals(source(topic).getReplicators().get(cluster2).getNumberOfEntriesInBacklog(), 10);

        startRemoteBroker();
        List<String> received = new ArrayList<>();
        try (Consumer<String> consumer = client2.newConsumer(Schema.STRING).topic(topic).subscriptionName("s")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<String> message;
            while (received.size() < 10 && (message = consumer.receive(40, TimeUnit.SECONDS)) != null) {
                received.add(message.getValue());
            }
        }
        assertEquals(received.size(), 10, "received in the remote cluster: " + received);
    }

    @Test(timeOut = 180000)
    public void adminDeleteIsNotBlockedByReplicationBacklog() throws Exception {
        String topic = createTopic();
        stopRemoteBroker();
        try {
            try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
                for (int i = 0; i < 10; i++) {
                    producer.send("m" + i);
                }
            }
            assertEquals(source(topic).getReplicators().get(cluster2).getNumberOfEntriesInBacklog(), 10);

            admin1.topics().delete(topic, true);
            assertTrue(broker1.getTopicIfExists(topic).get().isEmpty());
        } finally {
            startRemoteBroker();
        }
    }
}
