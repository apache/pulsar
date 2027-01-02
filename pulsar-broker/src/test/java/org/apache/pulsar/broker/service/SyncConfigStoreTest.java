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

import static org.apache.pulsar.common.naming.NamespaceName.SYSTEM_NAMESPACE;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker")
public class SyncConfigStoreTest extends GeoReplicationWithConfigurationSyncTestBase {

    private static final String CONF_NAME_SYNC_EVENT_TOPIC = "configurationMetadataSyncEventTopic";
    private static final String SYNC_EVENT_TOPIC = TopicDomain.persistent.value() + "://" + SYSTEM_NAMESPACE
            + "/__sync_config_meta";

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
        TenantInfoImpl tenantInfo = new TenantInfoImpl();
        tenantInfo.setAllowedClusters(new HashSet<>(Arrays.asList(cluster1, cluster2)));
        admin1.tenants().createTenant(TopicName.get(SYNC_EVENT_TOPIC).getTenant(), tenantInfo);
        admin1.namespaces().createNamespace(TopicName.get(SYNC_EVENT_TOPIC).getNamespace());
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    protected void setConfigDefaults(ServiceConfiguration config, String clusterName,
                                     LocalBookkeeperEnsemble bookkeeperEnsemble, ZookeeperServerTest brokerConfigZk) {
        super.setConfigDefaults(config, clusterName, bookkeeperEnsemble, brokerConfigZk);
    }

    @Test
    public void testDynamicEnableConfigurationMetadataSyncEventTopic() throws Exception {
        // Verify the condition that supports synchronizer: the metadata store is a different one.
        Awaitility.await().untilAsserted(() -> {
            boolean shouldShutdownConfigurationMetadataStore =
                    WhiteboxImpl.getInternalState(pulsar1, "shouldShutdownConfigurationMetadataStore");
            assertTrue(shouldShutdownConfigurationMetadataStore);
        });

        // Verify the synchronizer will be created dynamically.
        admin1.brokers().updateDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC, SYNC_EVENT_TOPIC);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(pulsar1.getConfig().getConfigurationMetadataSyncEventTopic(), SYNC_EVENT_TOPIC);
            PulsarMetadataEventSynchronizer synchronizer =
                    WhiteboxImpl.getInternalState(pulsar1, "configMetadataSynchronizer");
            assertNotNull(synchronizer);
            assertEquals(synchronizer.getState(), PulsarMetadataEventSynchronizer.State.Started);
            assertTrue(synchronizer.isStarted());
        });

        PulsarMetadataEventSynchronizer synchronizerStarted =
                WhiteboxImpl.getInternalState(pulsar1, "configMetadataSynchronizer");
        Producer<MetadataEvent> producerStarted =
                WhiteboxImpl.getInternalState(synchronizerStarted, "producer");
        Consumer<MetadataEvent> consumerStarted =
                WhiteboxImpl.getInternalState(synchronizerStarted, "consumer");

        // Verify the synchronizer will be closed dynamically.
        admin1.brokers().deleteDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC);
        Awaitility.await().untilAsserted(() -> {
            // The synchronizer that was started will be closed.
            assertEquals(synchronizerStarted.getState(), PulsarMetadataEventSynchronizer.State.Closed);
            assertTrue(synchronizerStarted.isClosingOrClosed());
            assertFalse(producerStarted.isConnected());
            assertFalse(consumerStarted.isConnected());
            // The synchronizer in memory will be null.
            assertNull(pulsar1.getConfig().getConfigurationMetadataSyncEventTopic());
            PulsarMetadataEventSynchronizer synchronizer =
                    WhiteboxImpl.getInternalState(pulsar1, "configMetadataSynchronizer");
            assertNull(synchronizer);
        });
    }

    @Test(timeOut = 120_000)
    public void testDynamicSyncWithPartitionedAutoCreation() throws Exception {
        String syncTopic = SYNC_EVENT_TOPIC + "_partitioned";
        TopicType oldType = config1.getAllowAutoTopicCreationType();
        int oldPartitions = config1.getDefaultNumPartitions();
        config1.setAllowAutoTopicCreationType(TopicType.PARTITIONED);
        config1.setDefaultNumPartitions(2);
        try {
            admin1.brokers().updateDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC, syncTopic);
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer() != null);

            // Creating the sync topic itself needs a configuration store write, just like creating a tenant.
            admin1.tenants().createTenant("sync-tenant", new TenantInfoImpl(Set.of(), Set.of(cluster1)));
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer().isStarted());
            assertEquals(admin1.topics().getPartitionedTopicMetadata(syncTopic).partitions, 2);
            assertEquals(admin1.tenants().getTenantInfo("sync-tenant").getAllowedClusters(), Set.of(cluster1));
        } finally {
            config1.setAllowAutoTopicCreationType(oldType);
            config1.setDefaultNumPartitions(oldPartitions);
            admin1.brokers().deleteDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC);
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer() == null);
        }
    }

    @Test(timeOut = 120_000)
    public void testReplacePendingConfigurationMetadataSynchronizer() throws Exception {
        MetadataStoreExtended store = (MetadataStoreExtended) pulsar1.getConfigurationMetadataStore();
        try {
            admin1.brokers().updateDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC, SYNC_EVENT_TOPIC + "_old");
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer() != null
                    && pulsar1.getConfigMetadataSynchronizer().isStarted());
            PulsarMetadataEventSynchronizer active = pulsar1.getConfigMetadataSynchronizer();

            // The missing namespace keeps the replacement producer from starting.
            admin1.brokers().updateDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC, "persistent://public/missing/sync");
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer().getState()
                    == PulsarMetadataEventSynchronizer.State.Starting_Producer);
            PulsarMetadataEventSynchronizer pending = pulsar1.getConfigMetadataSynchronizer();
            assertSame(store.getMetadataEventSynchronizer().orElseThrow(), active);
            assertTrue(active.isStarted());

            admin1.brokers().updateDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC, SYNC_EVENT_TOPIC + "_new");
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer().isStarted());
            assertSame(store.getMetadataEventSynchronizer().orElseThrow(), pulsar1.getConfigMetadataSynchronizer());
            Awaitility.await().until(() -> active.getState() == PulsarMetadataEventSynchronizer.State.Closed
                    && pending.getState() == PulsarMetadataEventSynchronizer.State.Closed);
        } finally {
            admin1.brokers().deleteDynamicConfiguration(CONF_NAME_SYNC_EVENT_TOPIC);
            Awaitility.await().until(() -> pulsar1.getConfigMetadataSynchronizer() == null);
        }
    }

    @Test(timeOut = 120_000)
    public void testStartBrokerWithConfigurationMetadataSyncEventTopic() throws Exception {
        String syncTopic = SYNC_EVENT_TOPIC + "_at_start";
        ServiceConfiguration config = new ServiceConfiguration();
        setConfigDefaults(config, cluster1, bkEnsemble1, brokerConfigZk1);
        config.setAllowAutoTopicCreationType(TopicType.PARTITIONED);
        config.setDefaultNumPartitions(2);
        config.setConfigurationMetadataSyncEventTopic(syncTopic);
        @Cleanup
        PulsarService broker = new PulsarService(config);
        broker.start();
        // A test consumer must not create the topic on behalf of the synchronizer.
        Awaitility.await().until(() -> broker.getConfigMetadataSynchronizer().isStarted());
        assertEquals(admin1.topics().getPartitionedTopicMetadata(syncTopic).partitions, 2);

        @Cleanup
        Consumer<MetadataEvent> consumer = client1.newConsumer(Schema.AVRO(MetadataEvent.class)).topic(syncTopic)
                .subscriptionName("test").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        assertSame(((MetadataStoreExtended) broker.getConfigurationMetadataStore()).getMetadataEventSynchronizer()
                .orElseThrow(), broker.getConfigMetadataSynchronizer());
        String path = "/test-sync-at-start";
        broker.getConfigurationMetadataStore().put(path, new byte[0], Optional.empty()).get();

        // The broker's registration as a participant in migrations isn't published
        Message<MetadataEvent> message = consumer.receive(30, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getValue().getPath(), path);
    }
}
