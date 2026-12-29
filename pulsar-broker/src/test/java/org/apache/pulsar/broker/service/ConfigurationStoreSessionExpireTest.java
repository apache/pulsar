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
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ConfigurationStoreSessionExpireTest extends CanReconnectZKClientPulsarServiceBaseTest {

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    /**
     * A loaded topic has to take the policies that are changed elsewhere after the session of the broker's separate
     * configuration store has expired.
     */
    @Test(timeOut = 120000)
    public void testTopicTakesNamespacePoliciesAfterExpiredSession() throws Exception {
        NamespaceName namespace = NamespaceName.get(BrokerTestUtil.newUniqueName(defaultTenant + "/ns"));
        String topicName = "persistent://" + namespace + "/topic";
        admin.namespaces().createNamespace(namespace.toString());
        admin.topics().createNonPartitionedTopic(topicName);
        AbstractTopic topic = (AbstractTopic) broker.getTopic(topicName, false).get().orElseThrow();
        @Cleanup
        MetadataStoreExtended otherStore = MetadataStoreExtended.create(config.getConfigurationMetadataStoreUrl(),
                MetadataStoreConfig.builder().build());
        NamespaceResources otherResources = new NamespaceResources(otherStore, 30);

        // No notification of this change may be outstanding when the session expires
        setMaxConsumers(otherResources, namespace, 100);
        Awaitility.await().untilAsserted(() -> assertMaxConsumersBetween(topic, 100, 100));

        ZKMetadataStore source = (ZKMetadataStore)
                ((DualMetadataStore) pulsar.getConfigurationMetadataStore()).getSourceStore();
        long sessionId = source.getZkSessionId();
        brokerConfigZk.expireSession(sessionId);
        Awaitility.await().atMost(Duration.ofSeconds(30)).ignoreExceptions().until(() ->
                source.getZkSessionId() != sessionId && source.get("/admin/policies/" + namespace).get().isPresent());

        changeUntilTopicTakesIt(otherResources, namespace, topic, 200);
    }

    // Changes the policies repeatedly, because the broker is only notified after its watch is installed again
    private static void changeUntilTopicTakesIt(NamespaceResources resources, NamespaceName namespace,
                                                AbstractTopic topic, int firstValue) {
        AtomicInteger value = new AtomicInteger(firstValue);
        Awaitility.await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
            // The value of the previous attempt had a second to arrive
            int previous = value.getAndIncrement();
            setMaxConsumers(resources, namespace, previous + 1);
            assertMaxConsumersBetween(topic, firstValue + 1, previous + 1);
        });
    }

    private static void setMaxConsumers(NamespaceResources resources, NamespaceName namespace, int value)
            throws MetadataStoreException {
        resources.setPolicies(namespace, policies -> {
            policies.max_consumers_per_topic = value;
            return policies;
        });
    }

    private static void assertMaxConsumersBetween(AbstractTopic topic, int first, int last) {
        assertThat(topic.getHierarchyTopicPolicies().getMaxConsumerPerTopic().get()).isBetween(first, last);
    }
}
