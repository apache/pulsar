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
package org.apache.pulsar.broker.loadbalance.extensions;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl;
import org.apache.pulsar.broker.namespace.NamespaceBundleOwnershipListener;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicPoliciesAfterTransferTest extends ExtensibleLoadManagerImplBaseTest {
    private static final String TOPIC = "persistent://public/policies/topic";

    public TopicPoliciesAfterTransferTest() {
        super("public/test", ServiceUnitStateTableViewImpl.class.getName());
    }

    private void moveTo(PulsarService broker, String partition) throws Exception {
        if (!admin.lookups().lookupTopic(partition).equals(broker.getBrokerServiceUrl())) {
            NamespaceBundle bundle = getBundleAsync(pulsar1, TopicName.get(partition)).get();
            admin.namespaces().unloadNamespaceBundle("public/policies", bundle.getBundleRange(),
                    broker.getBrokerId());
        }
        Awaitility.await().ignoreExceptions().untilAsserted(() ->
                assertThat(admin.lookups().lookupTopic(partition)).isEqualTo(broker.getBrokerServiceUrl()));
    }

    private void awaitMaxConsumers(PulsarService broker, String partition, int expected) {
        Awaitility.await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            PersistentTopic topic = (PersistentTopic) broker.getBrokerService().getTopicReference(partition).get();
            assertThat(topic.getHierarchyTopicPolicies().getMaxConsumerPerTopic().get())
                    .describedAs("maxConsumers of %s on %s", partition, broker.getBrokerId())
                    .isEqualTo(expected);
        });
    }

    private static List<NamespaceBundle> recordUnloadedBundles(PulsarService broker, NamespaceName namespace) {
        List<NamespaceBundle> unloadedBundles = new CopyOnWriteArrayList<>();
        broker.getNamespaceService().addNamespaceBundleOwnershipListener(new NamespaceBundleOwnershipListener() {
            @Override
            public void onLoad(NamespaceBundle bundle) {
            }

            @Override
            public void unLoad(NamespaceBundle bundle) {
                unloadedBundles.add(bundle);
            }

            @Override
            public boolean test(NamespaceBundle bundle) {
                return bundle.getNamespaceObject().equals(namespace);
            }
        });
        return unloadedBundles;
    }

    @Test(timeOut = 120_000)
    public void policyUpdateReachesTheTopicsThatStay() throws Exception {
        admin.namespaces().createNamespace("public/policies", 3);
        admin.topics().createPartitionedTopic(TOPIC, 16);
        // One partition from each of the three bundles. Partition 0 handles the admin requests.
        List<NamespaceBundle> bundles = new ArrayList<>();
        List<String> partitions = new ArrayList<>();
        for (int i = 0; i < 16 && bundles.size() < 3; i++) {
            NamespaceBundle bundle = getBundleAsync(pulsar1, TopicName.get(TOPIC + "-partition-" + i)).get();
            if (!bundles.contains(bundle)) {
                bundles.add(bundle);
                partitions.add(TOPIC + "-partition-" + i);
            }
        }
        moveTo(pulsar2, partitions.get(0));
        moveTo(pulsar1, partitions.get(1));
        moveTo(pulsar1, partitions.get(2));
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(TOPIC).create()) {
            admin.topicPolicies().setMaxConsumers(TOPIC, 5);
            awaitMaxConsumers(pulsar1, partitions.get(1), 5);
            awaitMaxConsumers(pulsar1, partitions.get(2), 5);

            // Broker 1 gives one of its two bundles to broker 2
            List<NamespaceBundle> unloadedBundles =
                    recordUnloadedBundles(pulsar1, TopicName.get(TOPIC).getNamespaceObject());
            moveTo(pulsar2, partitions.get(1));
            admin.topicPolicies().setMaxConsumers(TOPIC, 6);
            awaitMaxConsumers(pulsar1, partitions.get(2), 6);
            Awaitility.await().during(1, TimeUnit.SECONDS).untilAsserted(() -> assertThat(unloadedBundles)
                    .describedAs("bundles that broker 1 reported as unloaded")
                    .containsExactly(bundles.get(1)));
        }
    }
}
