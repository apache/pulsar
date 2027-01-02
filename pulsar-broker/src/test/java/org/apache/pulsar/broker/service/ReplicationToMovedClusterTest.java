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
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationToMovedClusterTest extends OneWayReplicatorTestBase {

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

    @Test(timeOut = 120000)
    public void testReplicationAfterClusterUpdate() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/moved-");
        admin1.topics().createNonPartitionedTopic(topic);
        Replicator replicator = getReplicator(topic);
        client2.close();
        admin2.close();
        pulsar2.close();
        Awaitility.await().until(() -> !replicator.isConnected());
        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("queued");
        }
        Awaitility.await().untilAsserted(() -> assertThat(replicator.getNumberOfEntriesInBacklog()).isEqualTo(1));

        // This replicator has to retry the remote topic lookup against the new admin address.
        String startingTopic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/starting-");
        admin1.topics().createNonPartitionedTopic(startingTopic);
        Replicator starting = broker1.getTopicReference(startingTopic).orElseThrow().getReplicators().get(cluster2);
        assertThat(starting).isNotNull();

        // Restart the same remote cluster on different ports while the source topic stays loaded.
        config2.setBrokerServicePort(Optional.of(0));
        config2.setWebServicePort(Optional.of(0));
        pulsar2 = new PulsarService(config2);
        pulsar2.start();
        broker2 = pulsar2.getBrokerService();
        admin2 = PulsarAdmin.builder().serviceHttpUrl(pulsar2.getWebServiceAddress()).build();
        client2 = PulsarClient.builder().serviceUrl(pulsar2.getBrokerServiceUrl()).build();
        try (Consumer<String> consumer = client2.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("remote").subscribe()) {
            admin1.clusters().updateCluster(cluster2, ClusterData.builder()
                    .serviceUrl(pulsar2.getWebServiceAddress())
                    .brokerServiceUrl(pulsar2.getBrokerServiceUrl()).build());
            assertThat(consumer.receive(30, TimeUnit.SECONDS)).as("message queued during the move")
                    .isNotNull().extracting(message -> message.getValue()).isEqualTo("queued");
        }

        Awaitility.await().atMost(Duration.ofSeconds(30)).until(starting::isConnected);
        Awaitility.await().untilAsserted(() -> assertThat(replicator.getNumberOfEntriesInBacklog()).isZero());
    }
}
