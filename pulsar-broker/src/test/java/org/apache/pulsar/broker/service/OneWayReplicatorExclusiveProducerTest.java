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
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.Schema;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class OneWayReplicatorExclusiveProducerTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        config2.setAllowReplicatorsWithExclusiveProducers(true);
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @DataProvider
    public Object[][] exclusiveAccessModesAndConnectionOrders() {
        return new Object[][] {
                {ProducerAccessMode.Exclusive, true},
                {ProducerAccessMode.Exclusive, false},
                {ProducerAccessMode.ExclusiveWithFencing, true},
                {ProducerAccessMode.ExclusiveWithFencing, false},
                {ProducerAccessMode.WaitForExclusive, true},
                {ProducerAccessMode.WaitForExclusive, false}
        };
    }

    @Test(dataProvider = "exclusiveAccessModesAndConnectionOrders", timeOut = 30000)
    public void testExclusiveAndReplicationProducersCanBothPublishOnDestCluster(
            ProducerAccessMode exclusiveAccessMode, boolean replicatorConnectsFirst) throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/exclusive-");
        Producer destClusterReplicationProducer = null;
        if (replicatorConnectsFirst) {
            admin1.topics().createNonPartitionedTopic(topicName);
            destClusterReplicationProducer = waitForDestClusterReplicationProducer(topicName);
        }

        try (var destClusterExclusiveProducer = client2.newProducer(Schema.STRING)
                     .topic(topicName).accessMode(exclusiveAccessMode).create();
             var srcClusterProducer = client1.newProducer(Schema.STRING).topic(topicName).create();
             var destClusterConsumer = client2.newConsumer(Schema.STRING)
                     .topic(topicName).subscriptionName("sub").subscribe()) {
            if (destClusterReplicationProducer != null) {
                // Delivery alone would also succeed if fencing forced the replicator to reconnect.
                assertThat(destClusterReplicationProducer.isClosed())
                        .as("original replication producer closed after the local %s producer joined",
                                exclusiveAccessMode)
                        .isFalse();
            }

            destClusterExclusiveProducer.send("local");
            srcClusterProducer.send("replicated");

            assertThat(destClusterConsumer.receive(10, TimeUnit.SECONDS))
                    .as("local message with %s, replicatorConnectsFirst=%s",
                            exclusiveAccessMode, replicatorConnectsFirst)
                    .isNotNull().extracting(Message::getValue).isEqualTo("local");
            assertThat(destClusterConsumer.receive(10, TimeUnit.SECONDS))
                    .as("replicated message with %s, replicatorConnectsFirst=%s",
                            exclusiveAccessMode, replicatorConnectsFirst)
                    .isNotNull().extracting(Message::getValue).isEqualTo("replicated");
        }
    }

    private Producer waitForDestClusterReplicationProducer(String topicName) {
        return Awaitility.await().atMost(10, TimeUnit.SECONDS).until(
                () -> broker2.getTopicReference(topicName)
                        .flatMap(destClusterTopic -> destClusterTopic.getProducers().values().stream()
                                .filter(Producer::isRemote).findFirst()),
                Optional::isPresent).orElseThrow();
    }
}
