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
package org.apache.pulsar.tests.integration.upgrade;

import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import com.github.dockerjava.api.model.Volume;
import com.github.zafarkhaja.semver.Version;
import java.util.stream.Stream;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.tests.integration.containers.PulsarContainer;
import org.apache.pulsar.tests.integration.topologies.PulsarCluster;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterSpec;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterTestBase;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.annotations.Test;

/**
 * Test upgrading/downgrading Pulsar cluster from major releases.
 */
@CustomLog
public class PulsarUpgradeDowngradeTest extends PulsarClusterTestBase {

    @Test(timeOut = 600_000)
    public void upgradeTest() throws Exception {
        testUpgradeDowngrade(PulsarContainer.LAST_RELEASE_IMAGE_NAME, PulsarContainer.UPGRADE_TEST_IMAGE_NAME);
    }

    private void testUpgradeDowngrade(String imageOld, String imageNew) throws Exception {
        assertThat(imageOld).as("PULSAR_LAST_RELEASE_IMAGE_NAME").isNotBlank();
        assertThat(imageNew).as("Upgrade image").isNotBlank().isNotEqualTo(imageOld);

        final String clusterName = Stream.of(this.getClass().getSimpleName(), randomName(5))
                .filter(s -> !s.isEmpty())
                .collect(joining("-"));
        String topicName = generateTopicName("testupdown", true);

        @Cleanup
        Network network = Network.newNetwork();
        @Cleanup
        GenericContainer<?> storage = new GenericContainer<>(PulsarContainer.ALPINE_IMAGE_NAME)
                .withCreateContainerCmdModifier(cmd -> cmd.withVolumes(new Volume("/pulsar/data")))
                .withCommand("sh", "-c", "chown 10000:0 /pulsar/data && chmod 775 /pulsar/data"
                        + " && echo ready && tail -f /dev/null")
                .waitingFor(Wait.forLogMessage(".*ready\n", 1));
        storage.start();

        PulsarClusterSpec specOld = PulsarClusterSpec.builder()
                .numBookies(2)
                .numBrokers(1)
                .clusterName(clusterName)
                .dataContainer(storage)
                .clusterImage(imageOld)
                .build();

        PulsarClusterSpec specNew = PulsarClusterSpec.builder()
                .numBookies(2)
                .numBrokers(1)
                .clusterName(clusterName)
                .dataContainer(storage)
                .clusterImage(imageNew)
                .build();

        log.info()
                .attr("cluster", specOld.clusterName())
                .attr("with", specOld.numBookies())
                .attr("bookies", specOld.numBrokers())
                .attr("using", imageOld)
                .log("Setting up OLD cluster with bookies, brokers using");

        pulsarCluster = PulsarCluster.forSpec(specOld, network);
        pulsarCluster.closeNetworkOnExit = false;
        Version originalBrokerVersion;
        try {
            pulsarCluster.start(true);
            originalBrokerVersion = getBrokerVersion();
            log.info("setting retention");
            pulsarCluster.runAdminCommandOnAnyBroker("namespaces",
                "set-retention", "--size", "100M", "--time", "100m", "public/default");

            publishAndConsume(topicName, pulsarCluster.getPlainTextServiceUrl(), 10, 10);
        } finally {
            pulsarCluster.stop();
        }

        log.info()
                .attr("cluster", specNew.clusterName())
                .attr("with", specNew.numBookies())
                .attr("bookies", specNew.numBrokers())
                .attr("using", imageNew)
                .log("Upgrading to NEW cluster with bookies, brokers using");

        pulsarCluster = PulsarCluster.forSpec(specNew, network);
        pulsarCluster.closeNetworkOnExit = false;
        try {
            pulsarCluster.start(false);
            assertThat(getBrokerVersion()).as("Upgraded broker version")
                    .usingComparator(Version.INCREMENT_ORDER)
                    .isGreaterThan(originalBrokerVersion);
            publishAndConsume(topicName, pulsarCluster.getPlainTextServiceUrl(), 10, 20);
        } finally {
            pulsarCluster.stop();
        }

        log.info()
                .attr("cluster", specOld.clusterName())
                .attr("with", specOld.numBookies())
                .attr("bookies", specOld.numBrokers())
                .attr("using", imageOld)
                .log("Downgrading to OLD cluster with bookies, brokers using");

        pulsarCluster = PulsarCluster.forSpec(specOld, network);
        pulsarCluster.closeNetworkOnExit = false;
        try {
            pulsarCluster.start(false);
            assertThat(getBrokerVersion()).as("Rolled-back broker version").isEqualTo(originalBrokerVersion);
            publishAndConsume(topicName, pulsarCluster.getPlainTextServiceUrl(), 10, 30);
        } finally {
            pulsarCluster.stop();
        }
    }

    private void publishAndConsume(String topicName, String serviceUrl, int numProduce, int numConsume)
            throws Exception {
        log.info().attr("name", topicName).log("publishAndConsume: topic name");

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(serviceUrl)
                .build();

        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING)
                .topic(topicName)
                .create();

        log.info().attr("publishing", numProduce).log("Publishing messages");
        for (int i = numConsume - numProduce; i < numConsume; i++) {
            log.info().attr("message", "smoke-message-" + i).log("Publishing message");
            producer.send("smoke-message-" + i);
        }

        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName("my-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        consumer.seek(MessageId.earliest);

        log.info().attr("consuming", numConsume).log("Consuming messages");
        for (int i = 0; i < numConsume; i++) {
            log.info().attr("message", i).log("Waiting for message");
            Message<String> m = consumer.receive();
            log.info().attr("message", m.getValue()).log("Received message");
            assertEquals("smoke-message-" + i, m.getValue());
        }
    }

    private Version getBrokerVersion() throws Exception {
        try (PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl(pulsarCluster.getBroker(0).getHttpServiceUrl())
                .build()) {
            return Version.parse(admin.brokers().getVersion());
        }
    }
}
