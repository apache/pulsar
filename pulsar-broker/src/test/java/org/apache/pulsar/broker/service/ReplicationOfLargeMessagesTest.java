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
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationOfLargeMessagesTest extends OneWayReplicatorTestBase {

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

    // Smaller than the default of 5 MB, because the bookies of the test cannot store entries of that size.
    private static final int MAX_MESSAGE_SIZE = 256 * 1024;

    @Override
    protected void setConfigDefaults(ServiceConfiguration config, String clusterName,
                                     LocalBookkeeperEnsemble bookkeeperEnsemble, ZookeeperServerTest brokerConfigZk) {
        super.setConfigDefaults(config, clusterName, bookkeeperEnsemble, brokerConfigZk);
        config.setMaxMessageSize(MAX_MESSAGE_SIZE);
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

    private static byte[] payload(int size) {
        byte[] payload = new byte[size];
        new Random(size).nextBytes(payload);
        return payload;
    }

    private static List<Integer> receivedSizes(PulsarClient client, String topic) throws Exception {
        List<Integer> sizes = new ArrayList<>();
        try (Consumer<byte[]> consumer = client.newConsumer().topic(topic).subscriptionName("s")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<byte[]> message;
            while ((message = consumer.receive(5, TimeUnit.SECONDS)) != null) {
                sizes.add(message.getData().length);
            }
        }
        return sizes;
    }

    private void replicated(String topic) {
        Awaitility.await().untilAsserted(() ->
                assertEquals(source(topic).getReplicators().get(cluster2).getNumberOfEntriesInBacklog(), 0));
    }

    @Test(timeOut = 120000)
    public void chunkedMessage() throws Exception {
        String topic = createTopic();
        try (Producer<byte[]> producer = client1.newProducer().topic(topic).enableBatching(false).enableChunking(true)
                .create()) {
            producer.send(payload(100));
            producer.send(payload(2 * MAX_MESSAGE_SIZE + 1000));
            producer.send(payload(101));
        }
        replicated(topic);
        assertEquals(receivedSizes(client2, topic), receivedSizes(client1, topic));
    }

    @Test(timeOut = 120000)
    public void messageCloseToTheMaximumSize() throws Exception {
        String topic = createTopic();
        try (Producer<byte[]> producer = client1.newProducer().topic(topic).enableBatching(false).create()) {
            producer.send(payload(100));
            for (int size = MAX_MESSAGE_SIZE;; size--) {
                try {
                    producer.send(payload(size));
                    break;
                } catch (PulsarClientException.InvalidMessageException e) {
                    // The message doesn't fit with its metadata.
                }
            }
            producer.send(payload(101));
        }
        replicated(topic);
        assertEquals(receivedSizes(client2, topic), receivedSizes(client1, topic));
    }
}
