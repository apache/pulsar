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
import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationClusterAddedAgainTest extends OneWayReplicatorTestBase {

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

    private String createTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/tp");
        admin1.topics().createNonPartitionedTopic(topic);
        waitReplicatorStarted(topic);
        return topic;
    }

    private PersistentTopic source(String topic) throws Exception {
        return (PersistentTopic) broker1.getTopicIfExists(topic).get().get();
    }

    private long entriesOnRemote(String topic) throws Exception {
        return admin2.topics().getInternalStats(topic).numberOfEntries;
    }

    private void delayRemovingReplicatorProducer(String topic) throws Exception {
        // The remote broker needs 4 seconds to answer, so closing the producer of the replicator takes as long.
        PersistentTopic remote = (PersistentTopic) broker2.getTopicIfExists(topic).get().get();
        ((ServerCnx) remote.getProducers().values().iterator().next().getCnx()).ctx().executor().execute(() ->
                LockSupport.parkNanos(TimeUnit.SECONDS.toNanos(4)));
    }

    @Test(timeOut = 120000)
    public void replicationContinuesAfterTheClusterIsAddedAgain() throws Exception {
        String topic = createTopic();
        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("before");
            Awaitility.await().untilAsserted(() -> assertEquals(entriesOnRemote(topic), 1));
            delayRemovingReplicatorProducer(topic);

            admin1.topics().setReplicationClusters(topic, Arrays.asList(cluster1));
            AbstractReplicator removed = (AbstractReplicator) source(topic).getReplicators().get(cluster2);
            Awaitility.await().until(removed::isTerminated);
            admin1.topics().setReplicationClusters(topic, Arrays.asList(cluster1, cluster2));
            TimeUnit.SECONDS.sleep(8);

            for (int i = 0; i < 5; i++) {
                producer.send("after-" + i);
            }
            // The periodic check, every 600 seconds by default.
            source(topic).checkReplication().get();
            TimeUnit.SECONDS.sleep(5);
            assertEquals(entriesOnRemote(topic), 6);
        }
    }

    @Test(timeOut = 120000)
    public void messagesSentWhileRemovalIsInProgressAreReplicated() throws Exception {
        String topic = createTopic();
        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("before");
            Awaitility.await().untilAsserted(() -> assertEquals(entriesOnRemote(topic), 1));
            delayRemovingReplicatorProducer(topic);

            admin1.topics().setReplicationClusters(topic, Arrays.asList(cluster1));
            AbstractReplicator removed = (AbstractReplicator) source(topic).getReplicators().get(cluster2);
            Awaitility.await().until(removed::isTerminated);
            admin1.topics().setReplicationClusters(topic, Arrays.asList(cluster1, cluster2));
            for (int i = 0; i < 3; i++) {
                producer.send("during-" + i);
            }

            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(entriesOnRemote(topic), 4));
        }
    }
}
