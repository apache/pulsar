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
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicationRemoteTopicRecreatedTest extends OneWayReplicatorTestBase {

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

    @DataProvider
    public Object[][] cases() {
        return new Object[][]{{true, false}, {false, false}, {true, true}};
    }

    @Test(dataProvider = "cases", timeOut = 120000)
    public void replicationContinuesOnTheNewTopic(boolean autoCreation, boolean terminated) throws Exception {
        admin2.namespaces().setAutoTopicCreation(replicatedNamespace, AutoTopicCreationOverride.builder()
                .allowAutoTopicCreation(autoCreation).topicType(autoCreation ? "non-partitioned" : null).build());
        String topic = createTopic();
        if (terminated) {
            admin2.topics().terminateTopic(topic);
            TimeUnit.SECONDS.sleep(3);
        }
        admin2.topics().delete(topic, true);
        TimeUnit.SECONDS.sleep(3);
        if (!admin2.topics().getList(replicatedNamespace).contains(topic)) {
            admin2.topics().createNonPartitionedTopic(topic);
        }
        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("message");
        }
        // The periodic check, every 600 seconds by default.
        source(topic).checkReplication().get();
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertEquals(source(topic).getReplicators().get(cluster2).getNumberOfEntriesInBacklog(), 0));
    }
}
