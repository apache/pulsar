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
package org.apache.pulsar.broker.service.persistent;

import static org.testng.Assert.assertEquals;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.OneWayReplicatorTestBase;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-replication")
public class ReplicatorReadFailureWhileDisconnectedTest extends OneWayReplicatorTestBase {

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

    @Override
    protected void setConfigDefaults(ServiceConfiguration config, String clusterName,
                                     LocalBookkeeperEnsemble bookkeeperEnsemble, ZookeeperServerTest brokerConfigZk) {
        super.setConfigDefaults(config, clusterName, bookkeeperEnsemble, brokerConfigZk);
        // 24 hours by default
        config.setBrokerReplicationInactiveThresholdSeconds(1);
    }

    @DataProvider
    public Object[][] readFails() {
        // the waiting read fails, last message before the disconnect: none, replicated, only for the local cluster
        return new Object[][]{{false, "none"}, {true, "none"}, {true, "replicated"}, {true, "local"}};
    }

    @Test(dataProvider = "readFails", timeOut = 120000)
    public void replicationResumesAfterAnIdleDisconnect(boolean readFails, String last) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + replicatedNamespace + "/tp");
        admin1.topics().createNonPartitionedTopic(topic);
        waitReplicatorStarted(topic);
        PersistentTopic source = (PersistentTopic) broker1.getTopicIfExists(topic).get().get();
        PersistentReplicator replicator = (PersistentReplicator) source.getReplicators().get(cluster2);
        try (Producer<String> producer = client1.newProducer(Schema.STRING).topic(topic).create()) {
            if (last.equals("replicated")) {
                producer.send("m0");
            } else if (last.equals("local")) {
                producer.send("m0");
                TimeUnit.SECONDS.sleep(1);
                producer.newMessage().value("local").disableReplication().send();
            }
            Awaitility.await().untilAsserted(() -> assertEquals(replicator.getNumberOfEntriesInBacklog(), 0));
            TimeUnit.SECONDS.sleep(2);
            replicator.disconnectIfNoTrafficAndBacklog();
            Awaitility.await().until(() -> replicator.getState() == AbstractReplicator.State.Disconnected);
            if (readFails) {
                // The read that waits for the next message fails once, for example because a bookie is slow.
                PersistentReplicator.InFlightTask read = replicator.inFlightTasks.stream()
                        .filter(t -> t.getReadPos() != null && t.getEntries() == null).findFirst().orElseThrow();
                assertEquals(replicator.getCursor().cancelPendingReadRequest(), true);
                replicator.readEntriesFailed(new ManagedLedgerException("injected"), read);
            }
            for (int i = 1; i <= 5; i++) {
                producer.send("m" + i);
            }
            Awaitility.await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(replicator.getNumberOfEntriesInBacklog(), 0));
            source.checkReplication().get();
        }
    }
}
