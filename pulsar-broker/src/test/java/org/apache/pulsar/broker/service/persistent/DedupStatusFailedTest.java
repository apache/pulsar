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

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class DedupStatusFailedTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private void failOnce(String topic, MockZooKeeper.Op operation) {
        String path = "/managed-ledgers/" + TopicName.get(topic).getPersistenceNamingEncoding() + "/pulsar.dedup";
        AtomicBoolean failed = new AtomicBoolean();
        mockZooKeeper.failConditional(KeeperException.Code.OPERATIONTIMEOUT, (op, p) ->
                op == operation && p.equals(path) && failed.compareAndSet(false, true));
    }

    private void awaitStatus(String topic, String status) {
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(admin.topics().getStats(topic).getDeduplicationStatus()).isEqualTo(status));
    }

    @Test(timeOut = 60_000)
    public void enableAfterOneFailure() throws Exception {
        String topic = "persistent://my-property/my-ns/enable";
        admin.topics().createNonPartitionedTopic(topic);
        failOnce(topic, MockZooKeeper.Op.CREATE);
        admin.topicPolicies().setDeduplicationStatus(topic, true);
        awaitStatus(topic, "Enabled");
    }

    @Test(timeOut = 60_000)
    public void disableAfterOneFailure() throws Exception {
        String topic = "persistent://my-property/my-ns/disable";
        admin.topics().createNonPartitionedTopic(topic);
        admin.topicPolicies().setDeduplicationStatus(topic, true);
        awaitStatus(topic, "Enabled");
        failOnce(topic, MockZooKeeper.Op.DELETE);
        admin.topicPolicies().setDeduplicationStatus(topic, false);
        awaitStatus(topic, "Disabled");
    }
}
