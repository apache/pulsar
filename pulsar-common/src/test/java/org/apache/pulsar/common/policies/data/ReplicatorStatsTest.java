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
package org.apache.pulsar.common.policies.data;

import static org.assertj.core.api.Assertions.assertThat;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Collections;
import org.apache.pulsar.common.policies.data.stats.NonPersistentPartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.NonPersistentTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.Assert;
import org.testng.annotations.Test;

public class ReplicatorStatsTest {

    @Test
    public void testReplicatorStatsNull() {
        ReplicatorStatsImpl rs = new ReplicatorStatsImpl();
        try {
            rs.add(null);
            Assert.fail("Must fail.");
        } catch (NullPointerException ne) {
            // ok
        }
    }

    @Test
    public void testReplicatorCountersAcrossPartitions() throws Exception {
        TopicStatsImpl partition = new TopicStatsImpl();
        ReplicatorStatsImpl replicator = new ReplicatorStatsImpl();
        replicator.incrementPublishCount(3, 30);
        replicator.incrementMsgOutCounter();
        replicator.incrementBytesOutCounter(12);
        partition.replication.put("remote", replicator);

        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        TopicStats remote = mapper.readValue(mapper.writeValueAsBytes(partition), TopicStats.class);
        assertThat(remote.getReplication().get("remote").getMsgInCount()).isEqualTo(3);

        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(partition);
        aggregate.add(remote);
        ReplicatorStats total = aggregate.getReplication().get("remote");
        assertThat(total.getMsgInCount()).isEqualTo(6);
        assertThat(total.getBytesInCount()).isEqualTo(60);
        assertThat(total.getMsgOutCount()).isEqualTo(2);
        assertThat(total.getBytesOutCount()).isEqualTo(24);
    }

    @Test
    public void testNonPersistentReplicatorDropsAcrossPartitions() throws Exception {
        NonPersistentTopicStatsImpl partition = new NonPersistentTopicStatsImpl();
        NonPersistentReplicatorStatsImpl replicator = new NonPersistentReplicatorStatsImpl();
        replicator.incrementMsgDropCount();
        partition.getReplication().put("remote", replicator);

        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        NonPersistentTopicStats remote = mapper.readValue(mapper.writeValueAsBytes(partition),
                NonPersistentTopicStats.class);
        NonPersistentPartitionedTopicStatsImpl aggregate = new NonPersistentPartitionedTopicStatsImpl();
        aggregate.add(partition);
        aggregate.add(remote);
        assertThat(aggregate.getReplication().get("remote").getMsgDropCount()).isEqualTo(2);
    }

    @Test
    public void testReplicatorStatsAdd() {
        ReplicatorStatsImpl replicatorStats = new ReplicatorStatsImpl();
        replicatorStats.msgRateIn = 5;
        replicatorStats.msgThroughputIn = 10;
        replicatorStats.msgRateOut = 5;
        replicatorStats.msgThroughputOut = 10;
        replicatorStats.msgRateExpired = 3;
        replicatorStats.replicationBacklog = 4;
        replicatorStats.connected = true;
        replicatorStats.replicationDelayInSeconds = 3;
        replicatorStats.add(replicatorStats);
        Assert.assertEquals(replicatorStats.msgRateIn, 10.0);
        Assert.assertEquals(replicatorStats.msgThroughputIn, 20.0);
        Assert.assertEquals(replicatorStats.msgRateOut, 10.0);
        Assert.assertEquals(replicatorStats.msgThroughputOut, 20.0);
        Assert.assertEquals(replicatorStats.msgRateExpired, 6.0);
        Assert.assertEquals(replicatorStats.replicationBacklog, 8);
        Assert.assertTrue(replicatorStats.connected);
        Assert.assertEquals(replicatorStats.replicationDelayInSeconds, 3);
    }

    @Test
    public void testReplicationDiagnosticsRoundTrip() throws Exception {
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        ReplicatorHealth health = new ReplicatorHealth(true, null);
        JsonNode healthJson = mapper.valueToTree(health);
        Assert.assertTrue(healthJson.get("healthy").booleanValue());
        Assert.assertTrue(healthJson.get("message").isNull());
        Assert.assertEquals(mapper.treeToValue(healthJson, ReplicatorHealth.class), health);

        ReplicatorInternalStats stats = new ReplicatorInternalStats(1, 5, null, null,
                new ReplicatorInternalStats.Failure(1, "read failed"), null,
                new ReplicatorInternalStats.ProducerRetry(2, "ChecksumError", null),
                Collections.singletonList(new ReplicatorInternalStats.ReadTask("1:2", 3, null, 0, false, null)));
        JsonNode json = mapper.valueToTree(stats);
        Assert.assertTrue(json.get("sendingMessageSchemaCompatible").isNull());
        Assert.assertTrue(json.get("lastProducerRetry").get("sourcePosition").isNull());
        Assert.assertTrue(json.get("inFlightTasks").get(0).get("entries").isNull());
        Assert.assertEquals(mapper.treeToValue(json, ReplicatorInternalStats.class), stats);
    }
}
