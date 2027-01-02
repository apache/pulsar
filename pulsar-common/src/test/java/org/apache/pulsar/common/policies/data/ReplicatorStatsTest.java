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
        var partition = new TopicStatsImpl();
        var replicator = new ReplicatorStatsImpl();
        replicator.incrementPublishCount(3, 30);
        replicator.incrementMsgOutCounter();
        replicator.incrementBytesOutCounter(12);
        partition.replication.put("remote", replicator);

        var mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        var remote = mapper.readValue(mapper.writeValueAsBytes(partition), TopicStats.class);
        assertThat(remote.getReplication().get("remote").getMsgInCount()).isEqualTo(3);

        var aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(partition);
        aggregate.add(remote);
        var total = aggregate.getReplication().get("remote");
        assertThat(total.getMsgInCount()).isEqualTo(6);
        assertThat(total.getBytesInCount()).isEqualTo(60);
        assertThat(total.getMsgOutCount()).isEqualTo(2);
        assertThat(total.getBytesOutCount()).isEqualTo(24);
    }

    @Test
    public void testReplicatorStatusAcrossPartitionsWithDifferentRemotes() {
        var first = new TopicStatsImpl();
        first.replication.put("east", replicatorStats(false, 0));
        first.replication.put("west", replicatorStats(true, 9));
        var second = new TopicStatsImpl();
        second.replication.put("east", replicatorStats(true, 2));
        second.replication.put("west", replicatorStats(true, 4));
        second.replication.put("inboundOnly", replicatorStats(false, 0));

        assertReplicatorStatus(first, second);
        assertReplicatorStatus(second, first);
    }

    private static ReplicatorStatsImpl replicatorStats(boolean connected, long delayInSeconds) {
        var stats = new ReplicatorStatsImpl();
        stats.connected = connected;
        stats.replicationDelayInSeconds = delayInSeconds;
        return stats;
    }

    private static void assertReplicatorStatus(TopicStatsImpl first, TopicStatsImpl second) {
        var aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(first);
        aggregate.add(second);

        var replication = aggregate.getReplication();
        assertThat(replication).containsOnlyKeys("east", "west", "inboundOnly");
        assertThat(replication.get("east").isConnected()).isFalse();
        assertThat(replication.get("east").getReplicationDelayInSeconds()).isEqualTo(2);
        assertThat(replication.get("west").isConnected()).isTrue();
        assertThat(replication.get("west").getReplicationDelayInSeconds()).isEqualTo(9);
    }

    @Test
    public void testNonPersistentReplicatorDropsAcrossPartitions() throws Exception {
        var partition = new NonPersistentTopicStatsImpl();
        var replicator = new NonPersistentReplicatorStatsImpl();
        replicator.incrementMsgDropCount();
        partition.getReplication().put("remote", replicator);

        var mapper = ObjectMapperFactory.getMapper().getObjectMapper();
        var remote = mapper.readValue(mapper.writeValueAsBytes(partition), NonPersistentTopicStats.class);
        var aggregate = new NonPersistentPartitionedTopicStatsImpl();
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
}
