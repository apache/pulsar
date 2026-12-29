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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.Map;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.testng.annotations.Test;

public class PartitionedTopicStatsTest {

    private static TopicStatsImpl partitionWithConsumerDetails(String name, String address, String connectedSince) {
        TopicStatsImpl partition = partitionWithConsumer(name, 0, false);
        ConsumerStatsImpl consumer = partition.subscriptions.get("sub").consumers.get(0);
        consumer.setAddress(address);
        consumer.setConnectedSince(connectedSince);
        consumer.setClientVersion("Pulsar-Java-v4.0.0");
        consumer.metadata = Map.of("region", "west");
        consumer.appId = "reader";
        return partition;
    }

    @Test
    public void testConsumerDetailsWithSinglePartition() {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(partitionWithConsumerDetails("c", "127.0.0.1:1234", "2026-01-01T00:00:00Z"));

        assertThat(aggregate.subscriptions.get("sub").consumers).singleElement()
                .extracting(ConsumerStats::getAddress, ConsumerStats::getConnectedSince,
                        ConsumerStats::getClientVersion, ConsumerStats::getMetadata, ConsumerStats::getAppId)
                .containsExactly("127.0.0.1:1234", "2026-01-01T00:00:00Z", "Pulsar-Java-v4.0.0",
                        Map.of("region", "west"), "reader");
    }

    @Test
    public void testConsumerDetailsAcrossConnections() {
        TopicStatsImpl first = partitionWithConsumerDetails("c", "127.0.0.1:1234", "2026-01-01T00:00:00Z");
        TopicStatsImpl second = partitionWithConsumerDetails("c", "127.0.0.1:5678", "2026-01-02T00:00:00Z");
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(first);
        aggregate.add(first);
        ConsumerStats consumer = aggregate.subscriptions.get("sub").consumers.get(0);
        assertThat(consumer.getAddress()).isEqualTo("127.0.0.1:1234");
        assertThat(consumer.getConnectedSince()).isEqualTo("2026-01-01T00:00:00Z");

        aggregate.add(second);
        aggregate.add(first);
        consumer = aggregate.subscriptions.get("sub").consumers.get(0);
        assertThat(consumer.getAddress()).isNull();
        assertThat(consumer.getConnectedSince()).isNull();
        assertThat(consumer.getClientVersion()).isEqualTo("Pulsar-Java-v4.0.0");
        assertThat(consumer.getMetadata()).isEqualTo(Map.of("region", "west"));
        assertThat(consumer.getAppId()).isEqualTo("reader");
    }

    @Test
    public void testConsumerDetailsDoNotTransferToAnotherConsumer() {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(partitionWithConsumerDetails("c", "127.0.0.1:1234", "2026-01-01T00:00:00Z"));
        TopicStatsImpl other = partitionWithConsumer("other", 0, false);
        other.subscriptions.get("sub").consumers.get(0).setAddress("127.0.0.1:5678");
        aggregate.add(other);

        assertThat(aggregate.subscriptions.get("sub").consumers)
                .filteredOn(consumer -> "other".equals(consumer.getConsumerName())).singleElement()
                .extracting(ConsumerStats::getAddress, ConsumerStats::getConnectedSince,
                        ConsumerStats::getClientVersion, ConsumerStats::getMetadata, ConsumerStats::getAppId)
                .containsExactly("127.0.0.1:5678", null, null, null, null);
    }

    @Test
    public void testConsumerBlockedIfAnyPartitionIsBlocked() {
        TopicStatsImpl blocked = partitionWithConsumer("c", 10, true);
        TopicStatsImpl unblocked = partitionWithConsumer("c", 1, false);
        assertConsumerBlocked(unblocked, blocked);
        assertConsumerBlocked(blocked, unblocked);
    }

    @Test
    public void testBlockedFlagDoesNotTransferToAnotherConsumer() {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(partitionWithConsumer("blocked", 10, true));
        aggregate.add(partitionWithConsumer("other", 1, false));

        ConsumerStatsImpl other = aggregate.subscriptions.get("sub").consumers.stream()
                .filter(consumer -> "other".equals(consumer.consumerName))
                .findFirst().orElseThrow();
        assertFalse(other.blockedConsumerOnUnackedMsgs);
    }

    private static TopicStatsImpl partitionWithConsumer(String name, int unackedMessages, boolean blocked) {
        ConsumerStatsImpl consumer = new ConsumerStatsImpl();
        consumer.consumerName = name;
        consumer.unackedMessages = unackedMessages;
        consumer.blockedConsumerOnUnackedMsgs = blocked;
        SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
        subscription.consumers.add(consumer);
        TopicStatsImpl partition = new TopicStatsImpl();
        partition.subscriptions.put("sub", subscription);
        return partition;
    }

    private static void assertConsumerBlocked(TopicStatsImpl first, TopicStatsImpl second) {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(first);
        aggregate.add(second);
        SubscriptionStatsImpl subscription = aggregate.subscriptions.get("sub");
        assertEquals(subscription.consumers.size(), 1);
        ConsumerStatsImpl consumer = subscription.consumers.get(0);
        assertEquals(consumer.unackedMessages, 11);
        assertTrue(consumer.blockedConsumerOnUnackedMsgs, "Consumer c is blocked on one partition");
    }

    @Test
    public void testConsumerChunkedMessageRateAndByteCountersAcrossPartitions() {
        TopicStatsImpl first = partitionWithConsumer("c", 0, false);
        first.subscriptions.get("sub").consumers.get(0).chunkedMessageRate = 0.25;
        first.bytesOutInternalCounter = 10;
        first.systemTopicBytesInCounter = 20;
        TopicStatsImpl second = partitionWithConsumer("c", 0, false);
        second.subscriptions.get("sub").consumers.get(0).chunkedMessageRate = 0.5;
        second.bytesOutInternalCounter = 30;
        second.systemTopicBytesInCounter = 40;

        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(first);
        aggregate.add(second);

        assertEquals(aggregate.subscriptions.get("sub").consumers.get(0).chunkedMessageRate, 0.75);
        assertEquals(aggregate.bytesOutInternalCounter, 40L);
        assertEquals(aggregate.systemTopicBytesInCounter, 60L);
    }

    @Test
    public void testMsgChunkPublishedAcrossPartitions() {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(new TopicStatsImpl());
        assertFalse(aggregate.isMsgChunkPublished());

        TopicStatsImpl partition = new TopicStatsImpl();
        partition.msgChunkPublished = true;
        aggregate.add(partition);
        assertTrue(aggregate.isMsgChunkPublished());

        aggregate.add(new TopicStatsImpl());
        assertTrue(aggregate.isMsgChunkPublished());
    }

    @Test
    public void testPartitionedTopicStats() {
        PartitionedTopicStatsImpl partitionedTopicStats = new PartitionedTopicStatsImpl();
        partitionedTopicStats.msgRateIn = 1;
        partitionedTopicStats.msgThroughputIn = 1;
        partitionedTopicStats.msgRateOut = 1;
        partitionedTopicStats.msgThroughputOut = 1;
        partitionedTopicStats.bytesOutInternalCounter = 1;
        partitionedTopicStats.systemTopicBytesInCounter = 1;
        partitionedTopicStats.averageMsgSize = 1;
        partitionedTopicStats.msgChunkPublished = true;
        partitionedTopicStats.storageSize = 1;
        partitionedTopicStats.addPublisher((new PublisherStatsImpl()));
        partitionedTopicStats.subscriptions.put("test_ns", new SubscriptionStatsImpl());
        partitionedTopicStats.replication.put("test_ns", new ReplicatorStatsImpl());
        partitionedTopicStats.metadata.partitions = 1;
        partitionedTopicStats.partitions.put("test", partitionedTopicStats);
        partitionedTopicStats.reset();
        assertEquals(partitionedTopicStats.msgRateIn, 0.0);
        assertEquals(partitionedTopicStats.msgThroughputIn, 0.0);
        assertEquals(partitionedTopicStats.msgRateOut, 0.0);
        assertEquals(partitionedTopicStats.msgThroughputOut, 0.0);
        assertEquals(partitionedTopicStats.bytesOutInternalCounter, 0L);
        assertEquals(partitionedTopicStats.systemTopicBytesInCounter, 0L);
        assertEquals(partitionedTopicStats.averageMsgSize, 0.0);
        assertFalse(partitionedTopicStats.isMsgChunkPublished());
        assertEquals(partitionedTopicStats.storageSize, 0);
        assertEquals(partitionedTopicStats.getPublishers().size(), 0);
        assertEquals(partitionedTopicStats.subscriptions.size(), 0);
        assertEquals(partitionedTopicStats.replication.size(), 0);
        assertEquals(partitionedTopicStats.metadata.partitions, 0);
        assertEquals(partitionedTopicStats.partitions.size(), 0);
    }
}