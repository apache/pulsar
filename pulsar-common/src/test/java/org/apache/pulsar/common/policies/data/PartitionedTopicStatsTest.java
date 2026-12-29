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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.List;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.PublisherStatsImpl;
import org.apache.pulsar.common.policies.data.stats.ReplicatorStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.util.DateFormatter;
import org.testng.annotations.Test;

public class PartitionedTopicStatsTest {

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
    @SuppressWarnings("deprecation")
    public void testConsumerLastTimestampsAcrossPartitions() {
        TopicStatsImpl first = partitionWithConsumer("c", 0, false);
        ConsumerStatsImpl a = first.subscriptions.get("sub").consumers.get(0);
        a.lastAckedTimestamp = 90L;
        a.lastConsumedTimestamp = 60L;
        a.lastConsumedFlowTimestamp = 80L;
        TopicStatsImpl second = partitionWithConsumer("c", 0, false);
        ConsumerStatsImpl b = second.subscriptions.get("sub").consumers.get(0);
        b.lastAckedTimestamp = 70L;
        b.lastConsumedTimestamp = 85L;
        b.lastConsumedFlowTimestamp = 50L;
        TopicStatsImpl idle = partitionWithConsumer("c", 0, false);

        for (ConsumerStatsImpl consumer : List.of(aggregateConsumer(first, second, idle),
                aggregateConsumer(idle, second, first))) {
            assertEquals(consumer.getLastAckedTimestamp(), 90L);
            assertEquals(consumer.getLastConsumedTimestamp(), 85L);
            assertEquals(consumer.getLastConsumedFlowTimestamp(), 80L);
            assertEquals(consumer.getLastAckedTime(), DateFormatter.format(90L));
            assertEquals(consumer.getLastConsumedTime(), DateFormatter.format(85L));
        }
    }

    @Test
    public void testConsumerFirstTimestampsAcrossPartitions() {
        TopicStatsImpl first = partitionWithConsumer("c", 0, false);
        ConsumerStatsImpl a = first.subscriptions.get("sub").consumers.get(0);
        a.firstMessagesSentTimestamp = 30L;
        a.firstConsumedFlowTimestamp = 20L;
        TopicStatsImpl second = partitionWithConsumer("c", 0, false);
        ConsumerStatsImpl b = second.subscriptions.get("sub").consumers.get(0);
        b.firstMessagesSentTimestamp = 40L;
        b.firstConsumedFlowTimestamp = 10L;
        TopicStatsImpl idle = partitionWithConsumer("c", 0, false);

        for (ConsumerStatsImpl consumer : List.of(aggregateConsumer(first, second, idle),
                aggregateConsumer(idle, second, first))) {
            assertEquals(consumer.getFirstMessagesSentTimestamp(), 30L);
            assertEquals(consumer.getFirstConsumedFlowTimestamp(), 10L);
        }
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testConsumerTimestampsDoNotTransferToAnotherConsumer() {
        TopicStatsImpl first = partitionWithConsumer("c", 0, false);
        ConsumerStatsImpl consumer = first.subscriptions.get("sub").consumers.get(0);
        consumer.firstConsumedFlowTimestamp = 10L;
        consumer.firstMessagesSentTimestamp = 20L;
        consumer.lastConsumedFlowTimestamp = 30L;
        consumer.lastConsumedTimestamp = 40L;
        consumer.lastAckedTimestamp = 50L;

        ConsumerStatsImpl other = aggregateConsumer(first, partitionWithConsumer("other", 0, false));
        assertEquals(other.consumerName, "other");
        assertEquals(other.getFirstConsumedFlowTimestamp(), 0L);
        assertEquals(other.getFirstMessagesSentTimestamp(), 0L);
        assertEquals(other.getLastConsumedFlowTimestamp(), 0L);
        assertEquals(other.getLastConsumedTimestamp(), 0L);
        assertEquals(other.getLastAckedTimestamp(), 0L);
    }

    private static ConsumerStatsImpl aggregateConsumer(TopicStatsImpl... partitions) {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        for (TopicStatsImpl partition : partitions) {
            aggregate.add(partition);
        }
        return aggregate.subscriptions.get("sub").consumers.get(0);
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