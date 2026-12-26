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
package org.apache.pulsar.common.policies.data.stats;

import static org.testng.Assert.assertEquals;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TopicStatsImplTest {

    @Test
    public void testReset() {
        TopicStatsImpl stats = new TopicStatsImpl();
        stats.earliestMsgPublishTimeInBacklogs = 1L;
        stats.ongoingTxnCount = 1L;
        stats.abortedTxnCount = 2L;
        stats.committedTxnCount = 3L;
        stats.reset();
        assertEquals(stats.earliestMsgPublishTimeInBacklogs, 0L);
        assertEquals(stats.ongoingTxnCount, 0L);
        assertEquals(stats.abortedTxnCount, 0L);
        assertEquals(stats.committedTxnCount, 0L);
    }

    @Test
    public void testAddAccumulatesTransactionCountsAcrossPartitions() {
        TopicStatsImpl first = new TopicStatsImpl();
        first.ongoingTxnCount = 1L;
        first.abortedTxnCount = 2L;
        first.committedTxnCount = 3L;
        TopicStatsImpl second = new TopicStatsImpl();
        second.ongoingTxnCount = 4L;
        second.abortedTxnCount = 5L;
        second.committedTxnCount = 6L;

        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(first);
        aggregate.add(second);

        assertEquals(aggregate.ongoingTxnCount, 5L);
        assertEquals(aggregate.abortedTxnCount, 7L);
        assertEquals(aggregate.committedTxnCount, 9L);
    }

    @DataProvider
    public Object[][] partitionBacklogTimes() {
        return new Object[][] {
                {new long[] {100, -1}, 100L},
                {new long[] {-1, 100}, 100L},
                {new long[] {100, -1, 200}, 100L},
                {new long[] {-1, -1}, -1L},
                {new long[] {0, -1}, 0L},
                {new long[] {-1, 0}, 0L}
        };
    }

    @Test(dataProvider = "partitionBacklogTimes")
    public void testEarliestBacklogTimeAcrossPartitions(long[] times, long expected) {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        for (long time : times) {
            TopicStatsImpl partition = new TopicStatsImpl();
            partition.earliestMsgPublishTimeInBacklogs = time;
            SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
            subscription.earliestMsgPublishTimeInBacklog = time;
            partition.subscriptions.put("sub", subscription);
            aggregate.add(partition);
        }
        assertEquals(aggregate.subscriptions.get("sub").earliestMsgPublishTimeInBacklog, expected);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklogs, expected);
    }

    @DataProvider
    public Object[][] partitionSubscriptionBacklogSizes() {
        return new Object[][] {
                {new long[] {-1, -1}, -1L},
                {new long[] {-1, -1, -1, -1}, -1L},
                {new long[] {-1, 100}, 100L},
                {new long[] {100, -1}, 100L},
                {new long[] {-1, 0}, 0L},
                {new long[] {0, -1}, 0L},
                {new long[] {0, 0}, 0L},
                {new long[] {100, 200}, 300L},
                {new long[] {-1, -1, 100, 200}, 300L},
                {new long[] {100, -1, 200}, 300L}
        };
    }

    @Test(dataProvider = "partitionSubscriptionBacklogSizes")
    public void testSubscriptionBacklogSizeAcrossPartitions(long[] backlogSizes, long expected) {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        for (long backlogSize : backlogSizes) {
            TopicStatsImpl partition = new TopicStatsImpl();
            SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
            subscription.backlogSize = backlogSize;
            partition.subscriptions.put("sub", subscription);
            aggregate.add(partition);
        }
        assertEquals(aggregate.subscriptions.get("sub").backlogSize, expected);
    }

    @Test
    public void testSubscriptionBacklogSizeAfterReset() {
        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        TopicStatsImpl partition = new TopicStatsImpl();
        SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
        subscription.backlogSize = -1L;
        partition.subscriptions.put("sub", subscription);
        aggregate.add(partition);
        assertEquals(aggregate.subscriptions.get("sub").backlogSize, -1L);

        aggregate.reset();
        aggregate.add(partition);
        assertEquals(aggregate.subscriptions.get("sub").backlogSize, -1L);

        aggregate.reset();
        subscription.backlogSize = 100L;
        aggregate.add(partition);
        assertEquals(aggregate.subscriptions.get("sub").backlogSize, 100L);
    }

    @Test
    public void testAddAggregatesPartitionTimestampsInEitherOrder() {
        TopicStatsImpl older = new TopicStatsImpl();
        older.topicCreationTimeStamp = 10L;
        older.lastPublishTimeStamp = 30L;
        TopicStatsImpl newer = new TopicStatsImpl();
        newer.topicCreationTimeStamp = 20L;
        newer.lastPublishTimeStamp = 40L;
        TopicStatsImpl unknown = new TopicStatsImpl();

        PartitionedTopicStatsImpl aggregate = new PartitionedTopicStatsImpl();
        aggregate.add(older);
        aggregate.add(newer);
        aggregate.add(unknown);
        assertEquals(aggregate.getTopicCreationTimeStamp(), 10L);
        assertEquals(aggregate.getLastPublishTimeStamp(), 40L);

        aggregate.reset();
        aggregate.add(unknown);
        assertEquals(aggregate.getTopicCreationTimeStamp(), 0L);
        assertEquals(aggregate.getLastPublishTimeStamp(), 0L);

        aggregate.add(newer);
        aggregate.add(older);
        assertEquals(aggregate.getTopicCreationTimeStamp(), 10L);
        assertEquals(aggregate.getLastPublishTimeStamp(), 40L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Earliest() {
        TopicStatsImpl stats1 = new TopicStatsImpl();
        stats1.earliestMsgPublishTimeInBacklogs = 10L;

        TopicStatsImpl stats2 = new TopicStatsImpl();
        stats2.earliestMsgPublishTimeInBacklogs = 20L;

        TopicStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklogs, 10L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_First0() {
        TopicStatsImpl stats1 = new TopicStatsImpl();
        stats1.earliestMsgPublishTimeInBacklogs = 0L;

        TopicStatsImpl stats2 = new TopicStatsImpl();
        stats2.earliestMsgPublishTimeInBacklogs = 20L;

        TopicStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklogs, 20L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Second0() {
        TopicStatsImpl stats1 = new TopicStatsImpl();
        stats1.earliestMsgPublishTimeInBacklogs = 10L;

        TopicStatsImpl stats2 = new TopicStatsImpl();
        stats2.earliestMsgPublishTimeInBacklogs = 0L;

        TopicStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklogs, 10L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Zero() {
        TopicStatsImpl stats1 = new TopicStatsImpl();
        stats1.earliestMsgPublishTimeInBacklogs = 0L;

        TopicStatsImpl stats2 = new TopicStatsImpl();
        stats2.earliestMsgPublishTimeInBacklogs = 0L;

        TopicStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklogs, 0L);
    }
}