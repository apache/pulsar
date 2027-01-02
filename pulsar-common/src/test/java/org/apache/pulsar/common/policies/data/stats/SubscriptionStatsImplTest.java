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
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import org.testng.annotations.Test;

public class SubscriptionStatsImplTest {

    @Test
    public void testReset() {
        SubscriptionStatsImpl stats = new SubscriptionStatsImpl();
        stats.earliestMsgPublishTimeInBacklog = 1L;
        stats.oldestBacklogMessageAgeSeconds = 10L;
        stats.blockedSubscriptionOnUnackedMsgs = true;
        stats.reset();
        assertEquals(stats.earliestMsgPublishTimeInBacklog, 0L);
        assertEquals(stats.oldestBacklogMessageAgeSeconds, -1L);
        assertFalse(stats.isBlockedSubscriptionOnUnackedMsgs());
    }

    @Test
    public void testAddKeepsLatestSubscriptionTimestampsAcrossPartitions() {
        SubscriptionStatsImpl first = new SubscriptionStatsImpl();
        first.lastExpireTimestamp = 10L;
        first.lastConsumedFlowTimestamp = 40L;
        first.lastConsumedTimestamp = 50L;
        first.lastAckedTimestamp = 80L;
        first.lastMarkDeleteAdvancedTimestamp = 90L;
        SubscriptionStatsImpl second = new SubscriptionStatsImpl();
        second.lastExpireTimestamp = 20L;
        second.lastConsumedFlowTimestamp = 30L;
        second.lastConsumedTimestamp = 60L;
        second.lastAckedTimestamp = 70L;
        second.lastMarkDeleteAdvancedTimestamp = 100L;

        SubscriptionStatsImpl aggregate = new SubscriptionStatsImpl();
        aggregate.add(first).add(second).add(new SubscriptionStatsImpl());
        assertLatestTimestamps(aggregate);

        aggregate.reset();
        assertEquals(aggregate.getLastExpireTimestamp(), 0L);
        assertEquals(aggregate.getLastConsumedFlowTimestamp(), 0L);
        assertEquals(aggregate.getLastConsumedTimestamp(), 0L);
        assertEquals(aggregate.getLastAckedTimestamp(), 0L);
        assertEquals(aggregate.getLastMarkDeleteAdvancedTimestamp(), 0L);

        aggregate.add(second).add(first);
        assertLatestTimestamps(aggregate);
    }

    private static void assertLatestTimestamps(SubscriptionStatsImpl aggregate) {
        assertEquals(aggregate.getLastExpireTimestamp(), 20L);
        assertEquals(aggregate.getLastConsumedFlowTimestamp(), 40L);
        assertEquals(aggregate.getLastConsumedTimestamp(), 60L);
        assertEquals(aggregate.getLastAckedTimestamp(), 80L);
        assertEquals(aggregate.getLastMarkDeleteAdvancedTimestamp(), 100L);
    }

    @Test
    public void testAddReportsBlockedSubscriptionIfAnyPartitionIsBlocked() {
        SubscriptionStatsImpl aggregate = new SubscriptionStatsImpl();
        SubscriptionStatsImpl unblocked = new SubscriptionStatsImpl();
        SubscriptionStatsImpl blocked = new SubscriptionStatsImpl();
        blocked.blockedSubscriptionOnUnackedMsgs = true;

        aggregate.add(unblocked);
        assertFalse(aggregate.isBlockedSubscriptionOnUnackedMsgs());
        aggregate.add(blocked);
        assertTrue(aggregate.isBlockedSubscriptionOnUnackedMsgs());
        aggregate.add(unblocked);
        assertTrue(aggregate.isBlockedSubscriptionOnUnackedMsgs());
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Earliest() {
        SubscriptionStatsImpl stats1 = new SubscriptionStatsImpl();
        stats1.earliestMsgPublishTimeInBacklog = 10L;

        SubscriptionStatsImpl stats2 = new SubscriptionStatsImpl();
        stats2.earliestMsgPublishTimeInBacklog = 20L;

        SubscriptionStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklog, 10L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_First0() {
        SubscriptionStatsImpl stats1 = new SubscriptionStatsImpl();
        stats1.earliestMsgPublishTimeInBacklog = 0L;

        SubscriptionStatsImpl stats2 = new SubscriptionStatsImpl();
        stats2.earliestMsgPublishTimeInBacklog = 20L;

        SubscriptionStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklog, 20L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Second0() {
        SubscriptionStatsImpl stats1 = new SubscriptionStatsImpl();
        stats1.earliestMsgPublishTimeInBacklog = 10L;

        SubscriptionStatsImpl stats2 = new SubscriptionStatsImpl();
        stats2.earliestMsgPublishTimeInBacklog = 0L;

        SubscriptionStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklog, 10L);
    }

    @Test
    public void testAdd_EarliestMsgPublishTimeInBacklogs_Zero() {
        SubscriptionStatsImpl stats1 = new SubscriptionStatsImpl();
        stats1.earliestMsgPublishTimeInBacklog = 0L;

        SubscriptionStatsImpl stats2 = new SubscriptionStatsImpl();
        stats2.earliestMsgPublishTimeInBacklog = 0L;

        SubscriptionStatsImpl aggregate = stats1.add(stats2);
        assertEquals(aggregate.earliestMsgPublishTimeInBacklog, 0L);
    }

    @Test
    public void testAdd_OldestBacklogMessageAgeSeconds() {
        SubscriptionStatsImpl stats1 = new SubscriptionStatsImpl();
        stats1.oldestBacklogMessageAgeSeconds = -1L;

        SubscriptionStatsImpl stats2 = new SubscriptionStatsImpl();
        stats2.oldestBacklogMessageAgeSeconds = 20L;

        SubscriptionStatsImpl stats3 = new SubscriptionStatsImpl();
        stats3.oldestBacklogMessageAgeSeconds = 10L;

        SubscriptionStatsImpl aggregate = stats1.add(stats2).add(stats3);
        assertEquals(aggregate.oldestBacklogMessageAgeSeconds, 20L);
    }
}
