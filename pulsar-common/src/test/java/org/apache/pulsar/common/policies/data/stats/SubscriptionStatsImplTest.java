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
import static org.testng.Assert.assertNull;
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

    @Test
    public void testAddPreservesDispatcherTypeAndKeySharedMode() {
        SubscriptionStatsImpl keyShared = new SubscriptionStatsImpl();
        keyShared.type = "Key_Shared";
        keyShared.keySharedMode = "AUTO_SPLIT";
        SubscriptionStatsImpl noDispatcher = new SubscriptionStatsImpl();
        noDispatcher.type = "None";

        SubscriptionStatsImpl aggregate = new SubscriptionStatsImpl();
        aggregate.add(keyShared).add(noDispatcher);
        assertEquals(aggregate.type, "Key_Shared");
        assertEquals(aggregate.keySharedMode, "AUTO_SPLIT");

        aggregate.reset();
        assertNull(aggregate.keySharedMode);
        aggregate.add(noDispatcher);
        assertEquals(aggregate.type, "None");

        aggregate.add(keyShared);
        assertEquals(aggregate.type, "Key_Shared");
        assertEquals(aggregate.keySharedMode, "AUTO_SPLIT");
    }

    @Test
    public void testAddKeepsKeySharedModeOnlyForTheSameType() {
        SubscriptionStatsImpl partition = new SubscriptionStatsImpl();
        partition.type = "Key_Shared";
        partition.keySharedMode = "STICKY";
        SubscriptionStatsImpl aggregate = new SubscriptionStatsImpl().add(partition);

        partition.keySharedMode = null;
        aggregate.add(partition);
        assertEquals(aggregate.keySharedMode, "STICKY");

        partition.type = "Shared";
        aggregate.add(partition);
        assertEquals(aggregate.type, "Shared");
        assertNull(aggregate.keySharedMode);
    }
}
