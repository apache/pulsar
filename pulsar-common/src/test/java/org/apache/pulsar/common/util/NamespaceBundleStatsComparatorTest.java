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
package org.apache.pulsar.common.util;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage.ResourceType;
import org.testng.annotations.Test;

public class NamespaceBundleStatsComparatorTest {

    @Test
    public void testBreaksBucketTiesByThroughput() {
        NamespaceBundleStats busyStats = new NamespaceBundleStats();
        busyStats.msgRateIn = 10;
        busyStats.topics = 10;
        busyStats.producerCount = 50;
        busyStats.consumerCount = 50;
        busyStats.msgThroughputIn = 40_000;
        busyStats.msgThroughputOut = 40_000;

        NamespaceBundleStats idleStats = new NamespaceBundleStats();

        Map<String, NamespaceBundleStats> stats = new HashMap<>();
        stats.put("busy", busyStats);
        stats.put("idle", idleStats);

        for (ResourceType resType : ResourceType.values()) {
            NamespaceBundleStatsComparator comparator = new NamespaceBundleStatsComparator(stats, resType);
            assertTrue(comparator.compare("busy", "idle") < 0, "Expected busy bundle first for " + resType);
            assertTrue(comparator.compare("idle", "busy") > 0, "Expected idle bundle last for " + resType);
        }
    }

    @Test
    public void testEqualStatsKeepBothBundlesAddressable() {
        NamespaceBundleStats firstStats = new NamespaceBundleStats();
        NamespaceBundleStats secondStats = new NamespaceBundleStats();
        Map<String, NamespaceBundleStats> stats = new HashMap<>();
        stats.put("bundle-a", firstStats);
        stats.put("bundle-b", secondStats);

        NamespaceBundleStatsComparator comparator =
                new NamespaceBundleStatsComparator(stats, ResourceType.Memory);
        TreeMap<String, NamespaceBundleStats> sortedStats = new TreeMap<>(comparator);
        sortedStats.putAll(stats);

        assertEquals(comparator.compare("bundle-a", "bundle-a"), 0);
        assertEquals(sortedStats.keySet().size(), 2);
        assertSame(sortedStats.get("bundle-a"), firstStats);
        assertSame(sortedStats.get("bundle-b"), secondStats);
    }
}
