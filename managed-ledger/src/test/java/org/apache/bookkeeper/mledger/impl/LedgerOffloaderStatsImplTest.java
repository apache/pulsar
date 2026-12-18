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
package org.apache.bookkeeper.mledger.impl;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LedgerOffloaderStatsImplTest {

    private LedgerOffloaderStatsImpl offloaderStats;

    @BeforeMethod
    public void setUp() {
        // Topic-level metrics off: every topic of a namespace shares one child per metric.
        // A null scheduler keeps the cleanup job from running on its own; the test triggers run() itself.
        offloaderStats = (LedgerOffloaderStatsImpl) LedgerOffloaderStatsImpl.getInstance(false, null, 60);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        offloaderStats.close();
    }

    @Test
    public void testNamespaceMetricsNotResetWhenOneTopicExpires() throws Exception {
        String namespace = "prop/use-ns1";
        String activeTopic = "persistent://" + namespace + "/topic-active";
        String idleTopic = "persistent://" + namespace + "/topic-idle";

        offloaderStats.recordOffloadError(idleTopic);
        offloaderStats.recordOffloadError(activeTopic);
        offloaderStats.recordOffloadError(activeTopic);
        offloaderStats.recordReadOffloadError(activeTopic);
        offloaderStats.recordReadOffloadError(activeTopic);
        offloaderStats.recordReadOffloadError(activeTopic);

        // With namespace-only labels both topics share the same children, so the shared values are 3.
        assertEquals(offloaderStats.getOffloadError(activeTopic), 3);
        assertEquals(offloaderStats.getReadOffloadError(activeTopic), 3);

        // Age the idle topic past the two-minute cleanup timeout, keep the active topic fresh.
        offloaderStats.setLastAccessTime(idleTopic, System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(3));

        // Run the periodic job that removes the metrics of expired topics.
        offloaderStats.run();

        // The active topic is still being used: the namespace children must not be removed and
        // recreated from zero while another topic of the same namespace is still active.
        assertEquals(offloaderStats.getOffloadError(activeTopic), 3);
        assertEquals(offloaderStats.getReadOffloadError(activeTopic), 3);
    }

    @Test
    public void testNamespaceMetricsRemovedWhenAllTopicsExpire() throws Exception {
        String namespace = "prop/use-ns1";
        String idleTopic1 = "persistent://" + namespace + "/topic-idle-1";
        String idleTopic2 = "persistent://" + namespace + "/topic-idle-2";

        offloaderStats.recordOffloadError(idleTopic1);
        offloaderStats.recordOffloadError(idleTopic2);
        assertTrue(hasOffloadErrorSeries());

        long expired = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(3);
        offloaderStats.setLastAccessTime(idleTopic1, expired);
        offloaderStats.setLastAccessTime(idleTopic2, expired);

        offloaderStats.run();

        // No topic of the namespace is active any more, so the shared namespace series is removed.
        assertEquals(hasOffloadErrorSeries(), false);
    }

    private static boolean hasOffloadErrorSeries() {
        for (Collector.MetricFamilySamples family :
                Collections.list(CollectorRegistry.defaultRegistry.metricFamilySamples())) {
            if (family.name.equals("brk_ledgeroffloader_offload_error")) {
                return !family.samples.isEmpty();
            }
        }
        return false;
    }
}
