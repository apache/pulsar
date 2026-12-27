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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.scalable.PrometheusSamples;
import org.testng.annotations.Test;

/**
 * Tests the lifecycle of the Prometheus series that {@link PendingAckHandleStatsImpl} exports.
 */
@Test(groups = "broker")
public class PendingAckHandleStatsImplTest {

    /**
     * Closing the stats of a subscription must remove every series labelled with that topic and subscription,
     * including the {@code pulsar_txn_tp_commit_latency} summary. Otherwise the series of a deleted subscription
     * stay exported until the broker restarts. See apache/pulsar#28199.
     */
    @Test
    public void testCloseRemovesCommitLatencySeries() {
        String topic = "persistent://prop/use/pending-ack-metrics-" + UUID.randomUUID();
        String subscription = "sub-" + UUID.randomUUID();
        PendingAckHandleStatsImpl stats = new PendingAckHandleStatsImpl(topic, subscription, true);
        stats.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(7));

        Double beforeClose = commitLatencyCount(topic, subscription);
        assertNotNull(beforeClose, "the commit latency series must be exported while the handle is open");

        stats.close();

        Double afterClose = commitLatencyCount(topic, subscription);
        assertNull(afterClose,
                "pulsar_txn_tp_commit_latency must not export the series of a closed subscription anymore");
    }

    /**
     * A commit or abort that completes after the handle was closed must not register the removed series again.
     */
    @Test
    public void testRecordAfterCloseDoesNotRecreateSeries() {
        String topic = "persistent://prop/use/pending-ack-metrics-" + UUID.randomUUID();
        String subscription = "sub-" + UUID.randomUUID();
        PendingAckHandleStatsImpl stats = new PendingAckHandleStatsImpl(topic, subscription, true);
        stats.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(7));
        stats.close();

        stats.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(7));
        stats.recordCommitTxn(false, TimeUnit.MILLISECONDS.toNanos(7));
        stats.recordAbortTxn(true);
        stats.recordAbortTxn(false);

        assertNull(commitLatencyCount(topic, subscription));
        for (String name : new String[]{"pulsar_txn_tp_committed_count_total", "pulsar_txn_tp_aborted_count_total"}) {
            for (String status : new String[]{"succeed", "failed"}) {
                assertNull(PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry, name,
                        new String[]{"namespace", "topic", "subscription", "status"},
                        new String[]{"prop/use", topic, subscription, status}), name + " " + status);
            }
        }
        // the in-memory counters used by the stats API keep counting
        assertEquals(stats.getCommitSuccessCount(), 2);
        assertEquals(stats.getCommitFailedCount(), 1);
    }

    private static Double commitLatencyCount(String topic, String subscription) {
        return PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry,
                "pulsar_txn_tp_commit_latency_count",
                new String[]{"namespace", "topic", "subscription"},
                new String[]{"prop/use", topic, subscription});
    }
}