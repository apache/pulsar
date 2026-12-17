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

import static org.assertj.core.api.Assertions.assertThat;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.DataPointSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Verifies that, with topic-level metrics off ({@code exposeTopicLevelMetrics=false}), the namespace-only series of
 * the transaction pending ack metrics ({@code pulsar_txn_tp_committed_count}, {@code pulsar_txn_tp_aborted_count}
 * and {@code pulsar_txn_tp_commit_latency}) are removed once the last pending ack handle of the namespace is
 * closed, and stay exported while any handle of that namespace is still open.
 */
@Test(groups = "broker")
public class PendingAckHandleStatsImplNamespaceMetricsTest {

    private static final String NAMESPACE = "public/default";
    private static final String OTHER_NAMESPACE = "public/other";
    private static final String ANOTHER_NAMESPACE = "public/another";

    /**
     * The metrics are static and registered once per JVM with the layout of the first handle, and other broker tests
     * share the JVM. Start from a clean state so that the handles of this class use the namespace-level layout.
     */
    @BeforeClass(alwaysRun = true)
    public void resetMetrics() {
        PendingAckHandleStatsImpl.resetForTest();
    }

    @AfterClass(alwaysRun = true)
    public void restoreMetrics() {
        PendingAckHandleStatsImpl.resetForTest();
    }

    @Test
    public void testNamespaceSeriesRemovedWhenLastHandleClosed() {
        // Topic-level metrics are off: every series carries the namespace label only and is shared by all
        // subscriptions of the namespace.
        PendingAckHandleStatsImpl first = new PendingAckHandleStatsImpl(
                "persistent://public/default/topic-a", "sub-a", false);
        PendingAckHandleStatsImpl second = new PendingAckHandleStatsImpl(
                "persistent://public/default/topic-b", "sub-b", false);
        first.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(1));
        first.recordAbortTxn(true);
        second.recordCommitTxn(false, TimeUnit.MILLISECONDS.toNanos(2));
        second.recordAbortTxn(false);

        // While handles are open, the namespace series are exported.
        assertThat(namespaceSeries(NAMESPACE)).isNotEmpty();

        // Closing one handle must keep the series while another handle of the namespace is still open.
        first.close();
        assertThat(namespaceSeries(NAMESPACE)).isNotEmpty();

        // Closing the last handle of the namespace must remove the namespace series.
        second.close();
        assertThat(namespaceSeries(NAMESPACE)).isEmpty();
    }

    @Test
    public void testRepeatedCloseOtherNamespacesAndLateRecord() {
        PendingAckHandleStatsImpl a1 = new PendingAckHandleStatsImpl(
                "persistent://public/other/topic-a", "sub-a", false);
        PendingAckHandleStatsImpl a2 = new PendingAckHandleStatsImpl(
                "persistent://public/other/topic-b", "sub-b", false);
        PendingAckHandleStatsImpl b = new PendingAckHandleStatsImpl(
                "persistent://public/another/topic-c", "sub-c", false);
        a1.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(1));
        b.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(1));

        // Closing a handle twice releases the namespace only once: the other handle keeps the series.
        a1.close();
        a1.close();
        assertThat(namespaceSeries(OTHER_NAMESPACE)).isNotEmpty();

        // A record that completes on the closed handle while another handle keeps the series is still counted.
        a1.recordAbortTxn(true);
        assertThat(abortedSucceedCount(OTHER_NAMESPACE)).isEqualTo(1);

        // Closing the last handle of a namespace leaves the series of the other namespaces alone.
        a2.close();
        assertThat(namespaceSeries(OTHER_NAMESPACE)).isEmpty();
        assertThat(namespaceSeries(ANOTHER_NAMESPACE)).isNotEmpty();

        // A record that completes after the close does not export the removed series again.
        a2.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(1));
        a2.recordAbortTxn(true);
        assertThat(namespaceSeries(OTHER_NAMESPACE)).isEmpty();
        assertThat(a2.getCommitSuccessCount()).isEqualTo(1);

        // A handle opened for the namespace afterwards exports the series again, and removes them on close.
        PendingAckHandleStatsImpl a3 = new PendingAckHandleStatsImpl(
                "persistent://public/other/topic-d", "sub-d", false);
        a3.recordAbortTxn(true);
        assertThat(namespaceSeries(OTHER_NAMESPACE)).isNotEmpty();
        a3.close();
        assertThat(namespaceSeries(OTHER_NAMESPACE)).isEmpty();
        b.close();
        assertThat(namespaceSeries(ANOTHER_NAMESPACE)).isEmpty();
    }

    /**
     * Records that run while the last handle of a namespace is closed must not export the removed series again.
     * The interleaving is not deterministic, so the test repeats it; it failed against the check-then-act version.
     */
    @Test
    public void testConcurrentRecordsDoNotRecreateRemovedSeries() throws Exception {
        String namespace = "public/concurrent";
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            for (int round = 0; round < 200; round++) {
                PendingAckHandleStatsImpl first = new PendingAckHandleStatsImpl(
                        "persistent://" + namespace + "/topic-a", "sub-a", false);
                PendingAckHandleStatsImpl second = new PendingAckHandleStatsImpl(
                        "persistent://" + namespace + "/topic-b", "sub-b", false);
                CountDownLatch start = new CountDownLatch(1);
                List<Future<?>> futures = new ArrayList<>();
                for (PendingAckHandleStatsImpl handle : List.of(first, second)) {
                    futures.add(executor.submit(() -> {
                        start.await();
                        for (int i = 0; i < 50; i++) {
                            handle.recordCommitTxn(true, TimeUnit.MILLISECONDS.toNanos(1));
                            handle.recordAbortTxn(false);
                        }
                        return null;
                    }));
                    futures.add(executor.submit(() -> {
                        start.await();
                        handle.close();
                        return null;
                    }));
                }
                start.countDown();
                for (Future<?> future : futures) {
                    future.get(30, TimeUnit.SECONDS);
                }
                assertThat(namespaceSeries(namespace)).isEmpty();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /** The value of the succeeded pulsar_txn_tp_aborted_count series of the given namespace. */
    private static double abortedSucceedCount(String namespace) {
        double value = 0;
        for (MetricSnapshot snapshot : PrometheusRegistry.defaultRegistry
                .scrape(name -> name.startsWith("pulsar_txn_tp_aborted_count"))) {
            for (DataPointSnapshot dataPoint : snapshot.getDataPoints()) {
                if (namespace.equals(dataPoint.getLabels().get("namespace"))
                        && "succeed".equals(dataPoint.getLabels().get("status"))) {
                    value += ((CounterSnapshot.CounterDataPointSnapshot) dataPoint).getValue();
                }
            }
        }
        return value;
    }

    /** The series (family name plus labels) the default registry exports for the given namespace. */
    private static List<String> namespaceSeries(String namespace) {
        List<String> series = new ArrayList<>();
        for (MetricSnapshot snapshot : PrometheusRegistry.defaultRegistry
                .scrape(name -> name.startsWith("pulsar_txn_tp"))) {
            for (DataPointSnapshot dataPoint : snapshot.getDataPoints()) {
                if (namespace.equals(dataPoint.getLabels().get("namespace"))) {
                    series.add(snapshot.getMetadata().getName() + dataPoint.getLabels());
                }
            }
        }
        return series;
    }
}
