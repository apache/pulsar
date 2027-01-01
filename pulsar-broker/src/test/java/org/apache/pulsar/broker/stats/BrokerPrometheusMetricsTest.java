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
package org.apache.pulsar.broker.stats;

import static org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest.BROKER_CERT_FILE_PATH;
import static org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest.BROKER_KEY_FILE_PATH;
import static org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest.CA_CERT_FILE_PATH;
import static org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil.assertMetricLongSumValue;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import java.io.IOException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.OpenTelemetryManagedCursorStats;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.EntryStorage;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.FindReason;
import org.apache.pulsar.broker.stats.OpenTelemetryMessageFinderStats.FindResult;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.internal.PulsarAdminBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.auth.v5.AuthMetrics;
import org.apache.pulsar.tls.TlsPurpose;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BrokerPrometheusMetricsTest {
    private static final String LEDGER = "pulsar_broker_managed_ledger_";
    private static final String FIND = "pulsar_broker_message_find_";

    @DataProvider
    public Object[][] telemetryModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "telemetryModes")
    public void testRequestFrameMemoryTracking(boolean enableOpenTelemetry) throws Exception {
        try (var context = PulsarTestContext.builder().enableOpenTelemetry(enableOpenTelemetry)
                .configCustomizer(config -> config.setInProgressRequestFrameMemoryLimitEnabled(
                        RequestFrameMemoryMode.TRACKING)).build()) {
            var pulsar = context.getPulsarService();
            var endpoint = new PrometheusMetricsClient("localhost", pulsar.getListenPortHTTP().orElseThrow());
            String prefix = "pulsar_broker_publish_in_progress_buffer_memory_";
            String cluster = pulsar.getConfiguration().getClusterName();
            await().untilAsserted(() -> {
                var metrics = endpoint.getMetrics();
                var usage = metrics.findSingleMetricByNameAndLabels(prefix + "usage_bytes");
                assertThat(usage.tags).containsOnlyKeys("cluster", "pulsar_cluster")
                        .containsEntry("cluster", cluster).containsEntry("pulsar_cluster", cluster);
                assertThat(usage.value).isNotNegative();
                assertThat(metrics.findSingleMetricByNameAndLabels(prefix + "reserved_bytes").value).isNotNegative();
                assertThat(metrics.findSingleMetricByNameAndLabels(prefix + "throttled").value).isZero();
            });
        }
    }

    @Test(dataProvider = "telemetryModes")
    public void testBrokerEndpoint(boolean enableOpenTelemetry) throws Exception {
        try (var context = PulsarTestContext.builder().enableOpenTelemetry(enableOpenTelemetry)
                .configCustomizer(config -> {
                    config.setMetricsBufferResponse(false);
                    config.setManagedLedgerMaxReadsInFlightSizeInMB(1L);
                    config.setBrokerServicePortTls(Optional.of(0));
                    config.setTlsFactoryClassName("default");
                    config.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
                    config.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
                    config.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
                }).build()) {
            var pulsar = context.getPulsarService();
            var endpoint = new PrometheusMetricsClient("localhost", pulsar.getListenPortHTTP().orElseThrow());
            var factory = (ManagedLedgerFactoryImpl) pulsar.getDefaultManagedLedgerFactory();
            var ledger = factory.open("example-tenant/example-namespace/persistent/example-topic");
            var cursor = ledger.openCursor("example-subscription");
            var stats = factory.getOpenTelemetryManagedCursorStats();
            stats.incrementPersistUnackedRangesTruncated(cursor);
            stats.incrementPersistBatchDeletedIndexesTruncated(cursor);

            ledger.addEntry(new byte[]{1});
            cursor.readEntries(1).forEach(Entry::release);
            var finder = pulsar.getOpenTelemetryMessageFinderStats();
            finder.recordEntryRead(FindReason.SEEK, EntryStorage.OFFLOADED, 42);
            finder.recordFindCompleted(FindReason.SEEK, FindResult.FOUND, TimeUnit.MILLISECONDS.toNanos(10));

            var client = (PulsarClientImpl) pulsar.getClient();
            var auth = AuthMetrics.create(client.getConfiguration().authAndTlsTelemetry());
            var failure = new IOException("credential acquisition failed");
            assertThatThrownBy(() -> auth.timeCredential(CompletableFuture.failedFuture(failure), "token").join())
                    .hasCause(failure);
            var admin = new PulsarAdminBuilderImpl();
            pulsar.applyBrokerClientTlsFactoryToAdmin(admin);
            AuthMetrics.create(admin.getConf().authAndTlsTelemetry())
                    .timeCredential(CompletableFuture.completedFuture("ok"), "token").join();

            var metrics = endpoint.getMetrics();
            assertThat(metrics.getNameToDataPoints().keySet()).doesNotContain(
                    LEDGER + "cursor_persist_unacked_ranges_truncated_total",
                    LEDGER + "cursor_persist_batch_deleted_indexes_truncated_total");
            var acquired = metrics.findSingleMetricByNameAndLabels(LEDGER + "inflight_read_acquire_count_total");
            assertThat(acquired.value).isPositive();
            String cluster = pulsar.getConfiguration().getClusterName();
            assertThat(acquired.tags).containsOnlyKeys("cluster", "pulsar_cluster")
                    .containsEntry("cluster", cluster).containsEntry("pulsar_cluster", cluster);
            assertThat(metrics.findSingleMetricByNameAndLabels(LEDGER + "inflight_read_release_count_total").value)
                    .isPositive();
            var reason = Pair.of(FIND + "reason", "seek");
            var storage = Pair.of(FIND + "entry_storage", "offloaded");
            assertThat(metrics.findSingleMetricByNameAndLabels(FIND + "entry_read_count_total", reason, storage).value)
                    .isEqualTo(1);
            assertThat(metrics.findSingleMetricByNameAndLabels(FIND + "entry_read_size_bytes_total", reason,
                    storage).value).isEqualTo(42);
            assertThat(metrics.findSingleMetricByNameAndLabels(FIND + "duration_seconds_bucket", reason,
                    Pair.of(FIND + "result", "found"), Pair.of("le", "0.01")).value).isEqualTo(1);
            var method = Pair.of("auth_method", "token");
            assertThat(metrics.findSingleMetricByNameAndLabels("pulsar_client_auth_credential_duration_seconds_bucket",
                    method, Pair.of("le", "+Inf")).value).isEqualTo(2);
            assertThat(metrics.findSingleMetricByNameAndLabels("pulsar_client_auth_failure_total", method,
                    Pair.of("error", "transient")).value).isEqualTo(1);
            var purpose = Pair.of("purpose", TlsPurpose.BROKER.name());
            assertThat(metrics.findSingleMetricByNameAndLabels("pulsar_tls_reload_total",
                    purpose, Pair.of("result", "success")).value).isPositive();
            String lastSuccess = "pulsar_tls_last_reload_success_seconds";
            double timestamp = metrics.findSingleMetricByNameAndLabels(lastSuccess, purpose).value;
            assertThat(timestamp).isPositive();

            // A failed reload must preserve the last good timestamp, and scraping must not change the counters.
            pulsar.getOpenTelemetry().getPrometheusMetrics().tlsLoaded(TlsPurpose.BROKER.name(), "failure", 0);
            var next = endpoint.getMetrics();
            assertThat(next.findSingleMetricByNameAndLabels(lastSuccess, purpose).value).isEqualTo(timestamp);
            assertThat(next.findSingleMetricByNameAndLabels("pulsar_tls_reload_total",
                    purpose, Pair.of("result", "failure")).value).isEqualTo(1);
            assertThat(next.findSingleMetricByNameAndLabels(FIND + "entry_read_count_total", reason, storage).value)
                    .isEqualTo(1);
            if (enableOpenTelemetry) {
                var otel = context.getOpenTelemetryMetricReader().collectAllMetrics();
                var attributes = cursor.getManagedCursorAttributes().getAttributes();
                assertMetricLongSumValue(otel, OpenTelemetryManagedCursorStats.PERSIST_UNACKED_RANGES_TRUNCATED,
                        attributes, 1);
                assertMetricLongSumValue(otel, OpenTelemetryManagedCursorStats.PERSIST_BATCH_DELETED_INDEXES_TRUNCATED,
                        attributes, 1);
            }
        }
    }
}
