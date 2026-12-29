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

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.common.Attributes;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.Histogram;
import io.prometheus.metrics.model.registry.MultiCollector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot.GaugeDataPointSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricFamilyDescriptor;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsGeneratorUtils;
import org.apache.pulsar.broker.stats.prometheus.PrometheusRawMetricsProvider;
import org.apache.pulsar.common.stats.BrokerMetrics;
import org.apache.pulsar.common.util.SimpleTextOutputStream;

/**
 * Broker-local instruments for the regular /metrics servlet, independent of the optional OTel SDK.
 * A private registry isolates brokers in the same JVM and follows the lifetime of the servlet.
 */
public final class BrokerPrometheusMetrics implements BrokerMetrics, PrometheusRawMetricsProvider {
    private static final String LEDGER = "pulsar_broker_managed_ledger_";
    private static final String FIND = "pulsar_broker_message_find_";

    private final PrometheusRegistry registry = new PrometheusRegistry();
    private final String cluster;
    private final Labels labels;
    private final Counter acquired;
    private final Counter released;
    private final Counter entryReads;
    private final Counter bytesRead;
    private final Histogram findDuration;
    private final Histogram credentialDuration;
    private final Counter authFailures;
    private final Counter tlsReloads;
    private final Gauge lastTlsSuccess;

    @VisibleForTesting
    public BrokerPrometheusMetrics(String cluster) {
        this.cluster = cluster;
        // Keep the resource label used by OTel queries in addition to the servlet's standard cluster label.
        labels = Labels.of("pulsar_cluster", cluster);
        acquired = counter(LEDGER + "inflight_read_acquire_count", "In-flight read permit acquisitions.");
        released = counter(LEDGER + "inflight_read_release_count", "In-flight read permit releases.");
        entryReads = counter(FIND + "entry_read_count", "Entries read during a timestamp search.",
                FIND + "reason", FIND + "entry_storage");
        bytesRead = counter(FIND + "entry_read_size_bytes", "Bytes read during a timestamp search.",
                FIND + "reason", FIND + "entry_storage");
        findDuration = duration(FIND + "duration_seconds", "Duration of a timestamp search in seconds.",
                FIND + "reason", FIND + "result");
        credentialDuration = duration("pulsar_client_auth_credential_duration_seconds",
                "Time spent obtaining outbound client credentials in seconds.", "auth_method");
        authFailures = counter("pulsar_client_auth_failure", "Outbound client credential failures.",
                "auth_method", "error");
        tlsReloads = counter("pulsar_tls_reload", "TLS material load and reload events.", "purpose", "result");
        lastTlsSuccess = Gauge.builder().name("pulsar_tls_last_reload_success_seconds")
                .help("Unix timestamp of the last successful TLS load or reload.")
                .constLabels(labels).labelNames("purpose").register(registry);
    }

    private Counter counter(String name, String help, String... labelNames) {
        return Counter.builder().name(name).help(help).constLabels(labels).labelNames(labelNames)
                .withoutExemplars().register(registry);
    }

    private Histogram duration(String name, String help, String... labelNames) {
        return Histogram.builder().name(name).help(help).constLabels(labels).labelNames(labelNames)
                .classicOnly().classicUpperBounds(OpenTelemetryMessageFinderStats.DURATION_BUCKETS.stream()
                        .mapToDouble(Double::doubleValue).toArray())
                .withoutExemplars().register(registry);
    }

    /** The two byte counts from one successful allocator sample. */
    public interface RequestFrameMemorySample {
        long usage();

        long reserved();
    }

    /** Returns the action that unregisters the controller's gauges on shutdown. */
    public Runnable registerRequestFrameMemory(Supplier<RequestFrameMemorySample> lastSample,
                                               BooleanSupplier throttled) {
        var gauges = new RequestFrameMemoryGauges(labels, lastSample, throttled);
        registry.register(gauges);
        return () -> registry.unregister(gauges);
    }

    private record RequestFrameMemoryGauges(Labels labels, Supplier<RequestFrameMemorySample> lastSample,
                                            BooleanSupplier throttled) implements MultiCollector {
        private static final String PREFIX = "pulsar_broker_publish_in_progress_buffer_memory_";
        private static final MetricFamilyDescriptor USAGE = gauge("usage_bytes",
                "Direct memory pinned by live plaintext channel allocations in bytes.");
        private static final MetricFamilyDescriptor RESERVED = gauge("reserved_bytes",
                "Direct memory reserved by the plaintext channel allocator in bytes.");
        private static final MetricFamilyDescriptor THROTTLED = gauge("throttled",
                "Whether plaintext reads are throttled by allocator memory pressure.");

        private static MetricFamilyDescriptor gauge(String name, String help) {
            return MetricFamilyDescriptor.gauge(PREFIX + name).help(help).labelNames("pulsar_cluster").build();
        }

        @Override
        public List<MetricFamilyDescriptor> getMetricFamilyDescriptors() {
            return List.of(USAGE, RESERVED, THROTTLED);
        }

        @Override
        public MetricSnapshots collect() {
            // Both byte gauges must come from the same successful sample. The decision can change independently.
            var sample = lastSample.get();
            var decision = snapshot(THROTTLED, throttled.getAsBoolean() ? 1 : 0);
            if (sample == null) {
                return MetricSnapshots.of(decision);
            }
            return MetricSnapshots.of(snapshot(USAGE, sample.usage()), snapshot(RESERVED, sample.reserved()), decision);
        }

        private GaugeSnapshot snapshot(MetricFamilyDescriptor family, long value) {
            return new GaugeSnapshot(family.getMetadata(), List.of(new GaugeDataPointSnapshot(value, labels, null)));
        }
    }

    @Override
    public void readPermitsAcquired() {
        acquired.inc();
    }

    @Override
    public void readPermitsReleased() {
        released.inc();
    }

    void entryRead(Attributes attributes, long size) {
        String reason = attributes.get(OpenTelemetryMessageFinderStats.FIND_REASON);
        String storage = attributes.get(OpenTelemetryMessageFinderStats.ENTRY_STORAGE);
        entryReads.labelValues(reason, storage).inc();
        bytesRead.labelValues(reason, storage).inc(size);
    }

    void findCompleted(Attributes attributes, double seconds) {
        findDuration.labelValues(attributes.get(OpenTelemetryMessageFinderStats.FIND_REASON),
                attributes.get(OpenTelemetryMessageFinderStats.FIND_RESULT)).observe(seconds);
    }

    @Override
    public void credentialAcquired(String method, double seconds, String error) {
        credentialDuration.labelValues(method).observe(seconds);
        if (error != null) {
            authFailures.labelValues(method, error).inc();
        }
    }

    @Override
    public synchronized void tlsLoaded(String purpose, String result, long successEpochSeconds) {
        tlsReloads.labelValues(purpose, result).inc();
        if ("success".equals(result)) {
            // Different factories can report the same purpose concurrently.
            var gauge = lastTlsSuccess.labelValues(purpose);
            gauge.set(Math.max(gauge.get(), successEpochSeconds));
        }
    }

    @Override
    public void generate(SimpleTextOutputStream stream) {
        PrometheusMetricsGeneratorUtils.writeMetrics(stream, cluster, registry.scrape());
    }
}
