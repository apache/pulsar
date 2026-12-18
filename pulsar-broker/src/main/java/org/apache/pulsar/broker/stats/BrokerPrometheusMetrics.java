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
import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.Counter;
import io.prometheus.client.Gauge;
import io.prometheus.client.GaugeMetricFamily;
import io.prometheus.client.Histogram;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.pulsar.broker.stats.prometheus.PrometheusCounterMetricFamily;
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
    // Keep the resource label used by OTel queries in addition to the servlet's standard cluster label.
    private static final String CLUSTER_LABEL = "pulsar_cluster";
    private static final String FIND = "pulsar_broker_message_find_";

    private final CollectorRegistry registry = new CollectorRegistry();
    private final String cluster;
    private final Counter.Child acquired;
    private final Counter.Child released;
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
        acquired = counter(LEDGER + "inflight_read_acquire_count", "In-flight read permit acquisitions.")
                .labels(cluster);
        released = counter(LEDGER + "inflight_read_release_count", "In-flight read permit releases.")
                .labels(cluster);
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
        lastTlsSuccess = Gauge.build().name("pulsar_tls_last_reload_success_seconds")
                .help("Unix timestamp of the last successful TLS load or reload.")
                .labelNames(CLUSTER_LABEL, "purpose").register(registry);
    }

    private Counter counter(String name, String help, String... labelNames) {
        return Counter.build().name(name).help(help).labelNames(ArrayUtils.addFirst(labelNames, CLUSTER_LABEL))
                .withoutExemplars().register(registry);
    }

    private Histogram duration(String name, String help, String... labelNames) {
        return Histogram.build().name(name).help(help).labelNames(ArrayUtils.addFirst(labelNames, CLUSTER_LABEL))
                .buckets(OpenTelemetryMessageFinderStats.DURATION_BUCKETS.stream()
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
        var gauges = new RequestFrameMemoryGauges(cluster, lastSample, throttled);
        registry.register(gauges);
        return () -> registry.unregister(gauges);
    }

    private static final class RequestFrameMemoryGauges extends Collector implements Collector.Describable {
        private static final String PREFIX = "pulsar_broker_publish_in_progress_buffer_memory_";
        private final List<String> labels;
        private final Supplier<RequestFrameMemorySample> lastSample;
        private final BooleanSupplier throttled;

        private RequestFrameMemoryGauges(String cluster, Supplier<RequestFrameMemorySample> lastSample,
                                         BooleanSupplier throttled) {
            this.labels = List.of(cluster);
            this.lastSample = lastSample;
            this.throttled = throttled;
        }

        private static GaugeMetricFamily usage() {
            return new GaugeMetricFamily(PREFIX + "usage_bytes",
                    "Direct memory pinned by live plaintext channel allocations in bytes.", List.of(CLUSTER_LABEL));
        }

        private static GaugeMetricFamily reserved() {
            return new GaugeMetricFamily(PREFIX + "reserved_bytes",
                    "Direct memory reserved by the plaintext channel allocator in bytes.", List.of(CLUSTER_LABEL));
        }

        private static GaugeMetricFamily decision() {
            return new GaugeMetricFamily(PREFIX + "throttled",
                    "Whether plaintext reads are throttled by allocator memory pressure.", List.of(CLUSTER_LABEL));
        }

        @Override
        public List<MetricFamilySamples> describe() {
            return List.of(usage(), reserved(), decision());
        }

        @Override
        public List<MetricFamilySamples> collect() {
            // Both byte gauges must come from the same successful sample. The decision can change independently.
            var sample = lastSample.get();
            var current = decision().addMetric(labels, throttled.getAsBoolean() ? 1 : 0);
            if (sample == null) {
                return List.of(current);
            }
            return List.of(usage().addMetric(labels, sample.usage()),
                    reserved().addMetric(labels, sample.reserved()), current);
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
        entryReads.labels(cluster, reason, storage).inc();
        bytesRead.labels(cluster, reason, storage).inc(size);
    }

    void findCompleted(Attributes attributes, double seconds) {
        findDuration.labels(cluster, attributes.get(OpenTelemetryMessageFinderStats.FIND_REASON),
                attributes.get(OpenTelemetryMessageFinderStats.FIND_RESULT)).observe(seconds);
    }

    @Override
    public void credentialAcquired(String method, double seconds, String error) {
        credentialDuration.labels(cluster, method).observe(seconds);
        if (error != null) {
            authFailures.labels(cluster, method, error).inc();
        }
    }

    @Override
    public synchronized void tlsLoaded(String purpose, String result, long successEpochSeconds) {
        tlsReloads.labels(cluster, purpose, result).inc();
        if ("success".equals(result)) {
            // Different factories can report the same purpose concurrently.
            var gauge = lastTlsSuccess.labels(cluster, purpose);
            gauge.set(Math.max(gauge.get(), successEpochSeconds));
        }
    }

    @Override
    public void generate(SimpleTextOutputStream stream) {
        List<Collector.MetricFamilySamples> families = new ArrayList<>();
        // Leave out the client's _created samples, and declare counters under their _total sample name.
        for (var family : Collections.list(registry.filteredMetricFamilySamples(
                (String name) -> !name.endsWith("_created")))) {
            if (family.type == Collector.Type.COUNTER) {
                var counter = new PrometheusCounterMetricFamily(family.name, family.help, List.of());
                counter.samples.addAll(family.samples);
                families.add(counter);
            } else {
                families.add(family);
            }
        }
        PrometheusMetricsGeneratorUtils.writeMetrics(stream, cluster, Collections.enumeration(families));
    }
}
