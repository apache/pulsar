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

import static org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.PULSAR_PARTITIONED_METADATA_ERROR;
import static org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.PULSAR_PRODUCER_CREATE_ERROR;
import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.ObservableLongCounter;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.stats.prometheus.metrics.Summary;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.stats.Metrics;
import org.apache.pulsar.common.stats.MetricsUtil;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionCreateStatus;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.ConnectionStatus;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.PartitionedMetadataResponse;
import org.apache.pulsar.opentelemetry.annotations.PulsarDeprecatedMetric;

/**
 */
public class BrokerOperabilityMetrics implements AutoCloseable {
    public enum TopicLoadFailureReason {
        BUNDLE_UNLOADING("bundle_unloading"),
        FAILED_LOAD_NAMESPACE_POLICIES("failed_load_namespace_policies"),
        FAILED_LOAD_TOPIC_POLICIES("failed_load_topic_policies"),
        FAILED_LOAD_ML("failed_load_ml"),
        FAILED_CHECK_OWNERSHIP("failed_check_ownership"),
        FAILED_ACCESS_METADATA_STORE("failed_access_metadata_store"),
        FAILED_INIT("failed_init"),
        TIMEOUT("timeout"),
        TIMEOUT_LOAD_NAMESPACE_POLICIES("timeout_load_namespace_policies"),
        TIMEOUT_LOAD_TOPIC_POLICIES("timeout_load_topic_policies"),
        TIMEOUT_LOAD_ML("timeout_load_ml"),
        TIMEOUT_INIT("timeout_init"),
        TIMEOUT_DEDUP("timeout_dedup"),
        OTHERS("others");

        private final String label;

        TopicLoadFailureReason(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }

    // Nothing exports exemplars, so the counters skip the sampling that 1.x counters do by default.
    private static final Counter TOPIC_LOAD_FAILED = Counter.builder().name("topic_load_failed").help("-")
            .labelNames("reason").withoutExemplars().register();

    static {
        for (TopicLoadFailureReason reason : TopicLoadFailureReason.values()) {
            TOPIC_LOAD_FAILED.initLabelValues(reason.label());
        }
    }

    private static final Counter NON_RECOVERABLE_LEDGERS_SKIPPED = Counter.builder()
            .name("pulsar_broker_non_recoverable_ledgers_skipped")
            .help("Count of non-recoverable ledgers skipped").withoutExemplars().register();
    private static final Counter NON_RECOVERABLE_ENTRIES_SKIPPED = Counter.builder()
            .name("pulsar_broker_non_recoverable_entries_skipped")
            .help("Count of non-recoverable entries skipped").withoutExemplars().register();
    private final List<Metrics> metricsList;
    private final String localCluster;
    private final DimensionStats topicLoadStats;
    private final String brokerName;
    private final LongAdder connectionTotalCreatedCount;
    private final LongAdder connectionTotalClosedCount;
    private final LongAdder connectionActive;
    private volatile int healthCheckStatus; // 1=success, 0=failure, -1=unknown

    private final LongAdder connectionCreateSuccessCount;
    private final LongAdder connectionCreateFailCount;
    private final Map<ServerError, LongAdder> producerCreateFailureCounts = new EnumMap<>(ServerError.class);
    private final LongAdder nonRecoverableLedgersSkippedCount;
    private final LongAdder nonRecoverableEntriesSkippedCount;

    public static final String CONNECTION_COUNTER_METRIC_NAME = "pulsar.broker.connection.count";
    private final ObservableLongCounter connectionCounter;

    public static final String CONNECTION_CREATE_COUNTER_METRIC_NAME =
            "pulsar.broker.connection.create.operation.count";
    private final ObservableLongCounter connectionCreateCounter;

    public static final String PRODUCER_CREATE_FAILURE_COUNTER_METRIC_NAME =
            "pulsar.broker.producer.create.failure.count";
    private final ObservableLongCounter producerCreateFailureCounter;

    public static final String PARTITIONED_METADATA_REQUEST_DURATION_METRIC_NAME =
            "pulsar.broker.request.topic.partitioned_metadata.duration";
    /** The SDK's default buckets are for milliseconds, so a histogram in seconds sets its own. */
    private static final List<Double> PARTITIONED_METADATA_REQUEST_DURATION_BUCKETS =
            List.of(0.001, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1.0, 5.0, 30.0);
    private final DoubleHistogram partitionedMetadataRequestDuration;

    public static final String PARTITIONED_METADATA_REQUEST_FAILURE_COUNTER_METRIC_NAME =
            "pulsar.broker.request.topic.partitioned_metadata.failure.count";
    private final LongCounter partitionedMetadataRequestFailureCounter;
    private final Map<ServerError, Attributes> partitionedMetadataFailureAttributes = new EnumMap<>(ServerError.class);

    public static final String NON_RECOVERABLE_LEDGERS_SKIPPED_COUNTER_METRIC_NAME =
            "pulsar.broker.non.recoverable.ledgers.skipped.count";
    private final ObservableLongCounter nonRecoverableLedgersSkippedCounter;

    public static final String NON_RECOVERABLE_ENTRIES_SKIPPED_COUNTER_METRIC_NAME =
            "pulsar.broker.non.recoverable.entries.skipped.count";
    private final ObservableLongCounter nonRecoverableEntriesSkippedCounter;

    public static final String TOPIC_PUBLISH_LATENCY_METRIC_NAME = "pulsar.broker.topic.publish.latency";
    private final DoubleHistogram topicPublishLatencyHistogram;
    @PulsarDeprecatedMetric(newMetricName = TOPIC_PUBLISH_LATENCY_METRIC_NAME)
    private static final Summary PUBLISH_LATENCY = Summary.build("pulsar_broker_publish_latency", "-")
            .quantile(0.0)
            .quantile(0.50)
            .quantile(0.95)
            .quantile(0.99)
            .quantile(0.999)
            .quantile(0.9999)
            .quantile(1.0)
            .register();

    public BrokerOperabilityMetrics(PulsarService pulsar) {
        this(pulsar, PrometheusRegistry.defaultRegistry);
    }

    /** The registry receives this broker's topic load summary; tests pass their own to stay clear of the JVM one. */
    @VisibleForTesting
    public BrokerOperabilityMetrics(PulsarService pulsar, PrometheusRegistry registry) {
        this.metricsList = new ArrayList<>();
        this.localCluster = pulsar.getConfiguration().getClusterName();
        this.topicLoadStats = new DimensionStats("pulsar_topic_load_times", 60, registry);
        this.brokerName = pulsar.getAdvertisedAddress();
        this.connectionTotalCreatedCount = new LongAdder();
        this.connectionTotalClosedCount = new LongAdder();
        this.connectionActive = new LongAdder();
        this.healthCheckStatus = -1;
        this.connectionCreateSuccessCount = new LongAdder();
        this.connectionCreateFailCount = new LongAdder();
        for (ServerError error : ServerError.values()) {
            producerCreateFailureCounts.put(error, new LongAdder());
            partitionedMetadataFailureAttributes.put(error,
                    Attributes.of(PULSAR_PARTITIONED_METADATA_ERROR, error.name()));
        }
        this.nonRecoverableLedgersSkippedCount = new LongAdder();
        this.nonRecoverableEntriesSkippedCount = new LongAdder();

        connectionCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(CONNECTION_COUNTER_METRIC_NAME)
                .setDescription("The number of connections.")
                .setUnit("{connection}")
                .buildWithCallback(measurement -> {
                    var closedConnections = connectionTotalClosedCount.sum();
                    var openedConnections = connectionTotalCreatedCount.sum();
                    var activeConnections = openedConnections - closedConnections;
                    measurement.record(activeConnections, ConnectionStatus.ACTIVE.attributes);
                    measurement.record(openedConnections, ConnectionStatus.OPEN.attributes);
                    measurement.record(closedConnections, ConnectionStatus.CLOSE.attributes);
                });

        connectionCreateCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(CONNECTION_CREATE_COUNTER_METRIC_NAME)
                .setDescription("The number of connection create operations.")
                .setUnit("{operation}")
                .buildWithCallback(measurement -> {
                    measurement.record(connectionCreateSuccessCount.sum(), ConnectionCreateStatus.SUCCESS.attributes);
                    measurement.record(connectionCreateFailCount.sum(), ConnectionCreateStatus.FAILURE.attributes);
                });

        producerCreateFailureCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(PRODUCER_CREATE_FAILURE_COUNTER_METRIC_NAME)
                .setDescription("The number of failed producer creation requests, by the error returned to the client.")
                .setUnit("{operation}")
                .buildWithCallback(measurement -> producerCreateFailureCounts.forEach((error, count) ->
                        measurement.record(count.sum(), Attributes.of(PULSAR_PRODUCER_CREATE_ERROR, error.name()))));

        partitionedMetadataRequestDuration = pulsar.getOpenTelemetry().getMeter()
                .histogramBuilder(PARTITIONED_METADATA_REQUEST_DURATION_METRIC_NAME)
                .setDescription("The duration of partitioned topic metadata requests (binary protocol only).")
                .setUnit("s")
                .setExplicitBucketBoundariesAdvice(PARTITIONED_METADATA_REQUEST_DURATION_BUCKETS)
                .build();

        partitionedMetadataRequestFailureCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(PARTITIONED_METADATA_REQUEST_FAILURE_COUNTER_METRIC_NAME)
                .setDescription("The number of failed partitioned topic metadata requests (binary protocol only), "
                        + "by the error returned to the client. Requests that a broker interceptor rejects are "
                        + "counted here but not in the duration metric, because they have no duration.")
                .setUnit("{operation}")
                .build();

        nonRecoverableLedgersSkippedCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(NON_RECOVERABLE_LEDGERS_SKIPPED_COUNTER_METRIC_NAME)
                .setDescription("The number of non-recoverable ledgers skipped.")
                .setUnit("{ledger}")
                .buildWithCallback(measurement -> {
                    measurement.record(nonRecoverableLedgersSkippedCount.sum());
                });

        nonRecoverableEntriesSkippedCounter = pulsar.getOpenTelemetry().getMeter()
                .counterBuilder(NON_RECOVERABLE_ENTRIES_SKIPPED_COUNTER_METRIC_NAME)
                .setDescription("The number of non-recoverable entries skipped.")
                .setUnit("{entry}")
                .buildWithCallback(measurement -> {
                    measurement.record(nonRecoverableEntriesSkippedCount.sum());
                });

        this.topicPublishLatencyHistogram = pulsar.getOpenTelemetry().getMeter()
                .histogramBuilder(TOPIC_PUBLISH_LATENCY_METRIC_NAME)
                .setUnit("s")
                .setDescription("The latency in seconds for publishing messages")
                .setExplicitBucketBoundariesAdvice(Arrays.asList(0.001, 0.005, 0.01, 0.02, 0.05, 0.1,
                        0.2, 0.5, 1.0, 5.0, 30.0))
                .build();
    }

    /** Releases only what this instance created; the static counters are shared by every broker in the JVM. */
    @Override
    public void close() {
        connectionCounter.close();
        connectionCreateCounter.close();
        producerCreateFailureCounter.close();
        nonRecoverableLedgersSkippedCounter.close();
        nonRecoverableEntriesSkippedCounter.close();
        topicLoadStats.close();
    }

    public List<Metrics> getMetrics() {
        generate();
        return metricsList;
    }

    private void generate() {
        reset();
        metricsList.add(getTopicLoadMetrics());
        metricsList.add(getConnectionMetrics());
        metricsList.addAll(getProducerCreateMetrics());
        metricsList.add(getHealthMetrics());
        metricsList.add(getNonRecoverableSkippedMetrics());
    }

    public Metrics generateConnectionMetrics() {
        return getConnectionMetrics();
    }

    private List<Metrics> getProducerCreateMetrics() {
        List<Metrics> metrics = new ArrayList<>();
        producerCreateFailureCounts.forEach((error, count) -> {
            Map<String, String> dimensions = getDimensionMap("broker_producer");
            dimensions.put("error", error.name());
            Metrics metric = Metrics.create(dimensions);
            metric.put("brk_producer_create_fail_count", count.sum());
            metrics.add(metric);
        });
        return metrics;
    }

    Metrics getConnectionMetrics() {
        Metrics rMetrics = Metrics.create(getDimensionMap("broker_connection"));
        rMetrics.put("brk_connection_created_total_count", connectionTotalCreatedCount.longValue());
        rMetrics.put("brk_connection_create_success_count", connectionCreateSuccessCount.longValue());
        rMetrics.put("brk_connection_create_fail_count", connectionCreateFailCount.longValue());
        rMetrics.put("brk_connection_closed_total_count", connectionTotalClosedCount.longValue());
        rMetrics.put("brk_active_connections", connectionActive.longValue());
        return rMetrics;
    }

    Metrics getHealthMetrics() {
        Metrics rMetrics = Metrics.create(getDimensionMap("broker_health"));
        rMetrics.put("brk_health", healthCheckStatus);
        return rMetrics;
    }

    Metrics getNonRecoverableSkippedMetrics() {
        Metrics rMetrics = Metrics.create(getDimensionMap("broker_non_recoverable_skipped"));
        rMetrics.put("brk_non_recoverable_ledgers_skipped_total", NON_RECOVERABLE_LEDGERS_SKIPPED.get());
        rMetrics.put("brk_non_recoverable_entries_skipped_total", NON_RECOVERABLE_ENTRIES_SKIPPED.get());
        return rMetrics;
    }

    Map<String, String> getDimensionMap(String metricsName) {
        Map<String, String> dimensionMap = new HashMap<>();
        dimensionMap.put("broker", brokerName);
        dimensionMap.put("cluster", localCluster);
        dimensionMap.put("metric", metricsName);
        return dimensionMap;
    }

    Metrics getTopicLoadMetrics() {
        Metrics metrics = getDimensionMetrics("pulsar_topic_load_times", "topic_load", topicLoadStats);
        metrics.put("brk_topic_load_failed_count", Arrays.stream(TopicLoadFailureReason.values())
                .mapToDouble(reason -> TOPIC_LOAD_FAILED.labelValues(reason.label()).get())
                .sum());
        return metrics;
    }

    Metrics getDimensionMetrics(String metricsName, String dimensionName, DimensionStats stats) {
        Metrics dMetrics = Metrics.create(getDimensionMap(metricsName));

        DimensionStats.DimensionStatsSnapshot statsSnapshot = stats.getSnapshot();
        dMetrics.put("brk_" + dimensionName + "_time_mean_ms", statsSnapshot.getMeanDimension());
        dMetrics.put("brk_" + dimensionName + "_time_median_ms", statsSnapshot.getMedianDimension());
        dMetrics.put("brk_" + dimensionName + "_time_75percentile_ms", statsSnapshot.getDimension75());
        dMetrics.put("brk_" + dimensionName + "_time_95percentile_ms", statsSnapshot.getDimension95());
        dMetrics.put("brk_" + dimensionName + "_time_99_percentile_ms", statsSnapshot.getDimension99());
        dMetrics.put("brk_" + dimensionName + "_time_99_9_percentile_ms", statsSnapshot.getDimension999());
        dMetrics.put("brk_" + dimensionName + "_time_99_99_percentile_ms", statsSnapshot.getDimension9999());
        dMetrics.put("brk_" + dimensionName + "_rate_s", statsSnapshot.getDimensionCount());

        return dMetrics;
    }

    public void reset() {
        metricsList.clear();
        topicLoadStats.reset();
    }

    public void recordTopicLoadTimeValue(long topicLoadLatencyMs) {
        topicLoadStats.recordDimensionTimeValue(topicLoadLatencyMs, TimeUnit.MILLISECONDS);
    }

    @VisibleForTesting
    DimensionStats getTopicLoadStats() {
        return topicLoadStats;
    }

    public void recordTopicLoadFailed(TopicLoadFailureReason reason) {
        TOPIC_LOAD_FAILED.labelValues(reason.label()).inc();
    }

    public void recordConnectionCreate() {
        this.connectionTotalCreatedCount.increment();
        this.connectionActive.increment();
    }

    public void recordConnectionClose() {
        this.connectionTotalClosedCount.increment();
        this.connectionActive.decrement();
    }

    public void recordConnectionCreateSuccess() {
        this.connectionCreateSuccessCount.increment();
    }

    public void recordConnectionCreateFail() {
        this.connectionCreateFailCount.increment();
    }

    public void recordProducerCreateFailure(ServerError error) {
        producerCreateFailureCounts.get(error).increment();
    }

    /** Records the duration of a partitioned topic metadata request that was answered with the topic partitions. */
    public void recordPartitionedMetadataRequestDuration(long durationNanos) {
        partitionedMetadataRequestDuration.record(MetricsUtil.convertToSeconds(durationNanos, TimeUnit.NANOSECONDS),
                PartitionedMetadataResponse.SUCCESS.attributes);
    }

    /** Records the duration of a partitioned topic metadata request that failed and the error returned to the
     * client. */
    public void recordPartitionedMetadataRequestFailure(long durationNanos, ServerError error) {
        partitionedMetadataRequestDuration.record(MetricsUtil.convertToSeconds(durationNanos, TimeUnit.NANOSECONDS),
                PartitionedMetadataResponse.FAILURE.attributes);
        partitionedMetadataRequestFailureCounter.add(1, partitionedMetadataFailureAttributes.get(error));
    }

    /** Counts a partitioned topic metadata request that a broker interceptor rejected before the request was
     * processed, so that it has no duration. */
    public void recordPartitionedMetadataRequestRejection(ServerError error) {
        partitionedMetadataRequestFailureCounter.add(1, partitionedMetadataFailureAttributes.get(error));
    }

    public void recordHealthCheckStatusSuccess() {
        this.healthCheckStatus = 1;
    }

    public void recordHealthCheckStatusFail() {
        this.healthCheckStatus = 0;
    }

    public void recordNonRecoverableLedgerSkipped() {
        this.nonRecoverableLedgersSkippedCount.increment();
        NON_RECOVERABLE_LEDGERS_SKIPPED.inc();
    }

    public void recordNonRecoverableEntriesSkipped() {
        this.nonRecoverableEntriesSkippedCount.increment();
        NON_RECOVERABLE_ENTRIES_SKIPPED.inc();
    }

    public void recordNonRecoverableEntriesSkipped(long amount) {
        this.nonRecoverableEntriesSkippedCount.add(amount);
        NON_RECOVERABLE_ENTRIES_SKIPPED.inc(amount);
    }

    public void recordPublishLatency(long latency, TimeUnit unit) {
        this.topicPublishLatencyHistogram.record(MetricsUtil.convertToSeconds(latency, unit));
        PUBLISH_LATENCY.observe(latency, unit);
    }
}
