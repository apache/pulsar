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
package org.apache.pulsar.tests.performance.report;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.HdrHistogram.Histogram;

/**
 * Writes the run report into a run directory: the scenario, correctness, throughput and latency, the sampled backlog
 * and per-second rates with their charts, and links to the profile reports. The report is the run directory's
 * {@code README.md}, and its HTML page the directory's {@code index.html}, so that a directory of runs served by an
 * HTTP server, or pushed to a GitHub repository, opens each run on its report.
 */
public final class RunReport {
    public static final String FILE_NAME = "README.md";
    /** The launcher's heap dump directory in the run directory, and the list of the dumps in it. */
    static final String HEAP_DUMPS_DIRECTORY = "heap-dumps";
    static final String HEAP_DUMPS_INDEX = "heap-dumps.csv";
    /** The launcher's description of the broker metrics that VictoriaMetrics collected of the run. */
    public static final String METRICS_FILE = "metrics.json";
    static final String LATENCY_CHART = "latency";
    static final String THROUGHPUT_CHART = "throughput";
    static final String BACKLOG_CHART = "backlog";
    static final String REPLAY_CHART = "replay";
    static final String TEMPERATURE_CHART = "host-temperature";
    static final String FREQUENCY_CHART = "host-frequency";
    public static final String RESOLVED_CONFIG = "resolved-config.yaml";
    /**
     * The broker's topic stats sampled during a run, one row per topic, subscription and sample; of scalable topics,
     * one per segment. A value that couldn't be sampled is empty.
     */
    public static final String TOPIC_STATS_FILE = "topic-stats.csv";
    public static final String TOPIC_STATS_HEADER =
            "epochMillis,topic,subscription,msgBacklog,msgInCounter,msgOutCounter,msgInReplay";
    /** With scalable topics, each topic's epoch and segments before and after the workloads. */
    public static final String SCALABLE_TOPICS_FILE = "scalable-topics.json";
    private static final String SEGMENT_SPLITS_FILE = "segment-splits.json";
    /** With Oxia as the cluster's metadata store, its version, settings and disk use. */
    public static final String METADATA_STORE_FILE = "metadata-store.json";
    /** The messages published to each partition of the partitioned topics, or segment of the scalable ones. */
    public static final String MESSAGES_PER_PARTITION_FILE = "messages-per-partition.csv";
    public static final String MESSAGES_PER_PARTITION_HEADER = "topic,partition,messages";
    /** With {@code topicStats.source: metrics}, the operations of all the brokers on the metadata store so far. */
    public static final String METADATA_OPERATIONS_FILE = "metadata-operations.csv";
    public static final String METADATA_OPERATIONS_HEADER = "startEpochMillis,endEpochMillis,gets,puts,deletes,"
            + "failedPuts,failedDeletes";
    /** With the topic stats sampled from the brokers' metrics, how often and what the requests took. */
    public static final String TOPIC_STATS_SAMPLING_FILE = "topic-stats-sampling.json";
    /**
     * With offloading, each topic's ledgers and how many of them the brokers had offloaded, when the late applications
     * joined (phase {@code join}) and at the run's end (phase {@code end}).
     */
    public static final String OFFLOAD_STATUS_FILE = "offload-status.csv";
    public static final String OFFLOAD_STATUS_HEADER =
            "epochMillis,phase,topic,ledgers,offloadedLedgers,offloadedBytes,entries";
    /** With offloading, the storage's log, with every request when {@code offload.logRequests} is set. */
    public static final String OFFLOAD_STORAGE_LOG_FILE = "offload-storage.log.txt";
    /** The line that ends a container's log that the launcher cut short, as it does when reading it takes too long. */
    public static final String CUT_SHORT_LOG_LINE = "[The log was cut short: reading it took longer than 5 minutes]";
    /**
     * How long each action that prepared the late applications' join took: skipping messages, resetting a
     * subscription by timestamp, or unloading a topic.
     */
    public static final String JOIN_PREPARATION_FILE = "join-preparation.csv";
    /** With {@code behaviors.brokerRestarts}, each restart and the sources' longest times without a message. */
    public static final String BROKER_RESTARTS_FILE = "broker-restarts.json";
    /** With {@code behaviors.brokerRestarts.newTopics}, each new topic and when the pods had a consumer on it. */
    public static final String NEW_TOPICS_FILE = "new-topics.json";
    public static final String JOIN_PREPARATION_HEADER =
            "startEpochMillis,endEpochMillis,action,subscription,topic,argument,durationMillis";
    /**
     * The launcher's seeks to random publish times after the workloads ({@code offload.seeks}), and how long each took.
     */
    public static final String SEEKS_FILE = "seeks.csv";
    public static final String SEEKS_HEADER =
            "seek,startEpochMillis,endEpochMillis,topic,publishTime,resetMicros,peekMicros,position";
    /**
     * The host's thermal state sampled during a run, one row per second: temperatures in °C, frequencies in MHz, the
     * thermal throttle counters since boot (summed over the cores, and over the packages) and the fastest fan in rpm.
     * A value the host doesn't provide is empty.
     */
    public static final String HOST_STATS_FILE = "host-stats.csv";
    public static final String HOST_STATS_HEADER =
            "epochMillis,packageCelsius,coreCelsius,meanMHz,minMHz,coreThrottles,packageThrottles,fanRpm";
    /**
     * The host's CPU utilization and disk throughput sampled during a run, one row per second: the busy and I/O-wait
     * share of all CPUs, then each disk's read and write MB/s and busy share.
     */
    public static final String HOST_IO_FILE = "host-io.csv";
    /**
     * The measurement's averages of the host's and each container's CPU use, context switches and perf counts, the
     * run report's Containers section as JSON for scripts and agents.
     */
    public static final String CONTAINER_SUMMARY_FILE = "container-summary.json";
    /**
     * Each container's CPU use and context switches sampled during a run, one row per container and second: the CPUs
     * used, and the voluntary and involuntary context switches per second of its threads.
     */
    public static final String CONTAINER_STATS_FILE = "container-stats.csv";
    public static final String CONTAINER_STATS_HEADER =
            "epochMillis,container,cpuCores,voluntarySwitchesPerSecond,involuntarySwitchesPerSecond";
    /**
     * Each container's perf counts during a run, one row per container and second: CPU time in ms, context switches,
     * CPU migrations, page faults, cycles, instructions, last-level cache references and misses, L1 data cache load
     * misses and branch misses. A count the host's CPU doesn't provide is empty.
     */
    public static final String PERF_STAT_FILE = "perf-stat.csv";
    public static final String PERF_STAT_HEADER =
            "epochMillis,container,taskClockMillis,contextSwitches,cpuMigrations,pageFaults,cycles,instructions,"
                    + "cacheReferences,cacheMisses,l1dLoadMisses,branchMisses";
    /**
     * The network impairments of a run, as the launcher applied them: each one's settings, when it was applied and
     * removed, its queues' counters, and the impaired containers' TCP retransmissions.
     */
    public static final String NETWORK_SUMMARY_FILE = "network-summary.json";
    /** Every network impairment event of a run, one JSON object per line, appended as they happen. */
    public static final String NETWORK_EVENTS_FILE = "network-events.jsonl";
    // .txt, so that an HTTP server such as Python's shows the log as text instead of offering a download
    public static final String CONTAINER_LOG = "container.log.txt";
    /** The Pulsar client's warnings in a workload container, written only when the client logs one. */
    public static final String CLIENT_LOG = "pulsar-client.log.txt";
    /** What the launcher printed on the console, from the run directory's creation to the end. */
    public static final String CONSOLE_LOG = "console.log.txt";
    /**
     * The applications' outputs: their container's log and profile, and a directory per application, see
     * {@link #applicationDirectory}.
     */
    public static final String APPLICATIONS_DIRECTORY = "applications";
    private static final String DELIVERY_DETAILS_FILE = "delivery-details.csv";
    // The table's columns with their outcomes in the applications' files. The last one is for anything else too
    private static final Map<String, String> DELIVERY_OUTCOMES = new LinkedHashMap<>();

    static {
        DELIVERY_OUTCOMES.put("WENT_ON", "Pod went on");
        DELIVERY_OUTCOMES.put("CRASHED", "Pod crashed");
        DELIVERY_OUTCOMES.put("CLOSED_LATER", "Pod closed later");
        DELIVERY_OUTCOMES.put("CLOSING", "Pod was closing");
        DELIVERY_OUTCOMES.put("ACKNOWLEDGING", "Acknowledging");
        DELIVERY_OUTCOMES.put("ACKNOWLEDGED_LATER", "Acknowledged later");
        DELIVERY_OUTCOMES.put("NEVER", "Never acknowledged");
        DELIVERY_OUTCOMES.put("UNKNOWN", "Unknown");
    }

    /** The remote applications' outputs in a run with a remote cluster, laid out as the applications'. */
    public static final String REMOTE_APPLICATIONS_DIRECTORY = "remote-applications";
    /** The remote applications' configuration: the resolved one with their service URL and their settings. */
    public static final String REMOTE_APPLICATIONS_CONFIG = "resolved-config-remote-applications.yaml";
    /** The remote cluster's topic stats, sampled as {@link #TOPIC_STATS_FILE} has the first cluster's. */
    public static final String REMOTE_TOPIC_STATS_FILE = "remote-topic-stats.csv";
    /** The replicators' stats of the first cluster's topics, sampled with a remote cluster. */
    public static final String REPLICATION_STATS_FILE = "replication-stats.csv";
    // The files of a run with a remote cluster, which the launcher writes
    private static final List<String> REMOTE_FILES = List.of(REMOTE_APPLICATIONS_CONFIG, REMOTE_TOPIC_STATS_FILE,
            REPLICATION_STATS_FILE, REMOTE_APPLICATIONS_DIRECTORY + "/" + CONTAINER_LOG,
            REMOTE_APPLICATIONS_DIRECTORY + "/" + CLIENT_LOG);
    // Less than any sampled value
    private static final String SEGMENT_DOMAIN = "segment://";
    private static final long MISSING_STAT = Long.MIN_VALUE;
    private static final String MEASUREMENT_RECORDING_SUFFIX = ".measurement.jfr";
    private static final DateTimeFormatter FOOTER_START = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    // The guide to the performance tests, which the report links to
    static final String README_URL = "https://github.com/apache/pulsar/tree/master/tests/performance";
    private static final DateTimeFormatter FOOTER_END = DateTimeFormatter.ofPattern("HH:mm:ss");

    /**
     * The run the report describes.
     *
     * @param info where, by whom and from which code the run was made; {@code null} leaves it out
     * @param finished when the workload finished, for the charts' footer; {@code null} leaves the end out
     * @param cooldowns how the launcher waited for the CPU to cool down, in order; empty if it didn't
     */
    public record Run(String scenario, String runId, String image, JsonNode cluster, JsonNode workload,
                      RunInfo info, ZonedDateTime finished, List<Cooldown> cooldowns) {
    }

    /**
     * A wait of the launcher for the CPU package to cool down to {@code targetCelsius}.
     *
     * @param phase when the launcher waited: {@link #BEFORE_RUN} or {@link #BEFORE_MEASUREMENT}
     * @param reached whether the package reached the target before the wait timed out
     * @param startEpochMillis when the wait started
     * @param endEpochMillis when the wait ended
     */
    public record Cooldown(String phase, double targetCelsius, double initialCelsius, double finalCelsius,
                           double waitedSeconds, boolean reached, long startEpochMillis, long endEpochMillis) {
        /** Before the cluster started. */
        public static final String BEFORE_RUN = "Before the run";
        /** After the warmup rounds had been received, before the first measured message. */
        public static final String BEFORE_MEASUREMENT = "After the warmup, before the measurement";
    }

    /** The sampled host stats of a run: one value per sample and column of {@link #HOST_STATS_HEADER}, or NaN. */
    record HostSamples(long[] epochMillis, double[] packageCelsius, double[] coreCelsius, double[] meanMegaHertz,
                       double[] minMegaHertz, double[] coreThrottles, double[] packageThrottles, double[] fanRpm) {
    }

    /**
     * The host's state during the measurement, summarized from its samples. The throttle counts are
     * {@link #UNKNOWN} when the host has no such counters or wasn't sampled during the measurement.
     */
    record HostSummary(double startCelsius, Stats packageCelsius, Stats coreCelsius, Stats meanMegaHertz,
                       Stats minMegaHertz, Stats fanRpm, long coreThrottles, long packageThrottles) {
        static final long UNKNOWN = -1;

        boolean throttled() {
            return coreThrottles > 0 || packageThrottles > 0;
        }

        /** Whether it is known if the CPU throttled: a counter was sampled during the measurement. */
        boolean throttlingKnown() {
            return coreThrottles != UNKNOWN || packageThrottles != UNKNOWN;
        }
    }

    /** The mean, minimum and maximum of a column during the measurement, NaN when it has no values. */
    record Stats(double mean, double min, double max) {
    }

    /**
     * The charts' footer, which says what a chart shows when it is looked at on its own: the branch, the short
     * commit (marked {@code -dirty} with uncommitted changes) and the run's start and end, such as
     * {@code lh-branch@1ebd73f2 2026-09-25 13:35:22-13:39:04}. The date is not repeated for the end. When the brokers
     * ran a released Pulsar, it leads: {@code Pulsar 4.0.13, clients lh-branch@1ebd73f2 2026-09-25 13:35:22-13:39:04}.
     */
    /**
     * The report's title: the run's start, the branch, the commit and the scenario, such as "Pulsar performance test
     * run 2026-09-26 20:35:06 lh-branch 0123456789ab iot-telemetry", so that the reports of different runs and
     * revisions can be told apart, for example in browser tabs. A commit that no branch contains has no branch, and
     * a commit with uncommitted changes ends in {@code -dirty}, as in the chart footer. The commit is abbreviated to
     * 12 characters, as in the {@code detached-<commit>} directory of a commit that no branch contains; 7 are
     * sometimes ambiguous in Pulsar's history. When the cluster ran a released Pulsar, the title leads with it, and the
     * revision is the clients': "Pulsar 4.0.13 performance test run 2026-09-26 20:35:06 iot-telemetry, clients
     * lh-branch 0123456789ab".
     */
    static String title(String scenario, RunInfo info) {
        String name = scenario.replaceFirst("\\.ya?ml$", "");
        if (info != null && info.cluster() != null) {
            // The cluster's release leads, since it is what the run compares; the revision still ran the clients
            String revision = revision(info);
            return "Pulsar " + info.cluster().name() + " performance test run "
                    + FOOTER_START.format(info.started()) + " " + name
                    + (revision.isEmpty() ? "" : ", clients " + revision);
        }
        StringBuilder title = new StringBuilder("Pulsar performance test run");
        if (info != null) {
            title.append(' ').append(FOOTER_START.format(info.started()));
            String revision = revision(info);
            if (!revision.isEmpty()) {
                title.append(' ').append(revision);
            }
        }
        return title.append(' ').append(name).toString();
    }

    // The branch and the commit abbreviated to 12 characters, such as "lh-branch 0123456789ab-dirty"
    private static String revision(RunInfo info) {
        StringBuilder revision = new StringBuilder();
        if (!info.gitBranch().isEmpty() && !info.gitBranch().equals(RunInfo.DETACHED_HEAD)) {
            revision.append(info.gitBranch());
        }
        if (!info.gitCommit().isEmpty()) {
            revision.append(revision.isEmpty() ? "" : " ")
                    .append(info.gitCommit(), 0, Math.min(12, info.gitCommit().length()))
                    .append(info.gitDirty() ? "-dirty" : "");
        }
        return revision.toString();
    }

    static String chartFooter(RunInfo info, ZonedDateTime finished) {
        if (info == null) {
            return "";
        }
        StringBuilder footer = new StringBuilder();
        if (!info.gitBranch().isEmpty()) {
            footer.append(info.gitBranch());
        }
        if (!info.gitCommit().isEmpty()) {
            footer.append(footer.isEmpty() ? "" : "@")
                    .append(info.gitCommit(), 0, Math.min(8, info.gitCommit().length()))
                    .append(info.gitDirty() ? "-dirty" : "");
        }
        if (info.cluster() != null) {
            footer.insert(0, "Pulsar " + info.cluster().name() + (footer.isEmpty() ? "" : ", clients "));
        }
        footer.append(footer.isEmpty() ? "" : " ").append(FOOTER_START.format(info.started()));
        if (finished != null) {
            footer.append('-').append(FOOTER_END.format(finished.withZoneSameInstant(info.started().getZone())));
        }
        return footer.toString();
    }

    // A cool-down before the measurement at least this long is cut out of the throughput and backlog charts
    private static final long CHART_CUT_MIN_MILLIS = 10_000;

    /**
     * The time axis of a chart: the sample rounds it shows, their seconds since the measurement start, and the cut
     * where a long cool-down before the measurement was left out. A round of -1 is a break in the lines at the cut.
     */
    record ChartTimeline(int[] rounds, double[] seconds, TimeSeriesRenderer.Cut cut) {
        double[] select(double[] values) {
            double[] selected = new double[rounds.length];
            for (int index = 0; index < rounds.length; index++) {
                selected[index] = rounds[index] < 0 ? Double.NaN : values[rounds[index]];
            }
            return selected;
        }
    }

    /**
     * The charts' time axis. The launcher's cool-down wait between the warmup and the measurement, when it took at
     * least 10 s, is left out: its samples are dropped and the samples before it move up by its length, so that the
     * measurement follows the warmup, and its fixed delay, instead of a long flat stretch. The axis breaks there and
     * shows the real time left of the break.
     */
    static ChartTimeline chartTimeline(long[] epochMillis, long measurementStart, List<Cooldown> cooldowns) {
        Cooldown gap = cooldowns == null ? null : cooldowns.stream()
                .filter(cooldown -> Cooldown.BEFORE_MEASUREMENT.equals(cooldown.phase())
                        && cooldown.endEpochMillis() - cooldown.startEpochMillis() >= CHART_CUT_MIN_MILLIS)
                .findFirst().orElse(null);
        List<Integer> rounds = new ArrayList<>();
        List<Double> seconds = new ArrayList<>();
        TimeSeriesRenderer.Cut cut = null;
        for (int round = 0; round < epochMillis.length; round++) {
            long epoch = epochMillis[round];
            if (gap != null && epoch >= gap.startEpochMillis() && epoch < gap.endEpochMillis()) {
                continue;
            }
            if (gap != null && cut == null && epoch >= gap.endEpochMillis()) {
                cut = new TimeSeriesRenderer.Cut((gap.endEpochMillis() - measurementStart) / 1000.0,
                        (gap.endEpochMillis() - gap.startEpochMillis()) / 1000.0);
                rounds.add(-1);
                seconds.add(cut.atSeconds());
            }
            long shift = gap != null && epoch < gap.startEpochMillis()
                    ? gap.endEpochMillis() - gap.startEpochMillis() : 0;
            rounds.add(round);
            seconds.add((epoch + shift - measurementStart) / 1000.0);
        }
        return new ChartTimeline(rounds.stream().mapToInt(Integer::intValue).toArray(),
                seconds.stream().mapToDouble(Double::doubleValue).toArray(), cut);
    }

    /**
     * The sampled topic stats of a run: one row per sample round, by subscription summed over the topics.
     *
     * @param replay the entries in each subscription's replay queue, a batch counting once, empty for files sampled
     *               before they were
     * @param firstRounds the first round that has each subscription, 0 when it isn't there
     * @param lastRounds the last round before each subscription was removed, the last one when it isn't there
     */
    record Samples(long[] epochMillis, double[] published, Map<String, double[]> dispatched,
                   Map<String, double[]> backlog, Map<String, double[]> replay, Map<String, Integer> firstRounds,
                   Map<String, Integer> lastRounds) {
        Samples(long[] epochMillis, double[] published, Map<String, double[]> dispatched,
                Map<String, double[]> backlog) {
            this(epochMillis, published, dispatched, backlog, Map.of(), Map.of(), Map.of());
        }

        /** The backlog of all subscriptions, unknown, NaN, in a round that doesn't know that of one of them. */
        double[] totalBacklog() {
            return total(backlog, 0);
        }

        /**
         * The rate of all subscriptions, unknown, NaN, in a round that doesn't know that of one of them, as in the
         * round where a subscription appears, and in the one after its last, since it received messages until then.
         */
        double[] totalDispatched() {
            return total(dispatched, 1);
        }

        /** Whether the subscription was removed before the round, such as that of a reader that closed. */
        boolean removed(String subscription, int round) {
            return round > lastRounds.getOrDefault(subscription, epochMillis.length - 1);
        }

        // A subscription counts while it exists: from its first round to the given number of rounds after its last
        private double[] total(Map<String, double[]> bySubscription, int roundsAfterLast) {
            double[] total = nanArray(epochMillis.length);
            for (int round = 0; round < total.length; round++) {
                double sum = 0;
                boolean any = false;
                for (Map.Entry<String, double[]> values : bySubscription.entrySet()) {
                    if (round >= firstRounds.getOrDefault(values.getKey(), 0)
                            && !removed(values.getKey(), round - roundsAfterLast)) {
                        sum += values.getValue()[round];
                        any = true;
                    }
                }
                if (any) {
                    total[round] = sum;
                }
            }
            return total;
        }
    }

    private RunReport() {
    }

    public static Path write(Path runDirectory, Run run, ObjectMapper mapper) throws IOException {
        JsonNode producer = mapper.readTree(runDirectory.resolve("gateways/gateways-summary.json").toFile());
        List<JsonNode> consumers = new ArrayList<>();
        List<Path> consumerHistograms = new ArrayList<>();
        for (int application = 0; ; application++) {
            Path directory = applicationDirectory(runDirectory, run.workload(), application);
            if (!Files.isRegularFile(directory.resolve("application-summary.json"))) {
                break;
            }
            consumers.add(mapper.readTree(directory.resolve("application-summary.json").toFile()));
            if (Files.isRegularFile(directory.resolve("application-latency.hdr"))) {
                consumerHistograms.add(directory.resolve("application-latency.hdr"));
            }
        }
        long measurementStart = producer.path("measurementStartEpochMs").asLong();
        long measurementEnd = producer.path("measurementEndEpochMs").asLong();
        Path hostStats = runDirectory.resolve(HOST_STATS_FILE);
        HostSamples hostSamples = Files.isRegularFile(hostStats) ? readHostSamples(hostStats) : null;
        HostSummary host = hostSamples != null ? summarize(hostSamples, measurementStart, measurementEnd) : null;
        StringBuilder report = new StringBuilder();
        report.append("# ").append(title(run.scenario(), run.info())).append("\n\n");
        appendRun(report, runDirectory, run, producer, host, mapper);
        // The profiles come first so that a profiled run leads to its flame graphs
        appendProfiles(report, runDirectory, mapper);
        NetworkReport.append(report, runDirectory, mapper, measurementStart);
        appendCorrectness(report, "Correctness", run.workload(), consumers);
        appendDeliveryDetails(report, runDirectory, run.workload(), consumers);
        appendPodRestarts(report, run.workload(), consumers);
        appendPodCrashes(report, run.workload(), consumers, measurementStart);
        Path brokerRestarts = runDirectory.resolve(BROKER_RESTARTS_FILE);
        if (Files.isRegularFile(brokerRestarts)) {
            appendBrokerRestarts(report, mapper.readTree(brokerRestarts.toFile()), measurementStart);
        }
        Path newTopics = runDirectory.resolve(NEW_TOPICS_FILE);
        if (Files.isRegularFile(newTopics)) {
            appendNewTopics(report, mapper.readTree(newTopics.toFile()), measurementStart);
        }
        appendDeliveryGaps(report, run.workload(), consumers);
        appendSlowMessages(report, "Slow messages", run.workload(), consumers);
        appendCommits(report, run.workload(), consumers, measurementStart);
        if (lastMeasuredCommit(consumers) > 0) {
            appendMetadataOperations(report, runDirectory, measurementStart, lastMeasuredCommit(consumers));
        }
        appendDeviceStates(report, run.workload(), consumers);
        appendProcessingFailures(report, run.workload(), consumers);
        appendScheduledDelivery(report, run.workload(), consumers);
        appendThroughput(report, producer, consumers);
        Path stats = runDirectory.resolve(TOPIC_STATS_FILE);
        Samples samples = Files.isRegularFile(stats) ? readSamples(stats) : null;
        appendCatchUp(report, run.workload(), consumers, samples, measurementStart, measurementEnd);
        StorageRequests storageRequests = StorageRequests.read(runDirectory.resolve(OFFLOAD_STORAGE_LOG_FILE),
                measurementStart);
        appendOffloadStatus(report, runDirectory.resolve(OFFLOAD_STATUS_FILE), storageRequests);
        appendJoinPreparation(report, runDirectory.resolve(JOIN_PREPARATION_FILE), storageRequests);
        appendSeeks(report, runDirectory.resolve(SEEKS_FILE), storageRequests);
        appendLatency(report, runDirectory, run, consumerHistograms, measurementStart);
        appendRemoteApplications(report, runDirectory, run.workload(), mapper);
        appendSegmentSplits(report, runDirectory, run.workload(), mapper, measurementStart);
        appendScalableTopics(report, runDirectory, mapper);
        appendMessagesPerPartition(report, runDirectory);
        if (samples != null) {
            appendTopicStats(report, runDirectory, samples, measurementStart, measurementEnd,
                    run.cooldowns(), chartFooter(run.info(), run.finished()));
        }
        if (hostSamples != null) {
            appendHost(report, runDirectory, hostSamples, host, run.cooldowns(), measurementStart, measurementEnd,
                    chartFooter(run.info(), run.finished()));
        }
        ContainerStatsReport.append(report, runDirectory, measurementStart, measurementEnd,
                lastMeasuredReceipt(consumers), lastMeasuredCommit(consumers),
                producer.path("measurementMessages").asLong());
        appendMetrics(report, runDirectory, mapper);
        appendHeapDumps(report, runDirectory);
        appendFiles(report, runDirectory, run.workload());
        appendFooter(report, run);
        Path file = runDirectory.resolve(FILE_NAME);
        Files.writeString(file, report);
        MarkdownPages.renderHtml(file, runDirectory, title(run.scenario(), run.info()));
        return file;
    }

    private static void appendRun(StringBuilder report, Path runDirectory, Run run, JsonNode producer,
                                  HostSummary host, ObjectMapper mapper) throws IOException {
        JsonNode workload = run.workload();
        JsonNode cluster = run.cluster();
        // The launcher copies the scenario file and writes its resolved form into the run directory
        String scenarioName = run.scenario().replaceFirst("\\.ya?ml$", "");
        boolean resolved = Files.isRegularFile(runDirectory.resolve(RESOLVED_CONFIG));
        boolean release = run.info() != null && run.info().cluster() != null;
        Path metadataStore = runDirectory.resolve(METADATA_STORE_FILE);
        JsonNode oxia = Files.isRegularFile(metadataStore) ? mapper.readTree(metadataStore.toFile()) : null;
        // A released cluster's image runs ZooKeeper, but not Oxia
        report.append(oxia == null ? clusterNote(run.info())
                : clusterNote(run.info()).replaceFirst("^ZooKeeper, the", "The"));
        report.append("Run `").append(run.runId()).append("`, image `").append(run.image())
                .append(release ? "` for the gateways and the applications" : "`").append(". The [Pulsar")
                .append(" performance testing README](").append(README_URL).append(") describes the tests and how")
                .append(" to read this report.\n\n")
                .append("| Setting | Value |\n|---|---|\n")
                .append(row("Scenario", Files.isRegularFile(runDirectory.resolve(run.scenario()))
                        ? "[" + scenarioName + "](" + run.scenario() + ")" : scenarioName))
                .append(row("Cluster", cluster.path("brokers").path("replicas").asInt() + " broker(s), "
                        + cluster.path("bookies").path("replicas").asInt() + " bookies"
                        + (resolved ? ", [configuration](" + RESOLVED_CONFIG + ")" : "")));
        if (oxia != null) {
            report.append(row("Metadata store", metadataStore(oxia)));
        }
        JsonNode brokerEnvs = cluster.path("brokers").path("env");
        if (brokerEnvs.has("managedLedgerDefaultEnsembleSize")) {
            report.append(row("Ledger replication", "E=" + brokerEnvs.path("managedLedgerDefaultEnsembleSize")
                    .asText() + ", W=" + brokerEnvs.path("managedLedgerDefaultWriteQuorum").asText() + ", A="
                    + brokerEnvs.path("managedLedgerDefaultAckQuorum").asText()));
        }
        report.append(row("Gateways", workload.path("gateways").path("count").asInt() + " gateway(s) × "
                        + workload.path("topics").path("count").asInt() + " topic(s)"
                        + topicDivision(workload.path("topics"))))
                .append(row("Applications", workload.path("applications").path("count").asInt() + " × "
                        + workload.path("applications").path("podsPerApplication").asInt()
                        + " pods, " + consumerType(workload)));
        JsonNode batch = workload.path("applications").path("acknowledgmentBatch");
        if (batch.isObject()) {
            report.append(row("Transaction support", transactionSupport(brokerEnvs, batch)));
        }
        String clients = sharedClients(workload);
        if (!clients.isEmpty()) {
            report.append(row("Pulsar clients", clients));
        }
        report.append(row("Messages", String.format(Locale.ROOT, "%,d measured, %,d warmup",
                        messageCount(producer, "measurementMessages",
                                workload.path("measurement").path("messages").asLong()),
                        messageCount(producer, "warmupMessages", workload.path("warmup").path("messages").asLong()
                                * Math.max(1, workload.path("warmup").path("rounds").asInt())))))
                .append(row("Payload", workload.path("payload").path("size").asInt() + " bytes, batching "
                        + batching(workload.path("gateways").path("producer"))))
                .append(row("Rate limit", workload.path("rate").asLong() > 0
                        ? String.format(Locale.ROOT, "%,d msg/s", workload.path("rate").asLong()) : "none"));
        if (host != null) {
            report.append(row("Host CPU", hostSummaryLine(host)));
        }
        appendRunInfo(report, run.info());
    }

    /** The Oxia that was the metadata store: its version, the settings that matter for its speed, and its disk use. */
    static String metadataStore(JsonNode oxia) {
        int shards = oxia.path("shards").asInt();
        String version = oxia.path("version").asText();
        String revision = oxia.path("revision").asText();
        return "Oxia" + (version.isEmpty() ? "" : " " + version) + " (" + code(oxia.path("image").asText())
                + (revision.isEmpty() ? "" : ", revision " + code(revision.substring(0, Math.min(12,
                revision.length())))) + "), " + shards + (shards == 1 ? " shard" : " shards")
                + ", write-ahead log " + (oxia.path("walSyncData").asBoolean() ? "synced" : "not synced")
                + " to the disk; database in `/oxia/data/db` " + diskUse(oxia, "databaseKilobytes")
                + ", write-ahead log in `/oxia/data/wal` "
                + diskUse(oxia, "walKilobytes") + " from the start to the end of the workloads";
    }

    private static String diskUse(JsonNode oxia, String name) {
        return megabytes(oxia.path("start").path(name)) + " to " + megabytes(oxia.path("end").path(name));
    }

    private static String megabytes(JsonNode kilobytes) {
        return kilobytes.isNumber() ? String.format(Locale.ROOT, "%,.1f MB", kilobytes.asLong() / 1024.0) : "unknown";
    }

    /** Whether the brokers run the transaction coordinator, and whether the applications' clients connect to it. */
    static String transactionSupport(JsonNode brokerEnvs, JsonNode batch) {
        return "`transactionCoordinatorEnabled` "
                + (brokerEnvs.has("transactionCoordinatorEnabled")
                ? code(brokerEnvs.path("transactionCoordinatorEnabled").asText()) : "not set")
                + " on the brokers, `transactionClient` " + code(batch.path("transactionClient").asText("true"))
                + " for the applications";
    }

    /** How the topics are divided: into partitions, or a scalable topic's segments; empty for undivided topics. */
    static String topicDivision(JsonNode topics) {
        if (topics.path("scalable").isObject()) {
            return " of " + topics.path("scalable").path("initialSegments").asInt() + " segments"
                    + (topics.path("scalable").path("autoScale").asBoolean() ? " at the start, scaled by the broker"
                    : "") + " (scalable topics, V5 client)";
        }
        int partitions = topics.path("partitions").asInt(0);
        return partitions > 0 ? " of " + partitions + " partitions" : "";
    }

    /** The type of the applications' consumers: of their subscription, or of the scalable topics' consumers. */
    static String consumerType(JsonNode workload) {
        JsonNode applications = workload.path("applications");
        if (workload.path("topics").path("scalable").isObject()) {
            String type = applications.path("scalableConsumer").asText();
            JsonNode batch = applications.path("acknowledgmentBatch");
            return type + " consumers, " + ("stream".equals(type) ? "cumulative" : "individual") + " acknowledgment"
                    + (batch.isObject() ? String.format(Locale.ROOT, " after %s%s",
                    batchSize(batch), "transaction".equals(batch.path("mode").asText())
                            ? ", in a transaction" : "") : "");
        }
        String mode = applications.path("mode").asText();
        return "compactedReaders".equals(mode) ? "compacted readers"
                : applications.path("subscriptionType").asText("Key_Shared")
                + ("latestState".equals(mode) ? ", latest state" : "")
                + ("cumulative".equals(applications.path("acknowledgment").asText())
                ? ", cumulative acknowledgment" : "");
    }

    // The number of clients that the gateways and the pods share, of those that share them
    private static String sharedClients(JsonNode workload) {
        List<String> parts = new ArrayList<>();
        int gatewayClients = workload.path("gateways").path("clientCount").asInt(0);
        if (gatewayClients > 0) {
            parts.add(gatewayClients + " shared by the gateways");
        }
        int podClients = workload.path("applications").path("clientCount").asInt(0);
        if (podClients > 0) {
            parts.add(podClients + " shared by the applications' pods");
        }
        return String.join(", ", parts);
    }

    /**
     * One line on the host's thermal state for the settings table, such as "68 °C at the start, at most 78 °C and
     * 3,100 MHz on average during the measurement, no thermal throttling".
     */
    static String hostSummaryLine(HostSummary host) {
        List<String> parts = new ArrayList<>();
        if (!Double.isNaN(host.startCelsius())) {
            parts.add(String.format(Locale.ROOT, "%.0f °C at the start", host.startCelsius()));
        }
        List<String> measurement = new ArrayList<>();
        if (!Double.isNaN(host.packageCelsius().max())) {
            measurement.add(String.format(Locale.ROOT, "at most %.0f °C", host.packageCelsius().max()));
        }
        if (!Double.isNaN(host.meanMegaHertz().mean())) {
            measurement.add(String.format(Locale.ROOT, "%,.0f MHz on average", host.meanMegaHertz().mean()));
        }
        if (!measurement.isEmpty()) {
            parts.add(String.join(" and ", measurement) + " during the measurement");
        }
        parts.add(host.throttled() ? "**thermal throttling**"
                : host.throttlingKnown() ? "no thermal throttling" : "thermal throttling unknown");
        return String.join(", ", parts);
    }

    // The run's own records, collapsed at the end, for a reader who browses the run directory, for example over HTTP
    /**
     * The heap dumps that the launcher wrote, as {@code heap-dumps/heap-dumps.csv} lists them: each file that still
     * exists once, as its last row describes it, since a peak dump replaces the previous one under the same name.
     */
    /**
     * The metrics that VictoriaMetrics collected of the run, as the launcher's {@code metrics.json} describes them,
     * with the link to the run in Grafana and the panels of Grafana's dashboards that the launcher rendered. A run
     * without metrics, which doesn't have the file, or with a file that can't be read, has no Metrics section, and a
     * panel whose image is missing is left out.
     */
    static void appendMetrics(StringBuilder report, Path runDirectory, ObjectMapper mapper) {
        Path file = runDirectory.resolve(METRICS_FILE);
        if (!Files.isRegularFile(file)) {
            return;
        }
        JsonNode metrics;
        try {
            metrics = mapper.readTree(file.toFile());
        } catch (IOException e) {
            return;
        }
        report.append("\n## Metrics\n\nVictoriaMetrics scraped the metrics of the brokers, the bookies and ")
                .append(Files.isRegularFile(runDirectory.resolve(METADATA_STORE_FILE)) ? "Oxia" : "ZooKeeper")
                .append(" every ")
                .append(metrics.path("intervalSeconds").asInt()).append(" s, with the cluster label `")
                .append(metrics.path("cluster").asText()).append("`: [the run on the Pulsar / Messaging dashboard](")
                .append(metrics.path("grafanaDashboard").asText())
                .append("), which opens while the metrics stack runs. Its other dashboards choose the run by that "
                        + "cluster.\n");
        List<String> dashboards = new ArrayList<>();
        for (JsonNode dashboard : metrics.path("dashboards")) {
            dashboards.add("[" + dashboard.path("title").asText() + "](" + dashboard.path("url").asText() + ")");
        }
        if (!dashboards.isEmpty()) {
            report.append("\nThe dashboards of the panels below, over the run: ").append(String.join(", ", dashboards))
                    .append(".\n");
        }
        StringBuilder panels = new StringBuilder();
        for (JsonNode panel : metrics.path("panels")) {
            String image = panel.path("file").asText();
            if (!image.isEmpty() && Files.isRegularFile(runDirectory.resolve(image))) {
                String title = panel.path("title").asText();
                String markdownImage = "![" + title + "](" + image + ")";
                String url = panel.path("url").asText();
                // A panel opens in Grafana
                panels.append('\n').append(url.isEmpty() ? markdownImage : "[" + markdownImage + "](" + url + ")")
                        .append('\n');
                // Below it, the panel and the dashboard that it is on, both over the run
                String dashboardUrl = panel.path("dashboardUrl").asText();
                if (!url.isEmpty() && !dashboardUrl.isEmpty()) {
                    panels.append("\n[").append(title).append("](").append(url).append(") · [")
                            .append(panel.path("dashboard").asText()).append(" dashboard](").append(dashboardUrl)
                            .append(")\n");
                }
            }
        }
        if (!panels.isEmpty()) {
            report.append("\nPanels of Grafana's dashboards over the run, with its events marked: the gateways' start, "
                    + "the end of the warmup, the gateways' finish and the applications' finish.\n").append(panels);
        }
    }

    static void appendHeapDumps(StringBuilder report, Path runDirectory) throws IOException {
        Path index = runDirectory.resolve(HEAP_DUMPS_DIRECTORY).resolve(HEAP_DUMPS_INDEX);
        if (!Files.isRegularFile(index)) {
            return;
        }
        Map<String, String[]> dumps = new LinkedHashMap<>();
        List<String> lines = Files.readAllLines(index);
        for (String line : lines.subList(Math.min(1, lines.size()), lines.size())) {
            String[] fields = line.split(",", -1);
            if (fields.length == 7) {
                dumps.remove(fields[3]);
                dumps.put(fields[3], fields);
            }
        }
        StringBuilder rows = new StringBuilder();
        for (String[] dump : dumps.values()) {
            Path file = runDirectory.resolve(HEAP_DUMPS_DIRECTORY).resolve(dump[3]);
            if (!Files.isRegularFile(file)) {
                continue;
            }
            long used = Long.parseLong(dump[4]);
            long max = Long.parseLong(dump[5]);
            rows.append("| [").append(dump[1]).append(", ").append(dump[2]).append("](").append(HEAP_DUMPS_DIRECTORY)
                    .append('/').append(dump[3]).append(") | ")
                    .append(used < 0 ? "" : String.format(Locale.ROOT, "%,d MB", used >> 20))
                    .append(max > 0 ? String.format(Locale.ROOT, " of %,d MB", max >> 20) : "").append(" | ")
                    .append(String.format(Locale.ROOT, "%,d MB", Files.size(file) >> 20)).append(" |\n");
        }
        if (!rows.isEmpty()) {
            report.append("\n## Heap dumps\n\nWritten while the JVM was stopped, so the run's numbers include the"
                            + " pauses. The heap usage is as the JVM reported it just before the dump, garbage"
                            + " included; the dump holds the live objects.\n\n"
                            + "| Heap dump | Heap used | File size |\n|---|---|---:|\n")
                    .append(rows);
        }
    }

    private static void appendFiles(StringBuilder report, Path runDirectory, JsonNode workload) {
        List<String> links = new ArrayList<>();
        // The scenario and its resolved configuration are linked from the settings table
        for (String name : List.of(CONSOLE_LOG, RunInfo.FILE_NAME, METRICS_FILE, SCALABLE_TOPICS_FILE,
                METADATA_STORE_FILE,
                NETWORK_SUMMARY_FILE, NETWORK_EVENTS_FILE, "gateways/gateways-summary.json",
                "gateways/" + CONTAINER_LOG, "gateways/" + CLIENT_LOG, APPLICATIONS_DIRECTORY + "/" + CONTAINER_LOG,
                APPLICATIONS_DIRECTORY + "/" + CLIENT_LOG)) {
            Path file = runDirectory.resolve(name);
            if (Files.isRegularFile(file)) {
                links.add(link(runDirectory, file));
            }
        }
        for (int application = 0; Files.isDirectory(applicationDirectory(runDirectory, workload, application));
                application++) {
            Path file = applicationDirectory(runDirectory, workload, application).resolve("application-summary.json");
            if (Files.isRegularFile(file)) {
                links.add(link(runDirectory, file));
            }
        }
        if (!links.isEmpty()) {
            report.append("\n<details><summary>Files</summary>\n\n");
            for (String link : links) {
                report.append("- ").append(link).append('\n');
            }
            report.append("\n</details>\n");
        }
    }

    /**
     * Repeats the title, the run ID and the link to the guide below a horizontal line, so that they are at hand at
     * the end of a long report. The blank line before the dashes keeps them a line: directly below a paragraph they
     * would make it a heading.
     */
    static void appendFooter(StringBuilder report, Run run) {
        report.append("\n------------\n\n").append(title(run.scenario(), run.info())).append(" · run `")
                .append(run.runId()).append("` · [Pulsar performance testing README](").append(README_URL)
                .append(")\n");
    }

    /** A link to {@code file}, relative to the run directory, named by its path. */
    private static String link(Path runDirectory, Path file) {
        String relative = runDirectory.toAbsolutePath().normalize().relativize(file.toAbsolutePath().normalize())
                .toString().replace('\\', '/');
        return "[" + relative + "](" + relative + ")";
    }

    // Where, by whom and from which code the run was made; the same values are in run-info.json
    static void appendRunInfo(StringBuilder report, RunInfo info) {
        if (info == null) {
            return;
        }
        String user = info.user();
        if (!info.gitUserName().isEmpty()) {
            user += " (git: " + info.gitUserName()
                    + (info.gitUserEmail().isEmpty() ? "" : " <" + info.gitUserEmail() + ">") + ")";
        }
        String hostDetails = info.hostDetails().summary();
        report.append(row("Started", info.started().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME)))
                .append(row("Host", hostDetails.isEmpty() ? info.host() : info.host() + ": " + hostDetails));
        if (info.dockerEngine() != null) {
            report.append(row("Docker engine", info.dockerEngine().summary()));
        }
        report.append(row("User", user))
                .append(row("Project directory", code(info.projectDirectory().toString())))
                .append(row("Git branch", code(info.gitBranch())
                        + (info.gitDetached() && !info.gitBranch().equals(RunInfo.DETACHED_HEAD)
                        ? ", a detached HEAD at a commit of this branch" : "")))
                .append(row("Git commit", info.gitCommit().isEmpty() ? ""
                        : code(info.gitCommit()) + (info.gitDirty() ? ", with uncommitted changes" : "")))
                .append(row(info.cluster() != null ? "Pulsar version of the clients" : "Pulsar version",
                        info.version()));
        if (info.cluster() != null) {
            report.append(row("Cluster's Pulsar image", code(info.cluster().pulsarImage())))
                    .append(row("Cluster's Pulsar version", info.cluster().version()));
        }
    }

    /**
     * What ran which Pulsar when the cluster ran a released one, as the report's first paragraph, or empty otherwise:
     * the workloads ran the revision, and with it its Pulsar client.
     */
    static String clusterNote(RunInfo info) {
        if (info == null || info.cluster() == null) {
            return "";
        }
        String revision = revision(info);
        return "ZooKeeper, the bookies and the brokers ran Pulsar " + code(info.cluster().name()) + ", from the image "
                + code(info.cluster().pulsarImage()) + ". The gateways and the applications ran "
                + (revision.isEmpty() ? "this revision" : code(revision)) + ", and with it its Pulsar client, so the"
                + " results also depend on the revision when the clients are the bottleneck.\n\n";
    }

    private static String code(String value) {
        return value.isEmpty() ? "" : "`" + value + "`";
    }

    private static void appendCorrectness(StringBuilder report, String heading, JsonNode workload,
                                          List<JsonNode> consumers) {
        report.append("\n## ").append(heading).append("\n\n| Application | Unique messages | Duplicates |"
                + " Ordering violations | Invalid |\n|---|---:|---:|---:|---:|\n");
        boolean clean = true;
        for (JsonNode consumer : consumers) {
            long duplicates = consumer.path("duplicates").asLong();
            long violations = consumer.path("orderingViolations").asLong();
            long invalid = consumer.path("invalidMessages").asLong();
            clean &= duplicates == 0 && violations == 0 && invalid == 0;
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %,d | %,d |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    consumer.path("uniqueMessages").asLong(),
                    duplicates, violations, invalid));
        }
        report.append(clean ? "\nNo duplicates, ordering violations or invalid messages.\n"
                : "\n**Duplicates, ordering violations or invalid messages were received.**\n");
        long redelivered = consumers.stream().mapToLong(c -> c.path("redeliveredDuplicates").asLong()).sum();
        long republished = consumers.stream().mapToLong(c -> c.path("republishedDuplicates").asLong()).sum();
        if (redelivered > 0 || republished > 0) {
            // Only a duplicate of a device's latest message can be compared with it
            report.append(String.format(Locale.ROOT, "%nOf the duplicates of a device's latest message, %,d came"
                    + " with the same message ID, redelivered, and %,d with another one: the broker persisted the"
                    + " message twice%s.%n", redelivered, republished, republished > 0
                    ? ", see each application's `republished-duplicates.txt`" : ""));
        }
    }

    /**
     * For the first duplicates and messages out of order of each application, what the pod that had the delivery before
     * had done with it. Nothing without any, or without the applications' files.
     */
    static void appendDeliveryDetails(StringBuilder report, Path runDirectory, JsonNode workload,
                                      List<JsonNode> consumers) throws IOException {
        StringBuilder rows = new StringBuilder();
        for (JsonNode consumer : consumers) {
            int application = consumer.path("applicationIndex").asInt();
            Path file = applicationDirectory(runDirectory, workload, application).resolve(DELIVERY_DETAILS_FILE);
            if (!Files.isRegularFile(file)) {
                continue;
            }
            for (String kind : List.of("DUPLICATE", "OUT_OF_ORDER")) {
                Map<String, Integer> counts = new LinkedHashMap<>();
                DELIVERY_OUTCOMES.keySet().forEach(outcome -> counts.put(outcome, 0));
                int recorded = 0;
                for (String line : Files.readAllLines(file)) {
                    if (line.startsWith(kind + ",")) {
                        recorded++;
                        // The outcome is before the topic, whose name can have a comma
                        String outcome = line.split(",", 3)[1];
                        counts.merge(counts.containsKey(outcome) ? outcome : "UNKNOWN", 1, Integer::sum);
                    }
                }
                if (recorded > 0) {
                    rows.append("| ").append(applicationName(workload, application)).append(" | ")
                            .append(kind.equals("DUPLICATE") ? "Duplicates" : "Out of order").append(" | ")
                            .append(recorded);
                    counts.values().forEach(count -> rows.append(" | ").append(count));
                    rows.append(" |\n");
                }
            }
        }
        if (!rows.isEmpty()) {
            report.append("\nUp to 100 of each application, by what the pod that got the delivery before had done"
                    + " when this one came: the same message's, or for one out of order the device's last. It had"
                    + " called the client to acknowledge it and went on, or crashed or closed afterwards; the call"
                    + " ended when it had begun to close, which may be too late; the call was still going on or had"
                    + " failed; it acknowledged it only later, or never. Whether an"
                    + " acknowledgment succeeded isn't known. Only the pods of scalable topics keep their last"
                    + " deliveries. Each application's `" + DELIVERY_DETAILS_FILE + "` has the messages, pods and"
                    + " times.\n\n"
                    + "| Application | Kind | Recorded | " + String.join(" | ", DELIVERY_OUTCOMES.values()) + " |\n"
                    + "|---|---|---:|" + "---:|".repeat(DELIVERY_OUTCOMES.size()) + "\n").append(rows);
        }
    }

    /**
     * With pod restarts: how many pods each application closed and opened again, and the longest that either took.
     * Nothing when none was restarted and none was scheduled.
     */
    static void appendPodRestarts(StringBuilder report, JsonNode workload, List<JsonNode> consumers) {
        List<JsonNode> restarted = consumers.stream().filter(consumer ->
                consumer.path("podRestarts").path("restarted").asLong() > 0
                        || consumer.path("podRestarts").path("scheduled").asLong() > 0).toList();
        if (restarted.isEmpty()) {
            return;
        }
        report.append("\n## Pod restarts\n\nThe applications closed some of their pods' consumers and opened them"
                + " again, after the pods had acknowledged what they worked on. A message whose acknowledgment the"
                + " broker didn't have yet is delivered again, so duplicates can occur here. The times are those of the"
                + " client's calls, not"
                + " of the other pods taking over. The pods of a scheduled round restart one after the other;"
                + " `pod-restarts.csv` of each application has every restart.\n\n"
                + "| Application | Restarted pods | Scheduled | Latest after its time | Longest close"
                + " | Longest open |\n"
                + "|---|---:|---:|---:|---:|---:|\n");
        for (JsonNode consumer : restarted) {
            JsonNode restarts = consumer.path("podRestarts");
            long scheduled = restarts.path("scheduled").asLong();
            report.append(String.format(Locale.ROOT, "| %s | %,d | %s | %s | %,d ms | %,d ms |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    restarts.path("restarted").asLong(),
                    scheduled > 0 ? String.format(Locale.ROOT, "%,d", scheduled) : "–",
                    scheduled > 0 && restarts.path("restarted").asLong() > 0 && restarts.has("maxLateMillis")
                            ? String.format(Locale.ROOT, "%,d ms", restarts.path("maxLateMillis").asLong()) : "–",
                    restarts.path("maxCloseMillis").asLong(), restarts.path("maxOpenMillis").asLong()));
        }
    }

    /**
     * With a pod crash: which pod of each application lost its connections and when, and how long the topics,
     * partitions or segments that it had took to deliver again. Nothing without one.
     */
    static void appendPodCrashes(StringBuilder report, JsonNode workload, List<JsonNode> consumers,
                                 long measurementStart) {
        List<JsonNode> crashed = consumers.stream().filter(consumer -> consumer.path("podCrash").isObject()).toList();
        if (crashed.isEmpty()) {
            return;
        }
        boolean reconnect = crashed.get(0).path("podCrash").path("reconnect").asBoolean();
        report.append("\n## Pod crash\n\nOne pod of each application lost its connections without having closed its"
                + " consumers").append(reconnect ? ", and its client stayed, to connect again by itself"
                : ", and was gone until the end of the run")
                .append(". The sources are the topics, partitions or segments whose last message it had received. The"
                        + " times are from the crash until the first and the last of them delivered a message to"
                        + " another pod")
                .append(reconnect ? ". That its client got them back shows in the brokers' log, not here" : "")
                .append("; `pod-crash.csv` of each application has every source.\n\n"
                        + "| Application | Pod | Crashed at | Its sources | Delivered to another pod | First after"
                        + " | Last after |\n"
                        + "|---|---:|---:|---:|---:|---:|---:|\n");
        for (JsonNode consumer : crashed) {
            JsonNode crash = consumer.path("podCrash");
            boolean resumed = crash.path("resumed").asLong() > 0;
            report.append(String.format(Locale.ROOT, "| %s | %d | %.1f s | %,d | %,d | %s | %s |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()), crash.path("pod").asInt(),
                    (crash.path("epochMs").asLong() - measurementStart) / 1000.0, crash.path("sources").asLong(),
                    crash.path("resumed").asLong(),
                    resumed ? String.format(Locale.ROOT, "%,d ms", crash.path("firstResumedMillis").asLong()) : "–",
                    resumed ? String.format(Locale.ROOT, "%,d ms", crash.path("lastResumedMillis").asLong()) : "–"));
        }
    }

    /**
     * With {@code behaviors.brokerRestarts}: how long each broker took to stop and to be back, and the longest time
     * that the applications received nothing from a partition or segment.
     */
    static void appendBrokerRestarts(StringBuilder report, JsonNode restarts, long measurementStart) {
        report.append("\n## Broker restarts\n\nEach broker was stopped once and started again. The times are from just"
                + " before the stop was requested. A broker is ready when it says so and the other brokers list it, and"
                + " every source, a partition or segment, delivers again when each application has received a message"
                + " from it that was published after the process had ended. Applications that joined later read a"
                + " backlog and don't count for that. `broker-stop-<n>.log.txt` has what the"
                + " supervisor and the broker logged for the n-th stop.\n\n"
                + (restarts.path(0).path("exit").asText().equals("killed") ? "**The brokers' processes were killed**"
                + " rather than stopped, as in a crash, and each was started again only when every source delivered"
                + " without it. That isn't a lost host or network, where the connections stay open.\n\n" : "")
                + "| Broker | Stopped at | Sources | Bundles with sources | Process ended | How | Unloading | Ready"
                + " | Every source delivers |\n|---|---:|---:|---:|---:|---|---:|---:|---:|\n");
        for (JsonNode restart : restarts) {
            long signal = restart.path("signalEpochMs").asLong();
            boolean owned = restart.path("bundles").asInt() >= 0;
            report.append(String.format(Locale.ROOT, "| %s | %.1f s | %s | %s | %.1f s | %s | %s | %.1f s | %.1f s |%n",
                    restart.path("broker").asText(), (signal - measurementStart) / 1000.0,
                    owned ? restart.path("sources").asText() : "–",
                    owned ? restart.path("loadedBundles").asText() + " of " + restart.path("bundles").asText() : "–",
                    (restart.path("stoppedEpochMs").asLong() - signal) / 1000.0, restart.path("exit").asText(),
                    restart.path("unloadSeconds").isNumber()
                            ? String.format(Locale.ROOT, "%.1f s", restart.path("unloadSeconds").asDouble()) : "–",
                    (restart.path("readyEpochMs").asLong() - signal) / 1000.0,
                    (restart.path("recoveredEpochMs").asLong() - signal) / 1000.0));
        }
        report.append("\nThe longest time that an application received no new message from a source, from the stop's"
                + " request until 10 s after the broker was ready and every source delivered again. The"
                + " sources of the brokers that stayed count too. \"Undisturbed\" is as long a time right before the"
                + " first restart, since a source has such times without a cause. A time that goes on at a"
                + " window's end counts only up to it, and \"≥\" marks a longest one that did.\n\n"
                + "| Broker | Window | Median source | p99 source | Longest |\n|---|---|---:|---:|---:|\n");
        for (JsonNode restart : restarts) {
            appendGaps(report, restart.path("broker").asText(), "Restart", restart.path("gaps"));
            appendGaps(report, restart.path("broker").asText(), "Undisturbed", restart.path("undisturbed"));
            if (restart.path("lateGaps").isObject()) {
                appendGaps(report, restart.path("broker").asText(), "Restart, applications that read a backlog",
                        restart.path("lateGaps"));
                appendGaps(report, restart.path("broker").asText(), "Undisturbed, applications that read a backlog",
                        restart.path("lateUndisturbed"));
            }
        }
    }

    /** With {@code behaviors.brokerRestarts.newTopics}: how long it took until every pod found each new topic. */
    static void appendNewTopics(StringBuilder report, JsonNode topics, long measurementStart) {
        report.append("\n## New topics\n\nThe launcher created these empty topics, which the applications had to find."
                + " The time goes from just before the request to create one until the last pod's consumer connected,"
                + " by the brokers' stats.\n\n"
                + "| Topic | Created at | Brokers restarted before | Every pod had a consumer after |\n"
                + "|---|---:|---:|---:|\n");
        boolean failed = false;
        for (JsonNode topic : topics) {
            boolean attached = topic.path("attachedMillis").isNumber();
            failed |= !attached;
            report.append(String.format(Locale.ROOT, "| %s | %.1f s | %d | %s |%n",
                    code(topic.path("topic").asText()),
                    (topic.path("createdEpochMs").asLong() - measurementStart) / 1000.0,
                    topic.path("restarts").asInt(), attached
                            ? String.format(Locale.ROOT, "%,d ms", topic.path("attachedMillis").asLong())
                            : topic.path("error").isTextual() ? "unknown, "
                            + code(topic.path("error").asText().lines().findFirst().orElse("").replace("|", "\\|"))
                            : "not seen, " + topic.path("missing").size() + " missing"));
        }
        if (failed) {
            report.append("\n**The run failed**: not every pod was seen with a consumer on each new topic in time."
                    + " `" + NEW_TOPICS_FILE + "` has those that the last usable stats didn't show.\n");
        }
    }

    private static void appendGaps(StringBuilder report, String broker, String window, JsonNode gaps) {
        report.append(gaps.isObject()
                ? String.format(Locale.ROOT, "| %s | %s | %,d ms | %,d ms | %s%,d ms |%n", broker, window,
                        gaps.path("medianMillis").asLong(), gaps.path("p99Millis").asLong(),
                        gaps.path("longestCutOff").asBoolean() ? "≥ " : "",
                        gaps.path("longestMillis").asLong())
                : String.format(Locale.ROOT, "| %s | %s | – | – | – |%n", broker, window));
    }

    /**
     * With {@code applications.deliveryGapMillis}: each application's times without a message from a topic, a partition
     * or a segment. Nothing without it.
     */
    static void appendDeliveryGaps(StringBuilder report, JsonNode workload, List<JsonNode> consumers) {
        List<JsonNode> recorded = consumers.stream().filter(consumer -> consumer.path("deliveryGaps").isObject())
                .toList();
        if (recorded.isEmpty()) {
            return;
        }
        report.append(String.format(Locale.ROOT, "%n## Delivery gaps%n%nThe times of at least %,d ms in which an"
                        + " application received no measured message from a source, a topic, partition or segment. A"
                        + " source with little traffic has gaps without a cause. `delivery-gaps.csv` of each"
                        + " application has every gap with its time and the pods before and after it.%n%n"
                        + "| Application | Sources | Gaps | Longest | On |%n|---|---:|---:|---:|---|%n",
                recorded.get(0).path("deliveryGaps").path("thresholdMillis").asInt()));
        for (JsonNode consumer : recorded) {
            JsonNode gaps = consumer.path("deliveryGaps");
            boolean any = gaps.path("gaps").asLong() > 0;
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %s | %s |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    gaps.path("sources").asLong(), gaps.path("gaps").asLong(),
                    any ? String.format(Locale.ROOT, "%,d ms", gaps.path("longestMillis").asLong()) : "–",
                    any ? code(gaps.path("longestSource").asText()) : "–"));
        }
        long late = recorded.stream().mapToLong(consumer -> consumer.path("deliveryGaps").path("lateReceipts").asLong())
                .sum();
        if (late > 0) {
            report.append(String.format(Locale.ROOT, "%n**These gaps aren't reliable**, nor are the times after a pod's"
                    + " crash: %,d message(s) were recorded too late to be put in the order of their times"
                    + " (`lateReceipts`), and are left out of them.%n", late));
        }
    }

    /** With {@code applications.slowMessageMillis}: each application's slow messages. Nothing without it. */
    static void appendSlowMessages(StringBuilder report, String title, JsonNode workload,
                                   List<JsonNode> consumers) {
        List<JsonNode> recorded = consumers.stream().filter(consumer -> consumer.path("slowMessages").isObject())
                .toList();
        if (recorded.isEmpty()) {
            return;
        }
        report.append(String.format(Locale.ROOT, "%n## %s%n%nThe measured messages whose end-to-end latency"
                        + " was at least %,d ms. `slow-messages.csv` of each application lists them with their topic,"
                        + " partition or segment, the pod that received them and the time.%n%n"
                        + "| Application | Messages | Listed |%n|---|---:|---:|%n", title,
                recorded.get(0).path("slowMessages").path("thresholdMillis").asInt()));
        boolean cutOff = false;
        for (JsonNode consumer : recorded) {
            long messages = consumer.path("slowMessages").path("messages").asLong();
            long listed = consumer.path("slowMessages").path("listed").asLong();
            cutOff |= listed < messages;
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()), messages, listed));
        }
        if (cutOff) {
            report.append(String.format(Locale.ROOT, "%n**A list is cut off** where fewer messages are listed than"
                    + " there were: it has only the first ones recorded, so it doesn't show how the slow messages of"
                    + " the whole run are spread over the topics, partitions or segments.%n"));
        }
    }

    /**
     * With processing failures: each application's failed attempts, and the messages that reached its dead letter
     * topic, against those that fail at every attempt. Nothing without them.
     */
    static void appendProcessingFailures(StringBuilder report, JsonNode workload, List<JsonNode> consumers) {
        JsonNode failures = workload.path("behaviors").path("processingFailures");
        if (failures.path("fraction").asDouble() <= 0 && failures.path("poisonFraction").asDouble() <= 0) {
            return;
        }
        report.append(String.format(Locale.ROOT, "%n## Processing failures%n%nThe applications fail the first two"
                        + " attempts of %s of the messages, and every attempt of %s, which reach the dead letter"
                        + " topic after %d retries, by %s with a %,d ms delay.%n%n"
                        + "| Application | Failed attempts | Dead letters | Expected | Unexpected |%n"
                        + "|---|---:|---:|---:|---:|%n",
                percent(failures.path("fraction").asDouble()), percent(failures.path("poisonFraction").asDouble()),
                failures.path("maxRedeliveries").asInt(3),
                "retryTopic".equals(failures.path("retry").asText()) ? "the retry topic" : "negative acknowledgment",
                failures.path("retryDelayMillis").asInt(1000)));
        for (JsonNode consumer : consumers) {
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %,d | %,d |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    consumer.path("failedAttempts").asLong(), consumer.path("deadLetters").asLong(),
                    consumer.path("expectedDeadLetters").asLong(), consumer.path("unexpectedDeadLetters").asLong()));
        }
    }

    /**
     * With scheduled delivery: the delays, and each application's messages that arrived earlier than their delivery
     * time allows. Nothing without it.
     */
    static void appendScheduledDelivery(StringBuilder report, JsonNode workload, List<JsonNode> consumers) {
        JsonNode scheduled = workload.path("behaviors").path("scheduledDelivery");
        if (scheduled.path("maxDelayMillis").asInt() <= 0) {
            return;
        }
        report.append(String.format(Locale.ROOT, "%n## Scheduled delivery%n%nThe gateways schedule each measured"
                        + " message's delivery %,d to %,d ms ahead. The latency of a scheduled message is how late it"
                        + " arrives after its delivery time. A message that arrives more than %,d ms before its time"
                        + " counts as early.%n%n| Application | Early deliveries | Most before the time |%n"
                        + "|---|---:|---:|%n",
                scheduled.path("minDelayMillis").asInt(), scheduled.path("maxDelayMillis").asInt(),
                scheduled.path("earlyToleranceMillis").asInt(1000)));
        for (JsonNode consumer : consumers) {
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d ms |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    consumer.path("earlyDeliveries").asLong(), consumer.path("maxEarlyMillis").asLong()));
        }
    }

    private static String percent(double fraction) {
        return String.format(Locale.ROOT, "%.2f %%", fraction * 100);
    }

    /**
     * For applications whose pods read the topics compacted: the devices whose last state a pod lacked at the end,
     * and how long the restarted pods took to rebuild their state, until they received the first message published
     * after their start. Nothing for applications that consume a subscription.
     */
    static void appendDeviceStates(StringBuilder report, JsonNode workload, List<JsonNode> consumers) {
        List<JsonNode> readers = consumers.stream()
                .filter(consumer -> "compactedReaders".equals(consumer.path("mode").asText())
                        || "latestState".equals(consumer.path("mode").asText())).toList();
        if (readers.isEmpty()) {
            return;
        }
        report.append("\n## Device states\n\nEach application keeps each device's latest state, in each pod that"
                + " reads the topics compacted, or over its pods that consume its subscription with mode latestState,"
                + " where the messages that the broker expired or evicted are gaps. Unique messages counts the updates"
                + " of the states. A restarted pod has rebuilt its state when it receives the first message published"
                + " after its start; a pod restarted after the last one has none.\n\n"
                + "| Application | Devices without their last state | Rebuilt pods | Start-up p50 | Start-up max |\n"
                + "|---|---:|---:|---:|---:|\n");
        for (JsonNode consumer : readers) {
            List<Long> startUps = new ArrayList<>();
            consumer.path("podStartUpMillis").forEach(millis -> startUps.add(millis.asLong()));
            Collections.sort(startUps);
            String median = startUps.isEmpty() ? "–"
                    : String.format(Locale.ROOT, "%,d ms", startUps.get(startUps.size() / 2));
            String max = startUps.isEmpty() ? "–"
                    : String.format(Locale.ROOT, "%,d ms", startUps.get(startUps.size() - 1));
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %s | %s |%n",
                    applicationName(workload, consumer.path("applicationIndex").asInt()),
                    consumer.path("staleDevices").asLong(), startUps.size(), median, max));
        }
    }

    /**
     * The remote applications of a run with a remote cluster: what each received of the replicated messages, and
     * their publish-to-consume latency, which includes the replication. Nothing without them.
     */
    static void appendRemoteApplications(StringBuilder report, Path runDirectory, JsonNode workload,
                                         ObjectMapper mapper) throws IOException {
        Path remote = runDirectory.resolve(REMOTE_APPLICATIONS_DIRECTORY);
        List<JsonNode> consumers = new ArrayList<>();
        List<Path> histograms = new ArrayList<>();
        for (int application = 0; ; application++) {
            Path directory = remote.resolve(applicationName(workload, application));
            if (!Files.isRegularFile(directory.resolve("application-summary.json"))) {
                break;
            }
            consumers.add(mapper.readTree(directory.resolve("application-summary.json").toFile()));
            if (Files.isRegularFile(directory.resolve("application-latency.hdr"))) {
                histograms.add(directory.resolve("application-latency.hdr"));
            }
        }
        if (consumers.isEmpty()) {
            return;
        }
        appendCorrectness(report, "Remote applications", workload, consumers);
        report.append("\nThey consume the replicated messages in the remote cluster, so their latency includes the"
                + " replication.\n");
        if (!histograms.isEmpty()) {
            report.append("\n| Latency (ms) | Count | Min | p50 | p90 | p99 | p99.9 | Max |\n"
                    + "|---|---:|---:|---:|---:|---:|---:|---:|\n");
            for (Path histogram : histograms) {
                report.append(latencyRow(applicationOf(histogram) + " (publish to consume, remote)",
                        HdrHistogramRenderer.readMerged(List.of(histogram))));
            }
        }
        appendSlowMessages(report, "Slow messages of the remote applications", workload, consumers);
        List<String> links = new ArrayList<>();
        for (String name : REMOTE_FILES) {
            Path file = runDirectory.resolve(name);
            if (Files.isRegularFile(file)) {
                links.add(link(runDirectory, file));
            }
        }
        if (!links.isEmpty()) {
            report.append("\n<details><summary>The remote cluster's files</summary>\n\n");
            links.forEach(file -> report.append("- ").append(file).append('\n'));
            report.append("\n</details>\n");
        }
    }

    /** When the slowest application received its last measured message, or 0 when none recorded it. */
    private static long lastMeasuredReceipt(List<JsonNode> consumers) {
        return consumers.stream().mapToLong(consumer -> consumer.path("lastMeasurementMessageReceivedEpochMs")
                .asLong()).max().orElse(0);
    }

    /** With acknowledgmentBatch, when the slowest application committed its last measured batch, or 0 without it. */
    private static long lastMeasuredCommit(List<JsonNode> consumers) {
        return consumers.stream().mapToLong(consumer -> consumer.path("acknowledgmentBatch")
                .path("lastMeasuredCommitEpochMs").asLong()).max().orElse(0);
    }

    /**
     * With {@code applications.acknowledgmentBatch}: each application's batches, their sizes, their rate until the last
     * commit, and the latencies of the transactions. Nothing without it.
     */
    static void appendCommits(StringBuilder report, JsonNode workload, List<JsonNode> consumers,
                              long measurementStart) {
        JsonNode settings = workload.path("applications").path("acknowledgmentBatch");
        if (!settings.isObject()) {
            return;
        }
        boolean transactions = "transaction".equals(settings.path("mode").asText());
        report.append(String.format(Locale.ROOT, "%n## Committed batches%n%nEach pod acknowledged once after %s, or"
                        + " after those that it had %,d ms after the first, %s. The run fails"
                        + " unless the backlog of every subscription on every segment reaches 0 before the pods close."
                        + " An acknowledgment that was lost isn't visible when a later one covers its messages. The"
                        + " numbers are the measured messages', and the rates are until the last commit.%n%n"
                        + "| Application | Batches | Partial | Failed | Messages per batch, min / p10 / p50 / max |"
                        + " Batches/s | Messages/s | Create p50 / p99 | Commit p50 / p99 |"
                        + " Publish to commit p50 / p99 |%n"
                        + "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|%n",
                batchSize(settings), settings.path("maxMillis").asInt(1000), transactions
                        ? "in a transaction, and waited for its commit" : "without a transaction, which counts as"
                        + " committed when the client has taken the acknowledgment"));
        for (JsonNode consumer : consumers) {
            JsonNode batches = consumer.path("acknowledgmentBatch");
            JsonNode sizes = batches.path("batchMessages");
            double seconds = (batches.path("lastMeasuredCommitEpochMs").asLong() - measurementStart) / 1000.0;
            report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %,d | %,d / %,d / %,d / %,d | %s | %s | %s"
                            + " | %s | %s |%n", applicationName(workload, consumer.path("applicationIndex").asInt()),
                    batches.path("measuredBatches").asLong(), batches.path("measuredPartialBatches").asLong(),
                    batches.path("failedCommits").asLong(), sizes.path("min").asLong(), sizes.path("p10").asLong(),
                    sizes.path("p50").asLong(), sizes.path("max").asLong(),
                    rate(batches.path("measuredBatches").asLong(), seconds),
                    rate(batches.path("measuredMessages").asLong(), seconds), latencies(batches.path("createMillis")),
                    latencies(batches.path("commitMillis")), latencies(batches.path("publishToCommitMillis"))));
        }
    }

    /**
     * The brokers' metadata operations per second between the first and the last sample that were collected within the
     * time, so that neither has operations from outside it. A sample counts at the middle of its requests, since the
     * brokers answer at different times within them. Nothing without two samples.
     */
    static void appendMetadataOperations(StringBuilder report, Path runDirectory, long from, long to)
            throws IOException {
        Path file = runDirectory.resolve(METADATA_OPERATIONS_FILE);
        if (!Files.isRegularFile(file)) {
            return;
        }
        List<long[]> samples = Files.readAllLines(file).stream().skip(1)
                .map(line -> Stream.of(line.split(",")).mapToLong(Long::parseLong).toArray())
                .filter(sample -> sample.length == 7 && sample[0] >= from && sample[1] <= to).toList();
        if (samples.size() < 2) {
            return;
        }
        long[] first = samples.get(0);
        long[] last = samples.get(samples.size() - 1);
        double seconds = (last[0] + last[1] - first[0] - first[1]) / 2000.0;
        report.append(String.format(Locale.ROOT, "%nThe brokers made %s gets, %s puts and %s deletes per second in"
                        + " their metadata stores, the configuration metadata store included, and %s puts and %s"
                        + " deletes per second failed, over %.0f s of the measured time until the last commit. The"
                        + " brokers' metric doesn't count other operations, such as the range scan of each commit."
                        + " [The samples](%s)%n", rate(last[2] - first[2], seconds),
                rate(last[3] - first[3], seconds), rate(last[4] - first[4], seconds),
                rate(last[5] - first[5], seconds), rate(last[6] - first[6], seconds), seconds,
                METADATA_OPERATIONS_FILE));
    }

    private static String batchSize(JsonNode settings) {
        int messages = settings.path("messages").asInt();
        return messages == 1 ? "every message" : String.format(Locale.ROOT, "up to %,d messages", messages);
    }

    private static String rate(long count, double seconds) {
        return seconds > 0 ? String.format(Locale.ROOT, "%,.1f", count / seconds) : "–";
    }

    private static String latencies(JsonNode millis) {
        return millis.isObject() ? String.format(Locale.ROOT, "%,.1f / %,.1f ms", millis.path("p50").asDouble(),
                millis.path("p99").asDouble()) : "–";
    }

    private static void appendThroughput(StringBuilder report, JsonNode producer, List<JsonNode> consumers) {
        long measured = producer.path("measurementMessages").asLong();
        long start = producer.path("measurementStartEpochMs").asLong();
        long end = producer.path("measurementEndEpochMs").asLong();
        long lastReceived = consumers.isEmpty() ? end : lastMeasuredReceipt(consumers);
        report.append("\n## Throughput\n\n| Measure | Value |\n|---|---:|\n")
                .append(row("Gateways' throughput", String.format(Locale.ROOT, "%,.0f msg/s",
                        producer.path("messagesPerSecond").asDouble())))
                .append(row("Delivered throughput (until the slowest application received the last message)",
                        String.format(Locale.ROOT, "%,.0f msg/s", measured * 1000.0 / (lastReceived - start))))
                .append(row("Measurement", String.format(Locale.ROOT, "%,d messages in %.1f s", measured,
                        producer.path("measurementElapsedSeconds").asDouble())))
                .append(row("Applications still receiving after the gateways finished",
                        String.format(Locale.ROOT, "%.1f s", Math.max(0, lastReceived - end) / 1000.0)));
        if (consumers.stream().anyMatch(consumer -> consumer.path("joinEpochMs").asLong() > 0)) {
            report.append("\nSome applications joined after the measurement started, so the delivered throughput and"
                    + " the time the applications were still receiving are mostly those of the last one to finish;"
                    + " the Catch-up section has each one's.\n");
        }
    }

    /** A sampled backlog with the time between the moment that it is reported for and its sample. */
    private static String sampled(double backlog, double secondsAfter) {
        return String.format(Locale.ROOT, "%,.0f (%.1f s %s)", backlog, Math.abs(secondsAfter),
                secondsAfter < 0 ? "before" : "after");
    }

    /**
     * The applications that joined after the measurement started ({@code applications.joinSeconds}): when each
     * joined, its subscription's backlog then, from the sampled topic stats, how long it took to catch up, and its
     * catch-up rate.
     */
    static void appendCatchUp(StringBuilder report, JsonNode workload, List<JsonNode> consumers, Samples samples,
                              long measurementStart, long measurementEnd) {
        List<JsonNode> late = consumers.stream().filter(consumer -> consumer.path("joinEpochMs").asLong() > 0)
                .toList();
        if (late.isEmpty()) {
            return;
        }
        int caughtUpLatency = late.get(0).path("caughtUpLatencyMillis")
                .asInt(workload.path("applications").path("caughtUpLatencyMillis").asInt(1000));
        report.append("\n## Catch-up\n\nThe applications that joined after the measurement started. Each had its"
                        + " subscription from the start, so its backlog built up until it joined. An application has"
                        + " caught up when each of its topics, partitions or segments delivered a measured message"
                        + " within ")
                .append(String.format(Locale.ROOT, "%,d", caughtUpLatency))
                .append(" ms of its publishing; the time includes opening its pods. Its catch-up rate is the messages"
                        + " that it received until then, warmup included, per second since it joined; for an"
                        + " application that didn't catch up, it is the rate until its last message. The backlog is"
                        + " the sampled topic stats' last sample before the application joined, in entries, so that a"
                        + " batch counts once.");
        boolean skipped = late.stream().anyMatch(consumer -> consumer.path("skippedMessages").asLong() > 0);
        if (skipped) {
            report.append(" Skipped are the messages that the application didn't receive: its subscription was moved"
                    + " forward past them before it joined (`applications.skipMessages`), so its backlog when it"
                    + " joined may include them.");
        }
        report.append("\n\n| Application | Joined | Backlog when it joined |").append(skipped ? " Skipped |" : "")
                .append(" Caught up after | Catch-up rate | Received its last message after |\n|---|---:|---:|")
                .append(skipped ? "---:|" : "").append("---:|---:|---:|\n");
        for (JsonNode consumer : late) {
            String application = applicationName(workload, consumer.path("applicationIndex").asInt());
            long joined = consumer.path("joinEpochMs").asLong();
            long caughtUp = consumer.path("caughtUpEpochMs").asLong();
            long lastReceived = consumer.path("lastMeasurementMessageReceivedEpochMs").asLong();
            String backlog = "–";
            double[] backlogs = samples != null ? samples.backlog().get(application) : null;
            if (backlogs != null) {
                for (int round = samples.epochMillis().length - 1; round >= 0; round--) {
                    if (samples.epochMillis()[round] <= joined && !Double.isNaN(backlogs[round])) {
                        backlog = sampled(backlogs[round], (samples.epochMillis()[round] - joined) / 1000.0);
                        break;
                    }
                }
            }
            String caughtUpAfter;
            String rate;
            if (caughtUp > 0 && caughtUp >= joined) {
                caughtUpAfter = String.format(Locale.ROOT, "%.1f s", (caughtUp - joined) / 1000.0)
                        + (caughtUp > measurementEnd ? ", after the gateways finished" : "");
                rate = caughtUp > joined ? String.format(Locale.ROOT, "%,.0f msg/s",
                        consumer.path("messagesWhenCaughtUp").asLong() * 1000.0 / (caughtUp - joined)) : "–";
            } else {
                // With splits, the segments to catch up on aren't known. Older summaries don't have the field
                caughtUpAfter = consumer.path("tracksCatchUp").asBoolean(true) ? "not caught up" : "not tracked";
                int topics = consumer.path("catchUpTopics").asInt();
                if (topics > 1) {
                    caughtUpAfter += String.format(Locale.ROOT, " (%d of %d)", consumer.path("caughtUpTopics").asInt(),
                            topics);
                }
                rate = lastReceived > joined ? String.format(Locale.ROOT, "%,.0f msg/s until its last message",
                        consumer.path("uniqueMessages").asLong() * 1000.0 / (lastReceived - joined)) : "–";
            }
            report.append(String.format(Locale.ROOT, "| `%s` | %.1f s | %s |%s %s | %s | %s |%n", application,
                    (joined - measurementStart) / 1000.0, backlog, skipped ? String.format(Locale.ROOT, " %,d |",
                            consumer.path("skippedMessages").asLong()) : "", caughtUpAfter, rate,
                    lastReceived > joined ? String.format(Locale.ROOT, "%.1f s", (lastReceived - joined) / 1000.0)
                            : "–"));
        }
    }

    /**
     * With offloading ({@code offload}), the topics' ledgers and how many of them the brokers had offloaded when the
     * late applications joined and at the run's end, summed over the topics.
     */
    static void appendOffloadStatus(StringBuilder report, Path status, StorageRequests storageRequests)
            throws IOException {
        if (!Files.isRegularFile(status)) {
            return;
        }
        // phase -> ledgers, offloaded ledgers, offloaded bytes, entries
        Map<String, long[]> phases = new LinkedHashMap<>();
        Map<String, Integer> topics = new LinkedHashMap<>();
        List<String> lines = Files.readAllLines(status);
        for (String line : lines.subList(Math.min(1, lines.size()), lines.size())) {
            String[] fields = line.split(",");
            if (fields.length != 7) {
                continue;
            }
            long[] sums = phases.computeIfAbsent(fields[1], ignored -> new long[4]);
            for (int i = 0; i < 4; i++) {
                sums[i] += Long.parseLong(fields[3 + i]);
            }
            topics.merge(fields[1], 1, Integer::sum);
        }
        if (phases.isEmpty()) {
            return;
        }
        report.append("\n## Offloading\n\nThe topics' ledgers, from their internal stats, and how many the brokers had"
                + " offloaded to the tiered storage: when the late applications joined, and at the run's end. Their"
                + " sums over the topics; `" + OFFLOAD_STATUS_FILE + "` has each topic's.\n\n"
                + "| When | Topics | Ledgers | Offloaded ledgers | Offloaded | Entries |\n"
                + "|---|---:|---:|---:|---:|---:|\n");
        phases.forEach((phase, sums) -> report.append(String.format(Locale.ROOT, "| %s | %,d | %,d | %,d | %,.1f MB"
                        + " | %,d |%n", phase.equals("join") ? "The late applications joined"
                        : phase.equals("end") ? "The run's end" : phase, topics.get(phase), sums[0], sums[1],
                sums[2] / (1024.0 * 1024.0), sums[3])));
        if (storageRequests != null && !storageRequests.reads().isEmpty()) {
            report.append(String.format(Locale.ROOT, "%nThe storage served %,d reads of objects, %,.1f MB in ranged"
                    + " reads, from its request log (`offload.logRequests`)%s.%n", storageRequests.reads().size(),
                    storageRequests.rangeBytes(Long.MIN_VALUE, Long.MAX_VALUE) / (1024.0 * 1024.0),
                    storageRequests.cutShort() ? ", at least: the launcher cut the log short, so it has only the"
                            + " earlier requests" : ""));
        }
    }

    /**
     * The actions that prepared the late applications' join ({@code applications.skipMessages},
     * {@code applications.resetToMillis}, {@code applications.unloadBeforeJoin}) and how long each took, and with the
     * storage's request log, the reads of offloaded data during the resets.
     */
    static void appendJoinPreparation(StringBuilder report, Path preparation, StorageRequests storageRequests)
            throws IOException {
        if (!Files.isRegularFile(preparation)) {
            return;
        }
        List<String> lines = Files.readAllLines(preparation);
        List<String[]> actions = new ArrayList<>();
        for (String line : lines.subList(Math.min(1, lines.size()), lines.size())) {
            String[] fields = line.split(",", -1);
            if (fields.length == 7) {
                actions.add(fields);
            }
        }
        if (actions.isEmpty()) {
            return;
        }
        report.append("\n## Join preparation\n\nWhat the launcher did before the late applications joined, and how long"
                + " each took. A reset moves the subscription to the publish time this many milliseconds after the"
                + " measurement's start, which searches the topic's ledgers by timestamp.\n\n"
                + "| Action | Subscription | Topic | Argument | Took |\n|---|---|---|---:|---:|\n");
        long resetStart = Long.MAX_VALUE;
        long resetEnd = Long.MIN_VALUE;
        for (String[] action : actions) {
            report.append(String.format(Locale.ROOT, "| %s | %s | `%s` | %s | %,d ms |%n", action[2],
                    action[3].isEmpty() ? "–" : "`" + action[3] + "`", action[4],
                    action[2].equals("unload") ? "–" : String.format(Locale.ROOT, "%,d", Long.parseLong(action[5])),
                    Long.parseLong(action[6])));
            if (action[2].equals("reset")) {
                resetStart = Math.min(resetStart, Long.parseLong(action[0]));
                resetEnd = Math.max(resetEnd, Long.parseLong(action[1]));
            }
        }
        if (resetStart <= resetEnd && storageRequests != null && !storageRequests.reads().isEmpty()) {
            long reads = storageRequests.reads(resetStart, resetEnd);
            report.append(String.format(Locale.ROOT, "%nDuring the resets, the storage served %,d reads of objects,"
                    + " %,.1f MB in ranged reads.%n", reads,
                    storageRequests.rangeBytes(resetStart, resetEnd) / (1024.0 * 1024.0)));
        }
    }

    /**
     * The launcher's seeks to random publish times ({@code offload.seeks}): how long a reset by timestamp, and reading
     * the message at its position, took, and with the storage's request log the reads of offloaded data that they made.
     */
    static void appendSeeks(StringBuilder report, Path seeks, StorageRequests storageRequests) throws IOException {
        if (!Files.isRegularFile(seeks)) {
            return;
        }
        List<String> lines = Files.readAllLines(seeks);
        List<Long> resets = new ArrayList<>();
        List<Long> peeks = new ArrayList<>();
        long first = Long.MAX_VALUE;
        long last = Long.MIN_VALUE;
        for (String line : lines.subList(Math.min(1, lines.size()), lines.size())) {
            String[] fields = line.split(",", -1);
            if (fields.length != 8) {
                continue;
            }
            first = Math.min(first, Long.parseLong(fields[1]));
            last = Math.max(last, Long.parseLong(fields[2]));
            resets.add(Long.parseLong(fields[5]));
            long peek = Long.parseLong(fields[6]);
            if (peek >= 0) {
                peeks.add(peek);
            }
        }
        if (resets.isEmpty()) {
            return;
        }
        report.append(String.format(Locale.ROOT, "%n## Seeks%n%nThe launcher's %,d seeks to random publish times after"
                + " the workloads, in %.1f s: each a reset of a subscription by timestamp, which searches the topic's"
                + " ledgers, offloaded or not, by publish time%s. `%s` has each one.%n%n"
                + "| | Seeks | p50 | p90 | p99 | Max | Mean |%n|---|---:|---:|---:|---:|---:|---:|%n",
                resets.size(), (last - first) / 1000.0,
                peeks.isEmpty() ? "" : ", and a read of the message at the new position", SEEKS_FILE));
        appendLatencyRow(report, "Reset by timestamp", resets);
        if (!peeks.isEmpty()) {
            appendLatencyRow(report, "Read of the message", peeks);
        }
        if (storageRequests != null && !storageRequests.reads().isEmpty()) {
            long reads = storageRequests.reads(first, last);
            report.append(String.format(Locale.ROOT, "%nDuring the seeks, the storage served %,d reads of objects,"
                    + " %.2f per seek, %,.1f MB in ranged reads.%n", reads, (double) reads / resets.size(),
                    storageRequests.rangeBytes(first, last) / (1024.0 * 1024.0)));
        }
    }

    private static void appendLatencyRow(StringBuilder report, String name, List<Long> micros) {
        List<Long> sorted = new ArrayList<>(micros);
        sorted.sort(null);
        double mean = sorted.stream().mapToLong(Long::longValue).average().orElse(0);
        report.append(String.format(Locale.ROOT, "| %s | %,d | %s | %s | %s | %s | %s |%n", name, sorted.size(),
                microsAsMillis(percentile(sorted, 0.5)), microsAsMillis(percentile(sorted, 0.9)),
                microsAsMillis(percentile(sorted, 0.99)), microsAsMillis(sorted.get(sorted.size() - 1)),
                microsAsMillis(Math.round(mean))));
    }

    // The nearest-rank percentile of sorted values
    private static long percentile(List<Long> sorted, double quantile) {
        int rank = (int) Math.ceil(quantile * sorted.size());
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, rank - 1)));
    }

    private static String microsAsMillis(long micros) {
        return String.format(Locale.ROOT, "%,.1f ms", micros / 1000.0);
    }

    /**
     * The reads of objects that the offload storage served, from its request log: SeaweedFS's level 4 log, in UTC, with
     * an access line for each request and a line with the range of each ranged read. The lines of a request aren't
     * correlated, so the ranges' bytes are counted by their own times.
     *
     * @param reads the times of the reads of objects, in epoch milliseconds
     * @param ranges the times of the ranged reads, in epoch milliseconds, and their ranges' bytes
     * @param cutShort whether the launcher cut the log short, so that it has fewer requests than the storage served
     */
    record StorageRequests(List<Long> reads, List<long[]> ranges, boolean cutShort) {
        // I1013 11:22:55.724973 stats.go:42 "performance" GET "/pulsar/object" 206 4.378522ms
        private static final Pattern ACCESS = Pattern.compile("^I(\\d\\d)(\\d\\d)"
                + " (\\d\\d):(\\d\\d):(\\d\\d)\\.(\\d{3})\\d* +stats\\.go:\\d+\\]?"
                + " \"[^\"]*\" GET \"/[^/\"]+/[^\"]+\" (\\d+) ");
        // I1013 11:22:55.720111 s3api_object_handlers.go:981 streamFromVolumeServers: ..., isRange=true, ..., size=N
        private static final Pattern RANGE = Pattern.compile("^I(\\d\\d)(\\d\\d)"
                + " (\\d\\d):(\\d\\d):(\\d\\d)\\.(\\d{3})\\d* .*isRange=true, offset=\\d+, size=(\\d+)");

        /**
         * The requests of the log, or null without a log. Its times have no year: each takes the year that puts it
         * nearest {@code referenceEpochMs}, such as the measurement's start, so that a run across a new year counts
         * right.
         */
        static StorageRequests read(Path log, long referenceEpochMs) throws IOException {
            if (!Files.isRegularFile(log)) {
                return null;
            }
            long reference = referenceEpochMs > 0 ? referenceEpochMs : System.currentTimeMillis();
            List<Long> reads = new ArrayList<>();
            List<long[]> ranges = new ArrayList<>();
            boolean cutShort = false;
            try (Stream<String> lines = Files.lines(log)) {
                for (String line : (Iterable<String>) lines::iterator) {
                    if (line.equals(CUT_SHORT_LOG_LINE)) {
                        cutShort = true;
                        continue;
                    }
                    Matcher range = RANGE.matcher(line);
                    if (range.find()) {
                        ranges.add(new long[] {epochMs(range, reference), Long.parseLong(range.group(7))});
                        continue;
                    }
                    Matcher access = ACCESS.matcher(line);
                    if (access.find() && access.group(7).startsWith("2")) {
                        reads.add(epochMs(access, reference));
                    }
                }
            }
            return new StorageRequests(reads, ranges, cutShort);
        }

        // The month, day, time and milliseconds of the match, in the year nearest the reference
        private static long epochMs(Matcher match, long reference) {
            int referenceYear = Instant.ofEpochMilli(reference).atZone(ZoneOffset.UTC).getYear();
            long nearest = Long.MIN_VALUE;
            for (int year = referenceYear - 1; year <= referenceYear + 1; year++) {
                long epochMs;
                try {
                    epochMs = LocalDateTime.of(year, Integer.parseInt(match.group(1)),
                            Integer.parseInt(match.group(2)), Integer.parseInt(match.group(3)),
                            Integer.parseInt(match.group(4)), Integer.parseInt(match.group(5)))
                            .toInstant(ZoneOffset.UTC).toEpochMilli() + Integer.parseInt(match.group(6));
                } catch (DateTimeException e) {
                    // February 29 of a year that hasn't one
                    continue;
                }
                if (nearest == Long.MIN_VALUE || Math.abs(epochMs - reference) < Math.abs(nearest - reference)) {
                    nearest = epochMs;
                }
            }
            return nearest;
        }

        long reads(long fromEpochMs, long toEpochMs) {
            return reads.stream().filter(time -> time >= fromEpochMs && time <= toEpochMs).count();
        }

        long rangeBytes(long fromEpochMs, long toEpochMs) {
            return ranges.stream().filter(range -> range[0] >= fromEpochMs && range[0] <= toEpochMs)
                    .mapToLong(range -> range[1]).sum();
        }
    }

    /**
     * An application's name: its subscription, the workload's {@code applications.subscriptionPrefix} and its index,
     * such as {@code iot-application-0}, as the throughput and backlog charts name it. Each application consumes
     * through {@code applications.podsPerApplication} pods that record into one latency log.
     */
    public static String applicationName(JsonNode workload, int index) {
        String prefix = workload.path("applications").path("subscriptionPrefix").asText("");
        return (prefix.isEmpty() ? "application-" : prefix) + index;
    }

    /**
     * Where an application's outputs are: a directory named after the application in the applications' directory,
     * such as applications/iot-application-0/. The applications' container writes it, naming it after the
     * application's subscription, which is the same name.
     */
    public static Path applicationDirectory(Path runDirectory, JsonNode workload, int index) {
        return runDirectory.resolve(APPLICATIONS_DIRECTORY).resolve(applicationName(workload, index));
    }

    // The application a log belongs to, from the directory it is in
    private static String applicationOf(Path log) {
        return log.toAbsolutePath().getParent().getFileName().toString();
    }

    private static void appendLatency(StringBuilder report, Path runDirectory, Run run, List<Path> consumers,
                                      long measurementStart) throws IOException {
        Path publish = runDirectory.resolve("gateways/gateways-latency.hdr");
        if (!Files.isRegularFile(publish) || consumers.isEmpty()) {
            return;
        }
        report.append("\n## Latency\n\n| Latency (ms) | Count | Min | p50 | p90 | p99 | p99.9 | Max |\n"
                + "|---|---:|---:|---:|---:|---:|---:|---:|\n");
        Histogram published = HdrHistogramRenderer.readMerged(List.of(publish));
        report.append(latencyRow("Publish (send to acknowledgment)", published));
        // Each application consumes on its own, so its end-to-end latency is reported on its own: a distribution
        // merged across applications would describe none of them
        List<String> applications = new ArrayList<>();
        for (Path consumer : consumers) {
            String application = applicationOf(consumer);
            applications.add(application);
            report.append(latencyRow(application + " (publish to consume)",
                    HdrHistogramRenderer.readMerged(List.of(consumer))));
        }
        List<Path> charts = HdrHistogramRenderer.render(publish, consumers, applications,
                runDirectory.resolve(LATENCY_CHART), measurementStart, chartFooter(run.info(), run.finished()));
        report.append("\n![Latency by percentile](").append(charts.get(0).getFileName())
                .append(")\n\n![Maximum latency per interval](").append(charts.get(1).getFileName()).append(")\n");
        List<Path> logs = new ArrayList<>();
        logs.add(publish);
        logs.addAll(consumers);
        // Collapsed, as the files are for tools rather than for reading: the interval logs for HistogramLogAnalyzer,
        // and the percentile distributions (.hgrm) for HdrHistogram's plotter, plotFiles.html
        report.append("\n<details><summary>HDR histogram logs and percentile distributions</summary>\n\n");
        for (Path log : logs) {
            report.append("- ").append(link(runDirectory, log)).append(" · ")
                    .append(link(runDirectory, HdrHistogramRenderer.writePercentileDistribution(log))).append('\n');
        }
        report.append("\n</details>\n");
    }

    /**
     * With {@code topics.scalable.splits}: how long the splits and merges of each round took, and how long the
     * applications waited for the first message of the new segments.
     */
    static void appendSegmentSplits(StringBuilder report, Path runDirectory, JsonNode workload, ObjectMapper mapper,
                                    long measurementStart) throws IOException {
        Path file = runDirectory.resolve(SEGMENT_SPLITS_FILE);
        if (!Files.isRegularFile(file)) {
            return;
        }
        // Each application's first message from each segment
        Map<Integer, Map<String, Long>> received = new TreeMap<>();
        for (int application = 0; Files.isDirectory(applicationDirectory(runDirectory, workload, application));
                application++) {
            Path receipts = applicationDirectory(runDirectory, workload, application).resolve("segment-receipts.csv");
            if (!Files.isRegularFile(receipts)) {
                continue;
            }
            Map<String, Long> first = new HashMap<>();
            for (String line : Files.readAllLines(receipts).stream().skip(1).toList()) {
                // The topic, in quotes when it has a comma, and four numbers
                String[] fields = line.split(",(?=\\d+(,\\d+){0,3}$)");
                String topic = fields[0].startsWith("\"")
                        ? fields[0].substring(1, fields[0].length() - 1).replace("\"\"", "\"") : fields[0];
                first.put(topic + "," + fields[1], Long.parseLong(fields[3]));
            }
            received.put(application, first);
        }
        Map<String, List<JsonNode>> rounds = new LinkedHashMap<>();
        Set<String> requests = new HashSet<>();
        for (JsonNode change : mapper.readTree(file.toFile())) {
            boolean merge = change.path("children").size() == 1;
            // A merge is there twice, for each of its old segments
            if (requests.add(change.path("topic").asText() + change.path("children"))) {
                rounds.computeIfAbsent((merge ? "Merges" : "Splits") + ", round "
                        + change.path("round").asInt(1), key -> new ArrayList<>())
                        .add(change);
            }
        }
        report.append("\n## Splits and merges\n\nThe launcher asked for one split or merge after the other. A")
                .append(" request's time is until its answer. ([Every split")
                .append(" and merge](").append(SEGMENT_SPLITS_FILE).append("))\n\n| Change | Started at | Requests |")
                .append(" All answered after | Request, median | Longest |\n|---|---:|---:|---:|---:|---:|\n");
        StringBuilder firstMessages = new StringBuilder();
        rounds.forEach((name, changes) -> {
            List<Long> answers = new ArrayList<>();
            long end = 0;
            for (JsonNode change : changes) {
                long requested = change.path("requestedEpochMs").asLong();
                end = Math.max(end, change.path("completedEpochMs").asLong());
                answers.add(change.path("completedEpochMs").asLong() - requested);
            }
            long start = changes.get(0).path("requestedEpochMs").asLong();
            report.append(String.format(Locale.ROOT, "| %s | %.1f s | %,d | %.1f s | %s |%n", name,
                    (start - measurementStart) / 1000.0, changes.size(), (end - start) / 1000.0,
                    medianAndLongest(answers)));
            received.forEach((application, first) -> {
                List<Long> waits = new ArrayList<>();
                int segments = 0;
                for (JsonNode change : changes) {
                    for (JsonNode segment : change.path("children")) {
                        segments++;
                        Long epochMs = first.get(change.path("topic").asText() + "," + segment.asText());
                        if (epochMs != null) {
                            waits.add(epochMs - change.path("requestedEpochMs").asLong());
                        }
                    }
                }
                firstMessages.append(String.format(Locale.ROOT, "| %s | %d | %s | %,d of %,d |%n", name, application,
                        medianAndLongest(waits), segments - waits.size(), segments));
            });
        });
        if (!firstMessages.isEmpty()) {
            report.append("\nHow long each application waited for the first message of a new segment, from the request")
                    .append(" until it received a measured message from there that it hadn't received before. With")
                    .append(" stream consumers, that includes reading the old segment to its end, so an application")
                    .append(" with a backlog waits longer.\n\n")
                    .append("| Change | Application | First message, median | Longest | Without a message |\n")
                    .append("|---|---:|---:|---:|---:|\n").append(firstMessages);
        }
    }

    private static String medianAndLongest(List<Long> millis) {
        if (millis.isEmpty()) {
            return "– | –";
        }
        List<Long> sorted = millis.stream().sorted().toList();
        return String.format(Locale.ROOT, "%,d ms | %,d ms", percentile(sorted, 0.5), percentile(sorted, 1));
    }

    /** The scalable topics' epochs and segments before and after the workloads, as the launcher recorded them. */
    static void appendScalableTopics(StringBuilder report, Path runDirectory, ObjectMapper mapper)
            throws IOException {
        Path file = runDirectory.resolve(SCALABLE_TOPICS_FILE);
        if (!Files.isRegularFile(file)) {
            return;
        }
        JsonNode recorded = mapper.readTree(file.toFile());
        boolean complete = true;
        for (JsonNode topic : recorded.path("topics")) {
            complete &= topic.path("after").isObject();
        }
        report.append("\n## Scalable topics\n\nEach topic's layout epoch and segments, by ID, before the workloads")
                .append(" started and after they finished, with the broker's splits and merges ")
                .append(recorded.path("autoScale").asBoolean() ? "on" : "off")
                .append(recorded.path("changed").asBoolean() ? ". **The layout changed during the run.**"
                        : complete ? ". The layout didn't change during the run."
                        : ". Whether the layout changed is unknown, since it wasn't read after the run.");
        report.append(" [The recorded layouts](").append(SCALABLE_TOPICS_FILE)
                .append(") have the segments' names, which the sampled topic stats have too.\n\n")
                .append("| Topic | Epoch before | Segments before | Epoch after | Segments after |\n")
                .append("|---|---:|---|---:|---|\n");
        for (JsonNode topic : recorded.path("topics")) {
            report.append("| `").append(topic.path("topic").asText()).append("` | ")
                    .append(layoutColumns(topic.path("before"))).append(" | ")
                    .append(layoutColumns(topic.path("after"))).append(" |\n");
        }
        report.append("\nEach consumer's segments, by ID, when the gateways started. Consumers share a segment when")
                .append(" several have it: queue consumers have every segment, and stream consumers share one only")
                .append(" when it has several entry buckets.\n\n| Topic | Subscription | Consumer | Segments |\n")
                .append("|---|---|---|---|\n");
        for (JsonNode topic : recorded.path("topics")) {
            if (!topic.path("consumers").isObject()) {
                report.append("| `").append(topic.path("topic").asText()).append("` | not recorded | | |\n");
            }
            topic.path("consumers").properties().forEach(subscription -> subscription.getValue().properties()
                    .forEach(consumer -> {
                        List<String> ids = new ArrayList<>();
                        consumer.getValue().forEach(id -> ids.add(id.asText()));
                        report.append("| `").append(topic.path("topic").asText()).append("` | `")
                                .append(subscription.getKey()).append("` | `").append(consumer.getKey())
                                .append("` | ").append(ids.size()).append(" (").append(String.join(", ", ids))
                                .append(") |\n");
                    }));
        }
    }

    /**
     * How evenly the messages of each topic spread over its partitions or segments, from the counters that the
     * launcher read after the run.
     */
    static void appendMessagesPerPartition(StringBuilder report, Path runDirectory) throws IOException {
        Path file = runDirectory.resolve(MESSAGES_PER_PARTITION_FILE);
        if (!Files.isRegularFile(file)) {
            return;
        }
        Map<String, List<Long>> messages = new LinkedHashMap<>();
        for (String line : Files.readAllLines(file).stream().skip(1).toList()) {
            String[] fields = line.split(",", -1);
            messages.computeIfAbsent(fields[0], topic -> new ArrayList<>()).add(parseStat(fields[2]));
        }
        report.append("\n## Messages per partition\n\nThe messages, warmup included, that the gateways published to")
                .append(" each partition of a partitioned topic, or segment of a scalable one, from the brokers'")
                .append(" counters after the run ([all of them](").append(MESSAGES_PER_PARTITION_FILE)
                .append(")). A counter starts over when a broker loads the topic again, and a segment that was split")
                .append(" or merged has only the messages from before, and is missing, with its messages, once the")
                .append(" broker has deleted it.\n\n| Topic | Partitions or segments |")
                .append(" Messages | Minimum | Mean | Maximum | Maximum / mean |")
                .append("\n|---|---:|---:|---:|---:|---:|---:|\n");
        messages.forEach((topic, counts) -> {
            report.append("| `").append(topic).append("` | ").append(counts.size()).append(" | ");
            if (counts.contains(MISSING_STAT)) {
                long unknown = counts.stream().filter(count -> count == MISSING_STAT).count();
                report.append("unknown for ").append(unknown).append(" | | | | |\n");
                return;
            }
            LongSummaryStatistics stats = counts.stream().mapToLong(Long::longValue).summaryStatistics();
            report.append(String.format(Locale.ROOT, "%,d | %,d | %,.0f | %,d | %s |%n", stats.getSum(),
                    stats.getMin(), stats.getAverage(), stats.getMax(), stats.getSum() == 0 ? ""
                            : String.format(Locale.ROOT, "%.3f", stats.getMax() / stats.getAverage())));
        });
    }

    // A layout's epoch and segments, such as "2 | 3 active (1, 2, 3), 1 sealed (0); entry buckets per segment: 1"
    private static String layoutColumns(JsonNode layout) {
        if (!layout.isObject()) {
            return "not recorded | not recorded";
        }
        Map<String, List<String>> segments = new TreeMap<>();
        TreeSet<Integer> buckets = new TreeSet<>();
        for (JsonNode segment : layout.path("segments")) {
            buckets.add(segment.path("entryBuckets").asInt());
            segments.computeIfAbsent(segment.path("state").asText().toLowerCase(Locale.ROOT),
                    state -> new ArrayList<>()).add(segment.path("segmentId").asText());
        }
        return layout.path("epoch").asLong() + " | " + segments.entrySet().stream()
                .map(state -> state.getValue().size() + " " + state.getKey() + " ("
                        + String.join(", ", state.getValue()) + ")").collect(Collectors.joining(", "))
                + "; entry buckets per segment: " + (buckets.isEmpty() ? "unknown"
                : buckets.first().equals(buckets.last()) ? buckets.first() : buckets.first() + " to " + buckets.last());
    }

    // Where the topic stats come from, and what sampling the brokers' metrics took
    private static String sampling(Path runDirectory) throws IOException {
        Path file = runDirectory.resolve(TOPIC_STATS_SAMPLING_FILE);
        if (!Files.isRegularFile(file)) {
            // The sampler of the brokers' metrics writes the file at its end, which it may not have reached
            return Files.isRegularFile(runDirectory.resolve(SCALABLE_TOPICS_FILE)) ? "the brokers' Prometheus metrics"
                    : "the broker's topic stats once per second, or every topics / 100 seconds with"
                    + " more than 100 topics";
        }
        JsonNode sampling = new ObjectMapper().readTree(file.toFile());
        return String.format(Locale.ROOT, "the brokers' Prometheus metrics %d s after the previous sample (%d samples"
                        + " of %,d kB, which took %d ms on average and %d ms at most, %d failed requests)",
                sampling.path("intervalSeconds").asInt(), sampling.path("samples").asInt(),
                sampling.path("meanBytes").asLong() / 1000, sampling.path("meanMillis").asLong(),
                sampling.path("maxMillis").asLong(), sampling.path("failures").asInt());
    }

    private static void appendTopicStats(StringBuilder report, Path runDirectory, Samples samples,
                                         long measurementStart, long measurementEnd, List<Cooldown> cooldowns,
                                         String footer)
            throws IOException {
        int rounds = samples.epochMillis().length;
        if (rounds < 3) {
            return;
        }
        double[] seconds = new double[rounds];
        for (int round = 0; round < rounds; round++) {
            seconds[round] = (samples.epochMillis()[round] - measurementStart) / 1000.0;
        }
        double finished = (measurementEnd - measurementStart) / 1000.0;
        report.append("\n## Backlog and rates\n\nSampled from ").append(sampling(runDirectory))
                .append("; the rates are the deltas of its message counters"
                + " per second between samples, and a sampled maximum is not the exact peak between samples."
                + " The backlogs are in entries, as the broker counts them: a batch counts once, however many"
                + " messages it has. The rates are those of the whole seconds within the measurement (0 to ")
                .append(String.format(Locale.ROOT, "%.1f", finished))
                .append(" s), leaving out its first and last second, where the gateways start and finish. The")
                .append(" [sampled topic stats](").append(TOPIC_STATS_FILE).append(") are a CSV file.")
                .append(Files.isRegularFile(runDirectory.resolve(SCALABLE_TOPICS_FILE))
                        ? " A scalable topic's stats are those of its segments." : "")
                .append(" A sum that lacks a topic's stats is left out.")
                .append("\n\n")
                .append("| Measure | Median | Minimum |\n|---|---:|---:|\n")
                .append(rateRow("Published msg/s", samples.published(), seconds, finished))
                .append(rateRow("Dispatched msg/s, all subscriptions", samples.totalDispatched(), seconds, finished))
                .append("\n| Subscription | Sampled maximum backlog during the measurement | At |"
                        + " Backlog when the gateways finished (time of its sample) |\n|---|---:|---:|---:|\n");
        for (Map.Entry<String, double[]> entry : samples.backlog().entrySet()) {
            double[] backlog = entry.getValue();
            int atFinish = rounds - 1;
            for (int round = 0; round < rounds; round++) {
                if (seconds[round] >= finished) {
                    atFinish = round;
                    break;
                }
            }
            // The measurement ends with the first sample at or after the producers finished, the one reported
            // as the backlog when they finished, so the maximum is never below it.
            int peak = -1;
            for (int round = 0; round <= atFinish; round++) {
                if (seconds[round] >= 0 && !Double.isNaN(backlog[round])
                        && (peak < 0 || backlog[round] > backlog[peak])) {
                    peak = round;
                }
            }
            if (peak < 0) {
                continue;
            }
            report.append(String.format(Locale.ROOT, "| `%s` | %,.0f | %.0f s | %s |%n", entry.getKey(),
                    backlog[peak], seconds[peak], samples.removed(entry.getKey(), atFinish) ? "–"
                            : Double.isNaN(backlog[atFinish]) ? "unknown"
                            : sampled(backlog[atFinish], seconds[atFinish] - finished)));
        }
        ChartTimeline timeline = chartTimeline(samples.epochMillis(), measurementStart, cooldowns);
        List<TimeSeriesRenderer.Series> throughput = new ArrayList<>();
        // Dotted, so that the application lines it usually overlaps stay visible
        throughput.add(new TimeSeriesRenderer.Series("Gateways (published)", timeline.select(samples.published()),
                true));
        for (Map.Entry<String, double[]> entry : samples.dispatched().entrySet()) {
            // One line per subscription, named by it alone so that the legend fits
            throughput.add(new TimeSeriesRenderer.Series(samples.dispatched().size() == 1
                    ? "Applications (dispatched)" : entry.getKey(), timeline.select(entry.getValue())));
        }
        TimeSeriesRenderer.render(runDirectory.resolve(THROUGHPUT_CHART), "Throughput", "Messages per second",
                timeline.seconds(), throughput, finished, timeline.cut(), footer);
        List<TimeSeriesRenderer.Series> backlog = samples.backlog().entrySet().stream()
                .map(entry -> new TimeSeriesRenderer.Series(entry.getKey(), timeline.select(entry.getValue())))
                .toList();
        TimeSeriesRenderer.render(runDirectory.resolve(BACKLOG_CHART), "Backlog", "Entries in the backlog",
                timeline.seconds(), backlog, finished, timeline.cut(), footer);
        report.append("\n![Throughput over time](").append(THROUGHPUT_CHART).append(".svg)\n\n![Backlog over time](")
                .append(BACKLOG_CHART).append(".svg)\n");
        appendReplay(report, runDirectory, samples, seconds, finished, timeline, footer);
    }

    // The replay queues, of the subscriptions that had entries in replay during the measurement, such as the
    // Key_Shared entries held back for a consumer without permits and the entries of a closed consumer. The broker
    // counts the replay queue's positions, entries, so that a batch counts once
    private static void appendReplay(StringBuilder report, Path runDirectory, Samples samples, double[] seconds,
                                     double finished, ChartTimeline timeline, String footer) throws IOException {
        StringBuilder rows = new StringBuilder();
        List<TimeSeriesRenderer.Series> series = new ArrayList<>();
        for (Map.Entry<String, double[]> entry : samples.replay().entrySet()) {
            double[] window = new double[seconds.length];
            int count = 0;
            for (int round = 0; round < seconds.length; round++) {
                if (seconds[round] >= 0 && seconds[round] <= finished && !Double.isNaN(entry.getValue()[round])) {
                    window[count++] = entry.getValue()[round];
                }
            }
            double[] sorted = Arrays.copyOf(window, count);
            Arrays.sort(sorted);
            if (count == 0 || sorted[count - 1] == 0) {
                continue;
            }
            double mean = Arrays.stream(sorted).average().orElse(0);
            rows.append(String.format(Locale.ROOT, "| `%s` | %,.0f | %,.0f | %,.0f |%n", entry.getKey(), mean,
                    sorted[count / 2], sorted[count - 1]));
            series.add(new TimeSeriesRenderer.Series(entry.getKey(), timeline.select(entry.getValue())));
        }
        if (series.isEmpty()) {
            return;
        }
        TimeSeriesRenderer.render(runDirectory.resolve(REPLAY_CHART), "Replay queue", "Entries in replay",
                timeline.seconds(), series, finished, timeline.cut(), footer);
        report.append("\nThe entries in each subscription's replay queue, summed over its topics, sampled during the")
                .append(" measurement: the entries that the broker holds back to dispatch again, such as a closed")
                .append(" consumer's unacknowledged entries and, with Key_Shared, the entries of the keys whose")
                .append(" consumer has no permits. Like the backlog, it is in entries, as is the look-ahead limit")
                .append(" (`keySharedLookAheadMsgInReplayThresholdPerConsumer`).\n\n")
                .append("| Subscription | Mean | Median | Sampled maximum |\n")
                .append("|---|---:|---:|---:|\n").append(rows)
                .append("\n![Replay queue over time](").append(REPLAY_CHART).append(".svg)\n");
    }

    private static void appendHost(StringBuilder report, Path runDirectory, HostSamples samples, HostSummary host,
                                   List<Cooldown> cooldowns, long measurementStart, long measurementEnd,
                                   String footer)
            throws IOException {
        report.append("\n## Host\n\nThe host's CPU, sampled once per second from Linux's sysfs files. The")
                .append(" [sampled host stats](").append(HOST_STATS_FILE).append(") are a CSV file.\n\n");
        for (Cooldown cooldown : cooldowns != null ? cooldowns : List.<Cooldown>of()) {
            report.append(cooldown.reached()
                    ? String.format(Locale.ROOT, "%s, the launcher waited %.0f s for the CPU package to cool down"
                            + " from %.0f °C to %.0f °C.%n%n", cooldown.phase(), cooldown.waitedSeconds(),
                            cooldown.initialCelsius(), cooldown.targetCelsius())
                    : String.format(Locale.ROOT, "%s, the launcher waited %.0f s for the CPU package to cool down"
                            + " to %.0f °C, and went on at %.0f °C when the wait timed out.%n%n", cooldown.phase(),
                            cooldown.waitedSeconds(), cooldown.targetCelsius(), cooldown.finalCelsius()));
        }
        if (host.throttled()) {
            List<String> events = new ArrayList<>();
            if (host.coreThrottles() != HostSummary.UNKNOWN) {
                events.add(String.format(Locale.ROOT, "%,d core", host.coreThrottles()));
            }
            if (host.packageThrottles() != HostSummary.UNKNOWN) {
                events.add(String.format(Locale.ROOT, "%,d package", host.packageThrottles()));
            }
            report.append("**The CPU throttled during the measurement:** ").append(String.join(" and ", events))
                    .append(" thermal throttle events, so the host ran below its capacity for part of the run.\n\n");
        } else if (host.throttlingKnown()) {
            report.append("No thermal throttling during the measurement.\n\n");
        } else {
            report.append("The host doesn't report thermal throttle counters, so whether the CPU throttled during the"
                    + " measurement is unknown.\n\n");
        }
        report.append("| Measure | At the start | Mean | Minimum | Maximum |\n|---|---:|---:|---:|---:|\n")
                .append(hostRow("CPU package temperature (°C)", samples.packageCelsius()[0], host.packageCelsius(),
                        "%.0f"))
                .append(hostRow("Hottest core temperature (°C)", samples.coreCelsius()[0], host.coreCelsius(),
                        "%.0f"))
                .append(hostRow("Core frequency, mean over the cores (MHz)", samples.meanMegaHertz()[0],
                        host.meanMegaHertz(), "%,.0f"))
                .append(hostRow("Lowest core frequency (MHz)", samples.minMegaHertz()[0], host.minMegaHertz(),
                        "%,.0f"))
                .append(hostRow("Fastest fan (rpm)", samples.fanRpm()[0], host.fanRpm(), "%,.0f"));
        report.append("\nThe mean, minimum and maximum are those of the measurement; the start is the first sample,"
                + " taken when the cluster started.\n");
        int rounds = samples.epochMillis().length;
        if (rounds < 2) {
            return;
        }
        double[] seconds = new double[rounds];
        for (int round = 0; round < rounds; round++) {
            seconds[round] = (samples.epochMillis()[round] - measurementStart) / 1000.0;
        }
        double finished = (measurementEnd - measurementStart) / 1000.0;
        List<String> charts = new ArrayList<>();
        List<String> shown = new ArrayList<>();
        if (hasValues(samples.packageCelsius()) || hasValues(samples.coreCelsius())) {
            List<TimeSeriesRenderer.Series> temperatures = new ArrayList<>();
            if (hasValues(samples.packageCelsius())) {
                temperatures.add(new TimeSeriesRenderer.Series("CPU package", samples.packageCelsius()));
            }
            if (hasValues(samples.coreCelsius())) {
                temperatures.add(new TimeSeriesRenderer.Series("Hottest core", samples.coreCelsius(), true));
            }
            // The host charts keep the whole time axis: the cooling down is what they show
            TimeSeriesRenderer.render(runDirectory.resolve(TEMPERATURE_CHART), "CPU temperature", "°C", seconds,
                    temperatures, finished, footer);
            charts.add("![CPU temperature over time](" + TEMPERATURE_CHART + ".svg)");
            shown.add("temperature");
        }
        if (hasValues(samples.meanMegaHertz())) {
            TimeSeriesRenderer.render(runDirectory.resolve(FREQUENCY_CHART), "CPU frequency", "MHz", seconds,
                    List.of(new TimeSeriesRenderer.Series("Mean over the cores", samples.meanMegaHertz()),
                            new TimeSeriesRenderer.Series("Lowest core", samples.minMegaHertz(), true)),
                    finished, footer);
            charts.add("![CPU frequency over time](" + FREQUENCY_CHART + ".svg)");
            shown.add("frequency");
        }
        // Collapsed, since the table above summarizes them; without data for any chart, there's no section
        if (!charts.isEmpty()) {
            report.append("\n<details><summary>CPU ").append(String.join(" and ", shown))
                    .append(" over time</summary>\n\n").append(String.join("\n\n", charts))
                    .append("\n\n</details>\n");
        }
    }

    private static String hostRow(String label, double start, Stats stats, String format) {
        if (Double.isNaN(start) && Double.isNaN(stats.mean())) {
            return "";
        }
        return "| " + label + " | " + formatValue(start, format) + " | " + formatValue(stats.mean(), format) + " | "
                + formatValue(stats.min(), format) + " | " + formatValue(stats.max(), format) + " |\n";
    }

    private static String formatValue(double value, String format) {
        return Double.isNaN(value) ? "" : String.format(Locale.ROOT, format, value);
    }

    private static boolean hasValues(double[] values) {
        return Arrays.stream(values).anyMatch(value -> !Double.isNaN(value));
    }

    /** Reads {@code host-stats.csv}; an empty value is NaN. */
    static HostSamples readHostSamples(Path csv) throws IOException {
        List<String> lines = Files.readAllLines(csv);
        int rounds = lines.size() - 1;
        long[] epochMillis = new long[rounds];
        double[][] columns = new double[7][rounds];
        for (int round = 0; round < rounds; round++) {
            String[] fields = lines.get(round + 1).split(",", -1);
            epochMillis[round] = Long.parseLong(fields[0]);
            for (int column = 0; column < columns.length; column++) {
                String field = column + 1 < fields.length ? fields[column + 1] : "";
                columns[column][round] = field.isEmpty() ? Double.NaN : Double.parseDouble(field);
            }
        }
        return new HostSamples(epochMillis, columns[0], columns[1], columns[2], columns[3], columns[4], columns[5],
                columns[6]);
    }

    /**
     * Summarizes the samples within the measurement. The throttle events are the counters' growth from the last
     * sample before the measurement, or the first sample, to the last sample within it.
     */
    static HostSummary summarize(HostSamples samples, long measurementStart, long measurementEnd) {
        long[] epochs = samples.epochMillis();
        int first = -1;
        int last = -1;
        int before = 0;
        for (int round = 0; round < epochs.length; round++) {
            if (epochs[round] < measurementStart) {
                before = round;
            } else if (epochs[round] <= measurementEnd) {
                if (first < 0) {
                    first = round;
                }
                last = round;
            }
        }
        double startCelsius = epochs.length > 0 ? samples.packageCelsius()[0] : Double.NaN;
        if (first < 0) {
            Stats none = new Stats(Double.NaN, Double.NaN, Double.NaN);
            return new HostSummary(startCelsius, none, none, none, none, none, HostSummary.UNKNOWN,
                    HostSummary.UNKNOWN);
        }
        return new HostSummary(startCelsius, stats(samples.packageCelsius(), first, last),
                stats(samples.coreCelsius(), first, last), stats(samples.meanMegaHertz(), first, last),
                stats(samples.minMegaHertz(), first, last), stats(samples.fanRpm(), first, last),
                growth(samples.coreThrottles(), before, last), growth(samples.packageThrottles(), before, last));
    }

    private static Stats stats(double[] values, int first, int last) {
        double sum = 0;
        double min = Double.NaN;
        double max = Double.NaN;
        int count = 0;
        for (int round = first; round <= last; round++) {
            double value = values[round];
            if (!Double.isNaN(value)) {
                sum += value;
                min = Double.isNaN(min) ? value : Math.min(min, value);
                max = Double.isNaN(max) ? value : Math.max(max, value);
                count++;
            }
        }
        return new Stats(count > 0 ? sum / count : Double.NaN, min, max);
    }

    private static long growth(double[] counters, int from, int to) {
        if (Double.isNaN(counters[from]) || Double.isNaN(counters[to])) {
            return HostSummary.UNKNOWN;
        }
        return Math.max(0, (long) (counters[to] - counters[from]));
    }

    private static void appendProfiles(StringBuilder report, Path runDirectory, ObjectMapper mapper)
            throws IOException {
        List<Path> profileReports;
        try (Stream<Path> directories = Files.list(runDirectory)) {
            profileReports = directories.map(directory -> directory.resolve(ProfileReport.FILE_NAME))
                    .filter(Files::isRegularFile).sorted().toList();
        }
        if (profileReports.isEmpty()) {
            return;
        }
        report.append("\n## Profiles\n\njonoffcpu profiles each process, the broker or a Pulsar client, in two ways:"
                + " its off-CPU capture shows where threads waited while they weren't running on a CPU, and"
                + " async-profiler's samples show where they ran on the CPU and allocated memory. The jonoffcpu report"
                + " (off-CPU summary) ranks the methods where the threads blocked while they had work to do, such as on"
                + " a lock, a monitor or I/O, and the blocked time flame graph shows the code paths that lead to them."
                + " Each profile report links all of the profile's flame graphs, with async-profiler's also split by"
                + " thread and as heatmaps over time.\n\n| Profile | Reports | Blocked time | JFR recordings"
                + " |\n|---|---|---:|---|\n");
        for (Path profileReport : profileReports) {
            Path directory = profileReport.getParent();
            double blockedSeconds = 0;
            boolean offCpuCaptured = false;
            try (Stream<Path> slices = Files.list(directory)) {
                for (Path offCpu : slices.filter(path -> path.getFileName().toString()
                        .endsWith(OffCpuFlamegraphs.OUTPUT_SUFFIX)).toList()) {
                    Path json = offCpu.resolve(OffCpuFlamegraphs.NO_IDLE_SLICE + ".json");
                    if (Files.isRegularFile(json)) {
                        offCpuCaptured = true;
                        blockedSeconds += Long.parseLong(mapper.readTree(json.toFile()).path("totalNanos")
                                .asText("0")) / 1e9;
                    }
                }
            }
            String name = directory.getFileName().toString();
            report.append("| ").append(componentName(name)).append(" | ").append(reportLinks(name, directory))
                    .append(" | ")
                    // Without off-CPU capture, the profile has only its JFR views.
                    .append(offCpuCaptured ? String.format(Locale.ROOT, "%.1f s", blockedSeconds) : "not captured")
                    .append(" | ").append(recordingLinks(name, directory)).append(" |\n");
        }
    }

    /** The profiled component a profile directory belongs to: {@code broker-profile} is "Broker". */
    static String componentName(String directoryName) {
        if (!directoryName.endsWith("-profile") && !directoryName.equals("gateways")
                && !directoryName.equals(APPLICATIONS_DIRECTORY)) {
            return directoryName;
        }
        String name = directoryName.replaceFirst("-profile$", "").replace('-', ' ');
        return name.isEmpty() ? directoryName : Character.toUpperCase(name.charAt(0)) + name.substring(1);
    }

    /**
     * The links to a profile's reports, so that they are a click away from the run report: the jonoffcpu report
     * (off-CPU summary), in bold as the place to start, the profile report and the main flame graphs, of those that
     * the profile has.
     */
    static String reportLinks(String name, Path directory) throws IOException {
        List<String> digests = new ArrayList<>();
        List<String> links = new ArrayList<>();
        links.add("[profile report](" + name + "/" + ProfileReport.FILE_NAME + ")");
        List<Path> outputs;
        try (Stream<Path> files = Files.list(directory)) {
            outputs = files.filter(Files::isDirectory).sorted().toList();
        }
        // One of each for a profile with one recording, which is the usual case; numbered for more
        List<Path> offCpu = outputs.stream()
                .filter(path -> path.getFileName().toString().endsWith(OffCpuFlamegraphs.OUTPUT_SUFFIX)).toList();
        List<Path> flameGraphs = outputs.stream()
                .filter(path -> path.getFileName().toString().endsWith(JfrFlamegraphViews.OUTPUT_SUFFIX)).toList();
        for (int i = 0; i < offCpu.size(); i++) {
            String suffix = offCpu.size() > 1 ? " " + (i + 1) : "";
            addLink(digests, "jonoffcpu report (off-CPU summary)" + suffix, name, directory, offCpu.get(i),
                    OffCpuFlamegraphs.SUMMARY_FILE);
            addLink(links, "blocked time flame graph" + suffix, name, directory, offCpu.get(i),
                    OffCpuFlamegraphs.NO_IDLE_SLICE + ".html");
        }
        for (int i = 0; i < flameGraphs.size(); i++) {
            String suffix = flameGraphs.size() > 1 ? " " + (i + 1) : "";
            addLink(links, "CPU flame graph" + suffix, name, directory, flameGraphs.get(i), "cpu.html");
            addLink(links, "allocation flame graph" + suffix, name, directory, flameGraphs.get(i), "alloc.html");
        }
        List<String> all = new ArrayList<>();
        digests.forEach(digest -> all.add("**" + digest + "**"));
        all.addAll(links);
        return String.join(" · ", all);
    }

    // A link to a file of a profile's output directory, when the file exists
    private static void addLink(List<String> links, String text, String name, Path directory, Path output,
                                String file) {
        if (Files.isRegularFile(output.resolve(file))) {
            links.add("[" + text + "](" + name + "/" + directory.relativize(output).toString().replace('\\', '/')
                    + "/" + file + ")");
        }
    }

    // Direct downloads of a profile's recordings: each complete recording and its measurement cut, where kept
    private static String recordingLinks(String name, Path directory) throws IOException {
        List<Path> recordings;
        try (Stream<Path> files = Files.list(directory)) {
            recordings = files.filter(path -> path.getFileName().toString().endsWith(".jfr")).sorted().toList();
        }
        List<String> links = new ArrayList<>();
        for (Path recording : recordings) {
            String file = recording.getFileName().toString();
            String text = file.endsWith(MEASUREMENT_RECORDING_SUFFIX) ? "measurement period" : "complete";
            links.add("[" + text + "](" + name + "/" + file + ")");
        }
        return String.join(" · ", links);
    }

    /**
     * The count the producer reports, which a scenario limited by duration and rate has, rather than the configured
     * count, which such a scenario leaves at 0; the configured count for a producer summary without it.
     */
    private static long messageCount(JsonNode producer, String field, long configured) {
        return producer.has(field) ? producer.path(field).asLong() : configured;
    }

    /** Whether the gateways batch, with the batching delay when the scenario sets one. */
    static String batching(JsonNode producerSettings) {
        if (!producerSettings.path("batchingEnabled").asBoolean()) {
            return "off";
        }
        JsonNode delay = producerSettings.path("batchingMaxPublishDelayMillis");
        return delay.isNumber() ? "on, " + delay.asInt() + " ms delay" : "on";
    }

    /**
     * Reads {@code topic-stats.csv} into per-round published and dispatched rates and backlogs. The dispatched rates
     * and the backlogs are those of each subscription, summed over its topics: an application consumes all of its
     * topics through one subscription, and a line for each topic and subscription would make the charts and the
     * backlog table unreadable for many topics. {@code topic-stats.csv} keeps the values of each topic. A sum over
     * the topics is unknown, NaN, when a topic's value is empty or its row is missing, which the sampler couldn't read,
     * and a rate also when the previous round's is. A topic is expected in every round after its first, but for a
     * segment, which goes away for good once it's sealed and drained. A subscription is expected on its topics until
     * they are sampled without it for good, as after a reader closed.
     */
    static Samples readSamples(Path csv) throws IOException {
        // epoch -> topic -> in counter; epoch -> [topic, subscription] -> [backlog, out counter]
        TreeMap<Long, Map<String, Long>> inCounters = new TreeMap<>();
        TreeMap<Long, Map<List<String>, long[]>> subscriptions = new TreeMap<>();
        List<String> lines = Files.readAllLines(csv);
        // a file sampled before the replay column existed has none
        boolean hasReplay = !lines.isEmpty() && lines.get(0).split(",").length > 6;
        for (String line : lines.subList(1, lines.size())) {
            String[] fields = line.split(",", -1);
            long epoch = Long.parseLong(fields[0]);
            inCounters.computeIfAbsent(epoch, e -> new LinkedHashMap<>()).put(fields[1], parseStat(fields[4]));
            subscriptions.computeIfAbsent(epoch, e -> new HashMap<>())
                    .put(List.of(fields[1], fields[2]), new long[] {parseStat(fields[3]),
                            parseStat(fields[5]), fields.length > 6 ? parseStat(fields[6]) : 0});
        }
        long[] epochs = inCounters.keySet().stream().mapToLong(Long::longValue).toArray();
        int rounds = epochs.length;
        double[] published = nanArray(rounds);
        Map<String, double[]> dispatched = new TreeMap<>();
        Map<String, double[]> backlog = new TreeMap<>();
        Map<String, double[]> replay = new TreeMap<>();
        Map<String, Integer> firstRounds = new HashMap<>();
        Map<String, Integer> lastRounds = new HashMap<>();
        // The last round of each topic, and of each subscription on a topic
        Map<String, Integer> lastTopicRounds = new HashMap<>();
        Map<List<String>, Integer> lastKeyRounds = new HashMap<>();
        for (int round = 0; round < rounds; round++) {
            for (List<String> key : subscriptions.get(epochs[round]).keySet()) {
                lastTopicRounds.put(key.get(0), round);
                lastKeyRounds.put(key, round);
            }
        }
        // What the previous round had to have, and has: a sum without one of them would be partial
        Set<String> previousTopics = Set.of();
        Set<List<String>> previousKeys = Set.of();
        for (int round = 0; round < rounds; round++) {
            Map<String, Long> currentIn = inCounters.get(epochs[round]);
            Map<List<String>, long[]> current = subscriptions.get(epochs[round]);
            int currentRound = round;
            Set<String> topics = new HashSet<>(previousTopics);
            topics.addAll(currentIn.keySet());
            topics.removeIf(topic -> topic.startsWith(SEGMENT_DOMAIN) && lastTopicRounds.get(topic) < currentRound);
            Set<List<String>> keys = new HashSet<>(previousKeys);
            keys.addAll(current.keySet());
            keys.removeIf(key -> lastKeyRounds.get(key) < currentRound
                    && (!topics.contains(key.get(0)) || currentIn.containsKey(key.get(0))));
            Map<String, Double> backlogs = new HashMap<>();
            Map<String, Double> replays = new HashMap<>();
            for (List<String> key : keys) {
                String subscription = key.get(1);
                long[] values = current.get(key);
                backlogs.merge(subscription, values != null ? statOrNaN(values[0]) : Double.NaN, Double::sum);
                if (hasReplay) {
                    replays.merge(subscription, values != null ? statOrNaN(values[2]) : Double.NaN, Double::sum);
                }
                dispatched.computeIfAbsent(subscription, k -> nanArray(rounds));
                firstRounds.putIfAbsent(subscription, round);
                lastRounds.put(subscription, round);
            }
            backlogs.forEach((subscription, sum) ->
                    backlog.computeIfAbsent(subscription, k -> nanArray(rounds))[currentRound] = sum);
            replays.forEach((subscription, sum) ->
                    replay.computeIfAbsent(subscription, k -> nanArray(rounds))[currentRound] = sum);
            if (round > 0) {
                double elapsed = (epochs[round] - epochs[round - 1]) / 1000.0;
                Map<String, Long> previousIn = inCounters.get(epochs[round - 1]);
                Map<List<String>, long[]> previous = subscriptions.get(epochs[round - 1]);
                // What only one of the two rounds has makes the rate unknown too: the messages of a topic or a
                // subscription that went away since the previous round are missing from this one
                Set<String> rateTopics = new HashSet<>(previousTopics);
                rateTopics.addAll(topics);
                double messages = 0;
                for (String topic : rateTopics) {
                    messages += delta(previousIn.get(topic), currentIn.get(topic));
                }
                published[round] = messages / elapsed;
                Set<List<String>> rateKeys = new HashSet<>(previousKeys);
                rateKeys.addAll(keys);
                Map<String, Double> dispatches = new HashMap<>();
                for (List<String> key : rateKeys) {
                    long[] before = previous.get(key);
                    long[] after = current.get(key);
                    dispatches.merge(key.get(1),
                            delta(before != null ? before[1] : null, after != null ? after[1] : null), Double::sum);
                }
                dispatches.forEach((subscription, sum) ->
                        dispatched.get(subscription)[currentRound] = sum / elapsed);
            }
            previousTopics = topics;
            previousKeys = keys;
        }
        return new Samples(epochs, published, dispatched, backlog, replay, firstRounds, lastRounds);
    }

    /**
     * The messages that a counter counted between two rounds. Unknown, NaN, when either round lacks it, or when it
     * restarted, for example after the topic was reloaded, which the other topics' messages would hide in a sum.
     */
    private static double delta(Long before, Long after) {
        return before == null || after == null || before == MISSING_STAT || after == MISSING_STAT || after < before
                ? Double.NaN : after - before;
    }

    // An empty column is a value that the sampler couldn't read, which mustn't pass for 0
    private static long parseStat(String field) {
        return field.isEmpty() ? MISSING_STAT : Long.parseLong(field);
    }

    private static double statOrNaN(long stat) {
        return stat == MISSING_STAT ? Double.NaN : stat;
    }

    private static double[] nanArray(int length) {
        double[] values = new double[length];
        Arrays.fill(values, Double.NaN);
        return values;
    }

    private static String rateRow(String label, double[] rates, double[] seconds, double finished) {
        double[] window = new double[rates.length];
        int count = 0;
        for (int round = 1; round < rates.length; round++) {
            // The interval since the previous sample lies within the measurement without its first and last
            // second, where the producers ramp up and finish their last messages.
            if (seconds[round - 1] >= 1 && seconds[round] <= finished - 1 && !Double.isNaN(rates[round])) {
                window[count++] = rates[round];
            }
        }
        if (count == 0) {
            return "| " + label + " | | |\n";
        }
        double[] sorted = Arrays.copyOf(window, count);
        Arrays.sort(sorted);
        return String.format(Locale.ROOT, "| %s | %,.0f | %,.0f |%n", label, sorted[count / 2], sorted[0]);
    }

    private static String latencyRow(String label, Histogram histogram) {
        return String.format(Locale.ROOT, "| %s | %,d | %s | %s | %s | %s | %s | %s |%n", label,
                histogram.getTotalCount(), millis(histogram.getMinValue()), millis(histogram.getValueAtPercentile(50)),
                millis(histogram.getValueAtPercentile(90)), millis(histogram.getValueAtPercentile(99)),
                millis(histogram.getValueAtPercentile(99.9)), millis(histogram.getMaxValue()));
    }

    // The workload records latencies in microseconds.
    private static String millis(long micros) {
        return String.format(Locale.ROOT, "%,.1f", micros / 1000.0);
    }

    private static String row(String name, String value) {
        return "| " + name + " | " + value + " |\n";
    }
}
