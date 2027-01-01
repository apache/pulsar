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
package org.apache.pulsar.tests.performance.launcher;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedWriter;
import java.io.IOException;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.tests.performance.report.RunReport;

/**
 * Samples the topics' stats from the brokers' Prometheus metrics into {@code topic-stats.csv}, with the columns and
 * the meaning that {@link TopicStatsSampler} gives them, so that the run report draws the same charts. It samples the
 * partitions of partitioned topics and the segments of scalable ones in the same way, for scenarios that compare them.
 *
 * <p>A sample is one request per broker, whatever the number of topics, whose metrics the broker generates for it, so
 * they're as fresh as the admin API's stats, which lack a segment's message counters. The sampler records what the
 * requests took, in {@code topic-stats-sampling.json}, for judging their cost.
 *
 * <p>It also samples the brokers' operations on their metadata stores, the configuration metadata store included, into
 * {@code metadata-operations.csv}.
 *
 * <p>What a round couldn't read stays empty in its row: a topic that no broker has loaded, or whose broker didn't
 * answer, has an unknown backlog, not an empty one. When the brokers may split and merge the segments, each round also
 * reads the layouts. A round in which a topic's layout changed since the last one, or couldn't be read, has nothing of
 * the topic, since the metrics may lack some of its segments. A failed sample is reported; sampling never fails the
 * run.
 *
 * <p>With more than {@value #MAX_LAYOUTS_PER_ROUND} topics, reading all the layouts would load the brokers and delay
 * the rounds. Then a round reads only so many, of the topics whose segments in the metrics aren't those that are known.
 * So it notices a new segment when a broker has loaded it, and a removed one when none has it any more.
 */
final class MetricsStatsSampler implements AutoCloseable {
    /** Reads the names of a topic's partitions or segments. */
    interface Names {
        List<String> read(String topic) throws Exception;
    }

    /** What the sampling took, for the run report. */
    record Sampling(int intervalSeconds, int samples, int failures, long meanMillis, long maxMillis, long meanBytes) {
    }

    static final int MAX_LAYOUTS_PER_ROUND = 64;
    private static final long CLOSE_TIMEOUT_MILLIS = 10_000;

    private final HttpClient http = BrokerMetrics.httpClient();
    private final List<String> brokerHttpUrls;
    private final int intervalSeconds;
    // Null when the topics' partitions or segments don't change
    private final Names currentNames;
    // Each topic's partitions or segments, as the latest round that could read them found them
    private final Map<String, List<String>> names;
    // The topics whose latest names couldn't be read
    private final Set<String> unknown = new LinkedHashSet<>();
    // The round in which each topic's layout was last read
    private final Map<String, Integer> lastRead = new HashMap<>();
    private int round;
    private final List<String> subscriptions;
    private final Path runDirectory;
    private final long closeTimeoutMillis;
    // A round writes its rows and counts itself while it holds this object's lock. Closing takes the lock too, so it
    // interrupts no write, and no round writes after it
    private final BufferedWriter writer;
    private final BufferedWriter metadataWriter;
    private final ScheduledExecutorService executor;
    private int samples;
    private int failures;
    private long totalMillis;
    private long maxMillis;
    private long totalBytes;
    private volatile TopicStatsSampler.Backlog latestBacklog;

    /**
     * @param names each topic's partitions or segments
     * @param currentNames reads them anew in each round; null when they don't change
     */
    MetricsStatsSampler(List<String> brokerHttpUrls, int intervalSeconds, Map<String, List<String>> names,
                        Names currentNames, List<String> subscriptions, Path runDirectory) throws IOException {
        this(brokerHttpUrls, intervalSeconds, names, currentNames, subscriptions, runDirectory,
                CLOSE_TIMEOUT_MILLIS);
    }

    MetricsStatsSampler(List<String> brokerHttpUrls, int intervalSeconds, Map<String, List<String>> names,
                        Names currentNames, List<String> subscriptions, Path runDirectory, long closeTimeoutMillis)
            throws IOException {
        this.brokerHttpUrls = brokerHttpUrls;
        this.intervalSeconds = intervalSeconds;
        this.names = new LinkedHashMap<>(names);
        this.currentNames = currentNames;
        this.subscriptions = subscriptions;
        this.runDirectory = runDirectory;
        this.closeTimeoutMillis = closeTimeoutMillis;
        writer = Files.newBufferedWriter(runDirectory.resolve(TopicStatsSampler.FILE_NAME));
        writer.write(TopicStatsSampler.HEADER);
        writer.newLine();
        metadataWriter = Files.newBufferedWriter(runDirectory.resolve(RunReport.METADATA_OPERATIONS_FILE));
        metadataWriter.write(RunReport.METADATA_OPERATIONS_HEADER);
        metadataWriter.newLine();
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "metrics-stats-sampler");
            thread.setDaemon(true);
            return thread;
        });
    }

    void start() {
        // Fixed delay on one thread: a slow request delays the next sample instead of piling up requests
        executor.scheduleWithFixedDelay(this::sample, 0, intervalSeconds, TimeUnit.SECONDS);
    }

    private void sample() {
        try {
            BrokerMetrics metrics = new BrokerMetrics();
            long startedEpochMs = System.currentTimeMillis();
            long started = System.nanoTime();
            boolean everyBroker = true;
            for (String url : brokerHttpUrls) {
                try {
                    metrics.read(http, url);
                } catch (IOException | RuntimeException e) {
                    everyBroker = false;
                    failed("metrics of " + url, e);
                }
            }
            long millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            long endedEpochMs = System.currentTimeMillis();
            // After the metrics, so that a change before or while they were read shows
            Set<String> changed = currentNames != null ? readNames(metrics) : Set.of();
            // Closing the sampler interrupts a request, whose missing stats say nothing about the topics
            synchronized (this) {
                if (!executor.isShutdown()) {
                    samples++;
                    totalMillis += millis;
                    maxMillis = Math.max(maxMillis, millis);
                    totalBytes += metrics.bytes();
                    write(metrics, changed);
                    // Without a broker, the sum of the counters would fall
                    if (everyBroker) {
                        writeMetadataOperations(metrics, startedEpochMs, endedEpochMs);
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // An exception would end the sampling
            failed("topic stats", e);
        }
    }

    // The topics whose partitions or segments aren't those of the latest round, or aren't known
    Set<String> readNames(BrokerMetrics metrics) throws InterruptedException {
        Set<String> changed = new LinkedHashSet<>();
        Map<String, Set<String>> unlisted = new LinkedHashMap<>();
        Collection<String> toRead = List.copyOf(names.keySet());
        if (names.size() > MAX_LAYOUTS_PER_ROUND) {
            unlisted = unlistedSegments(metrics);
            // The round has nothing of them, whether it gets to them or not
            unknown.addAll(unlisted.keySet());
            changed.addAll(unknown);
            toRead = layoutsToRead(metrics);
        }
        round++;
        for (String topic : toRead) {
            lastRead.put(topic, round);
            try {
                List<String> current = currentNames.read(topic);
                // After a failed read, the round before may have missed a change
                if (unknown.remove(topic) || !current.equals(names.get(topic))) {
                    changed.add(topic);
                    names.put(topic, current);
                }
                if (!current.containsAll(unlisted.getOrDefault(topic, Set.of()))) {
                    // The broker that answered has an older layout
                    unknown.add(topic);
                }
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                changed.add(topic);
                unknown.add(topic);
                failed("layout of " + topic, e);
            }
        }
        return changed;
    }

    // The segments in the metrics that the topics' known layouts don't have, by their topics
    private Map<String, Set<String>> unlistedSegments(BrokerMetrics metrics) {
        Map<String, Set<String>> unlisted = new LinkedHashMap<>();
        Set<String> known = new HashSet<>();
        names.values().forEach(known::addAll);
        for (String name : metrics.topics()) {
            if (name.startsWith("segment://") && !known.contains(name)) {
                String topic = SegmentTopicName.getParentTopicName(TopicName.get(name)).toString();
                if (names.containsKey(topic)) {
                    unlisted.computeIfAbsent(topic, ignored -> new HashSet<>()).add(name);
                }
            }
        }
        return unlisted;
    }

    // The unknown layouts and those with a segment that the metrics lack, which may have been removed. The ones that
    // were read the longest time ago come first, so that none waits behind others that fail in each round
    private List<String> layoutsToRead(BrokerMetrics metrics) {
        return names.entrySet().stream()
                .filter(topic -> unknown.contains(topic.getKey()) || !metrics.topics().containsAll(topic.getValue()))
                .map(Map.Entry::getKey)
                .sorted(Comparator.<String>comparingInt(topic -> lastRead.getOrDefault(topic, 0))
                        .thenComparing(topic -> !unknown.contains(topic)))
                .limit(MAX_LAYOUTS_PER_ROUND).toList();
    }

    /** Writes a round's rows, all with the time of its end; those of the {@code changed} topics have no stats. */
    void write(BrokerMetrics metrics, Set<String> changed) throws IOException {
        long epochMs = System.currentTimeMillis();
        Map<String, Long> backlogs = new LinkedHashMap<>();
        boolean complete = true;
        BrokerMetrics none = new BrokerMetrics();
        for (Map.Entry<String, List<String>> topic : names.entrySet()) {
            BrokerMetrics known = changed.contains(topic.getKey()) ? none : metrics;
            for (String name : topic.getValue()) {
                for (String subscription : subscriptions) {
                    writer.write(epochMs + "," + known.row(name, subscription));
                    writer.newLine();
                    Long backlog = known.backlog(name, subscription);
                    if (backlog != null) {
                        backlogs.merge(subscription, backlog, Long::sum);
                    } else {
                        complete = false;
                    }
                }
            }
        }
        writer.flush();
        if (complete) {
            latestBacklog = new TopicStatsSampler.Backlog(epochMs,
                    backlogs.values().stream().mapToLong(Long::longValue).sum(),
                    backlogs.values().stream().mapToLong(Long::longValue).max().orElse(0), -1,
                    TimeUnit.SECONDS.toMillis(intervalSeconds));
        }
    }

    /** Writes a sample with the times when its first request started and its last one ended. */
    void writeMetadataOperations(BrokerMetrics metrics, long startedEpochMs, long endedEpochMs) throws IOException {
        String operations = metrics.metadataOperations();
        if (operations != null) {
            metadataWriter.write(startedEpochMs + "," + endedEpochMs + "," + operations);
            metadataWriter.newLine();
            metadataWriter.flush();
        }
    }

    // Failures are worth a line each at first, and then one in sixty
    private synchronized void failed(String what, Exception failure) {
        if (!executor.isShutdown() && (++failures <= 3 || failures % 60 == 0)) {
            System.out.println("Sampling the " + what + " failed (" + failures + " failures so far): " + failure);
        }
    }

    /** The backlog of the latest round that sampled everything, or null before there is one. */
    TopicStatsSampler.Backlog latestBacklog() {
        return latestBacklog;
    }

    /**
     * Writes the messages published to each partition or segment into {@code messages-per-partition.csv}, from the
     * brokers' metrics after the run. A topic that no broker has loaded any more has an empty count.
     */
    static void writeMessagesPerPartition(List<String> brokerHttpUrls, Map<String, List<String>> names,
                                          Path runDirectory) throws IOException, InterruptedException {
        BrokerMetrics metrics = new BrokerMetrics();
        HttpClient http = BrokerMetrics.httpClient();
        for (String url : brokerHttpUrls) {
            metrics.read(http, url);
        }
        List<String> lines = new ArrayList<>(List.of(RunReport.MESSAGES_PER_PARTITION_HEADER));
        names.forEach((topic, partitions) -> partitions.forEach(partition -> {
            Long messages = metrics.messagesIn(partition);
            lines.add(topic + "," + partition + "," + (messages != null ? messages : ""));
        }));
        Files.write(runDirectory.resolve(RunReport.MESSAGES_PER_PARTITION_FILE), lines);
    }

    /**
     * Stops sampling, before the report is written, which shows what the sampling took. A round that doesn't end in
     * time, or an interrupt, doesn't keep the files from being completed.
     */
    @Override
    public void close() throws IOException {
        synchronized (this) {
            executor.shutdownNow();
        }
        boolean interrupted = false;
        try {
            executor.awaitTermination(closeTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            interrupted = true;
        }
        try {
            writeSummary();
        } finally {
            // Only now, so that it can't disturb the writes
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private synchronized void writeSummary() throws IOException {
        // Closes both, also when one fails
        try (writer; metadataWriter) {
            writer.flush();
        } finally {
            new ObjectMapper().writerWithDefaultPrettyPrinter().writeValue(
                    runDirectory.resolve(RunReport.TOPIC_STATS_SAMPLING_FILE).toFile(),
                    new Sampling(intervalSeconds, samples, failures, totalMillis / Math.max(1, samples), maxMillis,
                            totalBytes / Math.max(1, samples)));
        }
    }
}
