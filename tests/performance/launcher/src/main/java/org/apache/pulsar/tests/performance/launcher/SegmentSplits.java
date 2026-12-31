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
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.SegmentInfo;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.apache.pulsar.tests.performance.tools.MeasurementStartMarker;
import org.apache.pulsar.tests.performance.tools.PodsOpenMarker;

/**
 * Splits segments of the scalable topics at the times that {@code topics.scalable.splits} sets, one after the other,
 * and records each split in {@code segment-splits.json}. A split that fails fails the run.
 */
final class SegmentSplits implements AutoCloseable {
    static final String FILE_NAME = "segment-splits.json";
    /** What each application received from each segment, which the applications write. */
    static final String RECEIPTS_FILE = "segment-receipts.csv";
    // The measurement may wait for the host to cool down. The launcher closes this when the run ends without it
    private static final long MEASUREMENT_WAIT_SECONDS = TimeUnit.DAYS.toSeconds(1);
    private static final long LAYOUT_TIMEOUT_SECONDS = 30;
    // How late a round may start
    private static final long LATE_MILLIS = 1_000;
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    /**
     * A split.
     *
     * @param requestedEpochMs when the launcher sent the request
     * @param completedEpochMs when it had the answer, with which the new segments are in the topic's layout
     */
    record Split(String topic, long segmentId, List<Long> children, long requestedEpochMs, long completedEpochMs) {
    }

    private final PulsarAdmin admin;
    private final IotScenario scenario;
    private final Path file;
    private final Consumer<String> status;
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    private final List<Split> splits = new ArrayList<>();
    // Each topic's active segments, by the splits made: a broker may answer with an older layout for a moment
    private final Map<String, TreeSet<Long>> active = new HashMap<>();
    private volatile boolean closing;
    // Every split, once the last one is recorded
    private final CompletableFuture<List<Split>> made = new CompletableFuture<>();
    private Thread thread;

    SegmentSplits(PulsarAdmin admin, IotScenario scenario, Path runDirectory, Consumer<String> status) {
        this.admin = admin;
        this.scenario = scenario;
        this.file = runDirectory.resolve(FILE_NAME);
        this.status = status;
    }

    /** Starts to wait for the measurement in the background, and then for the time of each round. */
    static SegmentSplits start(String adminUrl, String adminToken, IotScenario scenario, Path runDirectory,
                               Path coordinationDirectory, String runId, Consumer<String> status)
            throws IOException {
        SegmentSplits started = new SegmentSplits(JwtSettings.adminBuilder(adminUrl, adminToken)
                .connectionTimeout(10, TimeUnit.SECONDS).readTimeout(1, TimeUnit.MINUTES).build(), scenario,
                runDirectory, status);
        started.thread = new Thread(() -> started.run(coordinationDirectory, runId, MEASUREMENT_WAIT_SECONDS),
                "segment-splits");
        started.thread.setDaemon(true);
        started.thread.start();
        return started;
    }

    void run(Path coordinationDirectory, String runId, long timeoutSeconds) {
        IotScenario.Splits settings = scenario.splits();
        try {
            long measurementStart;
            try {
                measurementStart = MeasurementStartMarker.await(coordinationDirectory, runId,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds));
            } catch (TimeoutException e) {
                // The workloads fail the run at their own timeout
                return;
            }
            for (int round = 0; round < settings.rounds(); round++) {
                long waitMillis = measurementStart + TimeUnit.SECONDS.toMillis(settings.roundSeconds(round))
                        - System.currentTimeMillis();
                if (waitMillis > 0) {
                    Thread.sleep(waitMillis);
                }
                requirePodsOpen(coordinationDirectory, runId, round);
                splitRound(round, measurementStart + TimeUnit.SECONDS.toMillis(settings.roundSeconds(round)));
            }
            made.complete(List.copyOf(splits));
        } catch (Exception e) {
            if (!closing) {
                failure.completeExceptionally(e);
            }
            made.completeExceptionally(e);
        }
    }

    /**
     * Fails when an application that joins before the round hasn't opened all of its pods: opening them takes longer
     * with a backlog, and the round would then measure that too.
     */
    private void requirePodsOpen(Path coordinationDirectory, String runId, int round) {
        for (int application = 0; application < scenario.applicationCount(); application++) {
            int joinSeconds = scenario.joinSeconds(application);
            if (joinSeconds > 0 && joinSeconds < scenario.splits().roundSeconds(round)
                    && !PodsOpenMarker.isMarked(coordinationDirectory, runId, application)) {
                throw new IllegalStateException("Round " + (round + 1) + " of topics.scalable.splits would start"
                        + " before " + scenario.subscriptionName(application) + " has opened its pods, which it began "
                        + joinSeconds + " s after the measurement started. Set a later startSeconds");
            }
        }
    }

    /** Splits the segments of a round in every topic. Its first split fails when it is late. */
    private void splitRound(int round, long dueEpochMs) throws Exception {
        long started = System.nanoTime();
        int before = splits.size();
        for (String topic : scenario.topicNames()) {
            TreeSet<Long> segments = active.get(topic);
            if (segments == null) {
                segments = admin.scalableTopics().getMetadata(topic).getSegments().entrySet().stream()
                        .filter(segment -> "ACTIVE".equals(segment.getValue().getState())).map(Map.Entry::getKey)
                        .collect(Collectors.toCollection(TreeSet::new));
                active.put(topic, segments);
            }
            for (long segmentId : segments.stream().limit(scenario.splits().segments(segments.size())).toList()) {
                long requested = System.currentTimeMillis();
                if (splits.size() == before && requested - dueEpochMs > LATE_MILLIS) {
                    throw new IllegalStateException("Round " + (round + 1) + " of topics.scalable.splits would start "
                            + (requested - dueEpochMs) + " ms late");
                }
                admin.scalableTopics().splitSegment(topic, segmentId);
                long completed = System.currentTimeMillis();
                List<Long> children = awaitChildren(topic, segmentId);
                segments.remove(segmentId);
                segments.addAll(children);
                splits.add(new Split(topic, segmentId, children, requested, completed));
                // After each, so that a failure leaves those before it
                MAPPER.writeValue(file.toFile(), splits);
            }
        }
        status.accept(String.format(Locale.ROOT, "Split %d segment(s) in %.1f s, round %d of %d",
                splits.size() - before, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) / 1000.0,
                round + 1, scenario.splits().rounds()));
    }

    // The broker that answers may have the layout from before the split for a moment
    private List<Long> awaitChildren(String topic, long segmentId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(LAYOUT_TIMEOUT_SECONDS);
        while (true) {
            Map<Long, SegmentInfo> layout;
            try {
                layout = admin.scalableTopics().getMetadata(topic).getSegments();
            } catch (PulsarAdminException e) {
                if (System.nanoTime() - deadline > 0) {
                    throw e;
                }
                Thread.sleep(100);
                continue;
            }
            SegmentInfo parent = layout.get(segmentId);
            if (parent != null && "SEALED".equals(parent.getState()) && parent.getChildIds() != null
                    && parent.getChildIds().size() == 2 && Set.copyOf(parent.getChildIds()).size() == 2
                    && parent.getChildIds().stream().allMatch(child ->
                    layout.get(child) != null && layout.get(child).getParentIds().equals(List.of(segmentId)))) {
                return List.copyOf(parent.getChildIds());
            }
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("After the split, segment " + segmentId + " of " + topic
                        + " isn't sealed with two new ones: " + parent);
            }
            Thread.sleep(100);
        }
    }

    /** The IDs of the segments that the splits sealed and created in the topic, once every split is made. */
    Set<Long> awaitSegments(String topic, long timeoutNanos) throws Exception {
        Set<Long> segments = new TreeSet<>();
        for (Split split : made.get(timeoutNanos, TimeUnit.NANOSECONDS)) {
            if (split.topic().equals(topic)) {
                segments.add(split.segmentId());
                segments.addAll(split.children());
            }
        }
        return segments;
    }

    /**
     * Fails unless every round was done when the measurement ended, and returns the splits. The last one may still be
     * recorded when the workloads finish, for which it waits.
     */
    List<Split> requireDone(long measurementEndEpochMs, long waitMillis) throws InterruptedException {
        List<Split> done;
        try {
            done = made.get(waitMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new IllegalStateException("The workloads finished before every split of topics.scalable.splits");
        } catch (ExecutionException e) {
            throw new IllegalStateException("A split of topics.scalable.splits failed", e.getCause());
        }
        for (Split split : done) {
            if (split.completedEpochMs() > measurementEndEpochMs) {
                throw new IllegalStateException("Segment " + split.segmentId() + " of " + split.topic() + " was split "
                        + (split.completedEpochMs() - measurementEndEpochMs) + " ms after the measurement's end");
            }
        }
        return done;
    }

    private record Receipts(long firstEpochMs, long lastEpochMs) {
    }

    /**
     * Fails when a stream application received a message of a new segment before the last one of the segment that was
     * split, which the broker has to prevent, or no measured message of one of them, which leaves nothing to measure.
     * Warns when a late application had read the old segment before its split. The receipts are in milliseconds, so
     * it doesn't notice an overlap within one. A device's messages out of order fail the run in any case.
     */
    static void verifyReceipts(List<Split> splits, IotScenario scenario, Path applicationsDirectory,
                               Consumer<String> status) throws IOException {
        if (!scenario.streamConsumers()) {
            return;
        }
        for (int application = 0; application < scenario.applicationCount(); application++) {
            String name = scenario.subscriptionName(application);
            Map<String, Receipts> receipts = new HashMap<>();
            List<String> lines = Files.readAllLines(applicationsDirectory.resolve(name).resolve(RECEIPTS_FILE));
            for (String line : lines.subList(1, lines.size())) {
                // The topic and four numbers
                String[] fields = line.split(",(?=\\d+(,\\d+){0,3}$)");
                receipts.put(key(unquote(fields[0]), Long.parseLong(fields[1])),
                        new Receipts(Long.parseLong(fields[3]), Long.parseLong(fields[4])));
            }
            for (Split split : splits) {
                Receipts parent = require(receipts, name, split.topic(), split.segmentId());
                for (long child : split.children()) {
                    Receipts first = require(receipts, name, split.topic(), child);
                    if (first.firstEpochMs() < parent.lastEpochMs()) {
                        throw new IllegalStateException(name + " received a message of segment " + child + " of "
                                + split.topic() + " " + (parent.lastEpochMs() - first.firstEpochMs())
                                + " ms before the last one of segment " + split.segmentId() + ", from which it was"
                                + " split");
                    }
                }
                if (scenario.joinSeconds(application) > 0 && parent.lastEpochMs() < split.requestedEpochMs()) {
                    status.accept("WARNING: " + name + " had read segment " + split.segmentId() + " of "
                            + split.topic() + " before its split, so it had no backlog there");
                }
            }
        }
    }

    private static Receipts require(Map<String, Receipts> receipts, String application, String topic, long segment) {
        Receipts found = receipts.get(key(topic, segment));
        if (found == null) {
            throw new IllegalStateException(application + " received no measured message of segment " + segment
                    + " of " + topic + ", which was split or comes from a split");
        }
        return found;
    }

    private static String unquote(String field) {
        return field.startsWith("\"") ? field.substring(1, field.length() - 1).replace("\"\"", "\"") : field;
    }

    private static String key(String topic, long segment) {
        return topic + " " + segment;
    }

    /** Completes exceptionally when a split fails. */
    CompletableFuture<Void> failure() {
        return failure;
    }

    @Override
    public void close() throws InterruptedException {
        closing = true;
        try {
            if (thread != null) {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(10));
            }
        } finally {
            admin.close();
        }
    }
}
