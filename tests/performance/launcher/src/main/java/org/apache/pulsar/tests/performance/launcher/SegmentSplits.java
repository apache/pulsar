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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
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
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.apache.pulsar.tests.performance.tools.MeasurementStartMarker;
import org.apache.pulsar.tests.performance.tools.PodsOpenMarker;

/**
 * Splits segments of the scalable topics at the times that {@code topics.scalable.splits} sets, one after the other,
 * merges the new ones again when it says so, and records each change in {@code segment-splits.json}. One that fails
 * fails the run.
 */
final class SegmentSplits implements AutoCloseable {
    static final String FILE_NAME = "segment-splits.json";
    /** What each application received from each segment, which the applications write. */
    static final String RECEIPTS_FILE = "segment-receipts.csv";
    /** The segments of the messages that each application received more than one stored copy of. */
    static final String REPUBLISHED_FILE = "republished-segments.csv";
    // The measurement may wait for the host to cool down. The launcher closes this when the run ends without it
    private static final long MEASUREMENT_WAIT_SECONDS = TimeUnit.DAYS.toSeconds(1);
    private static final long LAYOUT_TIMEOUT_SECONDS = 30;
    // How late a round may start
    private static final long LATE_MILLIS = 1_000;
    private static final long SMALL_BACKLOG_MILLIS = 1_000;
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    /**
     * A segment that was sealed: by a split into two new segments, or by a merge with another one into a single new
     * one. A merge has two of these, with the same new segment.
     *
     * @param requestedEpochMs when the launcher sent the request
     * @param completedEpochMs when it had the answer, with which the new segments are in the topic's layout
     * @param round the round of the split, or of the split whose new segments the merge takes, from 1
     */
    record Split(String topic, long segmentId, List<Long> children, long requestedEpochMs, long completedEpochMs,
                 int round) {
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
                requirePodsOpen(coordinationDirectory, runId, round, settings.roundSeconds(round));
                List<Split> ofRound = splitRound(round,
                        measurementStart + TimeUnit.SECONDS.toMillis(settings.roundSeconds(round)));
                if (settings.mergeAfterSeconds() != null) {
                    long mergeSeconds = settings.roundSeconds(round) + settings.mergeAfterSeconds();
                    long dueEpochMs = measurementStart + TimeUnit.SECONDS.toMillis(mergeSeconds);
                    Thread.sleep(Math.max(0, dueEpochMs - System.currentTimeMillis()));
                    requirePodsOpen(coordinationDirectory, runId, round, mergeSeconds);
                    mergeRound(round, ofRound, dueEpochMs);
                }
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
     * Fails when an application that joins before the round's splits or merges hasn't opened all of its pods: opening
     * them takes longer with a backlog, and the round would then measure that too.
     */
    private void requirePodsOpen(Path coordinationDirectory, String runId, int round, long seconds) {
        for (int application = 0; application < scenario.applicationCount(); application++) {
            int joinSeconds = scenario.joinSeconds(application);
            if (joinSeconds > 0 && joinSeconds < seconds
                    && !PodsOpenMarker.isMarked(coordinationDirectory, runId, application)) {
                throw new IllegalStateException("Round " + (round + 1) + " of topics.scalable.splits would start"
                        + " before " + scenario.subscriptionName(application) + " has opened its pods, which it began "
                        + joinSeconds + " s after the measurement started. Set a later startSeconds");
            }
        }
    }

    /** Splits the segments of a round in every topic, and returns the splits. The first one fails when it is late. */
    private List<Split> splitRound(int round, long dueEpochMs) throws Exception {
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
                if (splits.size() == before) {
                    requireOnTime("Round " + (round + 1), requested - dueEpochMs);
                }
                admin.scalableTopics().splitSegment(topic, segmentId);
                long completed = System.currentTimeMillis();
                List<Long> children = awaitSealed(topic, List.of(segmentId), 2);
                segments.remove(segmentId);
                segments.addAll(children);
                splits.add(new Split(topic, segmentId, children, requested, completed, round + 1));
                // After each, so that a failure leaves those before it
                MAPPER.writeValue(file.toFile(), splits);
            }
        }
        status.accept(String.format(Locale.ROOT, "Split %d segment(s) in %.1f s, round %d of %d",
                splits.size() - before, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) / 1000.0,
                round + 1, scenario.splits().rounds()));
        return List.copyOf(splits.subList(before, splits.size()));
    }

    /** Merges the two new segments of each of the round's splits. The first merge fails when it is late. */
    private void mergeRound(int round, List<Split> ofRound, long dueEpochMs) throws Exception {
        long started = System.currentTimeMillis();
        int before = splits.size();
        for (Split split : ofRound) {
            long first = split.children().get(0);
            long second = split.children().get(1);
            long requested = System.currentTimeMillis();
            if (splits.size() == before) {
                requireOnTime("The merges of round " + (round + 1), requested - dueEpochMs);
            }
            admin.scalableTopics().mergeSegments(split.topic(), first, second);
            long completed = System.currentTimeMillis();
            List<Long> merged = awaitSealed(split.topic(), List.of(first, second), 1);
            TreeSet<Long> segments = active.get(split.topic());
            split.children().forEach(segments::remove);
            segments.addAll(merged);
            split.children().forEach(segmentId ->
                    splits.add(new Split(split.topic(), segmentId, merged, requested, completed, round + 1)));
            MAPPER.writeValue(file.toFile(), splits);
        }
        status.accept(String.format(Locale.ROOT, "Merged %d pair(s) of segments in %.1f s, round %d of %d",
                ofRound.size(), (System.currentTimeMillis() - started) / 1000.0, round + 1,
                scenario.splits().rounds()));
    }

    private static void requireOnTime(String what, long lateMillis) {
        if (lateMillis > LATE_MILLIS) {
            throw new IllegalStateException(what + " of topics.scalable.splits would start " + lateMillis
                    + " ms late");
        }
    }

    /**
     * Waits until the segments are sealed, each with the same new ones, and returns the new ones. The broker that
     * answers may have the layout from before the change for a moment.
     */
    private List<Long> awaitSealed(String topic, List<Long> segmentIds, int newSegments) throws Exception {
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
            SegmentInfo parent = layout.get(segmentIds.get(0));
            List<Long> children = parent != null ? parent.getChildIds() : null;
            if (children != null && children.size() == newSegments && Set.copyOf(children).size() == newSegments
                    && segmentIds.stream().map(layout::get).allMatch(segment -> segment != null
                    && "SEALED".equals(segment.getState()) && children.equals(segment.getChildIds()))
                    && children.stream().map(layout::get).allMatch(child -> child != null
                    && Set.copyOf(child.getParentIds()).equals(Set.copyOf(segmentIds)))) {
                return List.copyOf(children);
            }
            if (System.nanoTime() - deadline > 0) {
                throw new IllegalStateException("After the split or merge, " + segmentIds + " of " + topic
                        + " aren't sealed with " + newSegments + " new segment(s): "
                        + segmentIds.stream().map(layout::get).toList());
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
                throw new IllegalStateException("Segment " + split.segmentId() + " of " + split.topic() + " was sealed "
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
     * Warns when a late application had little or no backlog in the old segment when it was split: it received the last
     * message within {@link #SMALL_BACKLOG_MILLIS} of the change, until which messages still go to the old segment. The
     * receipts are in milliseconds, so it doesn't notice an overlap within one. A device's messages out of order fail
     * the run in any case.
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
                                + " ms before the last one of segment " + split.segmentId() + ", from which it"
                                + " comes");
                    }
                }
                long lastMillis = parent.lastEpochMs() - split.completedEpochMs();
                if (scenario.joinSeconds(application) > 0 && lastMillis < SMALL_BACKLOG_MILLIS) {
                    status.accept("WARNING: " + name + " received the last message of segment " + split.segmentId()
                            + " of " + split.topic() + " " + Math.abs(lastMillis) + " ms "
                            + (lastMillis < 0 ? "before" : "after") + " the launcher had the answer to its split or"
                            + " merge, so it had little or no backlog there");
                }
            }
        }
    }

    /**
     * Tells how often the applications received a further copy of a message stored more than once, and fails when the
     * splits and merges don't explain one. The broker deduplicates within a segment, so a message in flight at a
     * change can be stored in the old segment and again in a new one that comes from it. A copy in the segment of an
     * earlier one, or in a segment of which neither comes from the other, has no such reason.
     */
    static void verifyRepublished(List<Split> splits, IotScenario scenario, Path applicationsDirectory,
                                  Consumer<String> status) throws IOException {
        Map<String, Set<Long>> parents = new HashMap<>();
        splits.forEach(split -> split.children().forEach(child ->
                parents.computeIfAbsent(key(split.topic(), child), ignored -> new TreeSet<>())
                        .add(split.segmentId())));
        long explained = 0;
        long unexplained = 0;
        String example = null;
        for (int application = 0; application < scenario.applicationCount(); application++) {
            String name = scenario.subscriptionName(application);
            List<String> lines = Files.readAllLines(applicationsDirectory.resolve(name).resolve(REPUBLISHED_FILE));
            for (String line : lines.subList(1, lines.size())) {
                int comma = line.lastIndexOf(',');
                long copies = Long.parseLong(line.substring(comma + 1));
                // A topic's name may have spaces too
                List<TopicName> segments = Arrays.stream(unquote(line.substring(0, comma)).split(" (?=segment://)"))
                        .map(TopicName::get).toList();
                TopicName last = segments.get(segments.size() - 1);
                if (segments.subList(0, segments.size() - 1).stream().allMatch(earlier ->
                        comesFrom(parents, last, earlier) || comesFrom(parents, earlier, last))) {
                    explained += copies;
                } else {
                    unexplained += copies;
                    example = name + " received copies of a message from " + segments;
                }
            }
        }
        status.accept(String.format(Locale.ROOT, "The applications received %,d further copies of messages stored"
                + " more than once that a split or merge explains, and %,d others", explained, unexplained));
        if (unexplained > 0) {
            throw new IllegalStateException("The applications received " + unexplained + " further copies of messages"
                    + " that were stored more than once, in segments that no split or merge explains: " + example);
        }
    }

    // Whether the segment comes from the ancestor, over any number of splits and merges
    private static boolean comesFrom(Map<String, Set<Long>> parents, TopicName segment, TopicName ancestor) {
        String topic = SegmentTopicName.getParentTopicName(segment).toString();
        if (!topic.equals(SegmentTopicName.getParentTopicName(ancestor).toString())) {
            return false;
        }
        Set<Long> ancestors = new TreeSet<>();
        Deque<Long> next = new ArrayDeque<>(List.of(SegmentTopicName.getSegmentId(segment)));
        while (!next.isEmpty()) {
            for (long parent : parents.getOrDefault(key(topic, next.remove()), Set.of())) {
                if (ancestors.add(parent)) {
                    next.add(parent);
                }
            }
        }
        return ancestors.contains(SegmentTopicName.getSegmentId(ancestor));
    }

    private static Receipts require(Map<String, Receipts> receipts, String application, String topic, long segment) {
        Receipts found = receipts.get(key(topic, segment));
        if (found == null) {
            throw new IllegalStateException(application + " received no measured message of segment " + segment
                    + " of " + topic + ", which was split or merged, or comes from that");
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
