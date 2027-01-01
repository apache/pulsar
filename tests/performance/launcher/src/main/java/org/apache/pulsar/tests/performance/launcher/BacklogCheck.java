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

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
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
import java.util.stream.IntStream;
import org.apache.pulsar.client.admin.GetStatsOptions;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.tests.performance.tools.BacklogCheckMarkers;
import org.apache.pulsar.tests.performance.tools.IotScenario;

/**
 * With {@code applications.acknowledgmentBatch} or {@code applications.drainCheckSeconds}, checks that the brokers have
 * applied the applications' acknowledgments: once every message is committed, or received, and while the consumers are
 * still open, the backlog of every subscription on every segment, partition or topic has to reach 0. It asks for the
 * stats of each segment and partition, since those of a whole topic leave out one whose stats are missing. No message
 * is published any more, so a segment without a backlog keeps none. With {@code drainCheckSeconds}, a subscription
 * whose consumers share a segment must have no unacknowledged message either, which the brokers count separately.
 *
 * <p>It can't see an acknowledgment that was lost when a later cumulative one covers its messages. The backlog is what
 * the brokers report, from what they hold in memory: a backlog of 0 doesn't prove that the acknowledgments are stored.
 */
final class BacklogCheck implements AutoCloseable {
    private static final long POLL_INTERVAL_MILLIS = 200;
    // With the precise backlog, which the stats of a segment don't offer
    private static final GetStatsOptions STATS_OPTIONS = GetStatsOptions.builder().getPreciseBacklog(true)
            .excludePublishers(true).excludeConsumers(true).build();

    /** A segment of a scalable topic, or a partition or topic that isn't scalable, without a segment ID. */
    private record Segment(String topic, Long segmentId) {
        String describe() {
            return segmentId != null ? topic + " segment " + segmentId : topic;
        }
    }

    /** A subscription's state on a segment. */
    private record Subscription(String type, long backlog, long unackedMessages) {
        // The broker counts the unacknowledged messages apart from the backlog, for these types
        boolean countsUnacked() {
            return "Shared".equals(type) || "Key_Shared".equals(type);
        }
    }

    private final SegmentSplits splits;
    private final PulsarAdmin admin;
    private final IotScenario scenario;
    private final Consumer<String> status;
    // Completed exceptionally when the check fails, which fails the run at once
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    // Set by close(), whose interrupt ends a check in progress without it having failed
    private volatile boolean closing;
    private volatile boolean passed;
    private Thread thread;

    BacklogCheck(PulsarAdmin admin, IotScenario scenario, Consumer<String> status) {
        this(admin, scenario, status, null);
    }

    /** With the launcher's splits, whose new segments the check has to include; null without them. */
    BacklogCheck(PulsarAdmin admin, IotScenario scenario, Consumer<String> status, SegmentSplits splits) {
        this.splits = splits;
        this.admin = admin;
        this.scenario = scenario;
        this.status = status;
    }

    /** Starts the check in the background, which waits until the applications have committed every message. */
    static BacklogCheck start(String adminUrl, String adminToken, IotScenario scenario, Path coordinationDirectory,
                              String runId, long timeoutSeconds, SegmentSplits splits, Consumer<String> status)
            throws IOException {
        BacklogCheck check = new BacklogCheck(JwtSettings.adminBuilder(adminUrl, adminToken)
                .connectionTimeout(5, TimeUnit.SECONDS).readTimeout(10, TimeUnit.SECONDS).build(), scenario, status,
                splits);
        check.thread = new Thread(() -> check.run(coordinationDirectory, runId, timeoutSeconds), "backlog-check");
        check.thread.setDaemon(true);
        check.thread.start();
        return check;
    }

    void run(Path coordinationDirectory, String runId, long timeoutSeconds) {
        try {
            try {
                BacklogCheckMarkers.awaitCommitted(coordinationDirectory, runId,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds));
            } catch (TimeoutException e) {
                // The applications fail the run at their own timeout, with what they received
                return;
            }
            awaitDrained(TimeUnit.SECONDS.toMillis(scenario.backlogCheckSeconds()));
            passed = true;
            BacklogCheckMarkers.markDrained(coordinationDirectory, runId);
        } catch (Exception e) {
            if (!closing) {
                failure.completeExceptionally(e);
            }
        }
    }

    /** Fails unless the check has passed: applications that ended without it don't make a run valid. */
    void requirePassed() {
        if (!passed) {
            throw new IllegalStateException("The applications finished, but their subscriptions weren't checked for a"
                    + " backlog");
        }
    }

    /**
     * Waits until no segment has a backlog, and fails after the timeout with the segments that have one. No request
     * starts after the timeout, and one in progress then isn't waited for.
     */
    void awaitDrained(long timeoutMillis) throws Exception {
        long started = System.nanoTime();
        long deadline = started + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        List<String> subscriptions = IntStream.range(0, scenario.applicationCount())
                .mapToObj(scenario::subscriptionName).toList();
        // With the latest answer
        Map<Segment, String> remaining = new LinkedHashMap<>();
        if (scenario.scalable()) {
            for (String topic : scenario.topicNames()) {
                segments(topic, deadline, timeoutMillis)
                        .forEach(segmentId -> remaining.put(new Segment(topic, segmentId), "not asked"));
            }
        } else {
            scenario.statsTopicNames().forEach(topic -> remaining.put(new Segment(topic, null), "not asked"));
        }
        if (remaining.isEmpty()) {
            throw new IllegalStateException("The topics have no segments to check for a backlog");
        }
        int segments = remaining.size();
        // The subscriptions' types on the segments, which tell whether consumers share a segment
        TreeSet<String> types = new TreeSet<>();
        while (true) {
            for (Segment segment : List.copyOf(remaining.keySet())) {
                String backlog = null;
                boolean answered = false;
                if (deadline - System.nanoTime() > 0) {
                    try {
                        backlog = backlog(segment, subscriptions, types, deadline);
                        answered = true;
                    } catch (TimeoutException e) {
                        remaining.put(segment, "no answer in time, before it: " + remaining.get(segment));
                    }
                }
                if (!answered) {
                    throw new IllegalStateException(String.format(Locale.ROOT, "The applications have %s every"
                            + " message, but after %d s, %d of %d segment(s) aren't known to have no backlog: %s",
                            finished(),
                            timeoutMillis / 1000, remaining.size(), segments, remaining.entrySet().stream()
                                    .map(left -> left.getKey().describe() + ": " + left.getValue())
                                    .collect(Collectors.joining("; "))));
                }
                if (backlog == null) {
                    remaining.remove(segment);
                } else {
                    remaining.put(segment, backlog);
                }
            }
            if (remaining.isEmpty()) {
                status.accept(String.format(Locale.ROOT, "The applications' subscriptions have no backlog left on any"
                        + " of the %d segment(s), %.1f s after the check began; subscription types: %s", segments,
                        TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) / 1000.0, types));
                return;
            }
            TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(POLL_INTERVAL_MILLIS),
                    deadline - System.nanoTime()));
        }
    }

    private Set<Long> segments(String topic, long deadline, long timeoutMillis) throws Exception {
        String answer = "no answer";
        while (deadline - System.nanoTime() > 0) {
            try {
                Set<Long> split = splits != null ? splits.awaitSegments(topic, deadline - System.nanoTime()) : Set.of();
                Set<Long> segments = await(admin.scalableTopics().getMetadataAsync(topic), deadline).getSegments()
                        .keySet();
                if (segments.containsAll(split)) {
                    return segments;
                }
                // The broker that answered has the layout from before a split
                answer = "segments " + segments + ", without all of " + split;
                TimeUnit.MILLISECONDS.sleep(POLL_INTERVAL_MILLIS);
            } catch (ExecutionException e) {
                // Asked again, as for the stats
                answer = e.getCause().getMessage();
                TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(POLL_INTERVAL_MILLIS),
                        deadline - System.nanoTime()));
            } catch (TimeoutException e) {
                break;
            }
        }
        throw new IllegalStateException(String.format(Locale.ROOT, "The applications have %s every message, but"
                + " after %d s, the segments of %s to check for a backlog aren't known: %s", finished(),
                timeoutMillis / 1000, topic, answer));
    }

    // What the applications have done with every message when the check begins
    private String finished() {
        return scenario.applications().acknowledgmentBatch() != null ? "committed" : "received";
    }

    private CompletableFuture<Map<String, Subscription>> subscriptions(Segment segment) {
        Map<String, Subscription> states = new LinkedHashMap<>();
        if (segment.segmentId() == null) {
            return admin.topics().getStatsAsync(segment.topic(), STATS_OPTIONS).thenApply(stats -> {
                stats.getSubscriptions().forEach((name, subscription) -> states.put(name,
                        new Subscription(subscription.getType(), subscription.getMsgBacklog(),
                                subscription.getUnackedMessages())));
                return states;
            });
        }
        return admin.scalableTopics().getSegmentStatsAsync(segment.topic(), segment.segmentId()).thenApply(stats -> {
            stats.getSubscriptions().forEach((name, subscription) -> states.put(name,
                    new Subscription(subscription.getType(), subscription.getMsgBacklog(),
                            subscription.getUnackedMessages())));
            return states;
        });
    }

    // An answer after the deadline counts as a timeout, also when it was there before it was waited for
    private static <T> T await(CompletableFuture<T> request, long deadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        T answer = request.get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        if (deadline - System.nanoTime() < 0) {
            throw new TimeoutException();
        }
        return answer;
    }

    // What is left on the segment, or null when it has every subscription and none of them has a backlog
    private String backlog(Segment segment, List<String> subscriptions, TreeSet<String> types, long deadline)
            throws InterruptedException, TimeoutException {
        Map<String, Subscription> states;
        try {
            states = await(subscriptions(segment), deadline);
        } catch (ExecutionException e) {
            return "no stats, " + e.getCause().getMessage();
        }
        List<String> left = new ArrayList<>();
        for (String subscription : subscriptions) {
            Subscription state = states.get(subscription);
            if (state == null) {
                left.add(subscription + " is missing");
            } else if (state.backlog() != 0) {
                left.add(subscription + " has " + state.backlog());
            } else if (scenario.applications().acknowledgmentBatch() == null && state.countsUnacked()
                    && state.unackedMessages() != 0) {
                left.add(subscription + " has " + state.unackedMessages() + " unacknowledged");
            } else {
                types.add(String.valueOf(state.type()));
            }
        }
        return left.isEmpty() ? null : String.join(", ", left);
    }

    /** Completes exceptionally when the check fails. */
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
