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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.apache.pulsar.tests.performance.tools.IotScenario;

/**
 * Creates the workload's scalable topics, and records each one's layout, its epoch and segments, before the workloads
 * start and after they finish, into {@code scalable-topics.json}. Unless the scenario lets the broker scale the
 * topics, a layout that changed fails the run, since the run then measured other segments than the scenario says.
 */
final class ScalableTopicLayouts {
    static final String FILE_NAME = RunReport.SCALABLE_TOPICS_FILE;
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    // How long the consumers may take to register with the topic's controller after they subscribed
    private static final long CONSUMERS_TIMEOUT_SECONDS = 20;

    /**
     * A topic's segment, by its ID and its topic's name, with its state, ACTIVE or SEALED, and the entry buckets that
     * the producers batch its keys by, and that several stream consumers can share it by.
     */
    record Segment(long segmentId, String name, String state, int entryBuckets) {
    }

    /** A topic's layout: the epoch, which every change of the layout increments, and every segment, by ID. */
    record Layout(long epoch, List<Segment> segments) {
        List<String> names() {
            return segments.stream().map(Segment::name).toList();
        }

        long activeSegments() {
            return segments.stream().filter(segment -> "ACTIVE".equals(segment.state())).count();
        }
    }

    /**
     * A topic's layouts before and after the workloads; {@code after} is null until they have finished.
     *
     * @param consumers for each subscription, the segments of each consumer when the gateways started; null when they
     *                  couldn't be read
     */
    record Topic(String topic, Layout before, Layout after, Map<String, Map<String, List<Long>>> consumers) {
    }

    /** The recorded file. */
    record Recorded(int initialSegments, boolean autoScale, boolean changed, List<Topic> topics) {
    }

    private final int initialSegments;
    private final boolean autoScale;
    private final Path file;
    private List<Topic> topics;

    private ScalableTopicLayouts(IotScenario.Scalable settings, Path runDirectory, List<Topic> topics) {
        this.initialSegments = settings.initialSegments();
        this.autoScale = settings.autoScale();
        this.file = runDirectory.resolve(FILE_NAME);
        this.topics = topics;
    }

    /**
     * Creates the scenario's topics, before a client creates or subscribes to them, turns their scaling off unless the
     * scenario wants it, and records their layouts.
     */
    static ScalableTopicLayouts create(PulsarAdmin admin, IotScenario scenario, Path runDirectory)
            throws PulsarAdminException, IOException {
        IotScenario.Scalable settings = scenario.topics().scalable();
        List<Topic> topics = new ArrayList<>();
        for (String topic : scenario.topicNames()) {
            try {
                admin.scalableTopics().createScalableTopic(topic, settings.initialSegments());
            } catch (PulsarAdminException.ConflictException e) {
                // It could have other segments, scaling policies, subscriptions and messages than a new one
                throw new IllegalStateException("The topic " + topic + " exists already; a run needs new topics", e);
            }
            if (!settings.autoScale()) {
                admin.scalableTopics().setAutoScalePolicy(topic,
                        AutoScalePolicyOverride.builder().enabled(false).build());
            }
            for (int application = 0; application < scenario.applicationCount(); application++) {
                if (scenario.joinSeconds(application) > 0) {
                    // Its backlog builds up from the first message until it joins
                    admin.scalableTopics().createSubscription(topic, scenario.subscriptionName(application),
                            scenario.streamConsumers() ? ScalableSubscriptionType.STREAM
                                    : ScalableSubscriptionType.QUEUE);
                }
            }
            Layout layout = read(admin, topic);
            if (layout.activeSegments() != settings.initialSegments()) {
                throw new IllegalStateException("The topic " + topic + " was created with "
                        + layout.activeSegments() + " active segments, not " + settings.initialSegments());
            }
            topics.add(new Topic(topic, layout, null, null));
        }
        ScalableTopicLayouts layouts = new ScalableTopicLayouts(settings, runDirectory, topics);
        layouts.write();
        return layouts;
    }

    /**
     * Records which segments each consumer has, once every pod's consumer of the subscriptions is connected, those of
     * the applications that don't join later. For a stream subscription, the topic's controller assigned them.
     */
    void recordConsumers(PulsarAdmin admin, IotScenario scenario)
            throws PulsarAdminException, IOException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CONSUMERS_TIMEOUT_SECONDS);
        List<Topic> recorded = new ArrayList<>();
        for (Topic topic : topics) {
            Map<String, Map<String, List<Long>>> consumers;
            while (true) {
                consumers = consumers(admin.scalableTopics().getStats(topic.topic()));
                if (hasEveryConsumer(topic, consumers, scenario) || System.nanoTime() - deadline > 0) {
                    break;
                }
                Thread.sleep(500);
            }
            recorded.add(new Topic(topic.topic(), topic.before(), topic.after(), consumers));
        }
        topics = recorded;
        write();
    }

    /**
     * Fails unless {@link #recordConsumers} found every pod on every topic. A consumer of a namespace opens without the
     * topics that it couldn't subscribe to, whose messages the application's other pods would receive.
     */
    void requireEveryConsumer(IotScenario scenario) {
        List<String> incomplete = topics.stream().filter(topic -> topic.consumers() == null
                || !hasEveryConsumer(topic, topic.consumers(), scenario)).map(Topic::topic).toList();
        if (!incomplete.isEmpty()) {
            throw new IllegalStateException("Not every pod was seen with a consumer on " + incomplete.size() + " of "
                    + topics.size() + " topics, such as " + incomplete.get(0) + ", see " + FILE_NAME);
        }
    }

    // A consumer of a namespace has to be on each segment of the topic too: it can be subscribing to them again
    private static boolean hasEveryConsumer(Topic topic, Map<String, Map<String, List<Long>>> consumers,
                                            IotScenario scenario) {
        List<Long> segments = scenario.topics().scalable().byNamespace()
                ? topic.before().segments().stream().map(Segment::segmentId).toList() : List.of();
        return IntStream.range(0, scenario.applicationCount())
                .filter(application -> scenario.joinSeconds(application) == 0)
                .mapToObj(application -> consumers.getOrDefault(scenario.subscriptionName(application), Map.of()))
                .allMatch(pods -> pods.size() == scenario.podsPerApplication()
                        && pods.values().stream().allMatch(ids -> ids.containsAll(segments)));
    }

    static Map<String, Map<String, List<Long>>> consumers(ScalableTopicStats stats) {
        Map<String, Map<String, List<Long>>> consumers = new TreeMap<>();
        stats.getSubscriptions().forEach((subscription, subscriptionStats) -> {
            Map<String, List<Long>> segments = new TreeMap<>();
            for (ScalableTopicStats.ConsumerStats consumer : subscriptionStats.getConsumers()) {
                if (consumer.isConnected()) {
                    segments.put(consumer.getConsumerName(), consumer.getSegmentIds().stream().sorted().toList());
                }
            }
            consumers.put(subscription, segments);
        });
        return consumers;
    }

    /** Each topic's segments, by their topics' names, as the latest recorded layout has them. */
    Map<String, List<String>> segmentNames() {
        Map<String, List<String>> names = new LinkedHashMap<>();
        topics.forEach(topic -> names.put(topic.topic(),
                (topic.after() != null ? topic.after() : topic.before()).names()));
        return names;
    }

    /** Records the layouts after the workloads, whether they changed or not. */
    void recordAfter(PulsarAdmin admin) throws PulsarAdminException, IOException {
        List<Topic> recorded = new ArrayList<>();
        for (Topic topic : topics) {
            recorded.add(new Topic(topic.topic(), topic.before(), read(admin, topic.topic()), topic.consumers()));
        }
        topics = recorded;
        write();
    }

    /** Fails when a layout that the scenario fixes changed during the run. */
    void verifyUnchanged() {
        if (!autoScale) {
            for (Topic topic : topics) {
                if (changed(topic)) {
                    throw new IllegalStateException("The segments of " + topic.topic() + " changed during the run,"
                            + " which topics.scalable.autoScale: false doesn't allow: " + describe(topic.before())
                            + " before, " + describe(topic.after()) + " after, see " + FILE_NAME);
                }
            }
        }
    }

    /** Whether the recorded layouts have every segment that the launcher's splits and merges created. */
    boolean hasSplits(List<SegmentSplits.Split> splits) {
        return splits.stream().allMatch(split -> topics.stream().filter(topic -> topic.topic().equals(split.topic()))
                .allMatch(topic -> topic.after().segments().stream().map(Segment::segmentId).toList()
                        .containsAll(split.children())));
    }

    /** Fails when a layout has another change than the launcher's splits and merges, or lost a sealed segment. */
    void verifySplits(List<SegmentSplits.Split> splits) {
        for (Topic topic : topics) {
            Map<Long, String> expected = new TreeMap<>();
            topic.before().segments().forEach(segment -> expected.put(segment.segmentId(), segment.state()));
            splits.stream().filter(split -> split.topic().equals(topic.topic())).forEach(split -> {
                expected.put(split.segmentId(), "SEALED");
                split.children().forEach(child -> expected.put(child, "ACTIVE"));
            });
            Map<Long, String> states = new TreeMap<>();
            topic.after().segments().forEach(segment -> states.put(segment.segmentId(), segment.state()));
            if (!states.equals(expected)) {
                throw new IllegalStateException("The segments of " + topic.topic() + " aren't those that the splits"
                        + " made: " + describe(topic.after()) + ", expected " + expected + ". The broker removes a"
                        + " sealed segment that every subscription has read when the namespace's retention ends");
            }
        }
    }

    private static boolean changed(Topic topic) {
        return topic.after() != null && !topic.after().equals(topic.before());
    }

    private static String describe(Layout layout) {
        return "epoch " + layout.epoch() + " with segments " + layout.segments().stream()
                .map(segment -> segment.segmentId() + " " + segment.state()).toList();
    }

    private void write() throws IOException {
        MAPPER.writeValue(file.toFile(), new Recorded(initialSegments, autoScale,
                topics.stream().anyMatch(ScalableTopicLayouts::changed), topics));
    }

    private static Layout read(PulsarAdmin admin, String topic) throws PulsarAdminException {
        return layout(topic, admin.scalableTopics().getMetadata(topic));
    }

    /** The layout in a topic's metadata, with the sealed segments, which may still have a backlog. */
    static Layout layout(String topic, ScalableTopicMetadata metadata) {
        TopicName topicName = TopicName.get(topic);
        List<Segment> segments = metadata.getSegments().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(entry -> new Segment(entry.getKey(), segmentName(topicName, entry.getValue()),
                        entry.getValue().getState(), entry.getValue().getEntryBucketSplits() == null ? 1
                                : entry.getValue().getEntryBucketSplits().size() + 1))
                .toList();
        return new Layout(metadata.getEpoch(), segments);
    }

    private static String segmentName(TopicName topic, ScalableTopicMetadata.SegmentInfo segment) {
        return segment.isLegacy() ? segment.getLegacyTopicName() : SegmentTopicName.fromParent(topic,
                HashRange.of(segment.getHashRange().getStart(), segment.getHashRange().getEnd()),
                segment.getSegmentId()).toString();
    }
}
