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
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.apache.pulsar.tests.performance.tools.IotScenario;

/**
 * Creates empty topics that the applications, which subscribe by a pattern or by the namespace, have to discover, and
 * waits until every pod has a consumer on them. The pods of an application share its subscription, so messages wouldn't
 * tell whether each pod discovered the topic; the brokers' stats do. The workload doesn't use these topics.
 */
final class NewTopics {
    // More than the period of 60 s in which a pattern consumer looks topics up by default
    private static final long TIMEOUT_SECONDS = 70;
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    /**
     * A topic that was created.
     *
     * @param restarts the brokers that had restarted before
     * @param createdEpochMs just before the request to create it
     * @param attachedMillis from then until the last pod's consumer connected, by the time that its broker has for it,
     *                       null if the stats didn't show them all in time. For a consumer that connected again before
     *                       the stats showed it, that's the later time. It needs the same clock for the launcher and
     *                       the brokers, as containers on a Linux host have
     * @param endedEpochMs when the wait ended, which can be much later: a broker that has just started can take more
     *                     than a second for its first admin requests
     * @param missing the subscriptions' pods that the last usable stats within the time didn't show, every pod without
     *                any
     * @param error why the last request within the time had no usable stats, null if it had
     */
    record NewTopic(String topic, int restarts, long createdEpochMs, Long attachedMillis, long endedEpochMs,
                    List<String> missing, String error) {
    }

    private final String adminUrl;
    private final String adminToken;
    private final IotScenario scenario;
    private final Path runOutput;
    private final Consumer<String> status;
    private final List<NewTopic> topics = new ArrayList<>();

    NewTopics(String adminUrl, String adminToken, IotScenario scenario, Path runOutput, Consumer<String> status) {
        this.adminUrl = adminUrl;
        this.adminToken = adminToken;
        this.scenario = scenario;
        this.runOutput = runOutput;
        this.status = status;
    }

    /**
     * Creates the next topic and waits for its consumers until the timeout, or the measurement's planned end if that's
     * earlier. A request that is under way then is waited for, but its answer comes too late and isn't used.
     */
    void add(int restarts, long measurementEndEpochMs) throws Exception {
        try (PulsarAdmin admin = JwtSettings.adminBuilder(adminUrl, adminToken).connectionTimeout(5, TimeUnit.SECONDS)
                .readTimeout(10, TimeUnit.SECONDS).requestTimeout(10, TimeUnit.SECONDS).build()) {
            add(admin, restarts, measurementEndEpochMs);
        }
    }

    void add(PulsarAdmin admin, int restarts, long measurementEndEpochMs) throws Exception {
        String topic = scenario.topicName(scenario.topicCount() + topics.size());
        List<String> expected = expected(scenario, topic);
        Map<String, Long> connected = Map.of();
        String error = "No stats came in time";
        long created = System.currentTimeMillis();
        long limit = Math.min(TimeUnit.SECONDS.toMillis(TIMEOUT_SECONDS), measurementEndEpochMs - created);
        long started = System.nanoTime();
        if (scenario.scalable()) {
            admin.scalableTopics().createScalableTopic(topic, 1);
        } else {
            admin.topics().createPartitionedTopic(topic, 1);
        }
        boolean attached = false;
        while (!attached && millisSince(started) < limit) {
            Map<String, Long> answer = connected;
            String failure = null;
            try {
                answer = connected(admin, topic);
            } catch (PulsarAdminException | IllegalStateException e) {
                failure = e.toString();
            }
            if (millisSince(started) > limit) {
                break;
            }
            connected = answer;
            error = failure;
            attached = error == null && connected.keySet().containsAll(expected);
            if (!attached) {
                Thread.sleep(100);
            }
        }
        long ended = created + millisSince(started);
        List<String> missing = new ArrayList<>(expected);
        missing.removeAll(connected.keySet());
        Long attachedMillis = attached
                ? expected.stream().mapToLong(connected::get).max().orElseThrow() - created : null;
        topics.add(new NewTopic(topic, restarts, created, attachedMillis, ended, missing, error));
        MAPPER.writeValue(runOutput.resolve(RunReport.NEW_TOPICS_FILE).toFile(), topics);
        status.accept("The new topic " + topic + (attached ? " had a consumer of every pod after " + attachedMillis
                + " ms" : " wasn't seen with a consumer of every pod within " + limit + " ms: "
                + missing + ", " + error));
    }

    private static long millisSince(long startedNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }

    /** The topics that weren't seen with a consumer of every pod. To be used when no topic is added any more. */
    List<String> missing() {
        return topics.stream().filter(topic -> topic.attachedMillis() == null).map(topic -> topic.topic() + " "
                + topic.missing() + (topic.error() != null ? ", " + topic.error() : "")).toList();
    }

    /** When the wait for the first topic ended. To be used when no topic is added any more. */
    long firstEndedEpochMs() {
        return topics.get(0).endedEpochMs();
    }

    // When each consumer on the topic connected, by subscription/consumer
    private Map<String, Long> connected(PulsarAdmin admin, String topic) throws PulsarAdminException {
        Map<String, Long> connected = new HashMap<>();
        if (scenario.scalable()) {
            ScalableTopicStats stats = admin.scalableTopics().getStats(topic);
            // The broker leaves out a segment whose stats it couldn't get, as when nobody has opened it yet
            if (stats.getLayout().getSegments().values().stream().anyMatch(it -> it.getOwnerBroker() == null)) {
                throw new IllegalStateException("The topic's stats don't have its segment's");
            }
            stats.getSubscriptions().forEach((name, subscription) -> subscription.getConsumers().forEach(consumer ->
                    connected.put(name + "/" + consumer.getConsumerName(),
                            DateFormatter.parse(consumer.getConnectedSince()))));
        } else {
            admin.topics().getStats(TopicName.get(topic).getPartition(0).toString()).getSubscriptions()
                    .forEach((name, subscription) -> subscription.getConsumers().forEach(consumer ->
                            connected.put(name + "/" + consumer.getConsumerName(),
                                    DateFormatter.parse(consumer.getConnectedSince()))));
        }
        return connected;
    }

    /** The consumers that the topic has once every pod found it, as {@code subscription/consumer}. */
    static List<String> expected(IotScenario scenario, String topic) {
        // The V5 client's consumer of a namespace adds the topic's name to its own
        String suffix = scenario.scalable() ? "-" + TopicName.get(topic).getLocalName() : "";
        List<String> expected = new ArrayList<>();
        for (int application = 0; application < scenario.applicationCount(); application++) {
            for (int pod = 0; pod < scenario.podsPerApplication(); pod++) {
                expected.add(scenario.subscriptionName(application) + "/" + IotScenario.podName(application, pod)
                        + suffix);
            }
        }
        return expected;
    }
}
