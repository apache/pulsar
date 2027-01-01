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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.testng.annotations.Test;

public class NewTopicsTest {
    private static IotScenario scenario(IotScenario.Topics topics, String type, String consumer) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 0), 10, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000, "string"),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, true, true, null), null, 1),
                topics, new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(1, 1), null, null, null,
                        null, false, null, type, null, 1, null, consumer, null), null, 300);
    }

    @Test
    public void aNamespaceConsumerHasTheTopicsNameInItsOwn() {
        IotScenario scenario = scenario(new IotScenario.Topics(3, "topic://public/sites/iot-", null, null,
                new IotScenario.Scalable(1, false, null, true), 16), null, "queue");
        assertThat(NewTopics.expected(scenario, "topic://public/sites/iot-3")).containsExactly(
                "app-0/iot-application-0-pod-0-iot-3", "app-0/iot-application-0-pod-1-iot-3");
    }

    @Test
    public void aPatternConsumerHasThePodsName() {
        IotScenario scenario = scenario(new IotScenario.Topics(3, "persistent://public/sites/iot-", 1, 60),
                "Shared", null);
        assertThat(NewTopics.expected(scenario, "persistent://public/sites/iot-3")).containsExactly(
                "app-0/iot-application-0-pod-0", "app-0/iot-application-0-pod-1");
    }

    @Test
    public void takesTheLastPodsConnectionOnceEveryPodHasAConsumer() throws Exception {
        IotScenario scenario = scenario(new IotScenario.Topics(3, "persistent://public/sites/iot-", 1, 60),
                "Shared", null);
        Topics topics = mock();
        long connected = System.currentTimeMillis() + 5_000;
        // A failed request and one that shows a single pod don't end the wait
        when(topics.getStats(anyString())).thenThrow(new PulsarAdminException("refused"))
                .thenReturn(stats(Map.of("iot-application-0-pod-0", connected)))
                .thenReturn(stats(Map.of("iot-application-0-pod-0", connected, "iot-application-0-pod-1",
                        connected + 1_000, "another", connected + 9_000)));
        PulsarAdmin admin = mock();
        when(admin.topics()).thenReturn(topics);
        Path run = Files.createTempDirectory("new-topics");
        NewTopics newTopics = new NewTopics(null, null, scenario, run, status -> { });
        newTopics.add(admin, 1, System.currentTimeMillis() + 60_000);
        verify(topics).createPartitionedTopic("persistent://public/sites/iot-3", 1);
        assertThat(newTopics.missing()).isEmpty();
        JsonNode topic = new ObjectMapper().readTree(run.resolve(RunReport.NEW_TOPICS_FILE).toFile()).path(0);
        assertThat(topic.path("attachedMillis").asLong())
                .isEqualTo(connected + 1_000 - topic.path("createdEpochMs").asLong());
        assertThat(topic.path("restarts").asInt()).isEqualTo(1);
        assertThat(topic.path("error").isNull()).isTrue();
    }

    @Test
    public void recordsThePodsThatWereMissingInTheLastStatsWithinTheTime() throws Exception {
        IotScenario scenario = scenario(new IotScenario.Topics(3, "topic://public/sites/iot-", null, null,
                new IotScenario.Scalable(1, false, null, true), 16), null, "queue");
        ScalableTopicStats onePod = scalableStats("broker", "iot-application-0-pod-0-iot-3");
        ScalableTopicStats every = scalableStats("broker", "iot-application-0-pod-0-iot-3",
                "iot-application-0-pod-1-iot-3");
        ScalableTopics topics = mock();
        long end = System.currentTimeMillis() + 3_000;
        when(topics.getStats("topic://public/sites/iot-3")).thenReturn(onePod).thenAnswer(call -> {
            Thread.sleep(Math.max(0, end + 100 - System.currentTimeMillis()));
            // Too late, although every pod is there
            return every;
        });
        PulsarAdmin admin = mock();
        when(admin.scalableTopics()).thenReturn(topics);
        NewTopics newTopics = new NewTopics(null, null, scenario, Files.createTempDirectory("new-topics"),
                status -> { });
        newTopics.add(admin, 0, end);
        newTopics.add(admin, 1, end);
        verify(topics, never()).getStats("topic://public/sites/iot-4");
        assertThat(newTopics.missing()).containsExactly(
                "topic://public/sites/iot-3 [app-0/iot-application-0-pod-1-iot-3]",
                "topic://public/sites/iot-4 [app-0/iot-application-0-pod-0-iot-4, app-0/iot-application-0-pod-1-iot-4],"
                        + " No stats came in time");
    }

    @Test
    public void doesNotTakeASegmentWithoutStatsForOneWithoutConsumers() throws Exception {
        IotScenario scenario = scenario(new IotScenario.Topics(3, "topic://public/sites/iot-", null, null,
                new IotScenario.Scalable(1, false, null, true), 16), null, "queue");
        ScalableTopicStats unknown = scalableStats(null);
        ScalableTopicStats every = scalableStats("broker", "iot-application-0-pod-0-iot-3",
                "iot-application-0-pod-1-iot-3");
        ScalableTopics topics = mock();
        when(topics.getStats(anyString())).thenReturn(unknown);
        PulsarAdmin admin = mock();
        when(admin.scalableTopics()).thenReturn(topics);
        NewTopics newTopics = new NewTopics(null, null, scenario, Files.createTempDirectory("new-topics"),
                status -> { });
        newTopics.add(admin, 0, System.currentTimeMillis() + 2_000);
        assertThat(newTopics.missing()).singleElement().asString().contains("don't have its segment's");
        ScalableTopics later = mock();
        when(later.getStats(anyString())).thenReturn(unknown, every);
        when(admin.scalableTopics()).thenReturn(later);
        NewTopics found = new NewTopics(null, null, scenario, Files.createTempDirectory("new-topics"), status -> { });
        found.add(admin, 0, System.currentTimeMillis() + 60_000);
        assertThat(found.missing()).isEmpty();
    }

    private static TopicStatsImpl stats(Map<String, Long> connected) {
        SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
        connected.forEach((name, millis) -> {
            ConsumerStatsImpl consumer = new ConsumerStatsImpl();
            consumer.consumerName = name;
            consumer.setConnectedSince(DateFormatter.format(millis));
            subscription.consumers.add(consumer);
        });
        TopicStatsImpl stats = new TopicStatsImpl();
        stats.subscriptions.put("app-0", subscription);
        return stats;
    }

    private static ScalableTopicStats scalableStats(String owner, String... consumers) {
        ScalableTopicStats.LayoutSegment segment = new ScalableTopicStats.LayoutSegment();
        segment.setOwnerBroker(owner);
        ScalableTopicStats.SubscriptionStats subscription = new ScalableTopicStats.SubscriptionStats();
        for (String name : List.of(consumers)) {
            ScalableTopicStats.ConsumerStats consumer = new ScalableTopicStats.ConsumerStats();
            consumer.setConsumerName(name);
            consumer.setConnectedSince(DateFormatter.format(Instant.now()));
            subscription.getConsumers().add(consumer);
        }
        ScalableTopicStats stats = new ScalableTopicStats();
        stats.getLayout().getSegments().put(0L, segment);
        stats.getSubscriptions().put("app-0", subscription);
        return stats;
    }
}
