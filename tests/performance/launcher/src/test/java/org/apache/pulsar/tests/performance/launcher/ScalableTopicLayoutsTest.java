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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.HashRange;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.SegmentInfo;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.mockito.InOrder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ScalableTopicLayoutsTest {
    private static final String TOPIC = "topic://public/default/iot-0";

    private Path run;
    private PulsarAdmin admin;
    private ScalableTopics scalableTopics;

    @BeforeMethod
    public void createRun() throws IOException {
        run = Files.createTempDirectory("scalable-topics");
        admin = mock(PulsarAdmin.class);
        scalableTopics = mock(ScalableTopics.class);
        when(admin.scalableTopics()).thenReturn(scalableTopics);
    }

    @AfterMethod(alwaysRun = true)
    public void deleteRun() throws IOException {
        Files.deleteIfExists(run.resolve(ScalableTopicLayouts.FILE_NAME));
        Files.deleteIfExists(run);
    }

    private static IotScenario scenario(boolean autoScale) {
        return scenario(autoScale, "queue", null);
    }

    private static IotScenario scenario(boolean autoScale, String consumer, List<Integer> joinSeconds) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), joinSeconds != null ? 10 : 0, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000, "string"),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, true, true, null), null, 1),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(2, autoScale)),
                new IotScenario.Applications(joinSeconds != null ? joinSeconds.size() : 1, 1, "app-",
                        new IotScenario.Client(1, 1), null, joinSeconds, null, null, false, null, null, null, 1, null,
                        consumer, null), null, 300);
    }

    private static SegmentInfo segment(long id, int start, int end, String state) {
        return new SegmentInfo(id, new HashRange(start, end), state, List.of(), List.of(), 0, -1, null, List.of());
    }

    private static ScalableTopicMetadata metadata(long epoch, SegmentInfo... segments) {
        Map<Long, SegmentInfo> byId = new LinkedHashMap<>();
        for (SegmentInfo segment : segments) {
            byId.put(segment.getSegmentId(), segment);
        }
        return ScalableTopicMetadata.builder().epoch(epoch).segments(byId).build();
    }

    private static final ScalableTopicMetadata TWO_SEGMENTS = metadata(0, segment(0, 0, 0x7fff, "ACTIVE"),
            segment(1, 0x8000, 0xffff, "ACTIVE"));
    private static final ScalableTopicMetadata SPLIT = metadata(1, segment(0, 0, 0x7fff, "SEALED"),
            segment(1, 0x8000, 0xffff, "ACTIVE"), segment(2, 0, 0x3fff, "ACTIVE"),
            segment(3, 0x4000, 0x7fff, "ACTIVE"));

    @Test
    public void namesTheSegmentsSealedOnesIncluded() {
        ScalableTopicLayouts.Layout layout = ScalableTopicLayouts.layout(TOPIC, SPLIT);

        assertThat(layout.epoch()).isEqualTo(1);
        assertThat(layout.activeSegments()).isEqualTo(3);
        assertThat(layout.segments()).map(ScalableTopicLayouts.Segment::name).containsExactly(
                "segment://public/default/iot-0/0000-7fff-0", "segment://public/default/iot-0/8000-ffff-1",
                "segment://public/default/iot-0/0000-3fff-2", "segment://public/default/iot-0/4000-7fff-3");
    }

    @Test
    public void createsTheTopicsWithTheirScalingOffAndRecordsTheirLayouts() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS);

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(false), run);

        InOrder order = inOrder(scalableTopics);
        order.verify(scalableTopics).createScalableTopic(TOPIC, 2);
        order.verify(scalableTopics).setAutoScalePolicy(TOPIC,
                AutoScalePolicyOverride.builder().enabled(false).build());
        order.verify(scalableTopics).getMetadata(TOPIC);
        assertThat(recorded().at("/topics/0/after").isNull()).isTrue();

        layouts.recordAfter(admin);
        assertThatCode(layouts::verifyUnchanged).doesNotThrowAnyException();
        assertThat(recorded().path("changed").asBoolean()).isFalse();
        assertThat(recorded().at("/topics/0/after")).isEqualTo(recorded().at("/topics/0/before"));
    }

    @Test
    public void failsARunWhoseFixedLayoutChanged() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS, SPLIT);

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(false), run);
        layouts.recordAfter(admin);

        assertThatThrownBy(layouts::verifyUnchanged).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("The segments of " + TOPIC + " changed during the run")
                .hasMessageContaining("epoch 0 with segments [0 ACTIVE, 1 ACTIVE] before, epoch 1 with segments"
                        + " [0 SEALED, 1 ACTIVE, 2 ACTIVE, 3 ACTIVE] after");
        // the evidence is recorded first
        assertThat(recorded().path("changed").asBoolean()).isTrue();
        assertThat(recorded().at("/topics/0/after/epoch").asInt()).isEqualTo(1);
    }

    @Test
    public void letsTheBrokerScaleTheTopicsWhenTheScenarioDoes() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS, SPLIT);

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(true), run);
        layouts.recordAfter(admin);

        verify(scalableTopics, never()).setAutoScalePolicy(anyString(), any());
        assertThatCode(layouts::verifyUnchanged).doesNotThrowAnyException();
        assertThat(recorded().path("changed").asBoolean()).isTrue();
    }

    @Test
    public void rejectsATopicThatExists() throws Exception {
        doThrow(new PulsarAdminException.ConflictException(new IllegalStateException(), "exists", 409))
                .when(scalableTopics).createScalableTopic(anyString(), anyInt());
        // even with the same segments, since it may have other policies, subscriptions and messages
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS);

        assertThatThrownBy(() -> ScalableTopicLayouts.create(admin, scenario(false), run))
                .hasMessageContaining("The topic " + TOPIC + " exists already");
    }

    @Test
    public void recordsTheEntryBucketsAndTheConsumersSegments() throws Exception {
        SegmentInfo split = new SegmentInfo(1, new HashRange(0x8000, 0xffff), "ACTIVE", List.of(), List.of(), 0, -1,
                null, List.of(0x4000, 0x8000, 0xc000));
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(metadata(0, segment(0, 0, 0x7fff, "ACTIVE"), split));
        ScalableTopicStats.ConsumerStats pod = new ScalableTopicStats.ConsumerStats();
        pod.setConsumerName("pod-0");
        pod.setConnected(true);
        pod.setSegmentIds(List.of(1L, 0L));
        ScalableTopicStats.SubscriptionStats subscription = new ScalableTopicStats.SubscriptionStats();
        subscription.setConsumers(List.of(pod));
        ScalableTopicStats stats = new ScalableTopicStats();
        stats.setSubscriptions(Map.of("app-0", subscription));
        when(scalableTopics.getStats(TOPIC)).thenReturn(stats);

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(false), run);
        layouts.recordConsumers(admin, scenario(false));
        layouts.recordAfter(admin);

        assertThat(recorded().at("/topics/0/before/segments/0/entryBuckets").asInt()).isEqualTo(1);
        assertThat(recorded().at("/topics/0/before/segments/1/entryBuckets").asInt()).isEqualTo(4);
        assertThat(recorded().at("/topics/0/consumers/app-0/pod-0").toString()).isEqualTo("[0,1]");
    }

    @DataProvider
    public static Object[][] consumers() {
        return new Object[][] {{"queue", ScalableSubscriptionType.QUEUE}, {"stream", ScalableSubscriptionType.STREAM}};
    }

    @Test(dataProvider = "consumers")
    public void createsTheSubscriptionsOfLateApplicationsAndDoesNotWaitForTheirPods(String consumer,
            ScalableSubscriptionType type) throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS);
        ScalableTopicStats.ConsumerStats pod = new ScalableTopicStats.ConsumerStats();
        pod.setConsumerName("pod-0");
        pod.setConnected(true);
        pod.setSegmentIds(List.of(0L, 1L));
        ScalableTopicStats.SubscriptionStats early = new ScalableTopicStats.SubscriptionStats();
        early.setConsumers(List.of(pod));
        ScalableTopicStats.SubscriptionStats late = new ScalableTopicStats.SubscriptionStats();
        late.setConsumers(List.of());
        ScalableTopicStats stats = new ScalableTopicStats();
        stats.setSubscriptions(Map.of("app-0", early, "app-1", late));
        when(scalableTopics.getStats(TOPIC)).thenReturn(stats);
        IotScenario scenario = scenario(false, consumer, List.of(0, 30));

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario, run);
        assertThatThrownBy(() -> layouts.requireEveryConsumer(scenario)).hasMessageContaining("on 1 of 1 topics");
        layouts.recordConsumers(admin, scenario);
        assertThatCode(() -> layouts.requireEveryConsumer(scenario)).doesNotThrowAnyException();
        IotScenario withoutLate = scenario(false, consumer, List.of(0, 0));
        assertThatThrownBy(() -> layouts.requireEveryConsumer(withoutLate)).hasMessageContaining("such as " + TOPIC);

        InOrder order = inOrder(scalableTopics);
        order.verify(scalableTopics).createScalableTopic(TOPIC, 2);
        order.verify(scalableTopics).createSubscription(TOPIC, "app-1", type);
        verify(scalableTopics, never()).createSubscription(eq(TOPIC), eq("app-0"), any());
        // Asked once: the late application's missing pods are nothing to wait for
        verify(scalableTopics).getStats(TOPIC);
        assertThat(recorded().at("/topics/0/consumers/app-0/pod-0").toString()).isEqualTo("[0,1]");
    }

    @Test
    public void aNamespaceConsumerHasToBeOnEverySegment() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS);
        ScalableTopicStats.ConsumerStats pod = new ScalableTopicStats.ConsumerStats();
        pod.setConsumerName("pod-0");
        pod.setConnected(true);
        pod.setSegmentIds(List.of(0L));
        ScalableTopicStats.SubscriptionStats subscription = new ScalableTopicStats.SubscriptionStats();
        subscription.setConsumers(List.of(pod));
        ScalableTopicStats stats = new ScalableTopicStats();
        stats.setSubscriptions(Map.of("app-0", subscription));
        when(scalableTopics.getStats(TOPIC)).thenReturn(stats);
        IotScenario byTopic = scenario(false);
        IotScenario byNamespace = new IotScenario(byTopic.serviceUrl(), byTopic.warmup(), byTopic.measurement(),
                byTopic.rate(), byTopic.payload(), byTopic.devices(), byTopic.gateways(),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(2, false, null, true), 16), byTopic.applications(), null, 300);

        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, byTopic, run);
        layouts.recordConsumers(admin, byTopic);
        assertThatThrownBy(() -> layouts.requireEveryConsumer(byNamespace)).hasMessageContaining("on 1 of 1 topics");
        pod.setSegmentIds(List.of(0L, 1L));
        layouts.recordConsumers(admin, byNamespace);
        assertThatCode(() -> layouts.requireEveryConsumer(byNamespace)).doesNotThrowAnyException();
    }

    @Test
    public void acceptsExactlyTheLaunchersSplits() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS, SPLIT);
        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(false), run);
        layouts.recordAfter(admin);

        SegmentSplits.Split split = new SegmentSplits.Split(TOPIC, 0, List.of(2L, 3L), 1, 2, 1);
        assertThatCode(() -> layouts.verifySplits(List.of(split))).doesNotThrowAnyException();
        assertThatThrownBy(() -> layouts.verifySplits(List.of())).hasMessageContaining("aren't those that the splits");
        assertThatThrownBy(() -> layouts.verifySplits(List.of(split,
                new SegmentSplits.Split(TOPIC, 1, List.of(4L, 5L), 1, 2, 1))))
                .hasMessageContaining("aren't those that the splits");
    }

    @Test
    public void acceptsAMergeOfTheNewSegments() throws Exception {
        when(scalableTopics.getMetadata(TOPIC)).thenReturn(TWO_SEGMENTS, metadata(2,
                segment(0, 0, 0x7fff, "SEALED"), segment(1, 0x8000, 0xffff, "ACTIVE"),
                segment(2, 0, 0x3fff, "SEALED"), segment(3, 0x4000, 0x7fff, "SEALED"),
                segment(4, 0, 0x7fff, "ACTIVE")));
        ScalableTopicLayouts layouts = ScalableTopicLayouts.create(admin, scenario(false), run);
        layouts.recordAfter(admin);

        SegmentSplits.Split split = new SegmentSplits.Split(TOPIC, 0, List.of(2L, 3L), 1, 2, 1);
        List<SegmentSplits.Split> withMerge = List.of(split, new SegmentSplits.Split(TOPIC, 2, List.of(4L), 3, 4, 1),
                new SegmentSplits.Split(TOPIC, 3, List.of(4L), 3, 4, 1));
        assertThat(layouts.hasSplits(withMerge)).isTrue();
        assertThatCode(() -> layouts.verifySplits(withMerge)).doesNotThrowAnyException();
        assertThatThrownBy(() -> layouts.verifySplits(List.of(split)))
                .hasMessageContaining("aren't those that the splits");
    }

    private JsonNode recorded() throws IOException {
        return new ObjectMapper().readTree(run.resolve(ScalableTopicLayouts.FILE_NAME).toFile());
    }
}
