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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.HashRange;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata.SegmentInfo;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.apache.pulsar.tests.performance.tools.PodsOpenMarker;
import org.testng.annotations.Test;

public class SegmentSplitsTest {
    private static final String TOPIC = "topic://public/default/iot-0";

    private static IotScenario scenario(IotScenario.Splits splits) {
        return scenario(splits, null);
    }

    private static IotScenario scenario(IotScenario.Splits splits, List<Integer> joinSeconds) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 10, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000, "string"),
                new IotScenario.Gateways(1, new IotScenario.Producer(1, 1, 100, true, true, null), null, 1),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(2, false, splits)),
                new IotScenario.Applications(1, 1, "app-", new IotScenario.Client(1, 1), null, joinSeconds, null, null,
                        false, null, null, null, 1, null, "stream", null), null, 300);
    }

    private static PulsarAdmin admin() throws Exception {
        return admin(0);
    }

    // A topic whose segments split as the broker's do
    private static PulsarAdmin admin(long splitMillis) throws Exception {
        Map<Long, SegmentInfo> segments = new LinkedHashMap<>();
        for (long id = 0; id < 2; id++) {
            segments.put(id, segment(id, "ACTIVE", List.of(), List.of()));
        }
        ScalableTopics topics = mock(ScalableTopics.class);
        when(topics.getMetadata(TOPIC)).thenAnswer(ignored -> ScalableTopicMetadata.builder().epoch(0)
                .segments(new LinkedHashMap<>(segments)).build());
        doAnswer(call -> {
            Thread.sleep(splitMillis);
            long id = call.getArgument(1);
            long child = segments.size();
            segments.put(id, segment(id, "SEALED", segments.get(id).getParentIds(), List.of(child, child + 1)));
            segments.put(child, segment(child, "ACTIVE", List.of(id), List.of()));
            segments.put(child + 1, segment(child + 1, "ACTIVE", List.of(id), List.of()));
            return null;
        }).when(topics).splitSegment(anyString(), anyLong());
        doAnswer(call -> {
            List<Long> parents = List.of(call.getArgument(1), call.getArgument(2));
            long child = segments.size();
            parents.forEach(id -> segments.put(id,
                    segment(id, "SEALED", segments.get(id).getParentIds(), List.of(child))));
            segments.put(child, segment(child, "ACTIVE", parents, List.of()));
            return null;
        }).when(topics).mergeSegments(anyString(), anyLong(), anyLong());
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.scalableTopics()).thenReturn(topics);
        return admin;
    }

    // As the gateways do
    private static void startMeasurement(Path coordination, long epochMs) throws Exception {
        Files.writeString(coordination.resolve("measurement-start-run"), Long.toString(epochMs));
    }

    private static SegmentInfo segment(long id, String state, List<Long> parents, List<Long> children) {
        return new SegmentInfo(id, new HashRange(0, 0xffff), state, parents, children, 0, -1, null, List.of());
    }

    @Test
    public void splitsTheActiveSegmentsOfEachRoundAndRecordsThem() throws Exception {
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin(), scenario(new IotScenario.Splits(0, null, 2, 1)), run,
                ignored -> {
                });
        assertThatThrownBy(() -> splits.requireDone(Long.MAX_VALUE, 0)).hasMessageContaining("before every split");
        startMeasurement(run, System.currentTimeMillis());
        splits.run(run, "run", 10);

        assertThat(splits.failure()).isNotDone();
        // two segments, and then their four new ones
        assertThat(splits.requireDone(Long.MAX_VALUE, 0)).extracting(SegmentSplits.Split::segmentId)
                .containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        assertThatThrownBy(() -> splits.requireDone(1, 0)).hasMessageContaining("after the measurement's end");
        JsonNode recorded = new ObjectMapper().readTree(run.resolve(SegmentSplits.FILE_NAME).toFile());
        assertThat(recorded).hasSize(6);
        assertThat(recorded.get(1).at("/children").toString()).isEqualTo("[4,5]");
        assertThat(recorded.get(1).at("/topic").asText()).isEqualTo(TOPIC);
        assertThat(recorded.get(1).at("/requestedEpochMs").asLong()).isPositive();
    }

    @Test
    public void mergesTheNewSegmentsOfEachRoundAgain() throws Exception {
        Path run = Files.createTempDirectory("splits");
        List<String> status = new ArrayList<>();
        SegmentSplits splits = new SegmentSplits(admin(), scenario(new IotScenario.Splits(0, 1, 3, 2, 1)), run,
                status::add);
        long start = System.currentTimeMillis();
        startMeasurement(run, start);
        splits.run(run, "run", 10);

        assertThat(splits.failure()).isNotDone();
        // 0 into 2 and 3, which become 4, then 1 into 5 and 6, which become 7, and then the merged 4 again
        List<SegmentSplits.Split> made = splits.requireDone(Long.MAX_VALUE, 0);
        assertThat(made).extracting(SegmentSplits.Split::segmentId).containsExactly(0L, 2L, 3L, 1L, 5L, 6L, 4L,
                8L, 9L);
        assertThat(made).extracting(SegmentSplits.Split::children).containsExactly(List.of(2L, 3L), List.of(4L),
                List.of(4L), List.of(5L, 6L), List.of(7L), List.of(7L), List.of(8L, 9L), List.of(10L), List.of(10L));
        assertThat(made).extracting(SegmentSplits.Split::round).containsExactly(1, 1, 1, 2, 2, 2, 3, 3, 3);
        assertThat(made.get(1).requestedEpochMs()).isEqualTo(made.get(2).requestedEpochMs())
                .isGreaterThanOrEqualTo(start + 1_000);
        assertThat(splits.awaitSegments(TOPIC, 1)).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L,
                10L);
        assertThat(status).hasSize(6).anyMatch(line -> line.startsWith("Merged 1 pair(s) of segments"));
    }

    @Test
    public void mergesThatWouldStartLateFailTheRun() throws Exception {
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin(2_200), scenario(new IotScenario.Splits(0, 1, 1, 0, 1)), run,
                ignored -> {
                });
        startMeasurement(run, System.currentTimeMillis());
        splits.run(run, "run", 10);
        assertThatThrownBy(() -> splits.failure().join()).hasMessageContaining("The merges of round 1");
        assertThat(new ObjectMapper().readTree(run.resolve(SegmentSplits.FILE_NAME).toFile())).hasSize(1);
    }

    @Test
    public void failsTheRunWithAMergeThatFails() throws Exception {
        PulsarAdmin admin = admin();
        ScalableTopics topics = admin.scalableTopics();
        doThrow(new PulsarAdminException("not adjacent")).when(topics)
                .mergeSegments(anyString(), anyLong(), anyLong());
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin, scenario(new IotScenario.Splits(0, 1, 1, 0, 1)), run,
                ignored -> {
                });
        startMeasurement(run, System.currentTimeMillis());
        splits.run(run, "run", 10);
        assertThat(splits.failure()).isCompletedExceptionally();
        // The split before it stays recorded
        assertThat(new ObjectMapper().readTree(run.resolve(SegmentSplits.FILE_NAME).toFile())).hasSize(1);
    }

    @Test
    public void failsTheRunWithASplitThatFails() throws Exception {
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.scalableTopics()).thenThrow(new IllegalStateException("no broker"));
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin, scenario(new IotScenario.Splits(0, 1, 1, 0)), run,
                ignored -> {
                });
        startMeasurement(run, System.currentTimeMillis());
        splits.run(run, "run", 10);
        assertThat(splits.failure()).isCompletedExceptionally();
        assertThatThrownBy(() -> splits.requireDone(Long.MAX_VALUE, 0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void aRoundThatWouldStartLateFailsTheRun() throws Exception {
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin(), scenario(new IotScenario.Splits(0, 1, 1, 0)), run,
                ignored -> {
                });
        startMeasurement(run, System.currentTimeMillis() - 5_000);
        splits.run(run, "run", 10);
        assertThat(splits.failure()).isCompletedExceptionally();
    }

    @Test
    public void failsWhenALateApplicationIsStillOpeningItsPods() throws Exception {
        for (boolean open : new boolean[] {false, true}) {
            Path run = Files.createTempDirectory("splits");
            SegmentSplits splits = new SegmentSplits(admin(), scenario(new IotScenario.Splits(2, 1, 1, 0), List.of(1)),
                    run, ignored -> {
                    });
            if (open) {
                PodsOpenMarker.mark(run, "run", 0);
            }
            startMeasurement(run, System.currentTimeMillis() - 2_000);
            splits.run(run, "run", 10);
            if (open) {
                assertThat(splits.requireDone(Long.MAX_VALUE, 0)).hasSize(1);
            } else {
                assertThatThrownBy(() -> splits.failure().join())
                        .hasMessageContaining("before app-0 has opened its pods");
            }
        }
    }

    @Test
    public void theDrainCheckWaitsForTheNewSegments() throws Exception {
        Path run = Files.createTempDirectory("splits");
        SegmentSplits splits = new SegmentSplits(admin(), scenario(new IotScenario.Splits(0, 1, 1, 0)), run,
                ignored -> {
                });
        assertThatThrownBy(() -> splits.awaitSegments(TOPIC, 1)).isInstanceOf(TimeoutException.class);
        startMeasurement(run, System.currentTimeMillis());
        splits.run(run, "run", 10);
        assertThat(splits.awaitSegments(TOPIC, 1)).containsExactly(0L, 2L, 3L);
    }

    private static void verify(String... receipts) throws Exception {
        verify(List.of(new SegmentSplits.Split(TOPIC, 0, List.of(2L, 3L), 1_000, 1_010, 1)), receipts);
    }

    private static void verify(List<SegmentSplits.Split> splits, String... receipts) throws Exception {
        assertThat(warnings(splits, null, receipts)).isEmpty();
    }

    private static List<String> warnings(List<SegmentSplits.Split> splits, List<Integer> joinSeconds,
                                         String... receipts) throws Exception {
        Path applications = Files.createTempDirectory("applications");
        Path application = Files.createDirectories(applications.resolve("app-0"));
        List<String> lines = new ArrayList<>(List.of("topic,segmentId,messages,firstReceivedEpochMs,"
                + "lastReceivedEpochMs"));
        for (String receipt : receipts) {
            lines.add(TOPIC + "," + receipt);
        }
        Files.write(application.resolve(SegmentSplits.RECEIPTS_FILE), lines);
        List<String> status = new ArrayList<>();
        SegmentSplits.verifyReceipts(splits, scenario(new IotScenario.Splits(0, 1, 1, 0), joinSeconds), applications,
                status::add);
        return status;
    }

    @Test
    public void warnsWhenALateApplicationHadLittleOrNoBacklogAtTheSplit() throws Exception {
        List<SegmentSplits.Split> split = List.of(new SegmentSplits.Split(TOPIC, 0, List.of(2L, 3L), 1_000, 1_010, 1));
        // It keeps up: the old segment's last message comes between the request and the answer
        assertThat(warnings(split, List.of(5), "0,5,100,1005", "2,5,1010,3000", "3,5,1010,3000")).singleElement()
                .asString().contains("app-0 received the last message of segment 0 of " + TOPIC
                        + " 5 ms before the launcher had the answer to its split");
        // Within a second of the answer, not of the request
        assertThat(warnings(split, List.of(5), "0,5,100,2005", "2,5,2010,3000", "3,5,2010,3000")).singleElement()
                .asString().contains(" 995 ms after the launcher had the answer to its split");
        assertThat(warnings(split, List.of(5), "0,5,100,2010", "2,5,2010,3000", "3,5,2010,3000")).isEmpty();
        // One that is there from the start needn't have one
        assertThat(warnings(split, List.of(0), "0,5,100,1005", "2,5,1010,3000", "3,5,1010,3000")).isEmpty();
    }

    private static String segmentTopic(int topic, long id) {
        return "segment://public/default/iot-" + topic + "/0000-ffff-" + id;
    }

    // 0 was split into 2 and 3, which were merged into 4
    private static List<String> republished(String... lines) throws Exception {
        return republishedOf(TOPIC, lines);
    }

    private static List<String> republishedOf(String topic, String... lines) throws Exception {
        Path applications = Files.createTempDirectory("applications");
        Path application = Files.createDirectories(applications.resolve("app-0"));
        List<String> all = new ArrayList<>(List.of("segments,copies"));
        all.addAll(List.of(lines));
        Files.write(application.resolve(SegmentSplits.REPUBLISHED_FILE), all);
        List<String> status = new ArrayList<>();
        SegmentSplits.verifyRepublished(List.of(new SegmentSplits.Split(topic, 0, List.of(2L, 3L), 1, 2, 1),
                        new SegmentSplits.Split(topic, 2, List.of(4L), 3, 4, 1),
                        new SegmentSplits.Split(topic, 3, List.of(4L), 3, 4, 1)),
                scenario(new IotScenario.Splits(0, 1, 1, 0, 1)), applications, status::add);
        return status;
    }

    // A line with the segments of a message's copies
    private static String copies(int count, long... segments) {
        return Arrays.stream(segments).mapToObj(id -> segmentTopic(0, id)).collect(Collectors.joining(" ")) + ","
                + count;
    }

    @Test
    public void acceptsFurtherCopiesOnlyInSegmentsThatComeFromEachOther() throws Exception {
        assertThat(republished()).singleElement().asString().contains("received 0 further").contains("and 0 others");
        // From the old segment to a new one, over both changes, received in the other order, and a third copy
        assertThat(republished(copies(1, 0, 2), copies(2, 0, 4), copies(4, 4, 3), copies(8, 0, 2, 4)))
                .singleElement().asString().contains("received 15 further").contains("and 0 others");
        // Also with a space in the topic's name
        String spaced = "segment://public/default/iot 0/0000-ffff-";
        assertThat(republishedOf("topic://public/default/iot 0", spaced + "0 " + spaced + "2,1"))
                .singleElement().asString().contains("received 1 further").contains("and 0 others");
        for (String unexplained : List.of(copies(5, 2, 2), copies(5, 2, 3), copies(5, 1, 0), copies(5, 1, 4),
                copies(5, 0, 2, 2), copies(5, 0, 2, 3), copies(5, 2, 0, 2), copies(5, 2, 0, 3),
                segmentTopic(1, 0) + " " + segmentTopic(0, 2) + ",5")) {
            assertThatThrownBy(() -> republished(copies(1, 0, 2), unexplained)).as(unexplained)
                    .hasMessageContaining("received 5 further copies");
        }
    }

    @Test
    public void aStreamConsumerReadsAMergedSegmentAfterBothOldOnes() throws Exception {
        List<SegmentSplits.Split> merge = List.of(new SegmentSplits.Split(TOPIC, 2, List.of(4L), 1_000, 1_010, 1),
                new SegmentSplits.Split(TOPIC, 3, List.of(4L), 1_000, 1_010, 1));
        verify(merge, "2,5,100,2000", "3,5,100,2500", "4,5,2500,3000");
        assertThatThrownBy(() -> verify(merge, "2,5,100,2000", "3,5,100,2500", "4,5,2100,3000"))
                .hasMessageContaining("400 ms before the last one of segment 3");
    }

    @Test
    public void failsWhenANewSegmentIsReadBeforeTheEndOfTheOldOne() throws Exception {
        verify("0,5,100,2000", "2,5,2000,3000", "3,5,2500,3000");
        assertThatThrownBy(() -> verify("0,5,100,2000", "2,5,2000,3000", "3,5,1990,3000"))
                .hasMessageContaining("10 ms before the last one of segment 0");
        assertThatThrownBy(() -> verify("0,5,100,2000", "2,5,2000,3000"))
                .hasMessageContaining("no measured message of segment 3");
    }
}
