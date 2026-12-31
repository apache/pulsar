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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.client.admin.PulsarAdmin;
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

    // A topic whose segments split as the broker's do
    private static PulsarAdmin admin() throws Exception {
        Map<Long, SegmentInfo> segments = new LinkedHashMap<>();
        for (long id = 0; id < 2; id++) {
            segments.put(id, segment(id, "ACTIVE", List.of(), List.of()));
        }
        ScalableTopics topics = mock(ScalableTopics.class);
        when(topics.getMetadata(TOPIC)).thenAnswer(ignored -> ScalableTopicMetadata.builder().epoch(0)
                .segments(new LinkedHashMap<>(segments)).build());
        doAnswer(call -> {
            long id = call.getArgument(1);
            long child = segments.size();
            segments.put(id, segment(id, "SEALED", segments.get(id).getParentIds(), List.of(child, child + 1)));
            segments.put(child, segment(child, "ACTIVE", List.of(id), List.of()));
            segments.put(child + 1, segment(child + 1, "ACTIVE", List.of(id), List.of()));
            return null;
        }).when(topics).splitSegment(anyString(), anyLong());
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
        Path applications = Files.createTempDirectory("applications");
        Path application = Files.createDirectories(applications.resolve("app-0"));
        List<String> lines = new ArrayList<>(List.of("topic,segmentId,messages,firstReceivedEpochMs,"
                + "lastReceivedEpochMs"));
        for (String receipt : receipts) {
            lines.add(TOPIC + "," + receipt);
        }
        Files.write(application.resolve(SegmentSplits.RECEIPTS_FILE), lines);
        SegmentSplits.verifyReceipts(List.of(new SegmentSplits.Split(TOPIC, 0, List.of(2L, 3L), 1_000, 1_010)),
                scenario(new IotScenario.Splits(0, 1, 1, 0)), applications, ignored -> {
                });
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
