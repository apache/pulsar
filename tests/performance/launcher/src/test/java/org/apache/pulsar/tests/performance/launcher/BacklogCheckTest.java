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

import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.ScalableTopics;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class BacklogCheckTest {
    private static final String TOPIC = "topic://public/default/iot-0";

    private final List<String> statuses = new ArrayList<>();
    private ScalableTopics scalableTopics;
    private BacklogCheck check;

    @BeforeMethod
    public void createCheck() throws Exception {
        statuses.clear();
        scalableTopics = mock(ScalableTopics.class);
        PulsarAdmin admin = mock(PulsarAdmin.class);
        when(admin.scalableTopics()).thenReturn(scalableTopics);
        Map<Long, ScalableTopicMetadata.SegmentInfo> segments = new LinkedHashMap<>();
        for (long id = 0; id < 2; id++) {
            segments.put(id, mock(ScalableTopicMetadata.SegmentInfo.class));
        }
        when(scalableTopics.getMetadataAsync(TOPIC))
                .thenReturn(completedFuture(ScalableTopicMetadata.builder().epoch(0).segments(segments).build()));
        IotScenario scenario = mock(IotScenario.class);
        when(scenario.applicationCount()).thenReturn(2);
        IotScenario.Applications applications = mock(IotScenario.Applications.class);
        when(applications.acknowledgmentBatch())
                .thenReturn(new IotScenario.AcknowledgmentBatch("plain", 10, null, 10, null));
        when(scenario.applications()).thenReturn(applications);
        when(scenario.subscriptionName(0)).thenReturn("app-0");
        when(scenario.subscriptionName(1)).thenReturn("app-1");
        when(scenario.topicNames()).thenReturn(List.of(TOPIC));
        check = new BacklogCheck(admin, scenario, statuses::add);
    }

    private static SegmentTopicStats stats(Map<String, Long> backlogs) {
        SegmentTopicStats stats = new SegmentTopicStats();
        backlogs.forEach((name, backlog) -> {
            SegmentTopicStats.SubscriptionStats subscription = new SegmentTopicStats.SubscriptionStats();
            subscription.setType("Exclusive");
            subscription.setMsgBacklog(backlog);
            stats.getSubscriptions().put(name, subscription);
        });
        return stats;
    }

    private static final Map<String, Long> DRAINED = Map.of("app-0", 0L, "app-1", 0L);

    @Test
    public void waitsForTheBacklogOfEverySubscriptionOnEverySegment() throws Exception {
        SegmentTopicStats left = stats(Map.of("app-0", 0L, "app-1", 3L));
        SegmentTopicStats drained = stats(DRAINED);
        when(scalableTopics.getSegmentStatsAsync(TOPIC, 0L)).thenReturn(completedFuture(drained));
        when(scalableTopics.getSegmentStatsAsync(TOPIC, 1L)).thenReturn(completedFuture(left),
                completedFuture(left), completedFuture(drained));

        check.awaitDrained(10_000);

        // a segment that has drained isn't asked again
        verify(scalableTopics, times(1)).getSegmentStatsAsync(TOPIC, 0L);
        verify(scalableTopics, times(3)).getSegmentStatsAsync(TOPIC, 1L);
        assertThat(statuses).singleElement().asString().contains("any of the 2 segment(s)")
                .contains("subscription types: [Exclusive]");
    }

    @Test
    public void doesNotTakeAMissingSubscriptionOrMissingStatsForNoBacklog() throws Exception {
        when(scalableTopics.getSegmentStatsAsync(TOPIC, 0L)).thenReturn(completedFuture(stats(Map.of("app-0", 0L))));
        when(scalableTopics.getSegmentStatsAsync(TOPIC, 1L))
                .thenReturn(failedFuture(new PulsarAdminException("unavailable")));

        assertThatThrownBy(() -> check.awaitDrained(300)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("2 of 2 segment(s) aren't known to have no backlog")
                .hasMessageContaining("segment 0: app-1 is missing")
                .hasMessageContaining("segment 1: no stats, unavailable");
        assertThat(statuses).isEmpty();
    }

    @Test
    public void saysWhichSubscriptionHasABacklog() throws Exception {
        when(scalableTopics.getSegmentStatsAsync(anyString(), anyLong())).thenReturn(completedFuture(stats(DRAINED)));
        when(scalableTopics.getSegmentStatsAsync(TOPIC, 1L))
                .thenReturn(completedFuture(stats(Map.of("app-0", 7L, "app-1", 0L))));

        assertThatThrownBy(() -> check.awaitDrained(300))
                .hasMessageContaining("1 of 2 segment(s)")
                .hasMessageContaining(TOPIC + " segment 1: app-0 has 7");
    }

    @Test
    public void doesNotAcceptAnAnswerAfterTheTimeout() throws Exception {
        when(scalableTopics.getSegmentStatsAsync(anyString(), anyLong())).thenAnswer(invocation -> {
            Thread.sleep(300);
            return completedFuture(stats(DRAINED));
        });

        assertThatThrownBy(() -> check.awaitDrained(200)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("2 of 2 segment(s)");
        // the second segment isn't asked once the time is over
        verify(scalableTopics, times(1)).getSegmentStatsAsync(anyString(), anyLong());
        assertThat(statuses).isEmpty();
    }

    @Test(timeOut = 30_000)
    public void doesNotWaitForARequestBeyondTheTimeout() throws Exception {
        when(scalableTopics.getSegmentStatsAsync(anyString(), anyLong())).thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> check.awaitDrained(200)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("2 of 2 segment(s)").hasMessageContaining("segment 0: no answer in time");
        verify(scalableTopics, times(1)).getSegmentStatsAsync(anyString(), anyLong());

        when(scalableTopics.getMetadataAsync(TOPIC)).thenReturn(new CompletableFuture<>());
        assertThatThrownBy(() -> check.awaitDrained(200)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("the segments of " + TOPIC);
        assertThat(statuses).isEmpty();
    }

    @Test
    public void aRunWithoutAPassedCheckIsNotValid() throws Exception {
        when(scalableTopics.getSegmentStatsAsync(anyString(), anyLong())).thenReturn(completedFuture(stats(DRAINED)));
        Path directory = Files.createTempDirectory("coordination");

        // The applications never told that they had committed every message
        check.run(directory, "run-1", 0);
        assertThatThrownBy(() -> check.requirePassed()).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("weren't checked for a backlog");
        assertThat(check.failure()).isNotDone();

        Files.writeString(directory.resolve("committed-run-1"), "complete\n");
        check.run(directory, "run-1", 10);
        check.requirePassed();
        assertThat(directory.resolve("drained-run-1")).exists();
    }

    @Test
    public void theLauncherWaitsForTheCheckAndTheClosing() {
        assertThat(PerformanceLauncher.workloadLimitSeconds(240, null, 2)).isEqualTo(300);
        // 30 s that the applications wait longer than the check, and 120 s for the check and each application's pods
        assertThat(PerformanceLauncher.workloadLimitSeconds(240,
                new IotScenario.AcknowledgmentBatch("plain", 10, null, 120, null), 2)).isEqualTo(690);
    }

    @Test
    public void failsWithoutSegments() throws Exception {
        when(scalableTopics.getMetadataAsync(any()))
                .thenReturn(completedFuture(ScalableTopicMetadata.builder().epoch(0).segments(Map.of()).build()));

        assertThatThrownBy(() -> check.awaitDrained(300)).hasMessageContaining("no segments to check");
    }
}
