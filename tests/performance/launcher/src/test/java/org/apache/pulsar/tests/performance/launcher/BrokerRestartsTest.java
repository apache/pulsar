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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.testng.annotations.Test;

public class BrokerRestartsTest {
    private static final String STOPPED = "2026-12-28 20:00:00,000 INFO waiting for broker to stop\n"
            + "2026-12-28 20:00:03,000 INFO stopped: broker (exit status %d)\n";
    private static final String CLOSED = "2026-12-28T20:00:02,000+0000 [shutdown] INFO "
            + " org.apache.pulsar.broker.PulsarService - %s\nother\n";

    @Test
    public void tellsAGracefulStopFromAKillAndAnError() {
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(143), CLOSED.formatted("Closed"))).isEqualTo("graceful");
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(143), CLOSED.formatted("Closed (shutdown timeout)")))
                .isEqualTo("Closed (shutdown timeout)");
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(143), CLOSED.formatted("Closed with errors {a=b}")))
                .isEqualTo("Closed with errors");
        // Not known to have closed, or an end that a stop doesn't have
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(143), "Closed")).isNull();
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(134), CLOSED.formatted("Closed"))).isNull();
        assertThat(BrokerRestarts.outcome(STOPPED.formatted(1), CLOSED.formatted("Closed (shutdown timeout)")))
                .isNull();
        assertThat(BrokerRestarts.outcome("", CLOSED.formatted("Closed"))).isNull();
        assertThat(BrokerRestarts.outcome("""
                2026-12-28 20:01:30,000 WARN killing 'broker' (52) with SIGKILL
                2026-12-28 20:01:30,010 WARN stopped: broker (terminated by SIGKILL)
                """, CLOSED.formatted("Closed"))).isNull();
    }

    @Test
    public void acceptsOnlyAKillAsTheEndOfAKilledBroker() {
        String killed = "2026-12-30 01:00:00,000 WARN exited: broker (terminated by SIGKILL; not expected)\n";
        assertThat(BrokerRestarts.killOutcome(killed, "INFO other\n")).isEqualTo("killed");
        assertThat(BrokerRestarts.killOutcome(killed, "INFO PulsarService - Closing PulsarService\n")).isNull();
        assertThat(BrokerRestarts.killOutcome(killed.replace("SIGKILL", "SIGABRT"), "")).isNull();
        assertThat(BrokerRestarts.killOutcome("INFO exited: broker (exit status 1; not expected)\n", "")).isNull();
        assertThat(BrokerRestarts.killOutcome("", "")).isNull();
    }

    @Test
    public void readsHowLongTheUnloadingTook() {
        assertThat(BrokerRestarts.unloadSeconds("INFO other\nINFO BrokerService - Unloading namespace-bundles completed"
                + " in seconds {closeTopicsTimeSeconds=2.25, size=70}")).isEqualTo(2.25);
        assertThat(BrokerRestarts.unloadSeconds("INFO other closeTopicsTimeSeconds=1.0")).isNull();
    }

    @Test
    public void findsTheBundleOfATopicByItsNamesHash() {
        // The CRC-32 of 123456789 is 0xcbf43926
        assertThat(BrokerRestarts.contains("public/restarts/0xcbf43926_0xcbf43927", "123456789")).isTrue();
        assertThat(BrokerRestarts.contains("public/restarts/0xcbf43925_0xcbf43926", "123456789")).isFalse();
        assertThat(BrokerRestarts.contains("public/restarts/0x80000000_0xffffffff", "123456789")).isTrue();
    }

    @Test
    public void takesEachSourcesLongestGapInTheWindow() throws Exception {
        Path file = Files.createTempFile("source-gaps", ".csv");
        // Received at 100, 1000, 1040, 1340 and 9340; and at 1950, 2050
        Files.write(file, List.of("topic,firstEpochMs,gapsMillis", "p0,100,900 40 300 8000", "p1,1950,100"));
        // The first gap ended at the window's start, and the last ones go on at its end
        assertThat(BrokerRestarts.gaps(List.of(file, file), 1_000, 2_000))
                .isEqualTo(new BrokerRestarts.Gaps(4, 50, 660, 660, true));
        assertThat(BrokerRestarts.gaps(List.of(file), 1_020, 1_500))
                .isEqualTo(new BrokerRestarts.Gaps(1, 300, 300, 300, false));
        // One that ended is as long as the one that goes on
        assertThat(BrokerRestarts.gaps(List.of(file), 1_000, 1_640))
                .isEqualTo(new BrokerRestarts.Gaps(1, 300, 300, 300, true));
        // One without a message in the window
        assertThat(BrokerRestarts.gaps(List.of(file), 5_000, 6_000))
                .isEqualTo(new BrokerRestarts.Gaps(2, 3_950, 4_660, 4_660, true));
        assertThat(BrokerRestarts.gaps(List.of(file), 0, 50)).isEqualTo(new BrokerRestarts.Gaps(0, 0, 0, 0, false));
        Files.delete(file);
    }

    @Test
    public void keepsTheGapsOfTheApplicationsThatReadABacklogApart() throws Exception {
        IotScenario scenario = mock(IotScenario.class);
        when(scenario.applicationCount()).thenReturn(3);
        when(scenario.joinSeconds(2)).thenReturn(1);
        Path directory = Files.createTempDirectory("applications");
        // Received all the time, but for 200 ms after 5000 and, by the late application, 3 s after 5500
        String live = "100" + " 100".repeat(49) + " 200" + " 100".repeat(150);
        String late = "100" + " 100".repeat(34) + " 3000" + " 100".repeat(150);
        for (int i = 0; i < 3; i++) {
            when(scenario.subscriptionName(i)).thenReturn("app-" + i);
            Files.createDirectory(directory.resolve("app-" + i));
            Files.write(directory.resolve("app-" + i).resolve(BrokerRestarts.GAPS_FILE), List.of(
                    "topic,firstEpochMs,gapsMillis", i == 2 ? "p0,2000," + late : "p0,0," + live));
        }
        BrokerRestarts.Restart restart = new BrokerRestarts.Restart("b", 5_000, 5_100, 5_200, 5_300, "graceful", null,
                1, 1, 1, null, null, null, null);

        // The window ends 10 s after the last source delivered again, so the time before the restart is too short
        BrokerRestarts.Restart kept = BrokerRestarts.withGaps(List.of(restart), scenario, 1, 0, directory).get(0);
        assertThat(kept.gaps()).isEqualTo(new BrokerRestarts.Gaps(2, 200, 200, 200, false));
        assertThat(kept.lateGaps()).isEqualTo(new BrokerRestarts.Gaps(1, 3_000, 3_000, 3_000, false));
        assertThat(kept.undisturbed()).isNull();
        assertThat(kept.lateUndisturbed()).isNull();

        // Long enough for the applications that were there from the start, but not for the one that joined later
        kept = BrokerRestarts.withGaps(List.of(restart), scenario, 1, -6_300, directory).get(0);
        assertThat(kept.undisturbed()).isEqualTo(new BrokerRestarts.Gaps(2, 100, 100, 100, false));
        assertThat(kept.lateUndisturbed()).isNull();

        // Each restart has a window of its own
        BrokerRestarts.Restart last = new BrokerRestarts.Restart("c", 9_000, 9_100, 9_200, 9_300, "graceful", null, 1,
                1, 1, null, null, null, null);
        List<BrokerRestarts.Restart> both = BrokerRestarts.withGaps(List.of(restart, last), scenario, 1, 0, directory);
        assertThat(both).extracting(made -> made.gaps().longestMillis()).containsExactly(200L, 100L);
        assertThat(both).extracting(made -> made.lateGaps().longestMillis()).containsExactly(3_000L, 100L);
        // It had received from every source when this one's undisturbed time began
        BrokerRestarts.Restart later = new BrokerRestarts.Restart("b", 13_000, 13_010, 13_020, 13_030, "graceful",
                null, 1, 1, 1, null, null, null, null);
        kept = BrokerRestarts.withGaps(List.of(later), scenario, 1, 0, directory).get(0);
        assertThat(kept.lateUndisturbed()).isEqualTo(new BrokerRestarts.Gaps(1, 3_000, 3_000, 3_000, false));

        // It has to have opened, received from every source at the first stop, and be behind at the last one
        Path summary = directory.resolve("app-2").resolve("application-summary.json");
        String behind = "{\"tracksCatchUp\": true, \"openedEpochMs\": %d, \"firstCaughtUpEpochMs\": %d}";
        Files.writeString(summary, behind.formatted(1_900, 9_001));
        BrokerRestarts.requireBacklogRead(List.of(restart, last), scenario, 1, directory);
        assertThatThrownBy(() -> BrokerRestarts.requireBacklogRead(List.of(restart, last), scenario, 2, directory))
                .hasMessageContaining("app-2 hadn't opened its pods and received");
        BrokerRestarts.Restart early = new BrokerRestarts.Restart("b", 1_950, 1_960, 1_970, 1_980, "graceful", null, 1,
                1, 1, null, null, null, null);
        assertThatThrownBy(() -> BrokerRestarts.requireBacklogRead(List.of(early, last), scenario, 1, directory))
                .hasMessageContaining("have it join earlier");
        Files.writeString(summary, behind.formatted(5_001, 0));
        assertThatThrownBy(() -> BrokerRestarts.requireBacklogRead(List.of(restart, last), scenario, 1, directory))
                .hasMessageContaining("have it join earlier");
        // Between the stops
        Files.writeString(summary, behind.formatted(1_900, 7_000));
        assertThatThrownBy(() -> BrokerRestarts.requireBacklogRead(List.of(restart, last), scenario, 1, directory))
                .hasMessageContaining("app-2 had caught up");

        // Without a late application, there is nothing about one
        when(scenario.applicationCount()).thenReturn(2);
        kept = BrokerRestarts.withGaps(List.of(restart), scenario, 1, 0, directory).get(0);
        assertThat(kept.gaps().count()).isEqualTo(2);
        assertThat(kept.lateGaps()).isNull();

        assertThatThrownBy(() -> BrokerRestarts.withGaps(List.of(restart), scenario, 2, 0, directory))
                .hasMessageContaining("recorded 2 sources, not 4");
        FileUtils.deleteDirectory(directory.toFile());
    }

    @Test
    public void failsWhenTheBacklogWasReadBeforeTheLastStop() throws Exception {
        String summary = "{\"tracksCatchUp\": %s, \"firstCaughtUpEpochMs\": %d}";
        ObjectMapper mapper = new ObjectMapper();
        // Never, and after the stop
        BrokerRestarts.requireBehind("app", mapper.readTree(summary.formatted(true, 0)), 5_000);
        BrokerRestarts.requireBehind("app", mapper.readTree(summary.formatted(true, 5_001)), 5_000);
        assertThatThrownBy(() -> BrokerRestarts.requireBehind("app",
                mapper.readTree(summary.formatted(true, 4_000)), 5_000))
                .hasMessageContaining("app had caught up with a partition or segment 1000 ms before the last");
        for (String unknown : List.of(summary.formatted(false, 0), "{\"tracksCatchUp\": true}",
                "{\"tracksCatchUp\": true, \"firstCaughtUpEpochMs\": null}")) {
            assertThatThrownBy(() -> BrokerRestarts.requireBehind("app", mapper.readTree(unknown), 5_000))
                    .hasMessageContaining("or it isn't known when");
        }
    }

    @Test
    public void hasTheSupervisorGiveTheBrokerTimeToStop() throws Exception {
        Path directory = Files.createTempDirectory("supervisor");
        Path file = BrokerRestarts.writeSupervisorFile(directory, 90);
        assertThat(file).content().contains("stopwaitsecs=90\n", "autostart=true\n", "autorestart=false\n",
                "command=/pulsar/bin/pulsar broker\n");
        Files.delete(file);
        Files.delete(directory);
    }
}
