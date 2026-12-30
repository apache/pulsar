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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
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
                .isEqualTo(new BrokerRestarts.Gaps(4, 50, 660, 660));
        assertThat(BrokerRestarts.gaps(List.of(file), 1_020, 1_500))
                .isEqualTo(new BrokerRestarts.Gaps(1, 300, 300, 300));
        // One without a message in the window
        assertThat(BrokerRestarts.gaps(List.of(file), 5_000, 6_000))
                .isEqualTo(new BrokerRestarts.Gaps(2, 3_950, 4_660, 4_660));
        assertThat(BrokerRestarts.gaps(List.of(file), 0, 50)).isEqualTo(new BrokerRestarts.Gaps(0, 0, 0, 0));
        Files.delete(file);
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
