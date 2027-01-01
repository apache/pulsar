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
package org.apache.pulsar.tests.performance.tools;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.tests.performance.common.YamlScenarioLoader;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;
import picocli.CommandLine;

public class IotScenarioTest {
    @Test
    public void directCommandsDefaultCoordinationDirectoryAndRequireRunIdOnlyForWarmup() throws Exception {
        Path config = Files.createTempFile("iot-scenario", ".yaml");
        try {
            YamlScenarioLoader loader = new YamlScenarioLoader();
            for (String command : new String[] {"iot-produce", "iot-consume"}) {
                List<String> arguments = new ArrayList<>(List.of(command, "--config", config.toString(),
                        "--output", "results"));
                var parsed = new CommandLine(new PerformanceTool()).parseArgs(arguments.toArray(String[]::new));
                var tool = (PerformanceTool.ScenarioCommand) parsed.subcommand().commandSpec().userObject();
                assertThat(tool.coordinationDirectory()).isEqualTo(Path.of("results/coordination"));
                loader.mapper().writeValue(config.toFile(),
                        Map.of("workloads", Map.of("iotTelemetry", scenario(0, 0, 0, 100))));
                assertThat(tool.scenario().warmupMessageCount()).isZero();

                loader.mapper().writeValue(config.toFile(),
                        Map.of("workloads", Map.of("iotTelemetry", scenario(0, 10, 0, 100))));
                assertThatThrownBy(tool::scenario).isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("--run-id");
                arguments.addAll(List.of("--run-id", "shared-run", "--coordination-directory", "shared"));
                parsed = new CommandLine(new PerformanceTool()).parseArgs(arguments.toArray(String[]::new));
                tool = (PerformanceTool.ScenarioCommand) parsed.subcommand().commandSpec().userObject();
                assertThat(tool.scenario().warmupMessageCount()).isEqualTo(10);
                assertThat(tool.runId).isEqualTo("shared-run");
                assertThat(tool.coordinationDirectory()).isEqualTo(Path.of("shared"));
            }
        } finally {
            Files.deleteIfExists(config);
        }
    }

    @Test
    public void calculatesRateLimitedWarmupAndMeasurementCounts() {
        IotScenario scenario = scenario(20, 0, 1000, 0);

        assertThat(scenario.warmupMessageCount()).isEqualTo(20_000);
        assertThat(scenario.measurementMessageCount()).isEqualTo(120_000);
        assertThat(scenario.messageCount()).isEqualTo(140_000);
    }

    @Test
    public void calculatesUnrestrictedWarmupAndMeasurementCounts() {
        IotScenario scenario = scenario(0, 1_000_000, 0, 5_000_000);

        assertThat(scenario.warmupMessageCount()).isEqualTo(1_000_000);
        assertThat(scenario.measurementMessageCount()).isEqualTo(5_000_000);
        assertThat(scenario.messageCount()).isEqualTo(6_000_000);
    }

    @Test
    public void calculatesMultipleWarmupRounds() {
        IotScenario scenario = scenario(0, 500_000, 2, 5, 0, 5_000_000);

        assertThat(scenario.warmupMessageCountPerRound()).isEqualTo(500_000);
        assertThat(scenario.warmupMessageCount()).isEqualTo(1_000_000);
        assertThat(scenario.messageCount()).isEqualTo(6_000_000);
        assertThat(scenario.warmupRoundDelaySeconds()).isEqualTo(5);
    }

    @Test
    public void defaultsMissingWarmupRoundsToOne() {
        IotScenario scenario = scenario(0, 1_000, 0, 0, 0, 5_000);

        assertThat(scenario.warmupRounds()).isEqualTo(1);
        assertThat(scenario.warmupMessageCount()).isEqualTo(1_000);
    }

    @Test
    public void applicationsThatJoinLaterRequireARunId() throws Exception {
        Path config = Files.createTempFile("iot-scenario", ".yaml");
        try {
            YamlScenarioLoader loader = new YamlScenarioLoader();
            loader.mapper().writeValue(config.toFile(), Map.of("workloads", Map.of("iotTelemetry",
                    scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null,
                            List.of(0, 20), null)))));
            List<String> arguments = new ArrayList<>(List.of("iot-consume", "--config", config.toString(),
                    "--output", "results"));
            var parsed = new CommandLine(new PerformanceTool()).parseArgs(arguments.toArray(String[]::new));
            var tool = (PerformanceTool.ScenarioCommand) parsed.subcommand().commandSpec().userObject();
            assertThatThrownBy(tool::scenario).isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("join later require the same --run-id");
            arguments.addAll(List.of("--run-id", "shared-run"));
            parsed = new CommandLine(new PerformanceTool()).parseArgs(arguments.toArray(String[]::new));
            tool = (PerformanceTool.ScenarioCommand) parsed.subcommand().commandSpec().userObject();
            assertThat(tool.scenario().joinSeconds(1)).isEqualTo(20);
        } finally {
            Files.deleteIfExists(config);
        }
    }

    @Test
    public void joinsApplicationsLater() {
        IotScenario scenario = scenario(new IotScenario.Applications(3, 2, "app-", new IotScenario.Client(2, 2), null,
                List.of(0, 20, 20), null));
        assertThat(scenario.joinSeconds(0)).isZero();
        assertThat(scenario.joinSeconds(1)).isEqualTo(20);
        assertThat(scenario.hasLateApplications()).isTrue();
        assertThat(scenario.applications().caughtUpLatencyMillis())
                .isEqualTo(IotScenario.Applications.DEFAULT_CAUGHT_UP_LATENCY_MILLIS);
        // without the setting, every application joins at the start
        IotScenario atStart = scenario(new IotScenario.Applications(3, 2, "app-", new IotScenario.Client(2, 2), null));
        assertThat(atStart.joinSeconds(2)).isZero();
        assertThat(atStart.hasLateApplications()).isFalse();
    }

    @Test
    public void preparesTheJoinOfApplicationsThatSkipMessages() {
        IotScenario scenario = unbatched(new IotScenario.Applications(3, 2, "app-", new IotScenario.Client(2, 2), null,
                List.of(0, 30, 20), null, List.of(0L, 100L, 0L), true));
        assertThat(scenario.skipMessages(1)).isEqualTo(100);
        assertThat(scenario.skipMessages(2)).isZero();
        // 100 of each of the 2 topics
        assertThat(scenario.expectedMessageCount(1)).isEqualTo(800);
        assertThat(scenario.expectedMessageCount(2)).isEqualTo(1_000);
        assertThat(scenario.preparesJoin()).isTrue();
        assertThat(scenario.earliestLateJoinSeconds()).isEqualTo(20);
        IotScenario withoutPreparation = scenario(new IotScenario.Applications(3, 2, "app-",
                new IotScenario.Client(2, 2), null, List.of(0, 30, 20), null));
        assertThat(withoutPreparation.skipMessages(1)).isZero();
        assertThat(withoutPreparation.expectedMessageCount(1)).isEqualTo(1_000);
        assertThat(withoutPreparation.preparesJoin()).isFalse();
    }

    @Test
    public void rejectsInvalidJoinPreparations() {
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null, List.of(10L), false)))
                .hasMessageContaining("skipMessages must have a value for each of the 2 applications");
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null, List.of(0L, -1L), false))).hasMessageContaining("must be at least 0");
        // an application that receives from the start can't skip
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null, List.of(10L, 10L), false)))
                .hasMessageContaining("only an application that joins later");
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, List.of(0L, 10L), false))).hasMessageContaining("only an application that joins");
        // 500 of each of the 2 topics are all of the 1,000 messages
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null, List.of(0L, 500L), false))).hasMessageContaining("must leave messages");
        // the launcher skips entries, which are messages only without batching
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null, List.of(0L, 10L), false)))
                .hasMessageContaining("needs gateways.producer.batchingEnabled: false");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 0), null, null, true))).hasMessageContaining("unloadBeforeJoin needs an application");
    }

    @Test
    public void resetsTheSubscriptionsOfLateApplications() {
        IotScenario scenario = unbatched(new IotScenario.Applications(3, 2, "app-", new IotScenario.Client(2, 2), null,
                List.of(0, 30, 30), null, null, false, List.of(-1L, 5_000L, -1L)));
        assertThat(scenario.resetToMillis(0)).isEqualTo(-1);
        assertThat(scenario.resetToMillis(1)).isEqualTo(5_000);
        assertThat(scenario.resetsSubscriptions()).isTrue();
        assertThat(scenario.preparesJoin()).isTrue();
        assertThat(scenario.startsAtFirstSequence(1)).isTrue();
        assertThat(scenario.startsAtFirstSequence(2)).isFalse();
        // only a late application resets, unbatched, and doesn't also skip
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, null, false, List.of(5_000L, -1L))))
                .hasMessageContaining("only an application that joins later");
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, List.of(0L, 10L), false, List.of(-1L, 5_000L))))
                .hasMessageContaining("can't also skip messages");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, null, false, List.of(-1L, 5_000L))))
                .hasMessageContaining("resetToMillis needs gateways.producer.batchingEnabled: false");
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, null, false, List.of(-2L, 5_000L))))
                .hasMessageContaining("-1 for none, or at least 0");
    }

    @Test
    public void choosesTheSubscriptionType() {
        IotScenario keyShared = scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null));
        assertThat(keyShared.subscriptionType()).isEqualTo(SubscriptionType.Key_Shared);
        assertThat(keyShared.keepsDeviceOrder()).isTrue();
        IotScenario shared = scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null,
                null, null, null, false, null, "Shared"));
        assertThat(shared.subscriptionType()).isEqualTo(SubscriptionType.Shared);
        assertThat(shared.keepsDeviceOrder()).isFalse();
        assertThat(scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, null,
                null, null, false, null, "Failover")).keepsDeviceOrder()).isTrue();
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, null, false, null, "Exclusive")))
                .hasMessageContaining("applications.subscriptionType must be one of [Key_Shared, Shared, Failover]");
        // skipping and resetting expect each device's messages from the first one received, in order
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, List.of(0L, 10L), false, null, "Shared")))
                .hasMessageContaining("need a subscription type that keeps each device's order");
        assertThatThrownBy(() -> unbatched(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, null, false, List.of(-1L, 5_000L), "Shared")))
                .hasMessageContaining("need a subscription type that keeps each device's order");
        // a scenario file without the setting keeps Key_Shared
        IotScenario.Applications fromYaml = new YamlScenarioLoader().mapper().convertValue(Map.of("count", 2,
                "podsPerApplication", 2, "subscriptionPrefix", "app-", "client",
                Map.of("ioThreads", 2, "listenerThreads", 2)), IotScenario.Applications.class);
        assertThat(scenario(fromYaml).subscriptionType()).isEqualTo(SubscriptionType.Key_Shared);
    }

    @Test
    public void partitionsTheTopics() {
        IotScenario plain = scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null));
        assertThat(plain.topics().partitioned()).isFalse();
        assertThat(plain.statsTopicNames()).containsExactly("persistent://public/default/iot-0",
                "persistent://public/default/iot-1");
        IotScenario partitioned = withTopics(new IotScenario.Topics(2, "persistent://public/default/iot-", 2),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null));
        assertThat(partitioned.topicNames()).containsExactly("persistent://public/default/iot-0",
                "persistent://public/default/iot-1");
        assertThat(partitioned.statsTopicNames()).containsExactly("persistent://public/default/iot-0-partition-0",
                "persistent://public/default/iot-0-partition-1", "persistent://public/default/iot-1-partition-0",
                "persistent://public/default/iot-1-partition-1");
        assertThatThrownBy(() -> withTopics(new IotScenario.Topics(2, "persistent://public/default/iot-", -1),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)))
                .hasMessageContaining("topics.partitions must not be negative");
        // the launcher prepares a join with each topic's stats
        assertThatThrownBy(() -> withTopics(new IotScenario.Topics(2, "persistent://public/default/iot-", 2),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, List.of(0, 30), null,
                        null, true)))
                .hasMessageContaining("topics.partitions doesn't support");
        // each partition of each topic has to deliver a recent message
        IotScenario late = withTopics(new IotScenario.Topics(2, "persistent://public/default/iot-", 2),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, List.of(0, 30), null));
        assertThat(late.catchUpSources()).isEqualTo(4);
        assertThatThrownBy(() -> withTopics(new IotScenario.Topics(2, "non-persistent://public/default/iot-", 2),
                late.applications())).hasMessageContaining("needs persistent topics");
        assertThat(plain.catchUpSources()).isEqualTo(2);
        // a scenario file without the setting keeps non-partitioned topics
        IotScenario.Topics fromYaml = new YamlScenarioLoader().mapper().convertValue(Map.of("count", 2,
                "prefix", "persistent://public/default/iot-"), IotScenario.Topics.class);
        assertThat(fromYaml.partitions()).isZero();
    }

    @Test
    public void keepsTheLatestStateOfASubscription() {
        IotScenario latest = scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null,
                null, null, null, false, null, null, "latestState"));
        assertThat(latest.applications().keepsLatestState()).isTrue();
        assertThat(latest.applications().readsCompacted()).isFalse();
        assertThat(latest.handsOverFinalSequences()).isTrue();
        // a redelivered older message would look like a state going back
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, null, false, null, "Shared", "latestState")))
                .hasMessageContaining("applications.mode latestState needs a subscription type that keeps each"
                        + " device's order");
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(new IotScenario.PodRestarts(30, 0.5)),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, null, null, null,
                        false, null, null, "latestState")))
                .hasMessageContaining("doesn't support behaviors.podRestarts");
    }

    @Test
    public void subscribesByPattern() {
        IotScenario.Topics byPattern = new IotScenario.Topics(2, "persistent://public/default/iot-site-", null, 30);
        assertThat(byPattern.subscribedByPattern()).isTrue();
        assertThat(byPattern.pattern().matcher("persistent://public/default/iot-site-17").matches()).isTrue();
        assertThat(byPattern.pattern().matcher("persistent://public/default/iot-site-app-0-DLQ").matches()).isFalse();
        assertThat(withTopics(byPattern, new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null)).topics().patternDiscoverySeconds()).isEqualTo(30);
        assertThatThrownBy(() -> withTopics(new IotScenario.Topics(2, "persistent://public/default/iot.site-", null,
                30), new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)))
                .hasMessageContaining("needs a topics.prefix without regular expression characters");
        assertThatThrownBy(() -> withTopics(new IotScenario.Topics(2, "non-persistent://public/default/iot-site-", 2,
                30), new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)))
                .hasMessageContaining("topics.patternDiscoverySeconds needs persistent topics");
        assertThat(withTopics(new IotScenario.Topics(2, "persistent://public/default/iot-site-", 2, 30),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)).topics()
                .subscribedByPattern()).isTrue();
        assertThat(new IotScenario.Topics(2, "persistent://public/default/iot-").subscribedByPattern()).isFalse();
    }

    @Test
    public void choosesTheMode() {
        assertThat(scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null))
                .applications().readsCompacted()).isFalse();
        IotScenario readers = scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null,
                null, null, null, false, null, null, "compactedReaders"));
        assertThat(readers.applications().readsCompacted()).isTrue();
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, null, false, null, null, "tableView")))
                .hasMessageContaining("applications.mode must be one of [subscription, compactedReaders, latestState]");
        // a reading pod rebuilds the state from the start at any time, so it doesn't join later
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 30), null, null, false, null, null, "compactedReaders")))
                .hasMessageContaining("applications.mode compactedReaders doesn't support");
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 1_000, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, null, null, null,
                        false, null, null, "compactedReaders"), null, 300))
                .hasMessageContaining("applications.mode compactedReaders doesn't support");
        // a scenario file without the setting keeps the subscription
        IotScenario.Applications fromYaml = new YamlScenarioLoader().mapper().convertValue(Map.of("count", 2,
                "podsPerApplication", 2, "subscriptionPrefix", "app-", "client",
                Map.of("ioThreads", 2, "listenerThreads", 2)), IotScenario.Applications.class);
        assertThat(fromYaml.mode()).isEqualTo("subscription");
    }

    @Test
    public void chunksLargeMessages() {
        IotScenario.Producer unbatchedChunks = new IotScenario.Producer(2, 2, 100, false, true, null, null, 131_072);
        IotScenario chunked = new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(1_048_576),
                new IotScenario.Devices(1_000), new IotScenario.Gateways(10, unbatchedChunks, null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2, 16), null), null, 300);
        assertThat(chunked.gateways().producer().chunkMaxMessageSizeBytes()).isEqualTo(131_072);
        assertThat(chunked.applications().client().receiverQueueSize()).isEqualTo(16);
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(1_048_576),
                new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null, null, 131_072),
                        null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, 300))
                .hasMessageContaining("needs batchingEnabled: false");
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(1_048_576),
                new IotScenario.Devices(1_000), new IotScenario.Gateways(10, unbatchedChunks, null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null, null, null, null,
                        false, null, "Shared"), null, 300))
                .hasMessageContaining("needs a subscription type other than Shared");
        // compaction would keep only a message's last chunk
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(1_048_576),
                new IotScenario.Devices(1_000), new IotScenario.Gateways(10, unbatchedChunks, null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null, null, null, null,
                        false, null, null, "compactedReaders"), null, 300))
                .hasMessageContaining("chunkMaxMessageSizeBytes doesn't support applications.mode compactedReaders");
    }

    @Test
    public void schedulesTheDelivery() {
        IotScenario.Applications shared = new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, null, false, null, "Shared");
        IotScenario.ScheduledDelivery scheduled = new IotScenario.ScheduledDelivery(1_000, 60_000, null);
        assertThat(scheduled.earlyToleranceMillis()).isEqualTo(1_000);
        assertThat(withBehaviors(new IotScenario.Behaviors(null, null, null, scheduled, null), shared).behaviors()
                .scheduledDelivery().enabled()).isTrue();
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null, null, scheduled, null),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)))
                .hasMessageContaining("behaviors.scheduledDelivery needs applications.subscriptionType Shared");
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null, null,
                new IotScenario.ScheduledDelivery(2_000, 1_000, null), null), shared))
                .hasMessageContaining("0 <= minDelayMillis <= maxDelayMillis");
        // the last message is delivered 200 s after the measurement's 120 s
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null, null,
                new IotScenario.ScheduledDelivery(0, 200_000, null), null), shared))
                .hasMessageContaining("timeoutSeconds is 300, but the last scheduled message is delivered 200 s"
                        + " after the warmup and the measurement, which take 120 s, so set timeoutSeconds to at"
                        + " least 320");
    }

    @Test
    public void failsAndRetriesMessages() {
        assertThat(new IotScenario.ProcessingFailures(0.05, 0.01, null, null, null).retry()).isEqualTo("negativeAck");
        IotScenario.ProcessingFailures failures =
                new IotScenario.ProcessingFailures(0.05, 0.01, "retryTopic", null, null);
        assertThat(failures.maxRedeliveries()).isEqualTo(3);
        long poison = 0;
        long transientFailures = 0;
        for (long sequence = 0; sequence < 100_000; sequence++) {
            if (failures.poison(7, sequence)) {
                poison++;
                // a poison message fails every attempt
                assertThat(failures.fails(7, sequence, 10)).isTrue();
            } else if (failures.fails(7, sequence, 0)) {
                transientFailures++;
                // the same messages fail their second attempt, and succeed by their third
                assertThat(failures.fails(7, sequence, 1)).isTrue();
                assertThat(failures.fails(7, sequence, 2)).isFalse();
            }
        }
        assertThat(poison).isBetween(800L, 1_200L);
        assertThat(transientFailures).isBetween(4_500L, 5_500L);
        IotScenario.Applications shared = new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, null, null, null, false, null, "Shared");
        assertThat(withBehaviors(new IotScenario.Behaviors(null, null, failures), shared)
                .handsOverFinalSequences()).isTrue();
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null, failures),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null)))
                .hasMessageContaining("behaviors.processingFailures needs applications.subscriptionType Shared");
        // a late application's catch-up would count the retry topic as one of the topics
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null, failures),
                new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null, List.of(0, 30), null,
                        null, false, null, "Shared")))
                .hasMessageContaining("doesn't support applications.joinSeconds");
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null,
                new IotScenario.ProcessingFailures(0.05, 0, "retryTopic", null, 2)), shared))
                .hasMessageContaining("maxRedeliveries must be at least 3");
        // the test scenario's gateways batch, so negative acknowledgments can't count the attempts
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null,
                new IotScenario.ProcessingFailures(0.05, 0, null, null, null)), shared))
                .hasMessageContaining("behaviors.processingFailures.retry negativeAck needs no podRestarts");
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null, null,
                new IotScenario.ProcessingFailures(0.05, 0, "deadLetter", null, null)), shared))
                .hasMessageContaining("behaviors.processingFailures.retry must be one of [negativeAck, retryTopic]");
    }

    @Test
    public void validatesThePodPauses() {
        assertThat(withBehaviors(null).behaviors().podPauses().enabled()).isFalse();
        assertThat(withBehaviors(new IotScenario.Behaviors(null, new IotScenario.PodPauses(15, 0.1, 5000)))
                .behaviors().podPauses().enabled()).isTrue();
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null,
                new IotScenario.PodPauses(5, 0.1, 5000))))
                .hasMessageContaining("behaviors.podPauses.pauseMillis must be shorter than intervalSeconds");
        assertThatThrownBy(() -> withBehaviors(new IotScenario.Behaviors(null,
                new IotScenario.PodPauses(15, 1.5, 5000))))
                .hasMessageContaining("fraction must be from 0 to 1");
        // a scenario file with restarts only has no pauses
        IotScenario.Behaviors fromYaml = new YamlScenarioLoader().mapper().convertValue(
                Map.of("podRestarts", Map.of("intervalSeconds", 30, "fraction", 0.1)), IotScenario.Behaviors.class);
        assertThat(withBehaviors(fromYaml).behaviors().podPauses().enabled()).isFalse();
    }

    private static IotScenario withBehaviors(IotScenario.Behaviors behaviors) {
        return withBehaviors(behaviors,
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null));
    }

    private static IotScenario withBehaviors(IotScenario.Behaviors behaviors,
                                             IotScenario.Applications applications) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"), applications, behaviors, 300);
    }

    @Test
    public void choosesTheKeyType() {
        assertThat(withDevices(new IotScenario.Devices(1_000)).stringKeys()).isFalse();
        assertThat(withDevices(new IotScenario.Devices(1_000, "bytes")).stringKeys()).isFalse();
        assertThat(withDevices(new IotScenario.Devices(1_000, "string")).stringKeys()).isTrue();
        assertThatThrownBy(() -> withDevices(new IotScenario.Devices(1_000, "long")))
                .hasMessageContaining("devices.keyType must be one of [bytes, string], not long");
        // a scenario file without the setting keeps binary keys
        IotScenario.Devices fromYaml = new YamlScenarioLoader().mapper().convertValue(Map.of("count", 1_000),
                IotScenario.Devices.class);
        assertThat(withDevices(fromYaml).stringKeys()).isFalse();
    }

    private static IotScenario withDevices(IotScenario.Devices devices) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64), devices,
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, 300);
    }

    @Test
    public void rejectsInvalidJoinSettings() {
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(3, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), null))).hasMessageContaining("a value for each of the 3 applications");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, -1), null))).hasMessageContaining("must be at least 0");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 300), null))).hasMessageContaining("the latest join must be within timeoutSeconds");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, Arrays.asList(0, null), null))).hasMessageContaining("applications.joinSeconds must be");
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 20), 0))).hasMessageContaining("caughtUpLatencyMillis must be at least 1");
        // the joins count from the measurement's start, after 2 warmup rounds of 20 s with 2 s after each
        IotScenario.Warmup warmup = new IotScenario.Warmup(20, 0, 2, 2);
        assertThat(scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2), null,
                List.of(0, 255), null), warmup).joinSeconds(1)).isEqualTo(255);
        assertThatThrownBy(() -> scenario(new IotScenario.Applications(2, 2, "app-", new IotScenario.Client(2, 2),
                null, List.of(0, 256), null), warmup))
                .hasMessageContaining("the warmup (44 s) and the latest join must be within timeoutSeconds");
    }

    @Test
    public void rejectsTimeBasedWarmupWithoutRateLimit() {
        assertThatThrownBy(() -> scenario(20, 0, 0, 5_000_000))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void defaultsAnOmittedPrecreateConcurrency() {
        assertThat(new IotScenario.Producer(2, 2, 100, true, true, null).precreateConcurrency())
                .isEqualTo(IotScenario.Producer.DEFAULT_PRECREATE_CONCURRENCY);
    }

    @Test
    public void rejectsPrecreateConcurrencyBelowOne() {
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64), new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, 0), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, 300))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gateways.producer.precreateConcurrency must be at least 1");
    }

    @Test
    public void sendsFromOneThreadByDefault() {
        assertThat(scalable().gateways().producer().sendThreads()).isEqualTo(1);
        assertThat(scalable("gateways.producer.sendThreads", 4).gateways().producer().sendThreads()).isEqualTo(4);
    }

    @DataProvider
    public static Object[][] rejectedSendThreads() {
        // the setting that limits the threads, its value, and the threads
        return new Object[][] {{"gateways.count", 10, 0}, {"gateways.count", 10, 11},
                {"gateways.producer.maxOutstanding", 3, 4}, {"devices.count", 3, 4}};
    }

    @Test(dataProvider = "rejectedSendThreads")
    public void rejectsSendThreadsThatWouldHaveNothingToSend(String limit, int value, int sendThreads) {
        assertThatThrownBy(() -> scalable(limit, value, "gateways.producer.sendThreads", sendThreads))
                .hasStackTraceContaining("gateways.producer.sendThreads must be at least 1 and at most");
    }

    @Test
    public void rejectsABatchingDelayBelowOneMillisecond() {
        assertThatThrownBy(() -> new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64), new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null, 0), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, 300))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("gateways.producer.batchingMaxPublishDelayMillis must be at least 1");
    }

    @Test
    public void rejectsTwoWarmupLimits() {
        assertThatThrownBy(() -> scenario(20, 1_000, 1000, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void includesRateLimitedMessageWarmupInMinimumRuntime() {
        // 11 s for each of the 3 warmup rounds of 1,001 messages at 100 msg/s, 2 s between them and 120 s measured
        assertThatThrownBy(() -> scenario(0, 1_001, 3, 2, 100, 1_000, 158))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("timeoutSeconds is 158, but the workload needs 159 s: 39 s of warmup"
                        + " (3 round(s) of 11 s and a 2 s delay after each) and 120 s of measurement at 100 msg/s")
                .hasMessageContaining("set timeoutSeconds to at least 159, and better about 259");
    }

    private static IotScenario scenario(int warmupSeconds, long warmupMessages, int rate, long numberOfMessages) {
        return scenario(warmupSeconds, warmupMessages, 1, 0, rate, numberOfMessages);
    }

    private static IotScenario scenario(int warmupSeconds, long warmupMessages, int warmupRounds,
                                        int warmupRoundDelaySeconds, int rate, long numberOfMessages) {
        return scenario(warmupSeconds, warmupMessages, warmupRounds, warmupRoundDelaySeconds, rate, numberOfMessages,
                300);
    }

    private static IotScenario scenario(IotScenario.Applications applications) {
        return scenario(applications, new IotScenario.Warmup(0, 0, 1, 0));
    }

    private static IotScenario withTopics(IotScenario.Topics topics, IotScenario.Applications applications) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64), new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null), null),
                topics, applications, null, 300);
    }

    // The gateways without batching, as skipping messages needs
    private static IotScenario unbatched(IotScenario.Applications applications) {
        return new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(120, 1_000), 0, new IotScenario.Payload(64), new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, false, true, null), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"), applications, null, 300);
    }

    private static IotScenario scenario(IotScenario.Applications applications, IotScenario.Warmup warmup) {
        // a time-based warmup needs a rate
        return new IotScenario("pulsar://localhost:6650", warmup, new IotScenario.Measurement(120, 1_000),
                warmup.seconds() > 0 ? 100 : 0, new IotScenario.Payload(64), new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, null), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"), applications, null, 300);
    }

    private static IotScenario scenario(int warmupSeconds, long warmupMessages, int warmupRounds,
                                        int warmupRoundDelaySeconds, int rate, long numberOfMessages,
                                        int timeoutSeconds) {
        return new IotScenario("pulsar://localhost:6650",
                new IotScenario.Warmup(warmupSeconds, warmupMessages, warmupRounds, warmupRoundDelaySeconds),
                new IotScenario.Measurement(120, numberOfMessages), rate, new IotScenario.Payload(64),
                new IotScenario.Devices(1_000),
                new IotScenario.Gateways(10, new IotScenario.Producer(2, 2, 100, true, true, 32), null),
                new IotScenario.Topics(2, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, timeoutSeconds);
    }

    // A valid scenario with scalable topics as a scenario file has it, with the settings in the arguments, by their
    // paths, set to the values after them; null removes a setting
    private static IotScenario scalable(Object... settings) {
        YamlScenarioLoader loader = new YamlScenarioLoader();
        ObjectNode scenario = loader.mapper().createObjectNode();
        scenario.put("serviceUrl", "pulsar://localhost:6650").put("rate", 100).put("timeoutSeconds", 300);
        scenario.putObject("measurement").put("seconds", 120);
        scenario.putObject("payload").put("size", 64);
        scenario.putObject("devices").put("count", 1000).put("keyType", "string");
        scenario.putObject("behaviors");
        ObjectNode gateways = scenario.putObject("gateways").put("count", 10).put("clientCount", 2);
        gateways.putObject("producer").put("ioThreads", 1).put("listenerThreads", 1).put("maxOutstanding", 100)
                .put("batchingEnabled", true);
        scenario.putObject("topics").put("count", 2).put("prefix", "topic://public/default/iot-")
                .putObject("scalable").put("initialSegments", 4);
        scenario.putObject("applications").put("count", 2).put("podsPerApplication", 3)
                .put("subscriptionPrefix", "app-").put("clientCount", 6).put("scalableConsumer", "queue")
                .putObject("client").put("ioThreads", 1).put("listenerThreads", 1);
        for (int i = 0; i < settings.length; i += 2) {
            String path = (String) settings[i];
            int leaf = path.lastIndexOf('.');
            ObjectNode section = leaf < 0 ? scenario : (ObjectNode) scenario.at("/" + path.substring(0, leaf)
                    .replace('.', '/'));
            section.set(path.substring(leaf + 1), loader.mapper().valueToTree(settings[i + 1]));
        }
        try {
            return loader.mapper().treeToValue(scenario, IotScenario.class);
        } catch (JsonProcessingException e) {
            throw e.getCause() instanceof IllegalArgumentException invalid ? invalid
                    : new IllegalStateException(e);
        }
    }

    @Test
    public void choosesTheConsumersOfScalableTopics() {
        IotScenario queue = scalable();
        assertThat(queue.scalable()).isTrue();
        assertThat(queue.topics().scalable()).isEqualTo(new IotScenario.Scalable(4, false));
        assertThat(queue.streamConsumers()).isFalse();
        // a queue consumer shares a segment's messages with the others
        assertThat(queue.keepsDeviceOrder()).isFalse();
        assertThat(queue.applications().receiveThreads()).isEqualTo(1);
        assertThat(scalable("applications.receiveThreads", 4).applications().receiveThreads()).isEqualTo(4);
        IotScenario stream = scalable("applications.scalableConsumer", "stream");
        assertThat(stream.streamConsumers()).isTrue();
        assertThat(stream.keepsDeviceOrder()).isTrue();
        assertThat(scalable("topics.scalable.autoScale", true).topics().scalable().autoScale()).isTrue();
        // the segments' names come from the layout
        assertThatThrownBy(queue::statsTopicNames).isInstanceOf(IllegalStateException.class);
    }

    @DataProvider
    public static Object[][] unsupportedWithScalableTopics() {
        return new Object[][] {
                {"topics.partitions", 4, "topics.scalable or topics.partitions, not both"},
                {"topics.prefix", "persistent://public/default/iot-", "topics.prefix that starts with topic://"},
                {"topics.scalable.initialSegments", 0, "initialSegments must be at least 1"},
                {"topics.patternDiscoverySeconds", 5, "patternDiscoverySeconds"},
                {"devices.keyType", "bytes", "devices.keyType string"},
                {"gateways.clientCount", null, "needs gateways.clientCount and applications.clientCount"},
                {"applications.clientCount", null, "needs gateways.clientCount and applications.clientCount"},
                {"applications.scalableConsumer", null, "needs applications.scalableConsumer, one of [queue, stream]"},
                {"applications.scalableConsumer", "shared", "one of [queue, stream], not shared"},
                {"applications.subscriptionType", "Shared", "doesn't support applications.subscriptionType"},
                {"applications.acknowledgment", "cumulative", "doesn't support applications.subscriptionType and ack"},
                {"applications.skipMessages", List.of(0, 20), "skipMessages"},
                {"applications.mode", "compactedReaders", "needs applications.mode subscription"},
                {"applications.mode", "latestState", "needs applications.mode subscription"},
                {"applications.receiveThreads", 0, "receiveThreads must be at least 1"},
                {"applications.client.maxTotalReceiverQueueSize", 1000, "maxTotalReceiverQueueSize"},
                {"gateways.producer.chunkMaxMessageSizeBytes", 4096, "chunkMaxMessageSizeBytes"},
                {"behaviors.podPauses", Map.of("intervalSeconds", 30, "fraction", 0.5, "pauseMillis", 1000),
                        "doesn't support behaviors.podPauses"},
                {"behaviors.processingFailures", Map.of("fraction", 0.1), "processingFailures"},
                {"behaviors.scheduledDelivery", Map.of("maxDelayMillis", 1000), "scheduledDelivery"},
        };
    }

    @Test(dataProvider = "unsupportedWithScalableTopics")
    public void rejectsWhatScalableTopicsDoNotSupport(String setting, Object value, String message) {
        assertThatThrownBy(() -> scalable(setting, value)).isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Invalid IoT scenario: ").hasMessageContaining(message);
    }

    @Test
    public void rejectsTheQueueConsumersSettingsWithStreamConsumers() {
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream", "applications.receiveThreads", 2))
                .hasMessageContaining("receiveThreads must be at least 1, and 1 with applications.scalableConsumer");
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream",
                "applications.client.receiverQueueSize", 100))
                .hasMessageContaining("receiverQueueSize isn't a setting of applications.scalableConsumer stream");
        assertThat(scalable("applications.client.receiverQueueSize", 100).applications().client().receiverQueueSize())
                .isEqualTo(100);
    }

    @Test
    public void schedulesTheRestartsFromTheMeasurementsStart() {
        // Without startSeconds, nothing is scheduled and the gateways don't tell when the measurement starts
        IotScenario unscheduled = scalable("behaviors.podRestarts", Map.of("intervalSeconds", 30, "fraction", 0.1));
        assertThat(unscheduled.scheduledRestartRounds()).isZero();
        assertThat(unscheduled.awaitsMeasurementStart()).isFalse();
        IotScenario scheduled = scalable("measurement", Map.of("seconds", 120, "messages", 0), "timeoutSeconds", 600,
                "behaviors.podRestarts", Map.of("intervalSeconds", 30, "fraction", 0.5, "startSeconds", 15));
        assertThat(scheduled.awaitsMeasurementStart()).isTrue();
        // at 15, 45, 75 and 105 s
        assertThat(scheduled.scheduledRestartRounds()).isEqualTo(4);
        assertThat(scheduled.behaviors().podRestarts().podsPerRestart(3)).isEqualTo(2);
        // not at the measurement's end
        assertThat(scalable("measurement", Map.of("seconds", 120, "messages", 0), "timeoutSeconds", 600,
                "behaviors.podRestarts", Map.of("intervalSeconds", 30, "fraction", 0.5, "startSeconds", 30))
                .scheduledRestartRounds()).isEqualTo(3);
        // measurement.messages decide the measurement's length, and without a rate it isn't known
        Map<String, Object> restarts = Map.of("intervalSeconds", 30, "fraction", 0.5, "startSeconds", 15);
        assertThat(scalable("measurement", Map.of("seconds", 120, "messages", 6000), "rate", 100, "timeoutSeconds",
                600, "behaviors.podRestarts", restarts).scheduledRestartRounds()).isEqualTo(2);
        assertThatThrownBy(() -> scalable("measurement", Map.of("seconds", 120, "messages", 6000), "rate", 0,
                "warmup", Map.of("seconds", 0, "messages", 100, "rounds", 1, "roundDelaySeconds", 0),
                "timeoutSeconds", 600, "behaviors.podRestarts", restarts))
                .hasMessageContaining("behaviors.podRestarts.startSeconds needs");
        for (Map<String, Object> invalid : List.<Map<String, Object>>of(
                Map.of("intervalSeconds", 30, "fraction", 0.5, "startSeconds", 120),
                Map.of("intervalSeconds", 0, "fraction", 0.5, "startSeconds", 15),
                Map.of("intervalSeconds", 30, "fraction", 0.5, "startSeconds", -1))) {
            assertThatThrownBy(() -> scalable("measurement", Map.of("seconds", 120, "messages", 0), "timeoutSeconds",
                    600, "behaviors.podRestarts", invalid)).as(invalid.toString())
                    .hasMessageContaining("behaviors.podRestarts.startSeconds needs");
        }
    }

    @Test
    public void schedulesTheRestartsInAFractionalMeasurement() {
        // 50.5 s
        Object[] settings = {"rate", 100, "measurement", Map.of("messages", 5_050, "seconds", 1),
                "timeoutSeconds", 600};
        IotScenario scenario = scalable(with(settings, "behaviors.podRestarts",
                Map.of("startSeconds", 15, "intervalSeconds", 30, "fraction", 0.5)));
        assertThat(scenario.scheduledRestartRounds()).isEqualTo(2);
        // the first has to begin before the second, and the second before the end
        assertThat(scenario.restartRoundMillis(0)).isEqualTo(15_000);
        assertThat(scenario.restartRoundEndMillis(0)).isEqualTo(45_000);
        assertThat(scenario.restartRoundMillis(1)).isEqualTo(45_000);
        assertThat(scenario.restartRoundEndMillis(1)).isEqualTo(50_500);
        assertThat(scalable(with(settings, "behaviors.podRestarts",
                Map.of("startSeconds", 45, "intervalSeconds", 30, "fraction", 0.5))).scheduledRestartRounds())
                .isEqualTo(1);
    }

    @Test
    public void rejectsALastRestartRoundWithoutTimeForItsPods() {
        Map<String, Object> restarts = Map.of("startSeconds", 15, "intervalSeconds", 30, "fraction", 0.5);
        Object[] settings = {"rate", 5_000, "timeoutSeconds", 600, "behaviors.podRestarts", restarts};
        // The second round, at 45 s, has 1 ms, 1 ms less than 5 s, and 5 s
        assertThatThrownBy(() -> scalable(with(settings, "measurement", Map.of("messages", 225_001, "seconds", 1))))
                .hasMessageContaining("last round 45 s after the measurement starts, 0.001 s before its end, but the"
                        + " round needs 5 s");
        assertThatThrownBy(() -> scalable(with(settings, "measurement", Map.of("messages", 249_995, "seconds", 1))))
                .hasMessageContaining("the round needs 5 s");
        Object[] enough = with(settings, "measurement", Map.of("messages", 250_000, "seconds", 1));
        assertThat(scalable(enough).scheduledRestartRounds()).isEqualTo(2);
        // 10 pods, one after the other
        assertThatThrownBy(() -> scalable(with(enough, "applications.podsPerApplication", 20)))
                .hasMessageContaining("the round needs 10 s");
        // No other length of the measurement would do with these
        for (int interval : new int[] {2, 4}) {
            assertThatThrownBy(() -> scalable(with(enough, "behaviors.podRestarts",
                    Map.of("startSeconds", 15, "intervalSeconds", interval, "fraction", 0.5))))
                    .hasMessageContaining("intervalSeconds is " + interval + ", but with startSeconds it must be at"
                            + " least 5");
        }
        assertThat(scalable(with(enough, "behaviors.podRestarts",
                Map.of("startSeconds", 15, "intervalSeconds", 5, "fraction", 0.5))).scheduledRestartRounds())
                .isEqualTo(7);
    }

    @Test
    public void queueConsumersFailMessagesWithNegativeAcknowledgments() {
        Map<String, Object> failures = Map.of("fraction", 0.1, "poisonFraction", 0.01);
        IotScenario scenario = scalable("gateways.producer.batchingEnabled", false,
                "applications.drainCheckSeconds", 60, "applications.failOnRepublishedDuplicates", true,
                "behaviors.processingFailures", failures);
        assertThat(scenario.handsOverFinalSequences()).isTrue();
        assertThat(scenario.deadLetterTopicName(1)).isEqualTo("topic://public/default/iot-app-1-DLQ");
        assertThatThrownBy(() -> scalable("gateways.producer.batchingEnabled", false,
                "behaviors.processingFailures", Map.of("fraction", 0.1, "retry", "retryTopic")))
                .hasMessageContaining("needs retry negativeAck and applications.scalableConsumer queue");
        assertThatThrownBy(() -> scalable("gateways.producer.batchingEnabled", false,
                "applications.scalableConsumer", "stream", "behaviors.processingFailures", failures))
                .hasMessageContaining("needs retry negativeAck and applications.scalableConsumer queue");
        assertThatThrownBy(() -> scalable("gateways.producer.batchingEnabled", false,
                "applications.failOnRepublishedDuplicates", true,
                "behaviors.processingFailures", Map.of("fraction", 0.1, "retry", "retryTopic")))
                .hasMessageContaining("retryTopic, which publishes a message again");
    }

    @Test
    public void aPodHangsWithinTheMeasurementWithAClientOfItsOwn() {
        IotScenario scenario = scalable("behaviors.podStall", Map.of("startSeconds", 30, "seconds", 30));
        assertThat(scenario.behaviors().podStall()).isEqualTo(new IotScenario.PodStall(30, 30));
        assertThat(scenario.awaitsMeasurementStart()).isTrue();
        assertThatThrownBy(() -> scalable("behaviors.podStall", Map.of("startSeconds", 90, "seconds", 30)))
                .hasMessageContaining("behaviors.podStall needs a rate");
        // The end doesn't overflow
        assertThatThrownBy(() -> scalable("behaviors.podStall",
                Map.of("startSeconds", 30, "seconds", Integer.MAX_VALUE)))
                .hasMessageContaining("behaviors.podStall needs a rate");
        assertThatThrownBy(() -> scalable("applications.podsPerApplication", 7,
                "behaviors.podStall", Map.of("startSeconds", 30, "seconds", 30)))
                .hasMessageContaining("a client for each pod");
    }

    @Test
    public void splitsSegmentsWithALateApplication() {
        Object[] valid = {"applications.joinSeconds", List.of(0, 60), "applications.lateReceiveRate", 6_000,
                "topics.scalable.splits", Map.of("startSeconds", 70, "segmentsPerTopic", 1)};
        IotScenario scenario = scalable(valid);
        assertThat(scenario.splits()).isEqualTo(new IotScenario.Splits(70, 1, 1, 0));
        assertThat(scenario.awaitsMeasurementStart()).isTrue();
        assertThat(scenario.catchUpSources()).isZero();
        assertThat(ReceivePace.of(scenario, 0)).isNull();
        assertThat(ReceivePace.of(scenario, 1)).isNotNull();
        assertThat(scalable().splits()).isNull();
        // each segment has to deliver a recent message
        IotScenario late = scalable("applications.joinSeconds", List.of(0, 60));
        assertThat(late.catchUpSources()).isEqualTo(late.topicCount() * late.topics().scalable().initialSegments());

        IotScenario.Splits rounds = new IotScenario.Splits(10, null, 3, 20);
        assertThat(rounds.roundSeconds(2)).isEqualTo(50);
        assertThat(rounds.segments(16)).isEqualTo(16);
        assertThat(new IotScenario.Splits(10, 4, 1, 0).segments(2)).isEqualTo(2);

        assertThatThrownBy(() -> scalable(with(valid, "topics.scalable.splits", Map.of("startSeconds", 120))))
                .hasMessageContaining("a last round, with its merges, before the measurement's end, 120 s");
        assertThatThrownBy(() -> scalable(with(valid, "topics.scalable.splits",
                Map.of("startSeconds", 10, "rounds", 2)))).hasMessageContaining("with several rounds");

        IotScenario merges = scalable(with(valid, "topics.scalable.splits",
                Map.of("startSeconds", 70, "mergeAfterSeconds", 49)));
        assertThat(merges.splits().mergeAfterSeconds()).isEqualTo(49);
        assertThat(merges.splits().lastSeconds()).isEqualTo(119);
        for (Map<String, Integer> invalid : List.of(Map.of("startSeconds", 70, "mergeAfterSeconds", 50),
                Map.of("startSeconds", 70, "mergeAfterSeconds", 0),
                Map.of("startSeconds", 70, "rounds", 2, "intervalSeconds", 10, "mergeAfterSeconds", 10))) {
            assertThatThrownBy(() -> scalable(with(valid, "topics.scalable.splits", invalid))).as("%s", invalid)
                    .hasMessageContaining("a mergeAfterSeconds, if set, of at least 1 and below intervalSeconds");
        }
        assertThatThrownBy(() -> scalable("applications.lateReceiveRate", 100))
                .hasMessageContaining("applications.lateReceiveRate must be at least 1, needs");
        assertThatThrownBy(() -> scalable("topics.scalable.autoScale", true, "applications.joinSeconds",
                List.of(0, 60))).hasMessageContaining("needs topics.scalable.autoScale false");
    }

    @Test
    public void failsOnRepublishedDuplicatesOnlyWhenAskedTo() {
        assertThat(scalable().applications().failOnRepublishedDuplicates()).isFalse();
        assertThat(scalable("applications.failOnRepublishedDuplicates", true).applications()
                .failOnRepublishedDuplicates()).isTrue();
    }

    @Test
    public void restartsBrokersOfTopicsWithAFixedLayout() {
        Object[] valid = {"applications.drainCheckSeconds", 60, "measurement", Map.of("seconds", 240, "messages", 0),
                "timeoutSeconds", 600, "behaviors.brokerRestarts", Map.of("startSeconds", 60, "intervalSeconds", 60)};
        IotScenario restarts = scalable(with(valid, "applications.scalableConsumer", "queue"));
        assertThat(restarts.behaviors().brokerRestarts()).isEqualTo(new IotScenario.BrokerRestarts(60, 60, 90));
        assertThat(scalable(with(valid, "behaviors.brokerRestarts",
                Map.of("startSeconds", 60, "intervalSeconds", 60, "kill", true))).behaviors().brokerRestarts().kill())
                .isTrue();
        assertThat(restarts.awaitsMeasurementStart()).isTrue();
        // Several that subscribe at once can fail at their start
        Object[] stream = with(valid, "applications.scalableConsumer", "stream");
        for (List<Integer> join : List.of(List.<Integer>of(), List.of(0, 0))) {
            assertThatThrownBy(() -> scalable(with(stream, "applications.joinSeconds", join)))
                    .hasMessageContaining("supports only one application of stream consumers from the start");
        }
        assertThat(scalable(with(stream, "applications.count", 1, "applications.clientCount", 3)).streamConsumers())
                .isTrue();
        assertThat(scalable(with(stream, "applications.joinSeconds", List.of(0, 30))).streamConsumers()).isTrue();
        for (String type : List.of("Shared", "Failover")) {
            assertThat(partitioned(with(valid, "applications.subscriptionType", type)).topicNamespace())
                    .isEqualTo("public/default");
        }
        assertThatThrownBy(() -> partitioned(with(valid, "applications.subscriptionType", "Key_Shared")))
                .hasMessageContaining("topics.partitions with Shared or Failover subscriptions");
        assertThatThrownBy(() -> scalable(with(valid, "topics.scalable.autoScale", true)))
                .hasMessageContaining("topics.scalable without autoScale and splits");
        assertThatThrownBy(() -> scalable(with(valid, "topics.scalable.splits",
                Map.of("startSeconds", 70, "segmentsPerTopic", 1))))
                .hasMessageContaining("topics.scalable without autoScale and splits");
        assertThatThrownBy(() -> scalable(with(valid, "behaviors.brokerRestarts",
                Map.of("startSeconds", 240, "intervalSeconds", 60))))
                .hasMessageContaining("startSeconds from 1 to before the measurement's end, 240 s");
        assertThatThrownBy(() -> scalable(with(valid, "applications.drainCheckSeconds", null)))
                .hasMessageContaining("behaviors.brokerRestarts needs topics.partitions with Shared or Failover");
        assertThatThrownBy(() -> scalable(with(valid, "topics.namespaceBundles", 0)))
                .hasMessageContaining("topics.namespaceBundles must be at least 1");
    }

    @Test
    public void createsNewTopicsOnlyForApplicationsThatDiscoverThem() {
        Object[] valid = {"applications.drainCheckSeconds", 60, "measurement", Map.of("seconds", 240, "messages", 0),
                "timeoutSeconds", 600, "behaviors.brokerRestarts",
                Map.of("startSeconds", 60, "intervalSeconds", 60, "newTopics", true),
                "topics.scalable.initialSegments", 1};
        String message = "newTopics needs topics.patternDiscoverySeconds or topics.scalable.byNamespace";
        assertThatThrownBy(() -> scalable(valid)).hasMessageContaining(message);
        Object[] shared = {"applications.drainCheckSeconds", 60, "measurement", Map.of("seconds", 240, "messages", 0),
                "timeoutSeconds", 600, "behaviors.brokerRestarts",
                Map.of("startSeconds", 60, "intervalSeconds", 60, "newTopics", true),
                "topics.partitions", 1, "applications.subscriptionType", "Shared"};
        assertThatThrownBy(() -> partitioned(shared)).hasMessageContaining(message);
        assertThatThrownBy(() -> partitioned(with(with(shared, "topics.patternDiscoverySeconds", 60),
                "topics.partitions", 2))).hasMessageContaining("needs topics of one segment or partition");
        assertThat(partitioned(with(shared, "topics.patternDiscoverySeconds", 60)).behaviors().brokerRestarts()
                .newTopics()).isTrue();
        Object[] byNamespace = with(with(valid, "topics.scalable.byNamespace", true), "topics.namespaceBundles", 16);
        IotScenario scenario = scalable(byNamespace);
        assertThat(scenario.behaviors().brokerRestarts().newTopics()).isTrue();
        assertThat(scenario.scalableConsumersPerPod()).isEqualTo(1);
        assertThatThrownBy(() -> scalable(with(byNamespace, "topics.scalable.initialSegments", 2)))
                .hasMessageContaining("needs topics of one segment or partition");
        assertThatThrownBy(() -> scalable(with(byNamespace, "applications.joinSeconds", List.of(0, 30))))
                .hasMessageContaining("newTopics needs").hasMessageContaining("applications.joinSeconds");
        assertThat(scalable().scalableConsumersPerPod()).isEqualTo(scenario.topicCount());
    }

    @Test
    public void subscribesByNamespaceOnlyWithQueueConsumersInANamespaceOfTheScenario() {
        Object[] valid = {"topics.scalable.byNamespace", true, "topics.namespaceBundles", 16};
        assertThat(scalable(valid).topics().scalable().byNamespace()).isTrue();
        String message = "topics.scalable.byNamespace needs applications.scalableConsumer queue and"
                + " topics.namespaceBundles";
        for (Object[] invalid : List.of(with(valid, "applications.scalableConsumer", "stream"),
                with(valid, "topics.namespaceBundles", null),
                with(valid, "behaviors.processingFailures", Map.of("fraction", 0.1, "retry", "negativeAck")))) {
            assertThatThrownBy(() -> scalable(invalid)).hasMessageContaining(message);
        }
    }

    @Test
    public void listsSlowMessagesOnlyWhenAsked() {
        assertThat(scalable().applications().slowMessageMillis()).isNull();
        assertThat(scalable("applications.slowMessageMillis", 100).applications().slowMessageMillis()).isEqualTo(100);
        assertThatThrownBy(() -> scalable("applications.slowMessageMillis", 0))
                .hasMessageContaining("applications.slowMessageMillis must be between 1 and 3600000");
        assertThat(scalable("applications.slowMessageMillis", 3_600_000).applications().slowMessageMillis())
                .isEqualTo(3_600_000);
        assertThatThrownBy(() -> scalable("applications.slowMessageMillis", 3_600_001))
                .hasMessageContaining("must be between 1 and 3600000");
        assertThatThrownBy(() -> partitioned("applications.slowMessageMillis", 100, "applications.mode",
                "compactedReaders")).hasMessageContaining("needs applications.mode subscription");
    }

    @Test
    public void restartsBrokersWhileALateApplicationReadsABacklog() {
        Object[] valid = {"applications.drainCheckSeconds", 60, "measurement", Map.of("seconds", 240, "messages", 0),
                "timeoutSeconds", 600, "behaviors.brokerRestarts", Map.of("startSeconds", 61, "intervalSeconds", 60),
                "applications.joinSeconds", List.of(0, 60), "applications.lateReceiveRate", 6_000,
                "applications.lateReceiverQueueSize", 8, "applications.client.receiverQueueSize", 500};
        Object[] shared = with(valid, "applications.subscriptionType", "Shared");
        for (IotScenario scenario : List.of(scalable(valid), partitioned(shared),
                partitioned(with(valid, "applications.subscriptionType", "Failover")))) {
            assertThat(scenario.catchUpSources()).isPositive();
            assertThat(scenario.receiverQueueSize(0)).isEqualTo(500);
            assertThat(scenario.receiverQueueSize(1)).isEqualTo(8);
            assertThat(ReceivePace.of(scenario, 0)).isNull();
            // All the threads of the application together receive 6,000 msg/s: one in each pod for partitioned topics
            int threads = scenario.podsPerApplication() * (scenario.scalable() ? scenario.topicCount() : 1);
            ReceivePace pace = ReceivePace.of(scenario, 1);
            long now = System.nanoTime();
            long waited = 0;
            for (int i = 0; i < 60_000 / threads; i++) {
                waited += pace.nextWaitNanos(now + waited);
            }
            assertThat(waited).isBetween(TimeUnit.MILLISECONDS.toNanos(9_900), TimeUnit.MILLISECONDS.toNanos(10_100));
        }
        assertThat(scalable(with(valid, "applications.lateReceiverQueueSize", null)).receiverQueueSize(1))
                .isEqualTo(500);

        for (List<Integer> joins : List.of(List.of(0, 61), List.of(60, 60))) {
            assertThatThrownBy(() -> scalable(with(valid, "applications.joinSeconds", joins))).as("%s", joins)
                    .hasMessageContaining("behaviors.brokerRestarts with applications.joinSeconds needs");
        }
        assertThatThrownBy(() -> partitioned(with(shared, "applications.subscriptionType", "Key_Shared",
                "behaviors.brokerRestarts", null)))
                .hasMessageContaining("applications.lateReceiveRate must be at least 1, needs");
        assertThatThrownBy(() -> partitioned(with(shared, "behaviors.brokerRestarts", null, "behaviors.podRestarts",
                Map.of("intervalSeconds", 10, "fraction", 0.5, "startSeconds", 70))))
                .hasMessageContaining("without behaviors.podRestarts and podCrash");
        assertThatThrownBy(() -> scalable(with(valid, "applications.lateReceiverQueueSize", 0)))
                .hasMessageContaining("applications.lateReceiverQueueSize must be at least 1");
        assertThatThrownBy(() -> scalable("applications.lateReceiverQueueSize", 8))
                .hasMessageContaining("applications.lateReceiverQueueSize must be at least 1");
        assertThatThrownBy(() -> scalable("applications.lateReceiverQueueSize", 8, "applications.joinSeconds",
                List.of(0, 60), "applications.scalableConsumer", "stream"))
                .hasMessageContaining("isn't a setting of applications.scalableConsumer stream");
    }

    @Test
    public void crashesAPodThatHasItsOwnClient() {
        // 2 applications of 3 pods with 6 clients
        Object[] valid = {"applications.deliveryGapMillis", 100, "measurement", Map.of("seconds", 120, "messages", 0),
                "timeoutSeconds", 600, "behaviors.podCrash", Map.of("startSeconds", 60)};
        IotScenario crash = scalable(valid);
        assertThat(crash.behaviors().podCrash()).isEqualTo(new IotScenario.PodCrash(60, false));
        assertThat(crash.awaitsMeasurementStart()).isTrue();
        assertThat(partitioned(valid).behaviors().podCrash().startSeconds()).isEqualTo(60);
        assertThat(scalable().behaviors().podCrash()).isNull();
        assertThatThrownBy(() -> scalable(with(valid, "applications.clientCount", 5)))
                .hasMessageContaining("behaviors.podCrash needs at least 2 pods for each application, and an"
                        + " applications.clientCount of a client for each pod, 6");
        assertThatThrownBy(() -> scalable(with(valid, "applications.deliveryGapMillis", null)))
                .hasMessageContaining("behaviors.podCrash needs applications.deliveryGapMillis");
        assertThatThrownBy(() -> scalable(with(valid, "behaviors.podRestarts",
                Map.of("intervalSeconds", 30, "fraction", 0.5))))
                .hasMessageContaining("doesn't support behaviors.podRestarts");
        assertThatThrownBy(() -> scalable(with(valid, "behaviors.podCrash", Map.of("startSeconds", 120))))
                .hasMessageContaining("behaviors.podCrash.startSeconds needs a rate");
    }

    @Test
    public void checksTheBacklogWithBatchesOrADrainCheck() {
        assertThat(scalable().backlogCheckSeconds()).isNull();
        assertThat(scalable("applications.drainCheckSeconds", 30).backlogCheckSeconds()).isEqualTo(30);
        assertThat(partitioned("applications.drainCheckSeconds", 30).backlogCheckSeconds()).isEqualTo(30);
        Map<String, Object> batch = Map.of("mode", "plain", "messages", 10, "timeoutSeconds", 20);
        assertThat(scalable("applications.scalableConsumer", "stream", "applications.acknowledgmentBatch", batch)
                .backlogCheckSeconds()).isEqualTo(20);
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream",
                "applications.acknowledgmentBatch", batch, "applications.drainCheckSeconds", 30))
                .hasMessageContaining("applications.drainCheckSeconds must be at least 1");
        assertThatThrownBy(() -> scalable("applications.drainCheckSeconds", 0))
                .hasMessageContaining("applications.drainCheckSeconds must be at least 1");
    }

    // The scenario on persistent topics, through the v4 client
    private static IotScenario partitioned(Object... settings) {
        List<Object> all = new ArrayList<>(Arrays.asList("topics.scalable", null, "topics.partitions", 4,
                "topics.prefix", "persistent://public/default/iot-", "applications.scalableConsumer", null));
        all.addAll(Arrays.asList(settings));
        return scalable(all.toArray());
    }

    @Test
    public void routesTheKeysOfPartitionedTopicsByTheSegmentsRanges() {
        assertThat(partitioned().gateways().producer().keyRouting()).isNull();
        assertThat(partitioned("gateways.producer.keyRouting", "segmentRanges").gateways().producer().keyRouting())
                .isEqualTo(IotScenario.Producer.SEGMENT_RANGES);
        assertThatThrownBy(() -> partitioned("gateways.producer.keyRouting", "modulo"))
                .hasMessageContaining("gateways.producer.keyRouting must be segmentRanges or unset, not modulo");
        assertThatThrownBy(() -> partitioned("gateways.producer.keyRouting", "segmentRanges", "devices.keyType",
                "bytes")).hasMessageContaining("gateways.producer.keyRouting needs topics.partitions");
        assertThatThrownBy(() -> scalable("gateways.producer.keyRouting", "segmentRanges"))
                .hasMessageContaining("gateways.producer.keyRouting needs topics.partitions");
    }

    @Test
    public void rejectsPartitionsWithoutAReceiverQueue() {
        assertThat(partitioned("applications.client.maxTotalReceiverQueueSize", 4).topics().partitions()).isEqualTo(4);
        assertThatThrownBy(() -> partitioned("applications.client.maxTotalReceiverQueueSize", 3))
                .hasMessageContaining("maxTotalReceiverQueueSize must be at least topics.partitions, 4, not 3");
        // the client's default
        assertThatThrownBy(() -> partitioned("topics.partitions", 50_001))
                .hasMessageContaining("maxTotalReceiverQueueSize must be at least topics.partitions, 50001, not 50000");
    }

    @Test
    public void rejectsLayoutsAndNamesThatTheBrokerCantHave() {
        assertThat(scalable("topics.scalable.initialSegments", 65_536).scalable()).isTrue();
        assertThatThrownBy(() -> scalable("topics.scalable.initialSegments", 65_537))
                .hasMessageContaining("initialSegments must be at least 1 and at most 65536");
        assertThatThrownBy(() -> scalable("topics.prefix", "topic://public/default/iot-partition-"))
                .hasMessageContaining("whose topics are named as partitions");
    }

    @Test
    public void rejectsTheSettingsOfScalableTopicsWithoutThem() {
        assertThat(partitioned().subscriptionType()).isEqualTo(SubscriptionType.Key_Shared);
        assertThatThrownBy(() -> partitioned("topics.prefix", "topic://public/default/iot-"))
                .hasMessageContaining("names scalable topics, which need topics.scalable");
        assertThatThrownBy(() -> partitioned("applications.scalableConsumer", "queue"))
                .hasMessageContaining("applications.scalableConsumer needs topics.scalable");
        assertThatThrownBy(() -> partitioned("applications.receiveThreads", 2))
                .hasMessageContaining("applications.receiveThreads needs topics.scalable");
    }

    @Test
    public void acknowledgesCumulativelyOnFailoverSubscriptionsOnly() {
        assertThat(partitioned().applications().acknowledgesCumulatively()).isFalse();
        assertThat(partitioned("applications.subscriptionType", "Failover", "applications.acknowledgment",
                "cumulative").applications().acknowledgesCumulatively()).isTrue();
        assertThatThrownBy(() -> partitioned("applications.subscriptionType", "Shared",
                "applications.acknowledgment", "cumulative"))
                .hasMessageContaining("acknowledgment cumulative needs applications.subscriptionType Failover");
        assertThatThrownBy(() -> partitioned("applications.acknowledgment", "none"))
                .hasMessageContaining("acknowledgment must be one of [individual, cumulative], not none");
    }

    @Test
    public void sharesClientsBetweenTheGatewaysAndBetweenThePods() {
        // each pod and gateway has its own client by default
        assertThat(scenario(0, 0, 0, 100).gateways().clientCount()).isNull();
        assertThat(scenario(0, 0, 0, 100).applications().clientCount()).isNull();
        assertThatThrownBy(() -> partitioned("gateways.clientCount", 11))
                .hasMessageContaining("gateways.clientCount must be from 1 to gateways.count, 10");
        assertThatThrownBy(() -> partitioned("applications.clientCount", 7))
                .hasMessageContaining("applications.clientCount must be from 1 to the number of pods of all the"
                        + " applications, 6");
        assertThat(partitioned("applications.client.memoryLimitMb", 32).applications().client().memoryLimitMb())
                .isEqualTo(32);
        // clients that share threads share a memory limit controller, which has no limit
        assertThatThrownBy(() -> partitioned("applications.clientCount", null, "applications.client.memoryLimitMb", 32))
                .hasMessageContaining("memoryLimitMb must be at least 1, and needs applications.clientCount");
        assertThatThrownBy(() -> partitioned("gateways.clientCount", null, "gateways.producer.memoryLimitMb", 32))
                .hasMessageContaining("memoryLimitMb must be at least 1, and needs gateways.clientCount");
        assertThatThrownBy(() -> partitioned("applications.client.acknowledgmentGroupMillis", -1))
                .hasMessageContaining("acknowledgmentGroupMillis must not be negative");
    }

    @Test
    public void acknowledgesBatchesWithStreamConsumers() {
        String batch = "applications.acknowledgmentBatch";
        assertThat(scalable().applications().acknowledgmentBatch()).isNull();
        IotScenario.AcknowledgmentBatch defaults = scalable("applications.scalableConsumer", "stream", batch,
                Map.of("mode", "transaction", "messages", 10)).applications().acknowledgmentBatch();
        assertThat(defaults).isEqualTo(new IotScenario.AcknowledgmentBatch("transaction", 10, 1000, 60, true));
        assertThat(defaults.transactional()).isTrue();
        assertThat(scalable("applications.scalableConsumer", "stream", batch, Map.of("mode", "plain", "messages", 1,
                "maxMillis", 50, "timeoutSeconds", 5)).applications().acknowledgmentBatch())
                .isEqualTo(new IotScenario.AcknowledgmentBatch("plain", 1, 50, 5, true));

        for (Map<String, Object> invalid : List.<Map<String, Object>>of(Map.of("messages", 10),
                Map.of("mode", "transactions", "messages", 10), Map.of("mode", "plain"),
                Map.of("mode", "plain", "messages", 10, "maxMillis", 0),
                Map.of("mode", "plain", "messages", 10, "timeoutSeconds", 0))) {
            assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream", batch, invalid))
                    .as("%s", invalid)
                    .hasMessageContaining("acknowledgmentBatch needs a mode, one of [transaction, plain]");
        }
        assertThat(scalable("applications.scalableConsumer", "stream", batch, Map.of("mode", "plain", "messages", 1,
                "transactionClient", false)).applications().acknowledgmentBatch().transactionClient()).isFalse();
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream", batch,
                Map.of("mode", "transaction", "messages", 10, "transactionClient", false)))
                .hasMessageContaining("mode transaction needs transactionClient");
        Map<String, Object> valid = Map.of("mode", "plain", "messages", 10);
        assertThatThrownBy(() -> scalable(batch, valid))
                .hasMessageContaining("acknowledgmentBatch needs applications.scalableConsumer stream");
        assertThatThrownBy(() -> partitioned(batch, valid))
                .hasMessageContaining("acknowledgmentBatch needs applications.scalableConsumer stream");
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream", batch, valid,
                "behaviors.podRestarts", Map.of("intervalSeconds", 30, "fraction", 0.1)))
                .hasMessageContaining("doesn't support behaviors.podRestarts");
        Object[] late = {"applications.scalableConsumer", "stream", batch, valid, "applications.joinSeconds",
                List.of(0, 60)};
        assertThat(scalable(late).joinSeconds(1)).isEqualTo(60);
        assertThatThrownBy(() -> scalable("applications.scalableConsumer", "stream", batch,
                Map.of("mode", "transaction", "messages", 10), "applications.joinSeconds", List.of(0, 60)))
                .hasMessageContaining("mode transaction doesn't support applications.joinSeconds above 0");
        assertThatThrownBy(() -> scalable(with(late, "warmup", Map.of("seconds", 5))))
                .hasMessageContaining("acknowledgmentBatch doesn't support a warmup together with");
        assertThatThrownBy(() -> scalable(with(late, "warmup", Map.of("messages", 500))))
                .hasMessageContaining("acknowledgmentBatch doesn't support a warmup together with");
    }

    @Test
    public void sendsInTransactionsToStreamConsumers() {
        String transactions = "gateways.producer.transactions";
        Object[] valid = {"topics.count", 1, "applications.scalableConsumer", "stream"};
        assertThat(scalable().gateways().producer().transactions()).isNull();
        IotScenario.SendTransactions defaults = scalable(with(valid, transactions,
                Map.of("mode", "transaction", "messages", 10))).gateways().producer().transactions();
        assertThat(defaults).isEqualTo(new IotScenario.SendTransactions("transaction", 10, false, 0, 60));
        assertThat(defaults.transactional()).isTrue();
        assertThat(scalable(with(valid, transactions, Map.of("mode", "plain", "messages", 1))).gateways().producer()
                .transactions().transactional()).isFalse();

        for (Map<String, Object> invalid : List.<Map<String, Object>>of(Map.of("messages", 10),
                Map.of("mode", "other", "messages", 10), Map.of("mode", "plain"),
                Map.of("mode", "plain", "messages", 10, "timeoutSeconds", 0))) {
            assertThatThrownBy(() -> scalable(with(valid, transactions, invalid))).as("%s", invalid)
                    .hasMessageContaining("transactions needs a mode, one of [transaction, plain]");
        }
        for (Map<String, Object> invalid : List.<Map<String, Object>>of(
                Map.of("mode", "plain", "messages", 10, "abortEvery", 5),
                Map.of("mode", "transaction", "messages", 10, "abortEvery", -1))) {
            assertThatThrownBy(() -> scalable(with(valid, transactions, invalid))).as("%s", invalid)
                    .hasMessageContaining("abortEvery must be at least 0, and 0 in mode plain");
        }
        Map<String, Object> ten = Map.of("mode", "transaction", "messages", 10);
        for (Object[] unsupported : new Object[][] {{"topics.count", 2},
                {"topics.scalable", Map.of("initialSegments", 4, "autoScale", true)},
                {"applications.scalableConsumer", "queue"}}) {
            assertThatThrownBy(() -> scalable(with(with(valid, unsupported), transactions, ten)))
                    .hasMessageContaining("transactions needs topics.count 1, topics.scalable without autoScale");
        }
        assertThatThrownBy(() -> partitioned(transactions, ten))
                .hasMessageContaining("transactions needs topics.count 1, topics.scalable without autoScale");
        assertThatThrownBy(() -> scalable(with(valid, transactions, ten, "applications.podsPerApplication", 1000)))
                .hasMessageContaining("needs an applications.podsPerApplication of at most");
        assertThatThrownBy(() -> scalable(with(valid, transactions, ten, "behaviors.podRestarts",
                Map.of("intervalSeconds", 30, "fraction", 0.1))))
                .hasMessageContaining("transactions doesn't support applications.acknowledgmentBatch");
        assertThatThrownBy(() -> scalable(with(valid, transactions, ten, "applications.acknowledgmentBatch",
                Map.of("mode", "plain", "messages", 10))))
                .hasMessageContaining("transactions doesn't support applications.acknowledgmentBatch");
    }

    @Test
    public void sendsWholeTransactionsWithEnoughDevices() {
        String transactions = "gateways.producer.transactions";
        Object[] valid = {"topics.count", 1, "applications.scalableConsumer", "stream"};
        // 120 s at 100 msg/s
        assertThatThrownBy(() -> scalable(with(valid, transactions, Map.of("mode", "plain", "messages", 7))))
                .hasMessageContaining("messages must divide the messages of a warmup round, 0, and of the measurement,"
                        + " 12000");
        assertThatThrownBy(() -> scalable(with(valid, transactions, Map.of("mode", "plain", "messages", 10),
                "warmup", Map.of("messages", 15, "rounds", 2))))
                .hasMessageContaining("messages must divide the messages of a warmup round, 15,");
        Map<String, Object> ten = Map.of("mode", "plain", "messages", 10);
        Object[] threads = with(valid, "gateways.producer.sendThreads", 4);
        assertThat(scalable(with(threads, transactions, ten, "devices.count", 80)).deviceCount()).isEqualTo(80);
        assertThatThrownBy(() -> scalable(with(threads, transactions, ten, "devices.count", 79)))
                .hasMessageContaining("needs a devices.count of at least 80");
        assertThat(scalable(with(threads, transactions, Map.of("mode", "plain", "messages", 10, "sameDevice", true),
                "devices.count", 8)).deviceCount()).isEqualTo(8);
    }

    private static Object[] with(Object[] settings, Object... more) {
        Object[] all = Arrays.copyOf(settings, settings.length + more.length);
        System.arraycopy(more, 0, all, settings.length, more.length);
        return all;
    }
}
