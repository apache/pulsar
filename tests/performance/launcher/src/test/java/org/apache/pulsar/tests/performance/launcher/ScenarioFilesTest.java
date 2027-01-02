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
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;
import org.apache.pulsar.tests.performance.common.YamlScenarioLoader;
import org.apache.pulsar.tests.performance.tools.IotScenario;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Resolves the scenario files that the performance tests ship, as the launcher does, so that a broken inheritance, such
 * as a memory configuration that no longer reaches the cluster's settings, a ledger ensemble that the cluster's
 * bookies can't hold, or a workload that the gateways and the applications would reject, such as a timeout shorter than
 * the warmup and the measurement, fails here rather than in a run.
 */
public class ScenarioFilesTest {
    // The tests run in the launcher's project directory
    private static final Path SCENARIOS = Path.of("../scenarios").toAbsolutePath().normalize();
    private static final Path CONFIGS = SCENARIOS.resolve("configs");

    private final YamlScenarioLoader loader = new YamlScenarioLoader();

    @DataProvider
    public static Object[][] scenarios() throws IOException {
        assertThat(SCENARIOS).isDirectory();
        try (Stream<Path> files = Files.list(SCENARIOS)) {
            return files.filter(file -> file.getFileName().toString().endsWith(".yaml")).sorted()
                    .map(file -> new Object[] {file.getFileName().toString()}).toArray(Object[][]::new);
        }
    }

    @Test(dataProvider = "scenarios")
    public void resolvesToTheClusterAndTheMemoryOfEveryContainer(String scenario) {
        ObjectNode resolved = resolve(SCENARIOS.resolve(scenario), List.of());

        ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
        assertThat(cluster.brokers().env()).containsKey(PerformanceLauncher.PULSAR_MEM)
                .containsEntry("brokerDeduplicationEnabled", "true");
        assertThat(cluster.bookies().env()).containsKey(PerformanceLauncher.PULSAR_MEM)
                .containsEntry("gcWaitTime", "86400000")
                // Not the 0 of the integration tests' cluster
                .containsEntry("journalMaxGroupWaitMSec", "1");
        // The broker can create ledgers only when the bookies can hold their ensemble
        int ensembleSize = ledgerSetting(cluster, "managedLedgerDefaultEnsembleSize");
        int writeQuorum = ledgerSetting(cluster, "managedLedgerDefaultWriteQuorum");
        int ackQuorum = ledgerSetting(cluster, "managedLedgerDefaultAckQuorum");
        assertThat(ensembleSize).as("the ensemble size of %d bookie(s)", cluster.bookies().replicas())
                .isBetween(1, cluster.bookies().replicas());
        assertThat(writeQuorum).as("the write quorum").isBetween(1, ensembleSize);
        assertThat(ackQuorum).as("the ack quorum").isBetween(1, writeQuorum);
        JsonNode workload = loader.select(resolved, "workloads.iotTelemetry");
        for (String component : List.of("gateways", "applications")) {
            assertThat(workload.path(component).path("env").path(PerformanceLauncher.PULSAR_MEM).isTextual())
                    .as(component + ".env." + PerformanceLauncher.PULSAR_MEM).isTrue();
        }
        checkWorkload(resolved);
    }

    @Test(dataProvider = "scenarios")
    public void acceptsEveryConfigurationOnTopOfTheScenario(String scenario) throws IOException {
        // What --extends adds: a memory configuration, a profile, TLS or JWT, which must leave a valid workload
        try (Stream<Path> files = Files.list(CONFIGS)) {
            for (Path configuration : files.filter(file -> file.getFileName().toString().matches(
                    "(iot-telemetry-.*-mem|profile-.*|tls|jwt)\\.yaml")).sorted().toList()) {
                checkWorkload(resolve(SCENARIOS.resolve(scenario), List.of(configuration)));
            }
        }
    }

    // The workload's settings as the launcher checks them before it starts a cluster, with the service URL it sets,
    // and the sections that offloading, its seeks among them, and the network read
    private void checkWorkload(ObjectNode resolved) {
        ObjectNode workload = (ObjectNode) loader.select(resolved, "workloads.iotTelemetry").deepCopy();
        workload.put("serviceUrl", "pulsar://broker:6650");
        PerformanceLauncher.checkWorkload(loader.mapper(), workload);
        OffloadSettings offload = OffloadSettings.read(resolved.path("offload"));
        if (offload != null) {
            offload.checkTopics(workload.path("topics").path("prefix").textValue());
        }
        ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
        NetworkSettings.read(resolved.path("network"), cluster.topology().withOffloadStorage(offload != null),
                PerformanceLauncher.measurementSeconds(workload));
    }

    // A ledger replication setting of the brokers, or the default in Pulsar's conf/broker.conf, 2, when unset
    private static int ledgerSetting(ClusterSettings cluster, String name) {
        String value = cluster.brokers().env().get(name);
        return value != null ? Integer.parseInt(value) : 2;
    }

    @Test
    public void theCatchUpScenarioJoinsApplicationsAfterTheMeasurementStarts() {
        ObjectNode applications = (ObjectNode) resolve(SCENARIOS.resolve("iot-telemetry-catch-up.yaml"), List.of())
                .path("workloads").path("iotTelemetry").path("applications");
        assertThat(applications.path("joinSeconds").toString()).isEqualTo("[0,20,22,24,60]");
        assertThat(applications.path("count").asInt()).isEqualTo(5);
    }

    @Test
    public void theOffloadScenariosOffloadEachLedgerOnceItRollsOverBehindAStorageLatency() {
        for (String scenario : List.of("iot-telemetry-offload.yaml", "iot-telemetry-offload-seek.yaml",
                "iot-telemetry-offload-random-seeks.yaml")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario), List.of());
            OffloadSettings offload = OffloadSettings.read(resolved.path("offload"));
            assertThat(offload).as(scenario).isNotNull();
            assertThat(offload.namespace()).as(scenario).isEqualTo("public/default");
            assertThat(offload.thresholdBytes()).as(scenario).isZero();
            assertThat(offload.deletionLagMillis()).as(scenario).isZero();
            // The seek scenarios count the storage's reads
            assertThat(offload.logRequests()).as(scenario).isEqualTo(!scenario.equals("iot-telemetry-offload.yaml"));
            ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
            // Ledgers roll over by their entries, without the base configuration's 60-minute minimum
            assertThat(cluster.brokers().env()).as(scenario)
                    .containsEntry("managedLedgerMaxEntriesPerLedger", "25000")
                    .containsEntry("managedLedgerMinLedgerRolloverTimeMinutes", "0");
            NetworkSettings network = NetworkSettings.read(resolved.path("network"),
                    cluster.topology().withOffloadStorage(true),
                    PerformanceLauncher.measurementSeconds(loader.select(resolved, "workloads.iotTelemetry")));
            assertThat(network.impairments()).as(scenario).singleElement().satisfies(impairment -> {
                assertThat(impairment.name()).isEqualTo("offload-storage-latency");
                assertThat(impairment.to()).containsExactly("offload-storage");
            });
        }
        ObjectNode randomSeeks = resolve(SCENARIOS.resolve("iot-telemetry-offload-random-seeks.yaml"), List.of());
        assertThat(randomSeeks.has("seeks")).as("a top-level seeks").isFalse();
        SeekSettings seeks = OffloadSettings.read(randomSeeks.path("offload")).seeks();
        assertThat(seeks).isNotNull();
        assertThat(seeks.count()).isEqualTo(500);
        // the only scenario that seeks
        assertThat(OffloadSettings.read(resolve(SCENARIOS.resolve("iot-telemetry-offload.yaml"), List.of())
                .path("offload")).seeks()).isNull();
        // --set reaches the nested section
        ObjectNode moreSeeks = resolve(SCENARIOS.resolve("iot-telemetry-offload-random-seeks.yaml"), List.of());
        loader.set(moreSeeks, "offload.seeks.count=2000");
        assertThat(OffloadSettings.read(moreSeeks.path("offload")).seeks().count()).isEqualTo(2000);
    }

    @Test
    public void theTransactionScenarioRunsOnOxiaWithTheTransactionCoordinator() {
        ObjectNode resolved = resolve(SCENARIOS.resolve("iot-scalable-telemetry-transactions.yaml"), List.of());
        ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
        assertThat(cluster.oxiaImage()).isEqualTo(ClusterSettings.DEFAULT_OXIA_IMAGE);
        assertThat(cluster.brokers().env()).containsEntry("transactionCoordinatorEnabled", "true");
        JsonNode workload = loader.select(resolved, "workloads.iotTelemetry");
        assertThat(workload.at("/applications/acknowledgmentBatch/mode").asText()).isEqualTo("transaction");
        // The client would otherwise group the control's acknowledgments, which it doesn't do in a transaction
        assertThat(workload.at("/applications/client/acknowledgmentGroupMillis").asInt(-1)).isZero();
        assertThat(workload.at("/applications/client/listenerThreads").isInt()).isTrue();
        assertThat(workload.at("/applications/podsPerApplication").asInt())
                .isEqualTo(workload.at("/topics/scalable/initialSegments").asInt());
        // The scenarios without transactions keep ZooKeeper
        assertThat(ClusterSettings.read(loader.mapper(), resolve(SCENARIOS.resolve("iot-scalable-telemetry.yaml"),
                List.of()).path("cluster")).oxiaImage()).isNull();
    }

    @Test
    public void theTransactionalSendsScenarioRunsOnOxiaWithTheTransactionCoordinator() {
        ObjectNode resolved = resolve(SCENARIOS.resolve("iot-scalable-telemetry-transactional-sends.yaml"),
                List.of());
        ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
        assertThat(cluster.oxiaImage()).isEqualTo(ClusterSettings.DEFAULT_OXIA_IMAGE);
        assertThat(cluster.brokers().env()).containsEntry("transactionCoordinatorEnabled", "true");
        JsonNode workload = loader.select(resolved, "workloads.iotTelemetry");
        JsonNode producer = workload.at("/gateways/producer");
        assertThat(producer.at("/transactions/mode").asText()).isEqualTo("transaction");
        assertThat(producer.at("/transactions/messages").asInt()).isEqualTo(10);
        assertThat(producer.at("/transactions/sameDevice").asBoolean()).isTrue();
        assertThat(producer.at("/transactions/abortEvery").asInt(-1)).isZero();
        assertThat(cluster.bookies().env()).containsEntry("journalMaxGroupWaitMSec", "1");
        assertThat(cluster.brokers().env()).containsEntry("PULSAR_PREFIX_scalableTopicEntryBucketBudget", "1");
        // One transaction for each gateway at a time
        assertThat(producer.path("sendThreads").asInt()).isEqualTo(workload.at("/gateways/count").asInt());
        assertThat(workload.at("/applications/acknowledgmentBatch").isMissingNode()).isTrue();
        assertThat(workload.at("/applications/podsPerApplication").asInt())
                .isEqualTo(workload.at("/topics/scalable/initialSegments").asInt());
    }

    @Test
    public void theMemoryConfigurationsSetTheirOwnMemory() {
        // The configuration that a scenario extends last sets the memory, over the default of iot-telemetry-base.yaml
        String defaultMemory = brokerMemory(resolve(SCENARIOS.resolve("iot-telemetry.yaml"), List.of()));
        for (String configuration : List.of("iot-telemetry-low-mem.yaml", "iot-telemetry-high-mem.yaml")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve("iot-telemetry.yaml"),
                    List.of(CONFIGS.resolve(configuration)));
            assertThat(brokerMemory(resolved)).as(configuration).isNotEqualTo(defaultMemory);
            assertThat(brokerMemory(resolved)).as(configuration)
                    .isEqualTo(brokerMemory(resolve(CONFIGS.resolve(configuration), List.of())));
        }
    }

    @Test
    public void theProfileConfigurationsProfileTheirComponent() {
        for (String component : List.of("broker", "gateways", "applications")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve("iot-telemetry.yaml"),
                    List.of(CONFIGS.resolve("profile-" + component + ".yaml")));
            ProfilingSettings profiling = ProfilingSettings.read(loader.mapper(), resolved.path("profiling"));
            ProfilingSettings.Component profiled = switch (component) {
                case "broker" -> profiling.broker();
                case "gateways" -> profiling.gateways();
                default -> profiling.applications();
            };
            assertThat(profiled.profiled()).as(component).isTrue();
        }
    }

    @DataProvider
    public static Object[][] networkOverlays() throws IOException {
        try (Stream<Path> files = Files.list(SCENARIOS.resolve("network"))) {
            return files.filter(file -> file.getFileName().toString().endsWith(".yaml")).sorted()
                    .map(file -> new Object[] {file.getFileName().toString()}).toArray(Object[][]::new);
        }
    }

    @Test(dataProvider = "networkOverlays")
    public void appliesEveryNetworkOverlayToTheScenarios(String overlay) {
        for (String scenario : List.of("iot-telemetry-small.yaml", "iot-telemetry-high-rate.yaml",
                "iot-telemetry-ci.yaml")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario),
                    List.of(SCENARIOS.resolve("network").resolve(overlay)));
            ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
            NetworkSettings network = NetworkSettings.read(resolved.path("network"), cluster.topology(),
                    PerformanceLauncher.measurementSeconds(loader.select(resolved, "workloads.iotTelemetry")));
            // Every overlay but the clusters that the fault overlays extend impairs something
            assertThat(network.any()).as(overlay + " on " + scenario)
                    .isEqualTo(!List.of("failover-cluster.yaml", "geo-replication.yaml").contains(overlay));
            // The geo overlays add the remote cluster
            assertThat(cluster.remote() != null).as(overlay + " on " + scenario)
                    .isEqualTo(overlay.startsWith("geo-"));
            assertThat(ledgerSetting(cluster, "managedLedgerDefaultEnsembleSize"))
                    .as("the ensemble size of %d bookie(s)", cluster.bookies().replicas())
                    .isBetween(1, cluster.bookies().replicas());
            checkWorkload(resolved);
        }
    }

    @Test
    public void nightlyFaultsKeepABoundedWorkloadWithoutShorteningTheFaults() {
        for (String fault : List.of("broker-isolation", "metadata-takeover", "bookie-partition",
                "silent-client-disconnect", "geo-partition")) {
            Path overlay = SCENARIOS.resolve("network").resolve(fault + ".yaml");
            ObjectNode resolved = resolve(SCENARIOS.resolve("iot-telemetry-ci.yaml"), List.of(overlay));
            JsonNode workload = loader.select(resolved, "workloads.iotTelemetry");
            assertThat(workload.path("devices").path("count").asInt()).as(fault).isEqualTo(1000);
            assertThat(workload.path("rate").asInt()).as(fault).isEqualTo(200);
            assertThat(workload.path("gateways").path("producer").path("maxOutstanding").asInt())
                    .as(fault).isEqualTo(256);
            assertThat(workload.path("applications").path("count").asInt()).as(fault).isEqualTo(2);
            assertThat(workload.path("applications").path("podsPerApplication").asInt()).as(fault).isEqualTo(2);
            assertThat(workload.path("timeoutSeconds").asInt()).as(fault).isBetween(300, 360);
            ClusterSettings cluster = ClusterSettings.read(loader.mapper(), resolved.path("cluster"));
            assertThat(cluster.remote() != null).as(fault).isEqualTo(fault.equals("geo-partition"));
            if (!fault.equals("geo-partition") && !fault.equals("silent-client-disconnect")) {
                assertThat(cluster.brokers().replicas()).as(fault).isEqualTo(2);
                assertThat(cluster.bookies().replicas()).as(fault).isEqualTo(4);
                assertThat(ledgerSetting(cluster, "managedLedgerDefaultAckQuorum")).as(fault).isEqualTo(2);
            }
            // A smaller CI workload must not accidentally override an overlay's injection settings or timeline.
            assertThat(resolved.path("network")).as(fault).isEqualTo(resolve(overlay, List.of()).path("network"));
            checkWorkload(resolved);
        }
    }

    private ObjectNode resolve(Path scenario, List<Path> appended) {
        return loader.resolve(scenario, appended, null, Map.of(), "PULSAR_PERFORMANCE_", "PULSAR_PERFORMANCE_CONFIG");
    }

    private String brokerMemory(ObjectNode resolved) {
        return resolved.path("cluster").path("brokers").path("env").path(PerformanceLauncher.PULSAR_MEM).asText();
    }

    // Each scenario of scalable topics with the consumer type that it measures; its control has -control in its name
    @DataProvider
    public static Object[][] scalableScenarios() {
        return new Object[][] {{"iot-scalable-telemetry", "queue"}, {"iot-scalable-telemetry-max-rate", "queue"},
                {"iot-scalable-telemetry-stream-max-rate", "stream"},
                {"iot-scalable-telemetry-restarts", "queue"}, {"iot-scalable-telemetry-stream-restarts", "stream"},
                {"iot-scalable-telemetry-stream-crash", "stream"}, {"iot-scalable-telemetry-catch-up", "queue"},
                {"iot-scalable-telemetry-broker-restarts", "queue"},
                {"iot-scalable-telemetry-broker-restarts-backlog", "queue"},
                {"iot-scalable-telemetry-stream-broker-restarts", "stream"},
                {"iot-scalable-telemetry-broker-crashes", "queue"},
                {"iot-scalable-telemetry-stream-broker-crashes", "stream"},
                {"iot-scalable-telemetry-reconnects", "queue"},
                {"iot-scalable-telemetry-many-topics", "queue"},
                {"iot-scalable-telemetry-namespace-consumers", "queue"},
                {"iot-scalable-telemetry-stuck-pod", "queue"}, {"iot-scalable-telemetry-failures", "queue"}};
    }

    @Test(dataProvider = "scalableScenarios")
    public void eachScalableScenarioDiffersFromItsControlOnlyInTheTopicsAndTheClient(String scenario,
                                                                                      String consumer)
            throws IOException {
        ObjectNode scalable = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
        ObjectNode control = resolve(SCENARIOS.resolve(scenario + "-control.yaml"), List.of());
        IotScenario scalableWorkload = workload(scalable);
        IotScenario controlWorkload = workload(control);

        assertThat(scalableWorkload.applications().scalableConsumer()).isEqualTo(consumer);
        assertThat(scalableWorkload.keepsDeviceOrder()).isEqualTo(controlWorkload.keepsDeviceOrder());
        assertThat(controlWorkload.applications().acknowledgesCumulatively())
                .isEqualTo(scalableWorkload.streamConsumers());
        assertThat(scalableWorkload.topics().scalable().initialSegments())
                .isEqualTo(controlWorkload.topics().partitions());
        assertThat(scalableWorkload.topics().scalable().autoScale()).isFalse();
        assertThat(scalableWorkload.gateways().producer().keyRouting()).isNull();
        assertThat(controlWorkload.gateways().producer().keyRouting())
                .isEqualTo(IotScenario.Producer.SEGMENT_RANGES);
        assertThat(control.at("/cluster/brokers/env/PULSAR_PREFIX_scalableTopicEntryBucketBudget").asText())
                .isEqualTo("1");
        assertThat(control.at("/topicStats/source").asText()).isEqualTo(TopicStatsSettings.METRICS);
        for (ObjectNode resolved : List.of(scalable, control)) {
            ObjectNode workload = (ObjectNode) loader.select(resolved, "workloads.iotTelemetry");
            ((ObjectNode) workload.path("gateways").path("producer")).remove("keyRouting");
            ((ObjectNode) workload.path("topics")).remove(List.of("prefix", "partitions", "scalable"));
            if (scalableWorkload.topics().scalable().byNamespace()) {
                ((ObjectNode) workload.path("topics")).remove("patternDiscoverySeconds");
            }
            ((ObjectNode) workload.path("applications")).remove(List.of("subscriptionType", "acknowledgment",
                    "scalableConsumer", "receiveThreads"));
            ((ObjectNode) workload.path("applications").path("client")).remove("maxTotalReceiverQueueSize");
        }
        assertThat(scalable).isEqualTo(control);
    }

    @Test
    public void theManyTopicsScenariosHaveAThousandSmallTopics() throws IOException {
        // The partitions are the initial segments of the other one, which the test above checks
        ObjectNode control = resolve(SCENARIOS.resolve("iot-scalable-telemetry-many-topics-control.yaml"), List.of());
        IotScenario workload = workload(control);
        assertThat(workload.topicCount()).isEqualTo(1_000);
        assertThat(workload.topics().partitions()).isEqualTo(1);
        assertThat(workload.rate()).isEqualTo(5_000);
        assertThat(workload.applicationCount()).isEqualTo(4);
        assertThat(workload.podsPerApplication()).isEqualTo(2);
        assertThat(control.at("/topicStats/intervalSeconds").asInt()).isEqualTo(60);
        assertThat(control.at("/metrics/intervalSeconds").asInt()).isEqualTo(60);
    }

    @Test
    public void theNamespaceConsumerScenariosHaveTimeForEachNewTopic() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-namespace-consumers",
                "iot-scalable-telemetry-namespace-consumers-control")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
            IotScenario workload = workload(resolved);
            assertThat(workload.topics().patternDiscoverySeconds()).as(scenario)
                    .isEqualTo(workload.scalable() ? null : 60);
            assertThat(!workload.scalable() || workload.topics().scalable().byNamespace()).as(scenario).isTrue();
            assertThat(workload.topicNamespace()).as(scenario).isEqualTo("public/broker-restarts");
            IotScenario.BrokerRestarts restarts = workload.behaviors().brokerRestarts();
            assertThat(restarts).as(scenario).isEqualTo(new IotScenario.BrokerRestarts(120, 120, 90, false, true));
            // The next stop comes after a restart of 40 s, the 10 s after its recovery, and the 70 s that a new topic
            // may take. The measurement has two restarts
            int expected = 40 + 10 + 70;
            assertThat(restarts.intervalSeconds()).as(scenario).isGreaterThanOrEqualTo(expected);
            assertThat(resolved.at("/cluster/brokers/replicas").asInt()).as(scenario).isEqualTo(2);
            assertThat(workload.measurement().seconds()).as(scenario).isGreaterThanOrEqualTo(120 + 120 + expected);
            // The launcher turns it off only for the topics of the workload
            assertThat(resolved.at("/cluster/brokers/env/PULSAR_PREFIX_scalableTopicAutoScaleEnabled").asText())
                    .as(scenario).isEqualTo("false");
        }
    }

    @Test
    public void onePodHangsInTheStuckPodScenarios() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-stuck-pod",
                "iot-scalable-telemetry-stuck-pod-control")) {
            assertThat(workload(resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of())).behaviors().podStall())
                    .isEqualTo(new IotScenario.PodStall(30, 30));
        }
    }

    @Test
    public void theFailuresScenariosFailMessagesAndCheckTheDeadLetters() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-failures", "iot-scalable-telemetry-failures-control")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
            IotScenario workload = workload(resolved);
            assertThat(workload.behaviors().processingFailures())
                    .isEqualTo(new IotScenario.ProcessingFailures(0.05, 0.001, "negativeAck", 2000, 3));
            assertThat(workload.applications().failOnRepublishedDuplicates()).isTrue();
            assertThat(workload.applications().drainCheckSeconds()).isEqualTo(60);
            // The same run without them, to compare with
            loader.set(resolved, "workloads.iotTelemetry.behaviors.processingFailures=null");
            assertThat(workload(resolved).behaviors().processingFailures().enabled()).isFalse();
        }
    }

    @Test
    public void theScalableRestartScenariosRestartPodsOnScheduleAndCheckTheDrain() throws IOException {
        // An application restarts 2 of 20 pods, or 1 of 4, in each of the 4 rounds from 15 s to 105 s
        for (String scenario : List.of("iot-scalable-telemetry-restarts", "iot-scalable-telemetry-restarts-control",
                "iot-scalable-telemetry-stream-restarts", "iot-scalable-telemetry-stream-restarts-control")) {
            IotScenario workload = workload(resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of()));
            IotScenario.PodRestarts restarts = workload.behaviors().podRestarts();
            assertThat(restarts.startSeconds()).as(scenario).isEqualTo(15);
            assertThat(restarts.intervalSeconds()).as(scenario).isEqualTo(30);
            assertThat(restarts.fraction() * workload.podsPerApplication()).as(scenario)
                    .isEqualTo(scenario.contains("stream") ? 1 : 2);
            assertThat(workload.backlogCheckSeconds()).as(scenario).isEqualTo(60);
        }
    }

    @Test
    public void theSplitScenarioMergesTheSegmentsAgain() throws IOException {
        IotScenario workload = workload(resolve(SCENARIOS.resolve("iot-scalable-telemetry-splits.yaml"), List.of()));
        assertThat(workload.splits()).isEqualTo(new IotScenario.Splits(40, 1, 1, 0, 40));
        assertThat(workload.streamConsumers()).isFalse();
        assertThat(workload.backlogCheckSeconds()).isEqualTo(60);
        // Deduplication works within a segment, so the launcher tells which ones the splits and merges explain
        assertThat(workload.applications().failOnRepublishedDuplicates()).isFalse();
        ObjectNode control = resolve(SCENARIOS.resolve("iot-scalable-telemetry-splits.yaml"), List.of());
        loader.set(control, "workloads.iotTelemetry.topics.scalable.splits=null");
        loader.set(control, "workloads.iotTelemetry.applications.failOnRepublishedDuplicates=true");
        assertThat(workload(control).splits()).isNull();
        assertThat(workload(control).applications().failOnRepublishedDuplicates()).isTrue();
    }

    @Test
    public void theReconnectScenariosResetEveryClientOnceWithinTheMeasurement() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-reconnects",
                "iot-scalable-telemetry-reconnects-control")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
            NetworkSettings network = NetworkSettings.read(resolved.path("network"),
                    ClusterSettings.read(loader.mapper(), resolved.path("cluster")).topology(),
                    PerformanceLauncher.measurementSeconds(loader.select(resolved, "workloads.iotTelemetry")));
            assertThat(network.impairments()).as(scenario)
                    .extracting(NetworkSettings.Impairment::name, NetworkSettings.Impairment::kind,
                            NetworkSettings.Impairment::from, NetworkSettings.Impairment::to,
                            NetworkSettings.Impairment::anchor, NetworkSettings.Impairment::start)
                    .containsExactly(
                            tuple("reset-clients-warmup", NetworkSettings.Kind.RESET, List.of("clients"),
                                    List.of("brokers"),
                                    NetworkSettings.Anchor.RUN, Duration.ofSeconds(12)),
                            tuple("reset-clients", NetworkSettings.Kind.RESET, List.of("clients"),
                                    List.of("brokers"),
                                    NetworkSettings.Anchor.MEASUREMENT, Duration.ofSeconds(60)));
            IotScenario workload = workload(resolved);
            assertThat(workload.applications().deliveryGapMillis()).as(scenario).isEqualTo(100);
            assertThat(workload.backlogCheckSeconds()).as(scenario).isEqualTo(60);
            assertThat(workload.applications().failOnRepublishedDuplicates()).as(scenario).isTrue();
        }
    }

    @Test
    public void theBacklogRestartScenariosStopBothBrokersBeforeTheLateApplicationHasCaughtUp() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-broker-restarts-backlog",
                "iot-scalable-telemetry-broker-restarts-backlog-control")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
            IotScenario workload = workload(resolved);
            IotScenario.BrokerRestarts restarts = workload.behaviors().brokerRestarts();
            // With a third broker, the times below would be wrong
            assertThat(resolved.at("/cluster/brokers/replicas").asInt()).as(scenario).isEqualTo(2);
            assertThat(workload.applications().joinSeconds()).as(scenario).containsExactly(0, 0, 80);
            assertThat(workload.receiverQueueSize(0)).as(scenario).isNull();
            assertThat(workload.receiverQueueSize(2)).as(scenario).isEqualTo(8);
            // Behind by the time before the join and the warmup, of which it reads a part in each second
            double gained = (double) workload.applications().lateReceiveRate() / workload.rate() - 1;
            int secondStop = restarts.startSeconds() + restarts.intervalSeconds();
            double behind = 80 + 20 - gained * (secondStop - 80);
            // It has read the warmup's messages by the start of the undisturbed time before the first stop
            double warmupRead = 80 + 20.0 * workload.rate() / workload.applications().lateReceiveRate();
            assertThat(warmupRead).as(scenario).isLessThan(restarts.startSeconds() - 50);
            assertThat(restarts).as(scenario).isEqualTo(new IotScenario.BrokerRestarts(150, 60, 90));
            assertThat(workload.warmupMessageCount()).as(scenario).isEqualTo(20L * workload.rate());
            assertThat(behind).as(scenario).isGreaterThan(60);
            assertThat(workload.measurement().seconds()).as(scenario).isGreaterThanOrEqualTo(secondStop + 90);
        }
    }

    @Test
    public void theBrokerRestartScenariosRestartBothBrokersWithinTheMeasurement() throws IOException {
        for (String scenario : List.of("iot-scalable-telemetry-broker-restarts",
                "iot-scalable-telemetry-broker-restarts-control", "iot-scalable-telemetry-stream-broker-restarts",
                "iot-scalable-telemetry-stream-broker-restarts-control")) {
            ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
            IotScenario workload = workload(resolved);
            IotScenario.BrokerRestarts restarts = workload.behaviors().brokerRestarts();
            // The pair with stream consumers, whose control has Failover subscriptions
            boolean stream = scenario.contains("-stream-");
            int start = stream ? 75 : 60;
            assertThat(restarts).as(scenario).isEqualTo(new IotScenario.BrokerRestarts(start, 60, 90));
            BrokerRestarts.requireSupported(restarts,
                    ClusterSettings.read(loader.mapper(), resolved.path("cluster")), false);
            assertThat(resolved.at("/cluster/brokers/replicas").asInt()).as(scenario).isEqualTo(2);
            // A restart, with the 10 s after the recovery, is expected to take no longer than startSeconds: the
            // undisturbed time that the report compares it with has to fit before the first stop. The steps' timeouts
            // would allow for more. The second broker stops after the first one's restart, and after intervalSeconds
            int expected = restarts.startSeconds();
            assertThat(workload.measurement().seconds()).as(scenario).isGreaterThanOrEqualTo(
                    restarts.startSeconds() + Math.max(restarts.intervalSeconds(), expected) + expected);
            assertThat(workload.topicNamespace()).as(scenario).isEqualTo("public/broker-restarts");
            // Several applications of stream consumers that start together on new topics can fail at their start, and
            // the control has as many as its scenario
            assertThat(workload.applicationCount()).as(scenario).isEqualTo(stream ? 1 : 4);
            assertThat(workload.applicationCount() * workload.podsPerApplication()).as(scenario).isEqualTo(16);
            assertThat(workload.topics().namespaceBundles()).as(scenario).isEqualTo(128);
            assertThat(workload.backlogCheckSeconds()).as(scenario).isEqualTo(60);
        }
    }

    @Test
    public void theBrokerCrashScenariosKillBothBrokersOfTheRestartScenarios() throws IOException {
        for (String kind : List.of("", "stream-")) {
            for (String side : List.of("", "-control")) {
                String scenario = "iot-scalable-telemetry-" + kind + "broker-crashes" + side;
                ObjectNode resolved = resolve(SCENARIOS.resolve(scenario + ".yaml"), List.of());
                IotScenario workload = workload(resolved);
                IotScenario.BrokerRestarts restarts = workload.behaviors().brokerRestarts();
                assertThat(restarts).as(scenario).isEqualTo(new IotScenario.BrokerRestarts(120, 60, 90, true, false));
                BrokerRestarts.requireSupported(restarts,
                        ClusterSettings.read(loader.mapper(), resolved.path("cluster")), false);
                assertThat(workload.rate()).as(scenario).isEqualTo(5_000);
                assertThat(resolved.at("/cluster/brokers/replicas").asInt()).as(scenario).isEqualTo(2);
                // Each kill has up to 180 s until every application receives without the broker
                assertThat(workload.measurement().seconds()).as(scenario).isEqualTo(480);
                assertThat(workload.timeoutSeconds()).as(scenario).isEqualTo(1_200);
                // 60 s of the rate, and a device has at most one message in flight
                assertThat(workload.gateways().producer().maxOutstanding()).as(scenario).isEqualTo(300_000)
                        .isEqualTo(workload.deviceCount());
                // Each client has room for its part of them, and half as much again since the parts differ. A V5 client
                // counts 1,024 bytes besides the payload
                assertThat(workload.gateways().producer().memoryLimitMb() * 1024L * 1024).as(scenario)
                        .isGreaterThan(300_000L / workload.gateways().clientCount()
                                * (1_024 + workload.payload().size()) * 3 / 2);
                assertThat(resolved.at("/workloads/iotTelemetry/gateways/env/PULSAR_MEM").asText()).as(scenario)
                        .contains("-Xmx1536m");
                IotScenario restartScenario = workload(resolve(SCENARIOS.resolve(
                        scenario.replace("crashes", "restarts") + ".yaml"), List.of()));
                assertThat(workload.topics()).as(scenario).isEqualTo(restartScenario.topics());
                assertThat(workload.applications()).as(scenario).isEqualTo(restartScenario.applications());
            }
        }
    }

    @Test
    public void onlyTheScalableMaxRateAndTransactionalSendsScenariosSendFromSeveralThreads() throws IOException {
        Map<String, Integer> several = new TreeMap<>();
        try (Stream<Path> files = Files.list(SCENARIOS)) {
            for (Path file : files.filter(path -> path.toString().endsWith(".yaml")).toList()) {
                int threads = resolve(file, List.of()).at("/workloads/iotTelemetry/gateways/producer/sendThreads")
                        .asInt(1);
                if (threads != 1) {
                    several.put(file.getFileName().toString(), threads);
                }
            }
        }
        assertThat(several).containsOnly(entry("iot-scalable-telemetry-max-rate.yaml", 4),
                entry("iot-scalable-telemetry-max-rate-control.yaml", 4),
                entry("iot-scalable-telemetry-stream-max-rate.yaml", 4),
                entry("iot-scalable-telemetry-stream-max-rate-control.yaml", 4),
                entry("iot-scalable-telemetry-transactional-sends.yaml", 64));
    }

    @Test
    public void theScalableScenariosTakeAnotherLayoutConsumerTypeAndPayload() throws IOException {
        for (int segments : List.of(1, 4, 16, 64)) {
            ObjectNode scalable = resolve(SCENARIOS.resolve("iot-scalable-telemetry-max-rate.yaml"), List.of());
            loader.set(scalable, "workloads.iotTelemetry.topics.scalable.initialSegments=" + segments);
            loader.set(scalable, "workloads.iotTelemetry.applications.scalableConsumer=stream");
            loader.set(scalable, "workloads.iotTelemetry.applications.receiveThreads=1");
            loader.set(scalable, "workloads.iotTelemetry.payload.size=1024");
            IotScenario workload = workload(scalable);
            assertThat(workload.topics().scalable().initialSegments()).isEqualTo(segments);
            assertThat(workload.streamConsumers()).isTrue();
            assertThat(workload.payloadBytes()).isEqualTo(1024);

            ObjectNode control = resolve(SCENARIOS.resolve("iot-scalable-telemetry-max-rate-control.yaml"),
                    List.of());
            loader.set(control, "workloads.iotTelemetry.topics.partitions=" + segments);
            assertThat(workload(control).topics().partitions()).isEqualTo(segments);
        }
    }

    private IotScenario workload(ObjectNode resolved) throws IOException {
        ObjectNode workload = (ObjectNode) loader.select(resolved, "workloads.iotTelemetry").deepCopy();
        workload.put("serviceUrl", "pulsar://broker:6650");
        return loader.mapper().treeToValue(workload, IotScenario.class);
    }
}
