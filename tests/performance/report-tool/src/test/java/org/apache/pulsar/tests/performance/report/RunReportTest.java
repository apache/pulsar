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
package org.apache.pulsar.tests.performance.report;

import static org.assertj.core.api.Assertions.assertThat;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogWriter;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RunReportTest {
    private static final String CLUSTER = "{\"brokers\": {\"replicas\": 1}, \"bookies\": {\"replicas\": 3}}";
    // A run's information with the given git state, and no git user or host details
    private static RunInfo runInfo(ZonedDateTime started, String branch, boolean detached, String commit,
                                   boolean dirty, String version) {
        return new RunInfo(started, "host", HostDetails.UNKNOWN, null, "user", "", "", Path.of("/p"), branch,
                detached, commit, dirty, version, null);
    }

    private static final long START = 1_790_000_000_000L;
    private final ObjectMapper mapper = new ObjectMapper();
    private Path run;

    @BeforeMethod
    public void createRun() throws IOException {
        run = Files.createTempDirectory("run-report-test").toRealPath();
    }

    @AfterMethod(alwaysRun = true)
    public void deleteRun() throws IOException {
        try (Stream<Path> paths = Files.walk(run)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }

    @Test
    public void describesTheGatewaysBatching() throws Exception {
        assertThat(RunReport.batching(mapper.readTree("{\"batchingEnabled\": false}"))).isEqualTo("off");
        assertThat(RunReport.batching(mapper.readTree("{\"batchingEnabled\": true}"))).isEqualTo("on");
        assertThat(RunReport.batching(mapper.readTree(
                "{\"batchingEnabled\": true, \"batchingMaxPublishDelayMillis\": 10}")))
                .isEqualTo("on, 10 ms delay");
    }

    @Test
    public void reportsTheCatchUpOfTheApplicationsThatJoinedLater() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        long start = 1_000_000;
        long end = start + 120_000;
        List<JsonNode> consumers = List.of(
                mapper.readTree("{\"applicationIndex\": 0, \"joinEpochMs\": 0}"),
                // caught up while the gateways published
                late(1, start + 20_000, start + 30_000, 1_500_000, start + 120_000),
                // caught up with the gateways' last messages, within the threshold after they finished
                late(2, start + 40_000, start + 120_400, 4_000_000, start + 140_000),
                // never caught up, with no sample before it joined
                late(3, start + 500, 0, 4_600_000, start + 150_000),
                // joined but never received a measured message
                late(4, start + 60_000, 0, 0, 0),
                // caught up in the millisecond that it joined
                late(5, start + 70_000, start + 70_000, 10, start + 80_000));
        long[] epochs = {start + 1_000, start + 19_000, start + 39_000};
        RunReport.Samples samples = new RunReport.Samples(epochs, new double[3], Map.of(),
                Map.of("app-1", new double[] {0, 570_000, 0}, "app-2", new double[] {0, 0, 1_170_000},
                        "app-3", new double[] {0, 0, 0}));
        StringBuilder report = new StringBuilder();
        RunReport.appendCatchUp(report, workload, consumers, samples, start, end);

        assertThat(report.toString())
                .contains("## Catch-up")
                // the threshold that the application wrote
                .contains("within 500 ms of its publishing")
                .contains("| `app-1` | 20.0 s | 570,000 (1.0 s before) | 10.0 s | 150,000 msg/s | 100.0 s |")
                .contains("| `app-2` | 40.0 s | 1,170,000 (1.0 s before) | 80.4 s, after the gateways finished |"
                        + " 49,751 msg/s"
                        + " | 100.0 s |")
                .contains("| `app-3` | 0.5 s | – | not caught up | 30,769 msg/s until its last message | 149.5 s |")
                .contains("| `app-4` | 60.0 s | – | not caught up | – | – |")
                .contains("| `app-5` | 70.0 s | – | 0.0 s | – | 10.0 s |")
                .doesNotContain("`app-0`");
        // without topic stats
        StringBuilder withoutSamples = new StringBuilder();
        RunReport.appendCatchUp(withoutSamples, workload, consumers.subList(0, 2), null, start, end);
        assertThat(withoutSamples.toString()).contains("| `app-1` | 20.0 s | – | 10.0 s |");
        // without late applications, there's no section
        StringBuilder none = new StringBuilder();
        RunReport.appendCatchUp(none, workload, consumers.subList(0, 1), samples, start, end);
        assertThat(none.toString()).isEmpty();
    }

    @Test
    public void showsHowManyPartitionsCaughtUp() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        ObjectNode behind = (ObjectNode) late(1, 60_000, 0, 1_000, 120_000);
        behind.put("catchUpTopics", 16);
        behind.put("caughtUpTopics", 15);
        ObjectNode split = (ObjectNode) late(2, 60_000, 0, 1_000, 120_000);
        split.put("tracksCatchUp", false);
        StringBuilder report = new StringBuilder();
        RunReport.appendCatchUp(report, workload, List.of(behind, split), null, 0, 120_000);
        assertThat(report.toString()).contains("| `app-1` | 60.0 s | – | not caught up (15 of 16) |")
                .contains("| `app-2` | 60.0 s | – | not tracked |");
    }

    @Test
    public void showsTheRestartedPodsOfEachApplication() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        String none = "\"podRestarts\": {\"restarted\": 0, \"scheduled\": 0}";
        StringBuilder report = new StringBuilder();
        RunReport.appendPodRestarts(report, workload, List.of(
                mapper.readTree("{\"applicationIndex\": 0, \"podRestarts\": {\"restarted\": 8, \"scheduled\": 8,"
                        + " \"maxLateMillis\": 130, \"maxCloseMillis\": 120, \"maxOpenMillis\": 1450}}"),
                // without a schedule
                mapper.readTree("{\"applicationIndex\": 1, \"podRestarts\": {\"restarted\": 3, \"scheduled\": 0,"
                        + " \"maxCloseMillis\": 5, \"maxOpenMillis\": 6}}"),
                // a scheduled restart that never happened shows too
                mapper.readTree("{\"applicationIndex\": 2, \"podRestarts\": {\"restarted\": 0, \"scheduled\": 8}}"),
                mapper.readTree("{\"applicationIndex\": 3, " + none + "}")));
        assertThat(report.toString()).contains("## Pod restarts", "| app-0 | 8 | 8 | 130 ms | 120 ms | 1,450 ms |",
                "| app-1 | 3 | – | – | 5 ms | 6 ms |",
                "| app-2 | 0 | 8 | – | 0 ms | 0 ms |").doesNotContain("app-3");
        // a run without restarts, or from before they were recorded, has no section
        StringBuilder without = new StringBuilder();
        RunReport.appendPodRestarts(without, workload, List.of(mapper.readTree("{\"applicationIndex\": 0}"),
                mapper.readTree("{\"applicationIndex\": 1, " + none + "}")));
        assertThat(without.toString()).isEmpty();
    }

    @Test
    public void showsTheBrokerRestarts() throws Exception {
        StringBuilder report = new StringBuilder();
        RunReport.appendBrokerRestarts(report, mapper.readTree("[{\"broker\": \"pulsar-broker-0\","
                + " \"signalEpochMs\": 61000, \"stoppedEpochMs\": 64500, \"readyEpochMs\": 73000,"
                + " \"recoveredEpochMs\": 66000, \"exit\": \"exit status 143\", \"unloadSeconds\": 2.25,"
                + " \"bundles\": 64, \"loadedBundles\": 50, \"sources\": 97, \"gaps\": {\"count\": 768,"
                + " \"medianMillis\": 120, \"p99Millis\": 2400, \"longestMillis\": 3100}, \"undisturbed\": null},"
                + " {\"broker\": \"pulsar-broker-1\", \"bundles\": -1, \"unloadSeconds\": null}]"), 1_000);
        assertThat(report.toString()).contains("## Broker restarts",
                "| pulsar-broker-0 | 60.0 s | 97 | 50 of 64 | 3.5 s | exit status 143 | 2.3 s | 12.0 s | 5.0 s |",
                "| pulsar-broker-0 | Restart | 120 ms | 2,400 ms | 3,100 ms |",
                "| pulsar-broker-0 | Undisturbed | – | – | – |", "| pulsar-broker-1 | -1.0 s | – | – |")
                .doesNotContain("killed");
        assertThat(report.toString()).doesNotContain("applications that read a backlog |");
        StringBuilder late = new StringBuilder();
        RunReport.appendBrokerRestarts(late, mapper.readTree("[{\"broker\": \"b\", \"gaps\": {\"medianMillis\": 1},"
                + " \"lateGaps\": {\"medianMillis\": 20, \"p99Millis\": 30, \"longestMillis\": 40,"
                + " \"longestCutOff\": true}}]"), 0);
        assertThat(late.toString()).contains("| b | Restart | 1 ms |",
                "| b | Restart, applications that read a backlog | 20 ms | 30 ms | ≥ 40 ms |",
                "| b | Undisturbed, applications that read a backlog | – | – | – |");
        StringBuilder killed = new StringBuilder();
        RunReport.appendBrokerRestarts(killed, mapper.readTree("[{\"exit\": \"killed\"}]"), 0);
        assertThat(killed.toString()).contains("**The brokers' processes were killed**", "| killed |");
    }

    @Test
    public void showsTheNewTopicsAndWhetherEveryPodFoundThem() throws Exception {
        String found = "{\"topic\": \"topic://public/sites/iot-3\", \"restarts\": 0, \"createdEpochMs\": 1500,"
                + " \"attachedMillis\": 1234, \"missing\": []}";
        StringBuilder report = new StringBuilder();
        RunReport.appendNewTopics(report, mapper.readTree("[" + found + "]"), 1_000);
        assertThat(report.toString()).contains("## New topics",
                "| `topic://public/sites/iot-3` | 0.5 s | 0 | 1,234 ms |").doesNotContain("The run failed");
        StringBuilder failed = new StringBuilder();
        RunReport.appendNewTopics(failed, mapper.readTree("[" + found + ", {\"topic\": \"topic://public/sites/iot-4\","
                + " \"restarts\": 1, \"createdEpochMs\": 61000, \"attachedMillis\": null,"
                + " \"missing\": [\"app-0/a\", \"app-0/b\"], \"error\": null},"
                + " {\"topic\": \"topic://public/sites/iot-5\","
                + " \"attachedMillis\": null, \"missing\": [\"app-0/a\"],"
                + " \"error\": \"refused | HTTP 500\\n\\tat a.B\"}]"), 1_000);
        assertThat(failed.toString()).contains("| 0.5 s | 0 | 1,234 ms |",
                "| `topic://public/sites/iot-4` | 60.0 s | 1 | not seen, 2 missing |",
                "| unknown, `refused \\| HTTP 500` |\n",
                "**The run failed**");
    }

    @Test
    public void showsWhatThePodBeforeDidWithADuplicate() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        List<JsonNode> consumers = List.of(mapper.readTree("{\"applicationIndex\": 0}"));
        Path run = Files.createTempDirectory("delivery-details");
        StringBuilder without = new StringBuilder();
        RunReport.appendDeliveryDetails(without, run, workload, consumers);
        assertThat(without).isEmpty();
        Path application = Files.createDirectories(run.resolve("applications/app-0"));
        String topic = ",\"t,1\",7,0,";
        Files.write(application.resolve("delivery-details.csv"), List.of("kind,outcome,topic",
                "DUPLICATE,WENT_ON" + topic, "DUPLICATE,CRASHED" + topic, "DUPLICATE,WENT_ON" + topic,
                "DUPLICATE,CRASHED" + topic, "DUPLICATE,CRASHED" + topic, "DUPLICATE,CRASHED" + topic,
                "DUPLICATE,CLOSED_LATER" + topic,
                "DUPLICATE,CLOSING" + topic, "DUPLICATE,CLOSING" + topic, "DUPLICATE,CLOSING" + topic,
                "DUPLICATE,ACKNOWLEDGING" + topic, "DUPLICATE,ACKNOWLEDGED_LATER" + topic,
                "DUPLICATE,NEVER" + topic, "DUPLICATE,UNKNOWN" + topic,
                "OUT_OF_ORDER,NEVER" + topic));
        StringBuilder report = new StringBuilder();
        RunReport.appendDeliveryDetails(report, run, workload, consumers);
        assertThat(report.toString()).contains("| Application | Kind | Recorded | Pod went on | Pod crashed |"
                        + " Pod closed later | Pod was closing | Acknowledging | Acknowledged later |"
                        + " Never acknowledged | Unknown |\n|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n",
                "| app-0 | Duplicates | 14 | 2 | 4 | 1 | 3 | 1 | 1 | 1 | 1 |",
                "| app-0 | Out of order | 1 | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 0 |");
    }

    @Test
    public void showsTheCrashesAndTheDeliveryGaps() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        List<JsonNode> consumers = List.of(
                mapper.readTree("{\"applicationIndex\": 0, \"podCrash\": {\"pod\": 1, \"epochMs\": 61500,"
                        + " \"reconnect\": false, \"sources\": 12, \"resumed\": 12, \"firstResumedMillis\": 60100,"
                        + " \"lastResumedMillis\": 60350}, \"deliveryGaps\": {\"thresholdMillis\": 100,"
                        + " \"sources\": 48, \"gaps\": 1300, \"longestMillis\": 60360, \"longestSource\": \"seg-3\"}}"),
                mapper.readTree("{\"applicationIndex\": 1, \"podCrash\": {\"pod\": 2, \"epochMs\": 61500,"
                        + " \"reconnect\": false, \"sources\": 12, \"resumed\": 0}, \"deliveryGaps\":"
                        + " {\"thresholdMillis\": 100, \"sources\": 48, \"gaps\": 0}}"));
        StringBuilder report = new StringBuilder();
        RunReport.appendPodCrashes(report, workload, consumers, 1_000);
        RunReport.appendDeliveryGaps(report, workload, consumers);
        assertThat(report.toString()).contains("## Pod crash", "gone until the end of the run",
                "| app-0 | 1 | 60.5 s | 12 | 12 | 60,100 ms | 60,350 ms |", "| app-1 | 2 | 60.5 s | 12 | 0 | – | – |",
                "## Delivery gaps", "at least 100 ms", "| app-0 | 48 | 1,300 | 60,360 ms | `seg-3` |",
                "| app-1 | 48 | 0 | – | – |").doesNotContain("reliable");
        StringBuilder unreliable = new StringBuilder();
        RunReport.appendDeliveryGaps(unreliable, workload, List.of(consumers.get(0), mapper.readTree(
                "{\"applicationIndex\": 1, \"deliveryGaps\": {\"thresholdMillis\": 100, \"lateReceipts\": 3}}")));
        assertThat(unreliable.toString()).contains("**These gaps aren't reliable**", "3 message(s) were recorded");
        StringBuilder without = new StringBuilder();
        List<JsonNode> older = List.of(mapper.readTree("{\"applicationIndex\": 0}"));
        RunReport.appendPodCrashes(without, workload, older, 1_000);
        RunReport.appendDeliveryGaps(without, workload, older);
        assertThat(without.toString()).isEmpty();
    }

    @Test
    public void showsTheSlowMessagesAndWhetherAListIsCutOff() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        JsonNode complete = mapper.readTree("{\"applicationIndex\": 0, \"slowMessages\": {\"thresholdMillis\": 100,"
                + " \"messages\": 1560, \"listed\": 1560}}");
        JsonNode cutOff = mapper.readTree("{\"applicationIndex\": 1, \"slowMessages\": {\"thresholdMillis\": 100,"
                + " \"messages\": 2500000, \"listed\": 100000}}");
        StringBuilder report = new StringBuilder();
        RunReport.appendSlowMessages(report, "Slow messages", workload, List.of(complete));
        assertThat(report.toString()).contains("## Slow messages", "at least 100 ms", "| app-0 | 1,560 | 1,560 |")
                .doesNotContain("cut off");
        RunReport.appendSlowMessages(report, "Slow messages", workload, List.of(complete, cutOff));
        assertThat(report.toString()).contains("| app-1 | 2,500,000 | 100,000 |", "**A list is cut off**");
        StringBuilder without = new StringBuilder();
        RunReport.appendSlowMessages(without, "Slow messages", workload,
                List.of(mapper.readTree("{\"applicationIndex\": 0}")));
        assertThat(without.toString()).isEmpty();
    }

    @Test
    public void showsTheMessagesThatLateApplicationsSkipped() throws Exception {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\"}}");
        long start = 1_000_000;
        ObjectNode skipped = (ObjectNode) late(1, start + 60_000, start + 70_000, 900_000, start + 120_000);
        skipped.put("skippedMessages", 10_240);
        StringBuilder report = new StringBuilder();
        RunReport.appendCatchUp(report, workload, List.of(late(0, start + 60_000, start + 65_000, 900_000,
                start + 120_000), skipped), null, start, start + 120_000);

        assertThat(report.toString())
                .contains("| Application | Joined | Backlog when it joined | Skipped | Caught up after |")
                .contains("| `app-0` | 60.0 s | – | 0 | 5.0 s |")
                .contains("| `app-1` | 60.0 s | – | 10,240 | 10.0 s |");
    }

    @Test
    public void sumsTheOffloadStatusOfEachPhase() throws Exception {
        Path status = Files.createTempFile("offload-status", ".csv");
        try {
            Files.writeString(status, RunReport.OFFLOAD_STATUS_HEADER + "\n"
                    + "1000,join,persistent://public/default/t-0,14,12,629145600,700000\n"
                    + "1000,join,persistent://public/default/t-1,2,1,1048576,20000\n"
                    + "2000,end,persistent://public/default/t-0,26,25,1310720000,1300000\n");
            StringBuilder report = new StringBuilder();
            RunReport.appendOffloadStatus(report, status, null);

            assertThat(report.toString())
                    .contains("## Offloading")
                    .contains("| The late applications joined | 2 | 16 | 13 | 601.0 MB | 720,000 |")
                    .contains("| The run's end | 1 | 26 | 25 | 1,250.0 MB | 1,300,000 |");
            StringBuilder none = new StringBuilder();
            RunReport.appendOffloadStatus(none, status.resolveSibling("missing-offload-status.csv"), null);
            assertThat(none.toString()).isEmpty();
        } finally {
            Files.delete(status);
        }
    }

    @Test
    public void reportsTheJoinPreparationAndTheStoragesReadsDuringTheResets() throws Exception {
        Path directory = Files.createTempDirectory("join-preparation");
        try {
            // 2026-10-13T11:00:00Z
            long start = 1_791_889_200_000L;
            Path preparation = directory.resolve(RunReport.JOIN_PREPARATION_FILE);
            Files.writeString(preparation, RunReport.JOIN_PREPARATION_HEADER + "\n"
                    + start + "," + (start + 1_500) + ",reset,app-0,persistent://public/default/t-0,5123,1500\n"
                    + (start + 1_600) + "," + (start + 2_000)
                    + ",reset,app-1,persistent://public/default/t-0,21777,400\n"
                    + (start + 2_100) + "," + (start + 2_150) + ",unload,,persistent://public/default/t-0,0,50\n");
            Path log = directory.resolve(RunReport.OFFLOAD_STORAGE_LOG_FILE);
            Files.writeString(log, String.join("\n",
                    // before the resets: a whole object, the index
                    "I1013 10:59:59.900123 stats.go:42 \"performance\" GET \"/pulsar/x-ledger-2-index\" 200 3.1ms",
                    // during the resets: two ranged reads of 1 MiB
                    "I1013 11:00:00.400000 s3api_object_handlers.go:981 streamFromVolumeServers: entry has 7 chunks,"
                            + " totalSize=27483616, isRange=true, offset=0, size=1048576",
                    "I1013 11:00:00.410000 stats.go:42 \"performance\" GET \"/pulsar/x-ledger-2\" 206 10ms",
                    "I1013 11:00:01.900000 s3api_object_handlers.go:981 streamFromVolumeServers: entry has 7 chunks,"
                            + " totalSize=27483616, isRange=true, offset=1048576, size=1048576",
                    "I1013 11:00:01.910000 stats.go:42 \"performance\" GET \"/pulsar/x-ledger-2\" 206 10ms",
                    // not a read of an object
                    "I1013 11:00:01.950000 stats.go:42 \"performance\" GET \"/pulsar\" 200 1ms",
                    // after the resets
                    "I1013 11:00:05.000000 stats.go:42 \"performance\" PUT \"/pulsar/y\" 200 1ms", ""));
            RunReport.StorageRequests requests = RunReport.StorageRequests.read(log, start);
            assertThat(requests.reads()).hasSize(3);

            StringBuilder report = new StringBuilder();
            RunReport.appendJoinPreparation(report, preparation, requests);
            assertThat(report.toString())
                    .contains("## Join preparation")
                    .contains("| reset | `app-0` | `persistent://public/default/t-0` | 5,123 | 1,500 ms |")
                    .contains("| unload | – | `persistent://public/default/t-0` | – | 50 ms |")
                    .contains("During the resets, the storage served 2 reads of objects, 2.0 MB in ranged reads.");
            StringBuilder none = new StringBuilder();
            RunReport.appendJoinPreparation(none, directory.resolve("missing.csv"), requests);
            assertThat(none.toString()).isEmpty();
        } finally {
            try (Stream<Path> paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    @Test
    public void reportsTheSeeksLatenciesAndTheStoragesReadsDuringThem() throws Exception {
        Path directory = Files.createTempDirectory("seeks");
        try {
            // 2026-10-13T11:00:00Z
            long start = 1_791_889_200_000L;
            StringBuilder csv = new StringBuilder(RunReport.SEEKS_HEADER).append('\n');
            // 100 seeks of 1 to 100 ms each, and a read of 2 ms
            for (int i = 0; i < 100; i++) {
                csv.append(i).append(',').append(start + i * 10L).append(',').append(start + i * 10L + 5)
                        .append(",persistent://public/default/t-0,").append(1_000_000 + i).append(',')
                        .append((i + 1) * 1000L).append(",2000,12:").append(i).append(":-1\n");
            }
            Path seeks = directory.resolve(RunReport.SEEKS_FILE);
            Files.writeString(seeks, csv);
            Path log = directory.resolve(RunReport.OFFLOAD_STORAGE_LOG_FILE);
            Files.writeString(log, String.join("\n",
                    "I1013 11:00:00.400000 s3api_object_handlers.go:981 streamFromVolumeServers: entry has 7 chunks,"
                            + " totalSize=27483616, isRange=true, offset=0, size=1048576",
                    "I1013 11:00:00.410000 stats.go:42 \"performance\" GET \"/pulsar/x-ledger-2\" 206 10ms",
                    "I1013 11:00:09.000000 stats.go:42 \"performance\" GET \"/pulsar/x-ledger-2\" 206 10ms", ""));
            StringBuilder report = new StringBuilder();
            RunReport.appendSeeks(report, seeks, RunReport.StorageRequests.read(log, start));
            assertThat(report.toString())
                    .contains("## Seeks")
                    .contains("The launcher's 100 seeks to random publish times after the workloads, in 1.0 s")
                    .contains("| Reset by timestamp | 100 | 50.0 ms | 90.0 ms | 99.0 ms | 100.0 ms | 50.5 ms |")
                    .contains("| Read of the message | 100 | 2.0 ms |")
                    .contains("During the seeks, the storage served 1 reads of objects, 0.01 per seek, 1.0 MB");
        } finally {
            try (Stream<Path> paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    @Test
    public void countsTheStoragesInterleavedRequestsAndRequestsAcrossANewYear() throws Exception {
        Path log = Files.createTempFile("offload-storage", ".log");
        try {
            // two ranged reads whose lines interleave, and a read of a whole object between them
            Files.writeString(log, String.join("\n",
                    "I1231 23:59:59.100000 s3api_object_handlers.go:981 streamFromVolumeServers: isRange=true,"
                            + " offset=0, size=100",
                    "I1231 23:59:59.200000 s3api_object_handlers.go:981 streamFromVolumeServers: isRange=true,"
                            + " offset=100, size=200",
                    "I1231 23:59:59.300000 stats.go:42 \"performance\" GET \"/pulsar/x-index\" 200 1ms",
                    "I1231 23:59:59.400000 stats.go:42 \"performance\" GET \"/pulsar/x\" 206 10ms",
                    // after the new year
                    "I0101 00:00:00.500000 stats.go:42 \"performance\" GET \"/pulsar/x\" 206 10ms", ""));
            // 2026-12-31T23:59:59Z, the run's reference
            long reference = 1_798_761_599_000L;
            RunReport.StorageRequests requests = RunReport.StorageRequests.read(log, reference);
            assertThat(requests.reads()).hasSize(3);
            assertThat(requests.rangeBytes(Long.MIN_VALUE, Long.MAX_VALUE)).isEqualTo(300);
            // the request after midnight is in the next year, just after the reference
            assertThat(requests.reads(reference, reference + 2_000)).isEqualTo(3);

            // February 29 of a leap year, near a reference in the year before it
            Files.writeString(log, "I0229 12:00:00.000000 stats.go:42 \"performance\" GET \"/pulsar/x\" 206 1ms\n");
            // 2027-12-31T00:00:00Z
            RunReport.StorageRequests leapDay = RunReport.StorageRequests.read(log, 1_830_211_200_000L);
            // 2028-02-29T12:00:00Z
            assertThat(leapDay.reads()).containsExactly(1_835_438_400_000L);
        } finally {
            Files.delete(log);
        }
    }

    private JsonNode late(int index, long joined, long caughtUp, long messages, long lastReceived) throws Exception {
        return mapper.readTree("{\"applicationIndex\": " + index + ", \"joinEpochMs\": " + joined
                + ", \"caughtUpLatencyMillis\": 500, \"caughtUpEpochMs\": " + caughtUp
                + ", \"messagesWhenCaughtUp\": " + messages + ", \"uniqueMessages\": 4600000"
                + ", \"lastMeasurementMessageReceivedEpochMs\": " + lastReceived + "}");
    }

    @Test
    public void reportsTheScheduledDelivery() throws IOException {
        StringBuilder report = new StringBuilder();
        JsonNode consumer = mapper.readTree("{\"applicationIndex\": 1, \"earlyDeliveries\": 2,"
                + " \"maxEarlyMillis\": 1500}");
        RunReport.appendScheduledDelivery(report, mapper.readTree("{\"applications\": {\"subscriptionPrefix\":"
                + " \"commands-\"}}"), List.of(consumer));
        assertThat(report).isEmpty();
        RunReport.appendScheduledDelivery(report, mapper.readTree("{\"applications\": {\"subscriptionPrefix\":"
                + " \"commands-\"}, \"behaviors\": {\"scheduledDelivery\": {\"minDelayMillis\": 60000,"
                + " \"maxDelayMillis\": 300000}}}"), List.of(consumer));
        assertThat(report.toString()).contains("## Scheduled delivery")
                .contains("60,000 to 300,000 ms ahead").contains("more than 1,000 ms before")
                .contains("| commands-1 | 2 | 1,500 ms |");
    }

    @Test
    public void reportsTheProcessingFailures() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendProcessingFailures(report, mapper.readTree("{\"applications\": {\"subscriptionPrefix\":"
                + " \"alarm-\"}}"), List.of(mapper.readTree("{\"applicationIndex\": 0}")));
        assertThat(report).isEmpty();
        RunReport.appendProcessingFailures(report, mapper.readTree("{\"applications\": {\"subscriptionPrefix\":"
                + " \"alarm-\"}, \"behaviors\": {\"processingFailures\": {\"fraction\": 0.05, \"poisonFraction\":"
                + " 0.001, \"retry\": \"retryTopic\", \"retryDelayMillis\": 2000, \"maxRedeliveries\": 3}}}"),
                List.of(mapper.readTree("{\"applicationIndex\": 0, \"failedAttempts\": 1500, \"deadLetters\": 30,"
                        + " \"expectedDeadLetters\": 30, \"unexpectedDeadLetters\": 0}")));
        assertThat(report.toString()).contains("## Processing failures")
                .contains("5.00 % of the messages, and every attempt of 0.10 %")
                .contains("after 3 retries, by the retry topic with a 2,000 ms delay")
                .contains("| alarm-0 | 1,500 | 30 | 30 | 0 |");
    }

    @Test
    public void reportsTheDeviceStatesOfCompactedReaders() throws IOException {
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"twin-\"}}");
        StringBuilder report = new StringBuilder();
        RunReport.appendDeviceStates(report, workload, List.of(mapper.readTree("{\"applicationIndex\": 0}")));
        assertThat(report).isEmpty();
        RunReport.appendDeviceStates(report, workload, List.of(mapper.readTree("{\"applicationIndex\": 1,"
                + " \"mode\": \"compactedReaders\", \"staleDevices\": 2, \"podStartUpMillis\": [900, 300, 1200]}")));
        assertThat(report.toString()).contains("## Device states")
                .contains("| twin-1 | 2 | 3 | 900 ms | 1,200 ms |");
    }

    @Test
    public void reportsCorrectnessThroughputLatencyAndSampledStats() throws IOException {
        Files.createDirectories(run.resolve("gateways"));
        Files.writeString(run.resolve("gateways/gateways-summary.json"), "{\"measurementMessages\": 400000,"
                + " \"measurementElapsedSeconds\": 4.0, \"messagesPerSecond\": 100000.0,"
                + " \"measurementStartEpochMs\": " + START + ", \"measurementEndEpochMs\": " + (START + 4000) + "}");
        writeHistogram(run.resolve("gateways/gateways-latency.hdr"), 900_000, 1_000);
        for (int application = 0; application < 2; application++) {
            Path consumer = Files.createDirectories(run.resolve("applications/sub-" + application));
            Files.writeString(consumer.resolve("application-summary.json"), "{\"applicationIndex\": " + application
                    + ", \"uniqueMessages\": 500000, \"duplicates\": " + application + ", \"orderingViolations\": 0,"
                    + " \"invalidMessages\": 0, \"lastMeasurementMessageReceivedEpochMs\": "
                    + (START + 5000 + application * 1000) + "}");
            writeHistogram(consumer.resolve("application-latency.hdr"), 1_200_000, 1_000);
        }
        // One topic, two subscriptions: sub-1 stalls for a second in the middle of the measurement.
        StringBuilder csv = new StringBuilder(RunReport.TOPIC_STATS_HEADER).append('\n');
        long[] in = {0, 100_000, 200_000, 300_000, 400_000, 500_000, 500_000, 500_000};
        long[] out0 = {0, 100_000, 200_000, 300_000, 400_000, 500_000, 500_000, 500_000};
        long[] out1 = {0, 100_000, 200_000, 200_000, 350_000, 450_000, 500_000, 500_000};
        for (int round = 0; round < in.length; round++) {
            long epoch = START - 1000 + round * 1000L;
            // sub-0 carries a warmup backlog before the measurement, which its maximum leaves out
            csv.append(epoch).append(",persistent://public/default/t-0,sub-0,")
                    .append(round == 0 ? 900_000 : in[round] - out0[round])
                    .append(',').append(in[round]).append(',').append(out0[round]).append(",0\n");
            // sub-1 holds entries in replay while it stalls
            csv.append(epoch).append(",persistent://public/default/t-0,sub-1,").append(in[round] - out1[round])
                    .append(',').append(in[round]).append(',').append(out1[round]).append(',')
                    .append(round == 3 ? 4000 : 0).append('\n');
        }
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), csv);
        Files.writeString(run.resolve("scenario.yaml"), "extends: base.yaml\n");
        Files.writeString(run.resolve("applications").resolve(RunReport.CONTAINER_LOG), "log\n");
        Files.writeString(run.resolve(RunReport.RESOLVED_CONFIG), "cluster: {}\n");
        // The broker was profiled with off-CPU capture, the gateways with async-profiler only.
        Path offCpu = Files.createDirectories(run.resolve("broker-profile/broker" + OffCpuFlamegraphs.OUTPUT_SUFFIX));
        Files.writeString(offCpu.resolve(OffCpuFlamegraphs.NO_IDLE_SLICE + ".json"),
                "{\"totalNanos\": \"4677199858\"}");
        Files.writeString(run.resolve("broker-profile/" + ProfileReport.FILE_NAME), "");
        Files.writeString(run.resolve("broker-profile/broker.jfr"), "");
        Files.writeString(run.resolve("broker-profile/broker.measurement.jfr"), "");
        Files.createDirectories(run.resolve("gateways/profile-gateways" + JfrFlamegraphViews.OUTPUT_SUFFIX));
        Files.writeString(run.resolve("gateways/" + ProfileReport.FILE_NAME), "");
        Files.writeString(run.resolve("applications/" + ProfileReport.FILE_NAME), "");

        Path file = RunReport.write(run, new RunReport.Run("scenario.yaml", "run-1", "image:tag",
                json("{\"brokers\": {\"replicas\": 1, \"env\": {\"managedLedgerDefaultEnsembleSize\": \"1\","
                        + " \"managedLedgerDefaultWriteQuorum\": \"1\", \"managedLedgerDefaultAckQuorum\": \"1\"}},"
                        + " \"bookies\": {\"replicas\": 3}}"),
                json("{\"gateways\": {\"count\": 500, \"producer\": {\"batchingEnabled\": false}},"
                        + " \"topics\": {\"count\": 1}, \"applications\": {\"count\": 2,"
                        + " \"subscriptionPrefix\": \"sub-\", \"podsPerApplication\": 20},"
                        + " \"measurement\": {\"messages\": 400000}, \"warmup\": {\"messages\": 100000, \"rounds\": 1},"
                        + " \"payload\": {\"size\": 128}, \"rate\": 0}"),
                new RunInfo(ZonedDateTime.parse("2026-09-25T06:42:59+03:00"), "perf-host",
                        new HostDetails("Intel(R) Core(TM) i9-9980HK CPU @ 2.40GHz", 1, 8, 16, 33_256_595_456L,
                                "Pop!_OS 24.04 LTS (Linux 7.1.5-76070105-generic)"),
                        new DockerEngine("28.4.0", 16, 33_256_595_456L, "Pop!_OS 24.04 LTS", "7.1.5-76070105-generic",
                                "x86_64"),
                        "lari", "Lari Hotari", "lari@example.com", Path.of("/work/pulsar/.claude/worktrees/w1"),
                        "lh-branch", false, "0123456789abcdef0123456789abcdef01234567", true, "5.0.0-SNAPSHOT", null),
                ZonedDateTime.parse("2026-09-25T06:46:41+03:00"), List.of()),
                mapper);
        String report = Files.readString(file);

        // The title names the start, the branch, the commit and the scenario, in the report and in its HTML page,
        // and the first paragraph links to the guide
        assertThat(report).startsWith("# Pulsar performance test run 2026-09-25 06:42:59 lh-branch"
                + " 0123456789ab-dirty scenario\n\nRun `run-1`, image `image:tag`. The [Pulsar performance testing"
                + " README](" + RunReport.README_URL + ") describes the tests and how to read this report.\n");
        assertThat(Files.readString(run.resolve("index.html"))).contains("<title>Pulsar performance test run"
                + " 2026-09-25 06:42:59 lh-branch 0123456789ab-dirty scenario</title>");
        // The run's other files are linked, so that they can be found when the run is browsed over HTTP, and a
        // footer below a horizontal line repeats the title, the run ID and the link to the guide
        assertThat(report).endsWith("\n<details><summary>Files</summary>\n\n"
                + "- [gateways/gateways-summary.json](gateways/gateways-summary.json)\n"
                + "- [applications/container.log.txt](applications/container.log.txt)\n"
                + "- [applications/sub-0/application-summary.json](applications/sub-0/application-summary.json)\n"
                + "- [applications/sub-1/application-summary.json](applications/sub-1/application-summary.json)\n\n"
                + "</details>\n"
                + "\n------------\n\nPulsar performance test run 2026-09-25 06:42:59 lh-branch 0123456789ab-dirty"
                + " scenario · run `run-1` · [Pulsar performance testing README](" + RunReport.README_URL + ")\n");
        String footerPage = Files.readString(run.resolve("index.html"));
        assertThat(footerPage).contains("<hr />");
        assertThat(footerPage.substring(footerPage.lastIndexOf("<hr />"))).contains("<p>Pulsar performance test"
                + " run 2026-09-25 06:42:59 lh-branch 0123456789ab-dirty scenario · run <code>run-1</code> ·"
                + " <a href=\"" + RunReport.README_URL + "\">Pulsar performance testing README</a></p>");
        assertThat(report).contains("<details><summary>HDR histogram logs and percentile distributions</summary>\n\n"
                + "- [gateways/gateways-latency.hdr](gateways/gateways-latency.hdr) ·"
                + " [gateways/gateways-latency.hgrm](gateways/gateways-latency.hgrm)\n"
                + "- [applications/sub-0/application-latency.hdr](applications/sub-0/application-latency.hdr) ·"
                + " [applications/sub-0/application-latency.hgrm](applications/sub-0/application-latency.hgrm)\n"
                + "- [applications/sub-1/application-latency.hdr](applications/sub-1/application-latency.hdr) ·"
                + " [applications/sub-1/application-latency.hgrm](applications/sub-1/application-latency.hgrm)\n\n"
                + "</details>\n");
        assertThat(run.resolve("applications/sub-1/application-latency.hgrm")).isRegularFile();
        assertThat(report).contains("The [sampled topic stats](topic-stats.csv) are a CSV file.");
        assertThat(report).contains("| Scenario | [scenario](scenario.yaml) |\n");
        assertThat(report).contains("| Cluster | 1 broker(s), 3 bookies, [configuration](resolved-config.yaml) |\n");
        assertThat(report).contains("| Started | 2026-09-25T06:42:59+03:00 |");
        // The host's hardware and operating system, and the Docker engine, whose CPUs and memory are those of
        // Docker Desktop's virtual machine on macOS
        assertThat(report).contains("| Host | perf-host: Intel(R) Core(TM) i9-9980HK CPU @ 2.40GHz, 8 cores,"
                + " 16 hardware threads, 31 GiB, Pop!_OS 24.04 LTS (Linux 7.1.5-76070105-generic) |\n");
        assertThat(report).contains("| Docker engine | Docker 28.4.0, 16 CPUs, 31 GiB, Pop!_OS 24.04 LTS"
                + " (kernel 7.1.5-76070105-generic, x86_64) |\n");
        assertThat(report).contains("| User | lari (git: Lari Hotari <lari@example.com>) |");
        assertThat(report).contains("| Project directory | `/work/pulsar/.claude/worktrees/w1` |");
        assertThat(report).contains("| Git branch | `lh-branch` |");
        assertThat(report).contains("| Git commit | `0123456789abcdef0123456789abcdef01234567`, with uncommitted"
                + " changes |");
        assertThat(report).contains("| Pulsar version | 5.0.0-SNAPSHOT |");

        assertThat(report).contains("| Broker | [profile report](broker-profile/README.md) | 4.7 s |"
                + " [complete](broker-profile/broker.jfr) ·"
                + " [measurement period](broker-profile/broker.measurement.jfr) |\n");
        assertThat(report).contains("| Gateways | [profile report](gateways/README.md) | not captured |");
        assertThat(report).contains("| Applications | [profile report](applications/README.md) | not captured |");
        // The profiles follow the run's settings
        assertThat(report.indexOf("## Profiles")).isGreaterThan(report.indexOf("| Setting |"));
        assertThat(report.indexOf("## Profiles")).isLessThan(report.indexOf("## Correctness"));
        assertThat(report).contains("| Ledger replication | E=1, W=1, A=1 |");
        assertThat(report).contains("| sub-1 | 500,000 | 1 | 0 | 0 |");
        assertThat(report).contains("**Duplicates, ordering violations or invalid messages were received.**");
        assertThat(report).contains("| Gateways' throughput | 100,000 msg/s |");
        // 400,000 measured messages until the slower application finished 6 s after the start
        assertThat(report).contains("| 66,667 msg/s |");
        assertThat(report).contains("| Applications still receiving after the gateways finished | 2.0 s |");
        assertThat(report).contains("| Latency (ms) | Count | Min | p50 | p90 | p99 | p99.9 | Max |\n");
        // Every observation is the same value: the minimum is the lowest value of its HDR bucket, the percentiles
        // and the maximum its highest
        assertThat(report).contains("| Publish (send to acknowledgment) | 1,000 | 899.6 | 900.1 | 900.1 | 900.1 |"
                + " 900.1 | 900.1 |");
        // Each application's end-to-end latency is its own row; none is merged across applications
        assertThat(report).contains("| sub-0 (publish to consume) | 1,000 | 1,199.1 | 1,200.1 |");
        assertThat(report).contains("| sub-1 (publish to consume) | 1,000 | 1,199.1 | 1,200.1 |");
        assertThat(report).doesNotContain("End to end");
        assertThat(report).doesNotContain("Delivery after the publish");
        assertThat(report).contains("| Published msg/s | 100,000 | 100,000 |");
        // Seconds 1–2 and 2–3 are the measurement without its first and last second. sub-1 dispatches nothing in
        // the first and catches up in the second, so the total's minimum drops to 100,000.
        assertThat(report).contains("| Dispatched msg/s, all subscriptions | 250,000 | 100,000 |");
        assertThat(report).contains("| `sub-1` | 100,000 | 2 s | 50,000 (0.0 s after) |");
        assertThat(report).contains("| `sub-0` | 0 | 0 s | 0 (0.0 s after) |");
        // Only sub-1 had entries in replay, sampled at most 4,000
        assertThat(report).containsPattern("\\| `sub-1` \\| [0-9,]+ \\| 0 \\| 4,000 \\|\n");
        assertThat(report).contains("](replay.svg)");
        assertThat(run.resolve("replay.svg")).isRegularFile();
        // The report shows the SVG charts; each also has a PNG beside it
        for (String chart : new String[] {"latency-percentiles.svg", "latency-timeline.svg", "throughput.svg",
                "backlog.svg"}) {
            assertThat(report).contains("](" + chart + ")");
            assertThat(run.resolve(chart)).as(chart).isRegularFile();
            assertThat(run.resolve(chart.replace(".svg", ".png"))).as(chart).isRegularFile();
        }
        // Every SVG chart says which run it shows
        for (String chart : new String[] {"throughput", "backlog"}) {
            assertThat(Files.readString(run.resolve(chart + ".svg"))
                    ).as(chart).contains(">lh-branch@01234567-dirty 2026-09-25 06:42:59-06:46:41</text>");
        }
        String page = Files.readString(run.resolve("index.html"));
        assertThat(page).contains("<img src=\"throughput.svg\"");
        assertThat(page).contains("<img src=\"latency-percentiles.svg\"");
    }

    @Test
    public void reportsTheHostsThermalState() throws IOException {
        Files.createDirectories(run.resolve("gateways"));
        Files.writeString(run.resolve("gateways/gateways-summary.json"), "{\"measurementMessages\": 400000,"
                + " \"measurementElapsedSeconds\": 4.0, \"messagesPerSecond\": 100000.0,"
                + " \"measurementStartEpochMs\": " + START + ", \"measurementEndEpochMs\": " + (START + 4000) + "}");
        // A sample before the measurement, four within it and one after; the counters grow within it, the
        // host has no fan sensor and the second sample has no frequency
        Files.writeString(run.resolve(RunReport.HOST_STATS_FILE), RunReport.HOST_STATS_HEADER + "\n"
                + (START - 1000) + ",52.0,54.0,3500,3000,100,1000,\n"
                + START + ",70.0,73.0,,,100,1000,\n"
                + (START + 1000) + ",80.0,84.0,3100,2900,105,1000,\n"
                + (START + 2000) + ",90.0,95.0,2800,2400,112,1003,\n"
                + (START + 4000) + ",82.0,85.0,3000,2700,112,1003,\n"
                + (START + 6000) + ",60.0,61.0,3600,3200,150,1010,\n");

        Path file = RunReport.write(run, new RunReport.Run("scenario.yaml", "run-1", "image:tag",
                json(CLUSTER), json("{\"applications\": {\"count\": 1}}"), null, null,
                List.of(new RunReport.Cooldown(RunReport.Cooldown.BEFORE_RUN, 50.0, 78.0, 49.5, 95.0, true,
                                START - 200_000, START - 105_000),
                        new RunReport.Cooldown(RunReport.Cooldown.BEFORE_MEASUREMENT, 50.0, 71.0, 58.0, 600.0,
                                false, START - 600_500, START - 500))), mapper);
        String report = Files.readString(file);

        assertThat(report).contains("| Host CPU | 52 °C at the start, at most 90 °C and 2,967 MHz on average during"
                + " the measurement, **thermal throttling** |");
        assertThat(report).contains("Before the run, the launcher waited 95 s for the CPU package to cool down from"
                + " 78 °C to 50 °C.");
        assertThat(report).contains("After the warmup, before the measurement, the launcher waited 600 s for the CPU"
                + " package to cool down to 50 °C, and went on at 58 °C when the wait timed out.");
        // Growth from the last sample before the measurement to the last one within it
        assertThat(report).contains("**The CPU throttled during the measurement:** 12 core and 3 package thermal"
                + " throttle events");
        assertThat(report).contains("| CPU package temperature (°C) | 52 | 81 | 70 | 90 |");
        assertThat(report).contains("| Hottest core temperature (°C) | 54 | 84 | 73 | 95 |");
        assertThat(report).contains("| Lowest core frequency (MHz) | 3,000 | 2,667 | 2,400 | 2,900 |");
        // No fan sensor, no fan row
        assertThat(report).doesNotContain("Fastest fan");
        assertThat(report).contains("The [sampled host stats](host-stats.csv) are a CSV file.");
        // The charts are collapsed below the table
        assertThat(report).contains("<details><summary>CPU temperature and frequency over time</summary>\n\n"
                + "![CPU temperature over time](host-temperature.svg)\n\n"
                + "![CPU frequency over time](host-frequency.svg)\n\n</details>\n");
        for (String chart : new String[] {"host-temperature", "host-frequency"}) {
            assertThat(run.resolve(chart + ".svg")).isRegularFile();
        }
    }

    @Test
    public void rendersNoHostChartsWithoutTemperaturesOrFrequencies() throws IOException {
        Files.createDirectories(run.resolve("gateways"));
        Files.writeString(run.resolve("gateways/gateways-summary.json"), "{\"measurementStartEpochMs\": " + START
                + ", \"measurementEndEpochMs\": " + (START + 2000) + "}");
        // Only throttle counters and a fan
        Files.writeString(run.resolve(RunReport.HOST_STATS_FILE), RunReport.HOST_STATS_HEADER + "\n"
                + START + ",,,,,5,5,4000\n" + (START + 1000) + ",,,,,5,5,4100\n" + (START + 2000) + ",,,,,5,5,4200\n");

        String report = Files.readString(RunReport.write(run, new RunReport.Run("scenario.yaml", "run-1",
                "image:tag", json(CLUSTER), json("{\"applications\": {\"count\": 1}}"), null,
                null, List.of()), mapper));

        assertThat(report).contains("No thermal throttling during the measurement.");
        assertThat(report).doesNotContain("over time</summary>");
        assertThat(run.resolve("host-temperature.svg")).doesNotExist();
        assertThat(run.resolve("host-frequency.svg")).doesNotExist();
    }

    @Test
    public void reportsAHostThatDidNotThrottle() throws IOException {
        Files.writeString(run.resolve(RunReport.HOST_STATS_FILE), RunReport.HOST_STATS_HEADER + "\n"
                + START + ",60.0,,3100,3100,5,5,4000\n" + (START + 1000) + ",62.0,,3100,3100,5,5,4100\n");

        RunReport.HostSamples samples = RunReport.readHostSamples(run.resolve(RunReport.HOST_STATS_FILE));
        RunReport.HostSummary summary = RunReport.summarize(samples, START, START + 1000);

        assertThat(summary.throttled()).isFalse();
        assertThat(summary.fanRpm().max()).isEqualTo(4100.0);
        assertThat(summary.coreCelsius().mean()).isNaN();
        assertThat(RunReport.hostSummaryLine(summary)).isEqualTo("60 °C at the start, at most 62 °C and 3,100 MHz"
                + " on average during the measurement, no thermal throttling");
    }

    @Test
    public void reportsThrottlingAsUnknownWithoutThrottleCounters() throws IOException {
        // Temperatures and frequencies, but no throttle counters, as on hosts without the thermal_throttle files
        Files.writeString(run.resolve(RunReport.HOST_STATS_FILE), RunReport.HOST_STATS_HEADER + "\n"
                + START + ",60.0,,3100,3100,,,\n" + (START + 1000) + ",62.0,,3100,3100,,,\n");

        RunReport.HostSamples samples = RunReport.readHostSamples(run.resolve(RunReport.HOST_STATS_FILE));
        RunReport.HostSummary summary = RunReport.summarize(samples, START, START + 1000);

        assertThat(summary.throttled()).isFalse();
        assertThat(summary.throttlingKnown()).isFalse();
        assertThat(RunReport.hostSummaryLine(summary)).isEqualTo("60 °C at the start, at most 62 °C and 3,100 MHz"
                + " on average during the measurement, thermal throttling unknown");
    }

    @Test
    public void cutsALongCoolDownBeforeTheMeasurementOutOfTheCharts() {
        // Warmup samples at -103 and -102 s, a cool-down from -101.5 to -1.5 s sampled every second, then the
        // measurement
        long[] epochs = new long[106];
        for (int round = 0; round < epochs.length; round++) {
            epochs[round] = START - 103_000 + round * 1000L;
        }
        RunReport.Cooldown coolDown = new RunReport.Cooldown(RunReport.Cooldown.BEFORE_MEASUREMENT, 50, 70, 50, 100,
                true, START - 101_500, START - 1_500);

        RunReport.ChartTimeline timeline = RunReport.chartTimeline(epochs, START, List.of(coolDown));

        // The warmup samples moved up by the 100 s of the cool-down, a break at its end, then the samples from -1 s
        assertThat(timeline.seconds()).containsExactly(-3.0, -2.0, -1.5, -1.0, 0.0, 1.0, 2.0);
        assertThat(timeline.rounds()).containsExactly(0, 1, -1, 102, 103, 104, 105);
        // Left of the cut the axis shows the real time
        assertThat(timeline.cut().gapSeconds()).isEqualTo(100.0);
        assertThat(timeline.cut().realSeconds(-3.0)).isEqualTo(-103.0);
        assertThat(timeline.cut().realSeconds(1.0)).isEqualTo(1.0);
        assertThat(timeline.select(new double[106])[2]).isNaN();
        // A short cool-down, or none, leaves the time axis as it is
        RunReport.Cooldown shortCoolDown = new RunReport.Cooldown(RunReport.Cooldown.BEFORE_MEASUREMENT, 50, 55, 50,
                5, true, START - 6_500, START - 1_500);
        assertThat(RunReport.chartTimeline(epochs, START, List.of(shortCoolDown)).cut()).isNull();
        assertThat(RunReport.chartTimeline(epochs, START, List.of()).seconds()).hasSize(106);
    }

    @Test
    public void writesAShortChartFooter() {
        ZonedDateTime started = ZonedDateTime.parse("2026-09-25T23:58:30+03:00");
        RunInfo clean = runInfo(started, "lh-branch", false, "1ebd73f2652103b30483ba6ddd7ab587a605912a", false,
                "5.0.0-SNAPSHOT");
        RunInfo noGit = runInfo(started, "", false, "", false, "");

        // Past midnight the end is still only a time, in the start's zone
        assertThat(RunReport.chartFooter(clean, ZonedDateTime.parse("2026-09-25T21:02:05Z")))
                .isEqualTo("lh-branch@1ebd73f2 2026-09-25 23:58:30-00:02:05");
        assertThat(RunReport.chartFooter(noGit, null)).isEqualTo("2026-09-25 23:58:30");
        assertThat(RunReport.chartFooter(null, null)).isEmpty();
    }

    @Test
    public void leadsWithTheClustersReleaseAndNamesTheClientsRevision() {
        ZonedDateTime started = ZonedDateTime.parse("2026-09-25T23:58:30+03:00");
        String commit = "1ebd73f2652103b30483ba6ddd7ab587a605912a";
        RunInfo info = runInfo(started, "lh-branch", false, commit, false, "5.0.0-SNAPSHOT")
                .withCluster(new RunInfo.Cluster("apachepulsar/pulsar:latest", "4.1.1"));
        // A cluster whose brokers didn't report their version is named by its image
        RunInfo unknownVersion = runInfo(started, "", false, "", false, "")
                .withCluster(new RunInfo.Cluster("apachepulsar/pulsar:4.0.13", ""));

        assertThat(RunReport.title("iot.yaml", info)).isEqualTo("Pulsar 4.1.1 performance test run"
                + " 2026-09-25 23:58:30 iot, clients lh-branch 1ebd73f26521");
        assertThat(RunReport.title("iot.yaml", unknownVersion)).isEqualTo("Pulsar apachepulsar/pulsar:4.0.13"
                + " performance test run 2026-09-25 23:58:30 iot");
        assertThat(RunReport.chartFooter(info, null))
                .isEqualTo("Pulsar 4.1.1, clients lh-branch@1ebd73f2 2026-09-25 23:58:30");
        assertThat(RunReport.chartFooter(unknownVersion, null))
                .isEqualTo("Pulsar apachepulsar/pulsar:4.0.13 2026-09-25 23:58:30");
        assertThat(RunReport.clusterNote(info)).isEqualTo("ZooKeeper, the bookies and the brokers ran Pulsar"
                + " `4.1.1`, from the image `apachepulsar/pulsar:latest`. The gateways and the applications ran"
                + " `lh-branch 1ebd73f26521`, and with it its Pulsar client, so the results also depend on the revision"
                + " when the clients are the bottleneck.\n\n");
        assertThat(RunReport.clusterNote(runInfo(started, "lh-branch", false, commit, false, ""))).isEmpty();
        StringBuilder rows = new StringBuilder();
        RunReport.appendRunInfo(rows, info);
        assertThat(rows.toString()).contains("| Git commit | `" + commit + "` |\n")
                .contains("| Pulsar version of the clients | 5.0.0-SNAPSHOT |\n")
                .contains("| Cluster's Pulsar image | `apachepulsar/pulsar:latest` |\n")
                .contains("| Cluster's Pulsar version | 4.1.1 |\n");
    }

    @Test
    public void saysWhenTheHeadWasDetached() {
        ZonedDateTime started = ZonedDateTime.parse("2026-09-25T23:58:30+03:00");
        String commit = "1ebd73f2652103b30483ba6ddd7ab587a605912a";
        StringBuilder onBranch = new StringBuilder();
        RunReport.appendRunInfo(onBranch, runInfo(started, "lh-branch", false, commit, false, "5.0.0-SNAPSHOT"));
        StringBuilder atBranchCommit = new StringBuilder();
        RunReport.appendRunInfo(atBranchCommit, runInfo(started, "lh-branch", true, commit, false, "5.0.0-SNAPSHOT"));
        StringBuilder atNoBranch = new StringBuilder();
        RunReport.appendRunInfo(atNoBranch,
                runInfo(started, RunInfo.DETACHED_HEAD, true, commit, false, "5.0.0-SNAPSHOT"));

        assertThat(onBranch.toString()).contains("| Git branch | `lh-branch` |\n");
        // Without host details, the host is only named, and an unknown Docker engine has no row
        assertThat(onBranch.toString()).contains("| Host | host |\n").doesNotContain("Docker engine");
        assertThat(atBranchCommit.toString())
                .contains("| Git branch | `lh-branch`, a detached HEAD at a commit of this branch |\n");
        // A commit that no branch contains is named as git names it
        assertThat(atNoBranch.toString()).contains("| Git branch | `HEAD` |\n");
    }

    @Test
    public void linksAProfilesReportsDirectly() throws IOException {
        Path profile = Files.createDirectories(run.resolve("broker-profile"));
        Path offCpu = Files.createDirectories(profile.resolve("recording-offcpu"));
        Files.writeString(offCpu.resolve("jonoffcpu-summary.md"), "# Digest");
        Files.writeString(offCpu.resolve("offcpu-no-idle.html"), "");
        Path flameGraphs = Files.createDirectories(profile.resolve("recording-flamegraphs"));
        Files.writeString(flameGraphs.resolve("cpu.html"), "");

        assertThat(RunReport.reportLinks("broker-profile", profile)).isEqualTo(
                // The jonoffcpu report comes first, in bold, as the place to start
                "**[jonoffcpu report (off-CPU summary)](broker-profile/recording-offcpu/jonoffcpu-summary.md)**"
                        + " · [profile report](broker-profile/README.md)"
                        + " · [blocked time flame graph](broker-profile/recording-offcpu/offcpu-no-idle.html)"
                        // A profile without allocation sampling has no allocation flame graph
                        + " · [CPU flame graph](broker-profile/recording-flamegraphs/cpu.html)");
    }

    @Test
    public void linksTheRunsMetricsInGrafana() throws IOException {
        Files.writeString(run.resolve(RunReport.METRICS_FILE), """
                {"cluster": "2026-09-27/master/iot-telemetry/09-27-12-00-00", "intervalSeconds": 5,
                 "grafanaDashboard": "http://127.0.0.1:3000/d/EetmjdhnA/pulsar-messaging?var-cluster=x"}
                """);
        StringBuilder report = new StringBuilder();

        RunReport.appendMetrics(report, run, mapper);

        assertThat(report.toString())
                .contains("## Metrics")
                .contains("every 5 s, with the cluster label `2026-09-27/master/iot-telemetry/09-27-12-00-00`")
                .contains("[the run on the Pulsar / Messaging dashboard]"
                        + "(http://127.0.0.1:3000/d/EetmjdhnA/pulsar-messaging?var-cluster=x)");
        // A run without metrics has no section
        StringBuilder none = new StringBuilder();
        RunReport.appendMetrics(none, Files.createTempDirectory("no-metrics"), mapper);
        assertThat(none.toString()).isEmpty();
    }

    @Test
    public void showsTheRenderedPanelsThatExistAndSurvivesAnUnreadableMetricsFile() throws IOException {
        Files.createDirectories(run.resolve("grafana-panels"));
        Files.write(run.resolve("grafana-panels/publish-rate.png"), new byte[] {1});
        Files.writeString(run.resolve(RunReport.METRICS_FILE), """
                {"cluster": "run", "intervalSeconds": 5, "grafanaDashboard": "http://grafana/",
                 "dashboards": [{"title": "Pulsar / Messaging", "url": "http://grafana/d/messaging"}],
                 "panels": [{"title": "Publish rate", "file": "grafana-panels/publish-rate.png",
                             "url": "http://grafana/d/messaging?viewPanel=16", "dashboard": "Pulsar / Messaging",
                             "dashboardUrl": "http://grafana/d/messaging"},
                            {"title": "Backlog", "file": "grafana-panels/backlog.png"}]}
                """);
        StringBuilder report = new StringBuilder();

        RunReport.appendMetrics(report, run, mapper);

        assertThat(report.toString())
                .contains("over the run: [Pulsar / Messaging](http://grafana/d/messaging).")
                .contains("[![Publish rate](grafana-panels/publish-rate.png)](http://grafana/d/messaging?viewPanel=16)")
                // Below the panel, links to it and to the dashboard that it is on
                .contains("\n[Publish rate](http://grafana/d/messaging?viewPanel=16)"
                        + " · [Pulsar / Messaging dashboard](http://grafana/d/messaging)\n")
                // Its image is missing
                .doesNotContain("Backlog");
        Files.writeString(run.resolve(RunReport.METRICS_FILE), "{not json");
        StringBuilder unreadable = new StringBuilder();
        RunReport.appendMetrics(unreadable, run, mapper);
        assertThat(unreadable.toString()).isEmpty();
    }

    @Test
    public void listsEachHeapDumpOnceAsItsLastRowDescribesIt() throws IOException {
        Path dumps = Files.createDirectories(run.resolve("heap-dumps/broker"));
        Files.write(dumps.resolve("broker-0-peak.hprof"), new byte[3 << 20]);
        Files.write(dumps.resolve("broker-0-at-30s.hprof"), new byte[1 << 20]);
        // A peak dump replaced by a later one under the same name, and a dump whose file was removed since
        Files.writeString(run.resolve("heap-dumps/heap-dumps.csv"), """
                epochMillis,target,trigger,file,usedBytes,maxBytes,dumpMillis
                1000,broker-0,peak,broker/broker-0-peak.hprof,2147483648,4294967296,0
                2000,broker-0,at-30s,broker/broker-0-at-30s.hprof,1073741824,4294967296,850
                3000,broker-0,peak,broker/broker-0-peak.hprof,3221225472,4294967296,0
                4000,broker-0,end,broker/broker-0-end.hprof,1073741824,4294967296,900
                """);
        StringBuilder report = new StringBuilder();

        RunReport.appendHeapDumps(report, run);

        assertThat(report.toString()).contains("## Heap dumps\n")
                .contains("| [broker-0, at-30s](heap-dumps/broker/broker-0-at-30s.hprof) | 1,024 MB of 4,096 MB |"
                        + " 1 MB |\n| [broker-0, peak](heap-dumps/broker/broker-0-peak.hprof) | 3,072 MB of 4,096 MB |"
                        + " 3 MB |\n")
                .doesNotContain("end.hprof");
        // Without dumps, no section
        StringBuilder empty = new StringBuilder();
        RunReport.appendHeapDumps(empty, Files.createDirectories(run.resolve("other")));
        assertThat(empty.toString()).isEmpty();
    }

    @Test
    public void namesTheStartTheBranchTheCommitAndTheScenarioInTheTitle() {
        ZonedDateTime started = ZonedDateTime.parse("2026-09-25T23:58:30+03:00");
        String commit = "1ebd73f2652103b30483ba6ddd7ab587a605912a";

        assertThat(RunReport.title("iot.yaml", runInfo(started, "lh-branch", true, commit, false, "")))
                .isEqualTo("Pulsar performance test run 2026-09-25 23:58:30 lh-branch 1ebd73f26521 iot");
        // A commit that no branch contains, with uncommitted changes
        assertThat(RunReport.title("iot.yaml", runInfo(started, RunInfo.DETACHED_HEAD, true, commit, true, "")))
                .isEqualTo("Pulsar performance test run 2026-09-25 23:58:30 1ebd73f26521-dirty iot");
        assertThat(RunReport.title("iot.yml", runInfo(started, "", false, "", false, "")))
                .isEqualTo("Pulsar performance test run 2026-09-25 23:58:30 iot");
        assertThat(RunReport.title("iot.yaml", null)).isEqualTo("Pulsar performance test run iot");
    }

    @Test
    public void readsPerRoundRatesFromTheCounters() throws IOException {
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t,s,0,0,0\n2000,t,s,50,100,50\n3000,t,s,20,180,160\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.epochMillis()).isEqualTo(new long[] {1000, 2000, 3000});
        assertThat(samples.published()[0]).isNaN();
        assertThat(samples.published()[1]).isEqualTo(100.0);
        assertThat(samples.published()[2]).isEqualTo(80.0);
        assertThat(samples.dispatched().get("s")[2]).isEqualTo(110.0);
        assertThat(samples.backlog().get("s")[1]).isEqualTo(50.0);
    }

    @Test
    public void readsTheReplayQueuesWhenSampled() throws IOException {
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t-0,a,0,0,0,5\n1000,t-1,a,0,0,0,7\n2000,t-0,a,0,10,10,0\n2000,t-1,a,0,10,10,1\n");

        assertThat(RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE)).replay().get("a"))
                .containsExactly(12.0, 1.0);

        // a file sampled before the replay column existed
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE),
                "epochMillis,topic,subscription,msgBacklog,msgInCounter,msgOutCounter\n1000,t,s,0,0,0\n");
        assertThat(RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE)).replay()).isEmpty();
    }

    @Test
    public void sumsEachSubscriptionOverItsTopics() throws IOException {
        // Two topics consumed by the same two subscriptions; t-1 has no sample in the second round
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t-0,a,10,0,0\n1000,t-0,b,1,0,0\n1000,t-1,a,20,0,0\n1000,t-1,b,2,0,0\n"
                + "2000,t-0,a,30,100,70\n2000,t-0,b,3,100,97\n"
                + "3000,t-0,a,40,200,160\n3000,t-0,b,4,200,196\n3000,t-1,a,50,300,250\n3000,t-1,b,5,300,295\n"
                + "4000,t-0,a,0,300,300\n4000,t-0,b,0,300,300\n4000,t-1,a,0,400,400\n4000,t-1,b,0,400,400\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.backlog()).containsOnlyKeys("a", "b");
        assertThat(samples.dispatched()).containsOnlyKeys("a", "b");
        // Round 2 has t-0 only, and round 3 has t-1 without a previous sample: the sums would be partial
        assertThat(samples.backlog().get("a")).containsExactly(30.0, Double.NaN, 90.0, 0.0);
        assertThat(samples.backlog().get("b")).containsExactly(3.0, Double.NaN, 9.0, 0.0);
        assertThat(samples.dispatched().get("a")[1]).isNaN();
        assertThat(samples.dispatched().get("a")[2]).isNaN();
        assertThat(samples.dispatched().get("a")[3]).isEqualTo(140.0 + 150.0);
    }

    @Test
    public void leavesOutTheRatesOfACounterThatRestarted() throws IOException {
        // t-0 was reloaded in the second round, which t-1's messages would hide in the sum
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t-0,a,0,500,500\n1000,t-1,a,0,500,500\n"
                + "2000,t-0,a,0,100,100\n2000,t-1,a,0,1500,1500\n"
                + "3000,t-0,a,0,200,200\n3000,t-1,a,0,1700,1700\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.published()).containsExactly(Double.NaN, Double.NaN, 300.0);
        assertThat(samples.dispatched().get("a")).containsExactly(Double.NaN, Double.NaN, 300.0);
    }

    @Test
    public void keepsTheSumsOfSegmentsThatAreGoneForGood() throws IOException {
        String s0 = "segment://public/default/t/0000-ffff-0";
        String s1 = "segment://public/default/t/0000-7fff-1";
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000," + s0 + ",a,5,100,100\n1000," + s1 + ",a,1,0,0\n"
                + "2000," + s1 + ",a,2,10,10\n3000," + s1 + ",a,3,30,30\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.backlog().get("a")).containsExactly(6.0, 2.0, 3.0);
        // the first segment's last messages aren't in the second round
        assertThat(samples.dispatched().get("a")).containsExactly(Double.NaN, Double.NaN, 20.0);
    }

    @Test
    public void totalsTheSubscriptionsOnlyWhenEachIsKnown() throws IOException {
        // b joins in the second round, and the third doesn't know its backlog
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t,a,10,0,0\n2000,t,a,20,10,10\n2000,t,b,1,10,0\n3000,t,a,30,20,20\n3000,t,b,,20,\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.totalBacklog()).containsExactly(10.0, 21.0, Double.NaN);
        assertThat(samples.totalDispatched()).containsOnly(Double.NaN);
    }

    @Test
    public void reportsHowTheMessagesSpreadOverThePartitions() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendMessagesPerPartition(report, run);
        assertThat(report).isEmpty();
        Files.writeString(run.resolve(RunReport.MESSAGES_PER_PARTITION_FILE), RunReport.MESSAGES_PER_PARTITION_HEADER
                + "\nt,t-partition-0,1000\nt,t-partition-1,3000\nu,u-partition-0,5\nu,u-partition-1,\n");
        RunReport.appendMessagesPerPartition(report, run);
        assertThat(report.toString()).contains("| `t` | 2 | 4,000 | 1,000 | 2,000 | 3,000 | 1.500 |")
                .contains("| `u` | 2 | unknown for 1 |");
    }

    @Test
    public void reportsTheGatewaysMessageCounts() throws IOException {
        // A scenario limited by duration and rate leaves the configured counts at 0
        Files.createDirectories(run.resolve("gateways"));
        Files.writeString(run.resolve("gateways/gateways-summary.json"), "{\"measurementMessages\": 120000,"
                + " \"warmupMessages\": 20000, \"measurementStartEpochMs\": " + START
                + ", \"measurementEndEpochMs\": " + (START + 120_000) + "}");

        Files.writeString(run.resolve("segment-splits.json"), "[]");

        Path file = RunReport.write(run, new RunReport.Run("scenario.yaml", "run-1", "image:tag",
                json(CLUSTER),
                json("{\"applications\": {\"count\": 1}, \"measurement\": {\"messages\": 0},"
                        + " \"warmup\": {\"messages\": 0},"
                        + " \"rate\": 1000}"), null, null, List.of()), mapper);

        assertThat(Files.readString(file)).contains("| Messages | 120,000 measured, 20,000 warmup |")
                .contains("## Splits and merges");
    }

    private JsonNode json(String text) throws IOException {
        return mapper.readTree(text);
    }

    private static void writeHistogram(Path file, long micros, int count) throws IOException {
        Histogram histogram = new Histogram(3);
        histogram.recordValueWithCount(micros, count);
        histogram.setStartTimeStamp(START);
        histogram.setEndTimeStamp(START + 4000);
        try (PrintStream out = new PrintStream(Files.newOutputStream(file))) {
            HistogramLogWriter writer = new HistogramLogWriter(out);
            writer.outputLogFormatVersion();
            writer.outputLegend();
            writer.outputIntervalHistogram(histogram);
        }
    }

    @Test
    public void reportsTheRemoteApplicationsApartFromTheFirstClusters() throws IOException {
        Path run = Files.createTempDirectory("run-report-remote");
        Path remote = run.resolve(RunReport.REMOTE_APPLICATIONS_DIRECTORY).resolve("iot-application-0");
        Files.createDirectories(remote);
        Files.writeString(remote.resolve("application-summary.json"), "{\"applicationIndex\": 0,"
                + " \"uniqueMessages\": 130466, \"duplicates\": 0, \"orderingViolations\": 4253, \"slowMessages\":"
                + " {\"thresholdMillis\": 100, \"messages\": 250000, \"listed\": 100000}}");
        Files.writeString(run.resolve("replication-stats.csv"), "epochMs,topic\n");
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"iot-application-\"}}");

        StringBuilder report = new StringBuilder();
        RunReport.appendRemoteApplications(report, run, workload, mapper);

        assertThat(report.toString()).contains("## Remote applications", "| iot-application-0 | 130,466 | 0 | 4,253 |",
                "**Duplicates, ordering violations or invalid messages were received.**", "replication-stats.csv",
                "## Slow messages of the remote applications", "| iot-application-0 | 250,000 | 100,000 |",
                "**A list is cut off**");
    }

    @Test
    public void hasNoRemoteApplicationsWithoutARemoteCluster() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendRemoteApplications(report, Files.createTempDirectory("run-report-local"),
                mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"iot-application-\"}}"), mapper);

        assertThat(report.toString()).isEmpty();
    }

    @Test
    public void leavesTheSumsWithoutEverySegmentsStatsUnknown() throws IOException {
        // Segment s-1's backlog is missing in the second round, and its counters in the third
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,s-0,a,10,100,90,0\n1000,s-1,a,5,100,95,0\n"
                + "2000,s-0,a,10,200,190,0\n2000,s-1,a,,200,195,\n"
                + "3000,s-0,a,0,300,300,0\n3000,s-1,a,7,,,0\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.backlog().get("a")).containsExactly(15.0, Double.NaN, 7.0);
        assertThat(samples.replay().get("a")).containsExactly(0.0, Double.NaN, 0.0);
        assertThat(samples.published()).containsExactly(Double.NaN, 200.0, Double.NaN);
        assertThat(samples.dispatched().get("a")).containsExactly(Double.NaN, 200.0, Double.NaN);
    }

    @Test
    public void namesTheConsumersAndTheTopicsDivision() throws IOException {
        JsonNode scalable = mapper.readTree("{\"topics\": {\"count\": 1, \"scalable\": {\"initialSegments\": 16}},"
                + " \"applications\": {\"scalableConsumer\": \"stream\"}}");
        assertThat(RunReport.topicDivision(scalable.path("topics")))
                .isEqualTo(" of 16 segments (scalable topics, V5 client)");
        assertThat(RunReport.consumerType(scalable)).isEqualTo("stream consumers, cumulative acknowledgment");
        JsonNode control = mapper.readTree("{\"topics\": {\"count\": 1, \"partitions\": 16}, \"applications\":"
                + " {\"subscriptionType\": \"Failover\", \"acknowledgment\": \"cumulative\"}}");
        assertThat(RunReport.topicDivision(control.path("topics"))).isEqualTo(" of 16 partitions");
        assertThat(RunReport.consumerType(control)).isEqualTo("Failover, cumulative acknowledgment");
        JsonNode defaults = mapper.readTree("{\"topics\": {\"count\": 1}, \"applications\": {}}");
        assertThat(RunReport.topicDivision(defaults.path("topics"))).isEmpty();
        assertThat(RunReport.consumerType(defaults)).isEqualTo("Key_Shared");
    }

    @Test
    public void reportsHowLongTheNewSegmentsOfSplitsAndMergesTook() throws IOException {
        JsonNode workload = mapper.readTree("{\"applications\": {\"count\": 3, \"subscriptionPrefix\": \"app-\"}}");
        StringBuilder report = new StringBuilder();
        RunReport.appendSegmentSplits(report, run, workload, mapper, 1_000);
        assertThat(report).isEmpty();
        String split = "{\"topic\": \"a,b\", \"segmentId\": %d, \"children\": %s, \"requestedEpochMs\": %d,"
                + " \"completedEpochMs\": %d, \"round\": %d}";
        Files.writeString(run.resolve("segment-splits.json"), "[" + String.join(",",
                split.formatted(0, "[2, 3]", 11_000, 11_100, 1), split.formatted(1, "[4, 5]", 11_200, 11_500, 1),
                split.formatted(2, "[6]", 16_000, 16_040, 1), split.formatted(3, "[6]", 16_000, 16_040, 1),
                split.formatted(6, "[7, 8]", 31_010, 31_030, 2)) + "]");
        String header = "topic,segmentId,messages,firstReceivedEpochMs,lastReceivedEpochMs\n";
        for (int application = 0; application < 2; application++) {
            Path directory = RunReport.applicationDirectory(run, workload, application);
            Files.createDirectories(directory);
            // The second application waits longer, and gets nothing from segments 5 and later
            int later = application * 5_000;
            List<String> receipts = List.of("0,9,1500,11050", "2,9," + (11_150 + later) + ",1",
                    "3,9," + (11_160 + later) + ",1", "4,9," + (11_600 + later) + ",1",
                    "5,9,13200,1", "6,9,16070,1");
            Files.writeString(directory.resolve("segment-receipts.csv"), header + "\"a,b\","
                    + String.join("\n\"a,b\",", receipts.subList(0, application == 0 ? 6 : 4)) + "\n");
        }
        // Whether the third one received something isn't known
        Files.createDirectories(RunReport.applicationDirectory(run, workload, 2));
        RunReport.appendSegmentSplits(report, run, workload, mapper, 1_000);
        assertThat(report.toString()).contains(
                "| Splits, round 1 | 10.0 s | 2 | 0.5 s | 100 ms | 300 ms |\n"
                + "| Merges, round 1 | 15.0 s | 1 | 0.0 s | 40 ms | 40 ms |\n"
                + "| Splits, round 2 | 30.0 s | 1 | 0.0 s | 20 ms | 20 ms |\n",
                "| Splits, round 1 | 0 | 160 ms | 2,000 ms | 0 of 4 |\n"
                + "| Splits, round 1 | 1 | 5,160 ms | 5,400 ms | 1 of 4 |\n"
                + "| Merges, round 1 | 0 | 70 ms | 70 ms | 0 of 1 |\n"
                + "| Merges, round 1 | 1 | – | – | 1 of 1 |\n"
                + "| Splits, round 2 | 0 | – | – | 2 of 2 |\n"
                + "| Splits, round 2 | 1 | – | – | 2 of 2 |\n");
    }

    @Test
    public void reportsTheScalableTopicsLayouts() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendScalableTopics(report, run, mapper);
        assertThat(report).isEmpty();
        String before = "{\"epoch\": 0, \"segments\": [{\"segmentId\": 0, \"state\": \"ACTIVE\","
                + " \"entryBuckets\": 1}]}";
        Files.writeString(run.resolve(RunReport.SCALABLE_TOPICS_FILE), "{\"autoScale\": true, \"changed\": true,"
                + " \"topics\": [{\"topic\": \"topic://public/default/t\", \"before\": " + before + ", \"after\":"
                + " {\"epoch\": 1, \"segments\": [{\"segmentId\": 0, \"state\": \"SEALED\","
                + " \"entryBuckets\": 1}, {\"segmentId\": 1, \"state\": \"ACTIVE\", \"entryBuckets\": 2},"
                + " {\"segmentId\": 2, \"state\": \"ACTIVE\", \"entryBuckets\": 2}]},"
                + " \"consumers\": {\"app-0\": {\"pod-0\": [0]}}}]}");
        RunReport.appendScalableTopics(report, run, mapper);
        assertThat(report.toString()).contains("## Scalable topics").contains("splits and merges on")
                .contains("**The layout changed during the run.**")
                .contains("| `topic://public/default/t` | 0 | 1 active (0); entry buckets per segment: 1 | 1 |"
                        + " 2 active (1, 2), 1 sealed (0); entry buckets per segment: 1 to 2 |")
                .contains("| `topic://public/default/t` | `app-0` | `pod-0` | 1 (0) |");
        // a run that failed before it read the layouts again
        Files.writeString(run.resolve(RunReport.SCALABLE_TOPICS_FILE), "{\"topics\": [{\"topic\": \"t\","
                + " \"before\": " + before + ", \"after\": null}]}");
        report.setLength(0);
        RunReport.appendScalableTopics(report, run, mapper);
        assertThat(report.toString()).contains("| `t` | 0 | 1 active (0); entry buckets per segment: 1 | not recorded |"
                        + " not recorded |")
                .contains("| `t` | not recorded | | |")
                .contains("Whether the layout changed is unknown");
    }

    @Test
    public void leavesTheRatesUnknownWhileATopicIsMissing() throws IOException {
        // t-1 is missing in the second and third rounds, between which t-0's messages aren't those of both
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t-0,a,1,0,0,0\n1000,t-1,a,1,0,0,0\n2000,t-0,a,1,100,100,0\n3000,t-0,a,1,200,200,0\n"
                + "4000,t-0,a,1,300,300,0\n4000,t-1,a,1,300,300,0\n"
                + "5000,t-0,a,1,400,400,0\n5000,t-1,a,1,400,400,0\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        double[] rates = {Double.NaN, Double.NaN, Double.NaN, Double.NaN, 200};
        assertThat(samples.published()).containsExactly(rates);
        assertThat(samples.dispatched().get("a")).containsExactly(rates);
        assertThat(samples.totalDispatched()).containsExactly(rates);
        assertThat(samples.totalBacklog()).containsExactly(2.0, Double.NaN, Double.NaN, 2.0, 2.0);
    }

    @Test
    public void totalsTheSubscriptionsThatExistWhenReadersRestart() throws IOException {
        // The reader r-1 is replaced by r-2 after the second round, and the topic isn't sampled in the fifth
        Files.writeString(run.resolve(RunReport.TOPIC_STATS_FILE), RunReport.TOPIC_STATS_HEADER + "\n"
                + "1000,t,a,1,0,0,0\n1000,t,r-1,2,0,0,0\n2000,t,a,1,10,10,0\n2000,t,r-1,2,10,20,0\n"
                + "3000,t,a,1,20,20,0\n3000,t,r-2,3,20,5,0\n4000,t,a,1,30,30,0\n4000,t,r-2,3,30,25,0\n"
                + "5000,u,a,1,0,0,0\n6000,t,a,1,50,50,0\n6000,t,r-2,3,50,45,0\n6000,u,a,1,0,0,0\n");

        RunReport.Samples samples = RunReport.readSamples(run.resolve(RunReport.TOPIC_STATS_FILE));

        assertThat(samples.totalBacklog()).containsExactly(3.0, 3.0, 4.0, 4.0, Double.NaN, 5.0);
        // unknown in the round of the change, since r-1 received messages after its last sample
        assertThat(samples.totalDispatched()).containsExactly(Double.NaN, 30.0, Double.NaN, 30.0, Double.NaN,
                Double.NaN);
        assertThat(samples.removed("r-1", 1)).isFalse();
        assertThat(samples.removed("r-1", 2)).isTrue();
        assertThat(samples.removed("a", 5)).isFalse();
    }

    @Test
    public void reportsTheCommittedBatches() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendCommits(report, mapper.readTree("{\"applications\": {}}"), List.of(), 0);
        assertThat(report).isEmpty();
        JsonNode workload = mapper.readTree("{\"applications\": {\"subscriptionPrefix\": \"app-\","
                + " \"scalableConsumer\": \"stream\", \"acknowledgmentBatch\": {\"mode\": \"transaction\","
                + " \"messages\": 10}}, \"topics\": {\"scalable\": {}}}");
        assertThat(RunReport.consumerType(workload)).isEqualTo("stream consumers, cumulative acknowledgment after up"
                + " to 10 messages, in a transaction");
        assertThat(RunReport.consumerType(mapper.readTree("{\"applications\": {\"scalableConsumer\": \"stream\","
                + " \"acknowledgmentBatch\": {\"mode\": \"plain\", \"messages\": 1}}, "
                + "\"topics\": {\"scalable\": {}}}")))
                .isEqualTo("stream consumers, cumulative acknowledgment after every message");
        JsonNode consumer = mapper.readTree("{\"applicationIndex\": 0, \"acknowledgmentBatch\":"
                + " {\"failedCommits\": 0, \"measuredBatches\": 1000, \"measuredPartialBatches\": 3,"
                + " \"measuredMessages\": 9990, \"lastMeasuredCommitEpochMs\": 11000,"
                + " \"batchMessages\": {\"min\": 2, \"p10\": 10, \"p50\": 10, \"max\": 10},"
                + " \"createMillis\": null, \"commitMillis\": {\"p50\": 4.25, \"p99\": 9.5},"
                + " \"publishToCommitMillis\": {\"p50\": 20, \"p99\": 40}}}");

        RunReport.appendCommits(report, workload, List.of(consumer), 1000);

        assertThat(report.toString()).contains("## Committed batches")
                .contains("| 1,000 | 3 | 0 | 2 / 10 / 10 / 10 | 100.0 | 999.0 | – | ")
                .contains(" / 9.5 ms | 20.0 / 40.0 ms |");
    }

    @Test
    public void reportsTheMetadataOperationsOfTheMeasuredTime() throws IOException {
        StringBuilder report = new StringBuilder();
        RunReport.appendMetadataOperations(report, run, 1_000, 11_000);
        assertThat(report).isEmpty();
        Files.write(run.resolve(RunReport.METADATA_OPERATIONS_FILE), List.of(RunReport.METADATA_OPERATIONS_HEADER,
                "500,600,0,0,0,0,0",
                // collected across the start, and across the last commit
                "900,1100,50,500,5,0,0", "1000,1200,100,1000,10,1,0", "6000,6200,110,2000,20,1,0",
                "10000,10200,118,3700,28,19,9", "10900,11100,900,9000,90,99,99"));

        RunReport.appendMetadataOperations(report, run, 1_000, 11_000);

        assertThat(report.toString()).contains("2.0 gets, 300.0 puts and 2.0 deletes per second")
                .contains("2.0 puts and 1.0 deletes per second failed")
                .contains("over 9 s");
    }

    @Test
    public void countsAMetadataSampleAtTheMiddleOfItsRequests() throws IOException {
        StringBuilder report = new StringBuilder();
        Files.write(run.resolve(RunReport.METADATA_OPERATIONS_FILE), List.of(RunReport.METADATA_OPERATIONS_HEADER,
                "1000,1200,0,0,0,0,0", "9000,13200,1000,2000,0,0,0"));

        RunReport.appendMetadataOperations(report, run, 1_000, 14_000);

        // from 1,100 to 11,100 ms
        assertThat(report.toString()).contains("100.0 gets, 200.0 puts").contains("over 10 s");
    }

    @Test
    public void saysWhichSideSupportsTransactions() throws IOException {
        assertThat(RunReport.transactionSupport(mapper.readTree("{\"transactionCoordinatorEnabled\": \"false\"}"),
                mapper.readTree("{\"transactionClient\": false}"))).isEqualTo("`transactionCoordinatorEnabled` `false`"
                + " on the brokers, `transactionClient` `false` for the applications");
        assertThat(RunReport.transactionSupport(mapper.readTree("{}"), mapper.readTree("{}")))
                .contains("not set on the brokers").contains("`transactionClient` `true`");
    }

    @Test
    public void describesTheOxiaMetadataStore() throws IOException {
        assertThat(RunReport.metadataStore(mapper.readTree("{\"image\": \"oxia/oxia:0.16.13\","
                + " \"version\": \"0.16.13\", \"revision\": \"e1a750f4dfb1ea7735e0\", \"shards\": 1,"
                + " \"walSyncData\": false, \"start\": {\"databaseKilobytes\": 1024, \"walKilobytes\": 2048},"
                + " \"end\": {\"databaseKilobytes\": 3072}}")))
                .isEqualTo("Oxia 0.16.13 (`oxia/oxia:0.16.13`, revision `e1a750f4dfb1`), 1 shard, write-ahead log not"
                        + " synced to the disk; database in `/oxia/data/db` 1.0 MB to 3.0 MB, write-ahead log in"
                        + " `/oxia/data/wal` 2.0 MB to unknown from the start to the end of the workloads");
    }
}
