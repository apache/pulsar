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
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class MetricsStatsSamplerTest {
    private static final String TOPIC = "persistent://public/default/iot-0";
    private static final Map<String, List<String>> PARTITIONS =
            Map.of(TOPIC, List.of(TOPIC + "-partition-0", TOPIC + "-partition-1"));

    private Path run;
    private HttpServer broker;

    @BeforeMethod
    public void createRun() throws IOException {
        run = Files.createTempDirectory("metrics-stats");
        broker = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        broker.start();
    }

    @AfterMethod(alwaysRun = true)
    public void deleteRun() throws IOException {
        broker.stop(0);
        for (String name : List.of(TopicStatsSampler.FILE_NAME, RunReport.TOPIC_STATS_SAMPLING_FILE,
                RunReport.MESSAGES_PER_PARTITION_FILE, RunReport.METADATA_OPERATIONS_FILE)) {
            Files.deleteIfExists(run.resolve(name));
        }
        Files.deleteIfExists(run);
    }

    private static BrokerMetrics metrics(int... loadedPartitions) {
        BrokerMetrics metrics = new BrokerMetrics();
        for (int partition : loadedPartitions) {
            String labels = "{topic=\"" + TOPIC + "-partition-" + partition + "\"";
            metrics.add("pulsar_in_messages_total" + labels + "} 100");
            metrics.add("pulsar_subscription_back_log" + labels + ",subscription=\"app-0\"} 7");
            metrics.add("pulsar_out_messages_total" + labels + ",subscription=\"app-0\"} 90");
            metrics.add("pulsar_subscription_in_replay" + labels + ",subscription=\"app-0\"} 1");
        }
        return metrics;
    }

    @Test
    public void leavesWhatARoundDoesNotKnowEmpty() throws IOException {
        try (MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, PARTITIONS, null, List.of("app-0"),
                run)) {
            sampler.write(metrics(0), Set.of());
            assertThat(sampler.latestBacklog()).isNull();
            sampler.write(metrics(0, 1), Set.of());
            assertThat(sampler.latestBacklog().total()).isEqualTo(14);
            // the topic's layout changed around this round
            sampler.write(metrics(0, 1), Set.of(TOPIC));
        }
        assertThat(Files.readAllLines(run.resolve(TopicStatsSampler.FILE_NAME)).stream().skip(1)
                .map(line -> line.substring(line.indexOf(',') + 1).replace(TOPIC + "-partition-", "p")))
                .containsExactly("p0,app-0,7,100,90,1", "p1,app-0,,,,", "p0,app-0,7,100,90,1", "p1,app-0,7,100,90,1",
                        "p0,app-0,,,,", "p1,app-0,,,,");
        assertThat(run.resolve(RunReport.TOPIC_STATS_SAMPLING_FILE)).exists();
    }

    @DataProvider
    public Object[][] interrupted() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "interrupted")
    public void completesItsFilesWhenARoundDoesNotEnd(boolean interrupted) throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> round = new AtomicReference<>();
        MetricsStatsSampler.Names stuck = topic -> {
            round.set(Thread.currentThread());
            reading.countDown();
            awaitIgnoringInterrupts(release);
            return PARTITIONS.get(topic);
        };
        // The wait that an interrupt ends is long, so that the test fails if it doesn't
        MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, PARTITIONS, stuck, List.of("app-0"), run,
                interrupted ? TimeUnit.MINUTES.toMillis(10) : 10);
        try {
            sampler.write(metrics(0, 1), Set.of());
            sampler.start();
            assertThat(reading.await(10, TimeUnit.SECONDS)).isTrue();

            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            sampler.close();
            assertThat(Thread.interrupted()).isEqualTo(interrupted);

            assertThat(round.get().isAlive()).isTrue();
            assertThat(new ObjectMapper().readTree(run.resolve(RunReport.TOPIC_STATS_SAMPLING_FILE).toFile())
                    .path("samples").asInt(-1)).isZero();
            // The files are closed
            assertThatThrownBy(() -> sampler.write(metrics(0, 1), Set.of())).isInstanceOf(IOException.class);
            assertThatThrownBy(() -> sampler.writeMetadataOperations(metadataOperations(), 6_000, 6_300))
                    .isInstanceOf(IOException.class);
        } finally {
            Thread.interrupted();
            release.countDown();
        }
        // The round that ends later leaves the closed file alone
        round.get().join(TimeUnit.SECONDS.toMillis(10));
        assertThat(round.get().isAlive()).isFalse();
        assertThat(Files.readAllLines(run.resolve(TopicStatsSampler.FILE_NAME))).hasSize(3);
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        while (true) {
            try {
                latch.await();
                return;
            } catch (InterruptedException e) {
                // like a request that an interrupt doesn't end
            }
        }
    }

    private static BrokerMetrics metadataOperations() {
        BrokerMetrics operations = metrics(0);
        operations.add("pulsar_metadata_store_ops_latency_ms_count{name=\"metadata-store\",type=\"put\","
                + "status=\"success\"} 5");
        return operations;
    }

    private static String segment(int topic, int segment) {
        return "segment://public/default/many-" + topic + "/0000-ffff-" + segment;
    }

    /** With many topics, only the layouts of those with a new segment are read, and only so many in a round. */
    @Test
    public void readsTheLayoutsOfTopicsWithANewSegment() throws Exception {
        int topics = MetricsStatsSampler.MAX_LAYOUTS_PER_ROUND * 2;
        Map<String, List<String>> names = new LinkedHashMap<>();
        BrokerMetrics known = new BrokerMetrics();
        BrokerMetrics oneSplit = new BrokerMetrics();
        BrokerMetrics allSplit = new BrokerMetrics();
        for (int topic = 0; topic < topics; topic++) {
            names.put("topic://public/default/many-" + topic, List.of(segment(topic, 0)));
            known.add("pulsar_in_messages_total{topic=\"" + segment(topic, 0) + "\"} 1");
            oneSplit.add("pulsar_in_messages_total{topic=\"" + segment(topic, 0) + "\"} 1");
            allSplit.add("pulsar_in_messages_total{topic=\"" + segment(topic, 0) + "\"} 1");
            allSplit.add("pulsar_in_messages_total{topic=\"" + segment(topic, 1) + "\"} 1");
        }
        oneSplit.add("pulsar_in_messages_total{topic=\"" + segment(100, 1) + "\"} 1");
        List<String> read = new ArrayList<>();
        AtomicBoolean failing = new AtomicBoolean(true);
        MetricsStatsSampler.Names layouts = topic -> {
            read.add(topic);
            if (failing.get()) {
                throw new IOException("no answer");
            }
            int number = Integer.parseInt(topic.substring(topic.lastIndexOf('-') + 1));
            return List.of(segment(number, 0), segment(number, 1));
        };
        try (MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, names, layouts, List.of("app-0"),
                run)) {
            assertThat(sampler.readNames(known)).isEmpty();
            assertThat(read).isEmpty();
            // Read again after a failure, also when the metrics don't have the segment any more
            assertThat(sampler.readNames(oneSplit)).containsExactly("topic://public/default/many-100");
            failing.set(false);
            assertThat(sampler.readNames(known)).containsExactly("topic://public/default/many-100");
            assertThat(sampler.readNames(oneSplit)).isEmpty();
            assertThat(read).hasSize(2);

            // The topics that a round doesn't get to have nothing in it either
            read.clear();
            assertThat(sampler.readNames(allSplit)).hasSize(topics - 1);
            assertThat(read).hasSize(MetricsStatsSampler.MAX_LAYOUTS_PER_ROUND);
            sampler.readNames(allSplit);
            assertThat(read).hasSize(topics - 1).doesNotHaveDuplicates();
            assertThat(sampler.readNames(allSplit)).isEmpty();
        }
    }

    @Test
    public void readsTheLayoutAgainUntilItHasTheNewSegmentAndWhenOneIsRemoved() throws Exception {
        Map<String, List<String>> names = manyTopics();
        AtomicReference<List<String>> layout = new AtomicReference<>(List.of(segment(100, 0)));
        List<String> read = new ArrayList<>();
        try (MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, names, topic -> {
            read.add(topic);
            return layout.get();
        }, List.of("app-0"), run)) {
            // The broker that answers doesn't know the split yet
            BrokerMetrics split = loaded(names, segment(100, 1));
            assertThat(sampler.readNames(split)).containsExactly("topic://public/default/many-100");
            assertThat(sampler.readNames(split)).containsExactly("topic://public/default/many-100");
            layout.set(List.of(segment(100, 0), segment(100, 1)));
            assertThat(sampler.readNames(split)).containsExactly("topic://public/default/many-100");
            assertThat(sampler.readNames(split)).isEmpty();
            assertThat(read).hasSize(3);

            // The sealed segment is removed
            names.put("topic://public/default/many-100", List.of(segment(100, 1)));
            layout.set(List.of(segment(100, 1)));
            BrokerMetrics removed = loaded(names);
            assertThat(sampler.readNames(removed)).containsExactly("topic://public/default/many-100");
            assertThat(sampler.readNames(removed)).isEmpty();
            assertThat(read).hasSize(4);
            sampler.write(removed, Set.of());
            assertThat(Files.readString(run.resolve(TopicStatsSampler.FILE_NAME))).contains(segment(100, 1))
                    .doesNotContain(segment(100, 0));
        }
    }

    @Test
    public void readsEveryLayoutAlthoughOthersKeepFailing() throws Exception {
        Map<String, List<String>> names = manyTopics();
        Set<String> read = new HashSet<>();
        String[] segments = IntStream.range(0, 100).mapToObj(topic -> segment(topic, 1)).toArray(String[]::new);
        try (MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, names, topic -> {
            read.add(topic);
            throw new IOException("no answer");
        }, List.of("app-0"), run)) {
            BrokerMetrics split = loaded(names, segments);
            assertThat(sampler.readNames(split)).hasSize(100);
            assertThat(read).hasSize(MetricsStatsSampler.MAX_LAYOUTS_PER_ROUND);
            assertThat(sampler.readNames(split)).hasSize(100);
            assertThat(read).hasSize(100);
        }
    }

    private static Map<String, List<String>> manyTopics() {
        Map<String, List<String>> names = new LinkedHashMap<>();
        for (int topic = 0; topic < MetricsStatsSampler.MAX_LAYOUTS_PER_ROUND * 2; topic++) {
            names.put("topic://public/default/many-" + topic, List.of(segment(topic, 0)));
        }
        return names;
    }

    // The metrics of brokers that have the topics' segments and the others
    private static BrokerMetrics loaded(Map<String, List<String>> names, String... others) {
        BrokerMetrics metrics = new BrokerMetrics();
        Stream.concat(names.values().stream().flatMap(List::stream), Stream.of(others)).forEach(segment ->
                metrics.add("pulsar_in_messages_total{topic=\"" + segment + "\"} 1"));
        return metrics;
    }

    @Test
    public void writesTheMetadataOperations() throws IOException {
        try (MetricsStatsSampler sampler = new MetricsStatsSampler(List.of(), 5, PARTITIONS, null, List.of("app-0"),
                run)) {
            sampler.writeMetadataOperations(metrics(0), 1_000, 1_200);
            sampler.writeMetadataOperations(metadataOperations(), 6_000, 6_300);
        }
        assertThat(Files.readAllLines(run.resolve(RunReport.METADATA_OPERATIONS_FILE)))
                .containsExactly("startEpochMillis,endEpochMillis,gets,puts,deletes,failedPuts,failedDeletes",
                        "6000,6300,0,5,0,0,0");
    }

    @Test
    public void writesTheMessagesOfEachPartition() throws Exception {
        broker.createContext("/metrics/", exchange -> {
            byte[] body = ("pulsar_in_messages_total{topic=\"" + TOPIC + "-partition-0\"} 1.2E3\n")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });

        MetricsStatsSampler.writeMessagesPerPartition(
                List.of("http://" + broker.getAddress().getHostString() + ":" + broker.getAddress().getPort()),
                PARTITIONS, run);

        assertThat(Files.readAllLines(run.resolve(RunReport.MESSAGES_PER_PARTITION_FILE))).containsExactly(
                RunReport.MESSAGES_PER_PARTITION_HEADER, TOPIC + "," + TOPIC + "-partition-0,1200",
                TOPIC + "," + TOPIC + "-partition-1,");
    }
}
