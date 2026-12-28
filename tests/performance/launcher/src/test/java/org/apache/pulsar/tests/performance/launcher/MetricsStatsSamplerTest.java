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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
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
