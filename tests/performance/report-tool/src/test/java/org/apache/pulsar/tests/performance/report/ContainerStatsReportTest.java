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
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ContainerStatsReportTest {
    private Path run;

    @BeforeMethod
    public void createRun() throws IOException {
        run = Files.createTempDirectory("container-stats-report");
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
    public void summarizesTheMeasurementPerContainer() throws IOException {
        // The measurement runs from 10,000 to 12,000 ms; the rows at 11,000 and 12,000 cover it
        Files.writeString(run.resolve(RunReport.CONTAINER_STATS_FILE), RunReport.CONTAINER_STATS_HEADER + "\n"
                + "10000,broker-0,9.000,1.0,1.0\n"
                + "11000,broker-0,2.000,1000.0,100.0\n"
                + "12000,broker-0,4.000,3000.0,300.0\n"
                + "11000,bookie-0,1.000,500.0,10.0\n"
                + "12000,bookie-0,1.000,500.0,10.0\n"
                + "13000,broker-0,9.000,1.0,1.0\n13000,bookie-0,2.000,1.0,1.0\n");
        // broker-0: 3 CPUs of task-clock per second, 6 G cycles and 10 G instructions per second on average
        Files.writeString(run.resolve(RunReport.PERF_STAT_FILE), RunReport.PERF_STAT_HEADER + "\n"
                + "11000,broker-0,2000,1500,10,5,4000000000,8000000000,20000000,5000000,40000000,10000000\n"
                + "12000,broker-0,4000,2500,30,15,8000000000,12000000000,20000000,5000000,40000000,10000000\n"
                + "11000,bookie-0,1000,100,2,1,,,,,,\n"
                + "12000,bookie-0,1000,100,2,1,,,,,,\n");
        Files.writeString(run.resolve(RunReport.HOST_IO_FILE),
                "epochMs,cpuBusyPercent,cpuIowaitPercent,nvme0n1ReadMBps,nvme0n1WriteMBps,nvme0n1BusyPercent\n"
                        + "11000,80.0,1.0,0.0,400.0,40.0\n"
                        + "12000,90.0,3.0,2.0,600.0,60.0\n");
        StringBuilder report = new StringBuilder();

        ContainerStatsReport.append(report, run, 10_000, 12_000, 12_500, 0, 1_000_000);

        assertThat(report.toString())
                .contains("## Containers")
                .contains("the Docker engine host's CPUs were 85.0 % busy and 2.0 % waiting for I/O on average; "
                        + "disk nvme0n1 read 1 MB/s and wrote 500 MB/s, busy 50.0 %")
                // 3 CPUs on average for 2 s, over one million messages, and 9 CPUs for the 0.5 s to the last receipt
                .contains("| broker-0 | 3.00 | 6.0 | 10.5 | 2,000 | 200 | 20 | 10 |")
                .contains("| bookie-0 | 1.00 | 2.0 | 3.0 | 500")
                .contains("| **All containers** | 4.00 | 8.0 | 13.5 | 2,500 | 210 | 22 | 11 |")
                // 6 G cycles in 3 s of CPU per second; 10 G instructions; 5 M LLC misses of 20 M references
                .contains("| broker-0 | 2.00 | 1.67 | 0.50 | 25.0 | 4.00 | 1.00 |")
                // bookie-0's host has no CPU counters, so its efficiency columns are empty
                .contains("| bookie-0 |  |  |  |  |  |  |");
        JsonNode summary = new ObjectMapper().readTree(run.resolve(RunReport.CONTAINER_SUMMARY_FILE).toFile());
        assertThat(summary.path("host").path("cpuBusyPercent").asDouble()).isEqualTo(85.0);
        assertThat(summary.path("containers").path("broker-0").path("cpus").asDouble()).isEqualTo(3.0);
        assertThat(summary.path("containers").path("broker-0").path("instructionsPerCycle").asDouble())
                .isEqualTo(1.667);
        assertThat(summary.path("containers").path("bookie-0").has("instructionsPerCycle")).isFalse();
        assertThat(summary.path("allContainers").path("cpuSecondsPerMillionMessages").asDouble()).isEqualTo(8.0);
        assertThat(summary.path("allContainers").path("cpuSecondsPerMillionMessagesUntilLastReceipt").asDouble())
                .isEqualTo(13.5);
    }

    @Test
    public void leavesTheCpuUseUntilTheLastReceiptOutWhenItIsUnknown() throws IOException {
        Files.writeString(run.resolve(RunReport.CONTAINER_STATS_FILE), RunReport.CONTAINER_STATS_HEADER + "\n"
                + "11000,broker-0,2.000,1000.0,100.0\n12000,broker-0,4.000,3000.0,300.0\n");
        // the sampling ended before the last receipt, and no receipt was recorded
        for (long lastReceipt : new long[] {20_000, 0}) {
            StringBuilder report = new StringBuilder();
            ContainerStatsReport.append(report, run, 10_000, 12_000, lastReceipt, 0, 1_000_000);
            assertThat(report.toString()).contains("| broker-0 | 3.00 | 6.0 |  | 2,000 | 200 |");
            JsonNode broker = new ObjectMapper().readTree(run.resolve(RunReport.CONTAINER_SUMMARY_FILE).toFile())
                    .at("/containers/broker-0");
            assertThat(broker.has("cpuSecondsPerMillionMessages")).isTrue();
            assertThat(broker.has("cpuSecondsPerMillionMessagesUntilLastReceipt")).isFalse();
        }
    }

    @Test
    public void countsEachContainersCpuUseUntilTheLastReceipt() throws IOException {
        // The rows are off the measurement's bounds, 10,000 to 12,000 ms, and the last receipt is at 13,000 ms
        String broker = "10500,broker-0,1.000,0,0\n11500,broker-0,2.000,0,0\n13500,broker-0,4.000,0,0\n";
        Files.writeString(run.resolve(RunReport.CONTAINER_STATS_FILE), RunReport.CONTAINER_STATS_HEADER + "\n"
                + broker
                // exited after their work, with a row of an earlier version for the time after it
                + "10500,gateways,1.000,0,0\n11500,gateways,1.000,0,0\n12500,gateways,0.000,0,0\n"
                + "10500,applications,1.000,0,0\n11500,applications,1.000,0,0\n12600,applications,2.000,0,0\n"
                // a bookie whose samples stop before the last receipt, and applications that disappeared early
                + "10500,bookie-0,1.000,0,0\n11500,bookie-0,1.000,0,0\n12500,bookie-0,1.000,0,0\n"
                + "10500,remote-applications,1.000,0,0\n11400,remote-applications,1.000,0,0\n"
                + "11500,broker-1,1.000,0,0\n13500,broker-1,1.000,0,0\n");
        ContainerStatsReport.append(new StringBuilder(), run, 10_000, 12_000, 13_000, 0, 1_000_000);
        JsonNode summary = new ObjectMapper().readTree(run.resolve(RunReport.CONTAINER_SUMMARY_FILE).toFile());

        String field = "cpuSecondsPerMillionMessagesUntilLastReceipt";
        // 0.5 s at 1 CPU, 1 s at 2, and 1.5 s at 4 in a sample that covers one that failed
        assertThat(summary.at("/containers/broker-0").path(field).asDouble()).isEqualTo(8.5);
        assertThat(summary.at("/containers/gateways").path(field).asDouble()).isEqualTo(2.0);
        // 1.5 s at 1 CPU, and 1.1 s and the 0.4 s without a sample at 2
        assertThat(summary.at("/containers/applications").path(field).asDouble()).isEqualTo(4.5);
        for (String name : new String[] {"bookie-0", "remote-applications", "broker-1"}) {
            assertThat(summary.path("containers").has(name)).isTrue();
            assertThat(summary.path("containers").path(name).has(field)).as(name).isFalse();
        }
        assertThat(summary.path("allContainers").has(field)).isFalse();
    }

    @Test
    public void keepsTheCpuUseUntilTheLastReceiptApartFromThatUntilTheLastCommit() throws IOException {
        Files.writeString(run.resolve(RunReport.CONTAINER_STATS_FILE), RunReport.CONTAINER_STATS_HEADER + "\n"
                + "11000,broker-0,2.000,1000.0,100.0\n12000,broker-0,4.000,3000.0,300.0\n"
                + "13000,broker-0,6.000,1.0,1.0\n14000,broker-0,8.000,1.0,1.0\n");
        StringBuilder report = new StringBuilder();
        ContainerStatsReport.append(report, run, 10_000, 12_000, 13_000, 14_000, 1_000_000);

        assertThat(report.toString()).contains("until the gateways' end or the last receipt | CPU s per million"
                + " messages, until the gateways' end or the last commit |")
                .contains("| broker-0 | 3.00 | 6.0 | 12.0 | 20.0 | 2,000 | 200 |");
        JsonNode broker = new ObjectMapper().readTree(run.resolve(RunReport.CONTAINER_SUMMARY_FILE).toFile())
                .at("/containers/broker-0");
        assertThat(broker.path("cpuSecondsPerMillionMessagesUntilLastReceipt").asDouble()).isEqualTo(12.0);
        assertThat(broker.path("cpuSecondsPerMillionMessagesUntilLastCommit").asDouble()).isEqualTo(20.0);

        // Without commits, neither has the number
        StringBuilder without = new StringBuilder();
        ContainerStatsReport.append(without, run, 10_000, 12_000, 13_000, 0, 1_000_000);
        assertThat(without.toString()).doesNotContain("last commit").contains("or the last receipt |")
                .contains("| broker-0 | 3.00 | 6.0 | 12.0 | 2,000 | 200 |");
        assertThat(new ObjectMapper().readTree(run.resolve(RunReport.CONTAINER_SUMMARY_FILE).toFile())
                .at("/containers/broker-0").has("cpuSecondsPerMillionMessagesUntilLastCommit")).isFalse();
    }

    @Test
    public void appendsNothingWithoutTheFiles() throws IOException {
        StringBuilder report = new StringBuilder();
        ContainerStatsReport.append(report, run, 0, 1_000, 1_000, 0, 1);
        assertThat(report).isEmpty();
        assertThat(run.resolve(RunReport.CONTAINER_SUMMARY_FILE)).doesNotExist();
    }
}
