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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.List;
import java.util.Objects;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.policies.data.loadbalancer.LoadReport;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class BrokerMonitorAllocatedBandwidthTest {

    @DataProvider
    public Object[][] allocations() {
        return new Object[][] {
                // In/out MiB/s, NIC limit in Kbit/s, CPU %, expected BW IN %, BW OUT % and MAX %.
                {10, 10, 10_000_000, 0, 0.84, 0.84, 0.84},
                {10, 5, 10_000_000, 0, 0.84, 0.42, 0.84},
                {10, 20, 10_000_000, 25, 0.84, 1.68, 25.00},
                {10, 20, -1, 0, 0.00, 0.00, 0.00},
                {10, 20, 0, 0, 0.00, 0.00, 0.00},
                {10, 20, 100_000, 0, 83.89, 100.00, 100.00}
        };
    }

    @Test(dataProvider = "allocations", timeOut = 30000)
    public void testAllocatedSystemRow(int inMiB, int outMiB, int limitKbps, int cpu,
                                       double expectedIn, double expectedOut, double expectedMax) throws Exception {
        SystemResourceUsage usage = new SystemResourceUsage();
        usage.setCpu(new ResourceUsage(0, 100));
        usage.setBandwidthIn(new ResourceUsage(0, limitKbps));
        usage.setBandwidthOut(new ResourceUsage(0, limitKbps));
        LoadReport report = new LoadReport();
        report.setSystemResourceUsage(usage);
        report.setAllocatedCPU(cpu);
        report.setAllocatedBandwidthIn(inMiB * 1024 * 1024);
        report.setAllocatedBandwidthOut(outMiB * 1024 * 1024);

        ZooKeeper zk = mock(ZooKeeper.class);
        when(zk.getChildren(eq("/loadbalance/brokers"), any(Watcher.class))).thenReturn(List.of("broker"));
        when(zk.getData(eq("/loadbalance/brokers/broker"), any(Watcher.class), isNull()))
                .thenReturn(ObjectMapperFactory.getMapper().writer().writeValueAsBytes(report));
        BrokerMonitor monitor = new BrokerMonitor(zk);
        try (TestLogAppender appender = TestLogAppender.create(BrokerMonitor.class)) {
            // Print the initial report and skip the periodic polling loop.
            Thread.currentThread().interrupt();
            try {
                monitor.start();
            } finally {
                Thread.interrupted();
            }
            String table = appender.getEvents().stream()
                    .map(event -> event.getContextData().<String>getValue("table"))
                    .filter(Objects::nonNull).findFirst().orElseThrow();
            String row = table.lines().dropWhile(line -> !line.contains("ALLOC SYSTEM")).skip(1)
                    .findFirst().orElseThrow();
            assertThat(row.split("\\s*\\|")).as("ALLOC SYSTEM").endsWith(String.format("%.2f", expectedIn),
                    String.format("%.2f", expectedOut), String.format("%.2f", expectedMax));
        }
    }
}
