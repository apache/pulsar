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

import static org.apache.pulsar.broker.resources.LoadBalanceResources.BROKER_TIME_AVERAGE_BASE_PATH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.policies.data.loadbalancer.LoadReport;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageBrokerData;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.zookeeper.ZooKeeper;
import org.testng.annotations.Test;

public class BrokerMonitorTest {

    @Test
    public void testGlobalTableColumnsAndMaxUsage() throws Exception {
        ZooKeeper zkClient = mock(ZooKeeper.class);
        TimeAverageBrokerData timeAverageData = newTimeAverageData();
        when(zkClient.getData(BROKER_TIME_AVERAGE_BASE_PATH + "/broker-local", false, null))
                .thenReturn(ObjectMapperFactory.getMapper().writer().writeValueAsBytes(timeAverageData));

        BrokerMonitor monitor = new BrokerMonitor(zkClient);
        BrokerMonitor.BrokerDataWatcher watcher = monitor.new BrokerDataWatcher(zkClient);
        watcher.printLoadReport("broker-load", newLoadReport());
        watcher.printBrokerData("broker-local", newLocalBrokerData(), timeAverageData);

        String table = captureTable("data", monitor::printGlobalData);

        assertThat(row(table, "broker-load"))
                .containsExactly("broker-load", "1", "150.00", "1500.00", "1024.00", "30.00");
        assertThat(row(table, "broker-local"))
                .containsExactly("broker-local", "2", "50.00", "5000.00", "2048.00", "45.00");
        assertThat(row(table, "TOTAL"))
                .containsExactly("TOTAL", "3", "200.00", "6500.00", "3072.00", "45.00");
    }

    @Test
    public void testSimpleLoadManagerNicUsageIsConvertedToBytesPerSecond() throws Exception {
        ZooKeeper zkClient = mock(ZooKeeper.class);
        BrokerMonitor monitor = new BrokerMonitor(zkClient);
        BrokerMonitor.BrokerDataWatcher watcher = monitor.new BrokerDataWatcher(zkClient);

        String table = captureTable("table",
                () -> watcher.printLoadReport("broker-load", newLoadReport()));

        assertThat(dataRow(table, "RAW MSG"))
                .containsExactly("100.00", "50.00", "150.00", "1000.00", "1000.00", "2000.00");
        assertThat(dataRow(table, "ALLOC MSG"))
                .containsExactly("500.00", "1000.00", "1500.00", "1024.00", "0.00", "1024.00");
    }

    @Test
    public void testModularLoadManagerTablePercentagesAndThroughput() throws Exception {
        ZooKeeper zkClient = mock(ZooKeeper.class);
        BrokerMonitor monitor = new BrokerMonitor(zkClient);
        BrokerMonitor.BrokerDataWatcher watcher = monitor.new BrokerDataWatcher(zkClient);

        String table = captureTable("table",
                () -> watcher.printBrokerData("broker-local", newLocalBrokerData(), newTimeAverageData()));

        assertThat(dataRow(table, "SYSTEM"))
                .containsExactly("45.00", "20.00", "0.00", "0.00", "0.00", "45.00");
        assertThat(dataRow(table, "LATEST"))
                .containsExactly("20.00", "30.00", "50.00", "2048.00", "0.00", "2048.00");
    }

    private static LoadReport newLoadReport() {
        NamespaceBundleStats stats = new NamespaceBundleStats();
        stats.msgRateIn = 100;
        stats.msgRateOut = 50;
        stats.msgThroughputIn = 1048576;
        stats.topics = 7;
        stats.producerCount = 2;
        stats.consumerCount = 4;
        Map<String, NamespaceBundleStats> bundleStats = new HashMap<>();
        bundleStats.put("bundle-0", stats);

        SystemResourceUsage systemResourceUsage = new SystemResourceUsage();
        systemResourceUsage.setCpu(new ResourceUsage(30, 100));
        systemResourceUsage.setMemory(new ResourceUsage(20, 100));
        systemResourceUsage.setDirectMemory(new ResourceUsage(10, 100));
        // NIC usage is reported in Kbit/s: 8192 Kbit/s = 1,024,000 bytes/s = 1000 KB/s.
        systemResourceUsage.setBandwidthIn(new ResourceUsage(8192, 100000));
        systemResourceUsage.setBandwidthOut(new ResourceUsage(8192, 100000));

        LoadReport loadReport = new LoadReport();
        loadReport.setBundleStats(bundleStats);
        loadReport.setSystemResourceUsage(systemResourceUsage);
        loadReport.setAllocatedCPU(10);
        loadReport.setAllocatedMemory(10);
        loadReport.setAllocatedBandwidthIn(1048576);
        loadReport.setAllocatedBandwidthOut(0);
        loadReport.setAllocatedMsgRateIn(500);
        loadReport.setAllocatedMsgRateOut(1000);
        return loadReport;
    }

    private static LocalBrokerData newLocalBrokerData() {
        LocalBrokerData localBrokerData = new LocalBrokerData();
        localBrokerData.setCpu(new ResourceUsage(45, 100));
        localBrokerData.setMemory(new ResourceUsage(20, 100));
        localBrokerData.setDirectMemory(new ResourceUsage(0, 100));
        localBrokerData.setBandwidthIn(new ResourceUsage(0, 100000));
        localBrokerData.setBandwidthOut(new ResourceUsage(0, 100000));
        localBrokerData.setMsgRateIn(20);
        localBrokerData.setMsgRateOut(30);
        localBrokerData.setMsgThroughputIn(2097152);
        localBrokerData.setMsgThroughputOut(0);
        localBrokerData.setNumTopics(7);
        localBrokerData.setNumBundles(2);
        localBrokerData.setNumProducers(3);
        localBrokerData.setNumConsumers(4);
        return localBrokerData;
    }

    private static TimeAverageBrokerData newTimeAverageData() {
        TimeAverageBrokerData timeAverageData = new TimeAverageBrokerData();
        timeAverageData.setLongTermMsgRateIn(4000);
        timeAverageData.setLongTermMsgRateOut(1000);
        timeAverageData.setLongTermMsgThroughputIn(1048576);
        timeAverageData.setLongTermMsgThroughputOut(0);
        timeAverageData.setShortTermMsgRateIn(100);
        timeAverageData.setShortTermMsgRateOut(50);
        timeAverageData.setShortTermMsgThroughputIn(1048576);
        timeAverageData.setShortTermMsgThroughputOut(0);
        return timeAverageData;
    }

    private static String captureTable(String key, Runnable action) throws Exception {
        try (TestLogAppender appender = TestLogAppender.create(BrokerMonitor.class)) {
            action.run();
            return appender.getEvents().stream()
                    .map(event -> event.getContextData().<Object>getValue(key))
                    .filter(Objects::nonNull)
                    .map(String::valueOf)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("No log attribute '" + key + "' found"));
        }
    }

    private static List<String> row(String table, String firstColumn) {
        return table.lines()
                .filter(line -> line.startsWith("||"))
                .map(BrokerMonitorTest::parseColumns)
                .filter(columns -> columns.get(0).equals(firstColumn))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No row '" + firstColumn + "' found in:\n" + table));
    }

    private static List<String> dataRow(String table, String headerLabel) {
        List<List<String>> rows = table.lines()
                .filter(line -> line.startsWith("||"))
                .map(BrokerMonitorTest::parseColumns)
                .toList();
        for (int i = 0; i + 1 < rows.size(); i++) {
            if (rows.get(i).get(0).equals(headerLabel) && rows.get(i + 1).get(0).isEmpty()) {
                return rows.get(i + 1).subList(1, rows.get(i + 1).size());
            }
        }
        throw new AssertionError("No data row for '" + headerLabel + "' found in:\n" + table);
    }

    private static List<String> parseColumns(String line) {
        String[] tokens = line.split("\\|", -1);
        return Arrays.stream(tokens, 2, tokens.length - 2)
                .map(String::trim)
                .toList();
    }
}
