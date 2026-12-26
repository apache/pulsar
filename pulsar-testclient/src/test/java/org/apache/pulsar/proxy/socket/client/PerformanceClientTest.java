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
package org.apache.pulsar.proxy.socket.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PerformanceClientTest {
    @Test(timeOut = 5000)
    public void testLoadArguments() throws Exception {
        PerformanceClient client = new PerformanceClient();

        // "--proxy-url" has the highest priority
        client.parse(getArgs("ws://broker0.pulsar.apache.org:8080/", "./src/test/resources/websocket_client1.conf"));
        client.loadArguments();
        assertEquals(client.proxyURL, "ws://broker0.pulsar.apache.org:8080/");

        // "webSocketServiceUrl" written in the conf file has the second priority
        client.parse(getArgs(null, "./src/test/resources/websocket_client1.conf"));
        client.loadArguments();
        assertEquals(client.proxyURL, "ws://broker1.pulsar.apache.org:8080/");

        // "webServiceUrl" written in the conf file has the third priority
        client.parse(getArgs(null, "./src/test/resources/websocket_client2.conf"));
        client.loadArguments();
        assertEquals(client.proxyURL, "ws://broker2.pulsar.apache.org:8080/");

        // "serviceUrl" written in the conf file has the fourth priority
        client.parse(getArgs(null, "./src/test/resources/websocket_client3.conf"));
        client.loadArguments();
        assertEquals(client.proxyURL, "wss://broker3.pulsar.apache.org:8443/");

        // The default value is "ws://localhost:8080/"
        client.parse(getArgs(null, null));
        client.loadArguments();
        assertEquals(client.proxyURL, "ws://localhost:8080/");

        // If the URL does not end with "/", it will be added
        client.parse(getArgs("ws://broker0.pulsar.apache.org:8080", null));
        client.loadArguments();
        assertEquals(client.proxyURL, "ws://broker0.pulsar.apache.org:8080/");
    }

    @DataProvider
    public Object[][] summaryModes() {
        return new Object[][] {
            {"-m", "128"},
            {"-time", "2"}
        };
    }

    /**
     * The final summary is printed after the shutdown wait (5 s before sending and, with -m, 10 s after
     * the last message), but its throughput must cover only the first-send..last-send window.
     */
    @Test(dataProvider = "summaryModes", timeOut = 5000)
    public void testFinalThroughputUsesSendingWindow(String mode, String value) throws Exception {
        PerformanceClient client = new PerformanceClient();
        client.parse(new String[]{mode, value, "ws://localhost:8080/", "persistent://public/default/dummy"});

        byte[] payload = new byte[1024];
        long firstSend = 10_000_000_000L;
        long lastSend = firstSend + 2_000_000_000L;
        for (int i = 0; i < 128; i++) {
            long sendStart = firstSend + (lastSend - firstSend) * i / 127;
            long sendEnd = i == 127 ? lastSend : sendStart + 1_000_000L;
            client.recordSendSuccess(payload, sendStart, sendEnd);
        }

        try (TestLogAppender appender = TestLogAppender.create(PerformanceClient.class)) {
            client.printAggregatedThroughput();
            String summary = findLine(appender, "Aggregated throughput stats");
            assertThat(summary).contains("128 records sent --- 64.000 msg/s --- 0.500 Mbit/s");
        }
    }

    /**
     * The final latency summary must include samples from before the last periodic report and print
     * microseconds as milliseconds, like the periodic report.
     */
    @Test(timeOut = 5000)
    public void testFinalLatencyUsesCumulativeHistogramInMilliseconds() throws Exception {
        PerformanceClient client = new PerformanceClient();
        SimpleTestProducerSocket firstSocket = client.newProducerSocket();
        SimpleTestProducerSocket secondSocket = client.newProducerSocket();
        firstSocket.recordLatencyMicros(10_000);
        // Simulate a periodic report consuming the interval recorder.
        client.getIntervalHistogram(null);
        secondSocket.recordLatencyMicros(5_000);

        try (TestLogAppender appender = TestLogAppender.create(PerformanceClient.class)) {
            client.printAggregatedStats();
            String summary = findLine(appender, "Aggregated latency stats");
            double meanMs = Double.parseDouble(
                    StringUtils.substringBetween(summary, "Latency: mean: ", " ms").trim());
            double maxMs = Double.parseDouble(StringUtils.substringAfter(summary, "Max: ").trim());
            assertThat(meanMs).as("mean latency in ms").isBetween(7.4, 7.6);
            assertThat(maxMs).as("max latency in ms").isBetween(9.9, 10.1);
        }
    }

    @Test(timeOut = 5000)
    public void testFinalSummaryWithoutMessagesReportsZero() throws Exception {
        PerformanceClient client = new PerformanceClient();
        try (TestLogAppender appender = TestLogAppender.create(PerformanceClient.class)) {
            client.printAggregatedThroughput();
            String summary = findLine(appender, "Aggregated throughput stats");
            assertThat(summary).contains("0 records sent --- 0.000 msg/s --- 0.000 Mbit/s");
        }
    }

    private static String findLine(TestLogAppender appender, String prefix) {
        return appender.getEvents().stream()
                .map(event -> event.getMessage().getFormattedMessage())
                .filter(line -> line.startsWith(prefix))
                .findFirst()
                .orElseThrow();
    }

    private String[] getArgs(String proxyUrl, String confFile) {
        List<String> args = new ArrayList<>();

        if (proxyUrl != null) {
            args.add("--proxy-url");
            args.add(proxyUrl);
        }

        if (confFile != null) {
            args.add("--conf-file");
            args.add(confFile);
        }

        args.add("persistent://public/default/dummy");
        return args.toArray(new String[args.size()]);
    }
}
