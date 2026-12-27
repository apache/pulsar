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
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.testng.annotations.Test;

public class BrokerMetricsTest {
    private static final String SEGMENT = "segment://public/default/iot-0/0000-ffff-0";
    private static final String TOPIC_LABELS = "cluster=\"c\",namespace=\"public/default\",topic=\"" + SEGMENT + "\"";

    @Test
    public void readsASegmentsStatsFromTheBrokersMetrics() {
        BrokerMetrics metrics = new BrokerMetrics();
        metrics.add("# TYPE pulsar_in_messages_total counter");
        metrics.add("pulsar_in_messages_total{" + TOPIC_LABELS + "} 1200");
        metrics.add("pulsar_subscription_back_log{" + TOPIC_LABELS + ",subscription=\"app-0\"} 30");
        metrics.add("pulsar_subscription_back_log_no_delayed{" + TOPIC_LABELS + ",subscription=\"app-0\"} 29");
        metrics.add("pulsar_subscription_in_replay{" + TOPIC_LABELS + ",subscription=\"app-0\"} 2");
        metrics.add("pulsar_out_messages_total{" + TOPIC_LABELS + ",subscription=\"app-0\"} 1.15E3");
        // a consumer's counter, which its subscription's includes
        metrics.add("pulsar_out_messages_total{" + TOPIC_LABELS
                + ",subscription=\"app-0\",consumer_name=\"pod\",consumer_id=\"1\"} 7");

        assertThat(metrics.row(SEGMENT, "app-0")).isEqualTo(SEGMENT + ",app-0,30,1200,1150,2");
        assertThat(metrics.backlog(SEGMENT, "app-0")).isEqualTo(30);
        assertThat(metrics.messagesIn(SEGMENT)).isEqualTo(1200);
    }

    @Test
    public void leavesWhatTheMetricsDoNotHaveEmpty() {
        BrokerMetrics metrics = new BrokerMetrics();
        metrics.add("pulsar_in_messages_total{" + TOPIC_LABELS + "} 0");

        // the segment is loaded without the subscription, and the other one isn't loaded
        assertThat(metrics.row(SEGMENT, "app-0")).isEqualTo(SEGMENT + ",app-0,,0,,");
        assertThat(metrics.row("segment://public/default/iot-0/0000-7fff-1", "app-0"))
                .isEqualTo("segment://public/default/iot-0/0000-7fff-1,app-0,,,,");
        assertThat(metrics.backlog(SEGMENT, "app-0")).isNull();
    }

    @Test
    public void sumsTheMetadataOperationsOfTheBrokersAndTheirStores() {
        BrokerMetrics metrics = new BrokerMetrics();
        assertThat(metrics.metadataOperations()).isNull();
        String[] samples = {"metadata-store get success 10", "configuration-metadata-store get success 1",
                "metadata-store get fail 2", "metadata-store put success 100", "metadata-store put success 50",
                "metadata-store del success 7", "metadata-store put fail 3", "metadata-store del fail 1"};
        for (String sample : samples) {
            String[] values = sample.split(" ");
            String labels = "{cluster=\"c\",name=\"" + values[0] + "\",type=\"" + values[1] + "\",status=\""
                    + values[2] + "\"";
            metrics.add("pulsar_metadata_store_ops_latency_ms_count" + labels + "} " + values[3]);
            metrics.add("pulsar_metadata_store_ops_latency_ms_sum" + labels + "} 999");
            metrics.add("pulsar_metadata_store_ops_latency_ms_bucket" + labels + ",le=\"1.0\"} 999");
        }

        assertThat(metrics.metadataOperations()).isEqualTo("13,150,7,3,1");
    }

    @Test(timeOut = 30_000)
    public void failsWithoutAnyStatsWhenTheResponseIsNotCompleteInTime() throws Exception {
        String sample = "pulsar_in_messages_total{" + TOPIC_LABELS + "} 1200\n";
        byte[] body = sample.getBytes(StandardCharsets.UTF_8);
        CountDownLatch done = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        // The headers and a whole line, and then nothing more of the body
        server.createContext("/stalled/metrics/", exchange -> {
            exchange.sendResponseHeaders(200, 2L * body.length);
            exchange.getResponseBody().write(body);
            exchange.getResponseBody().flush();
            try {
                done.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
        });
        server.createContext("/complete/metrics/", exchange -> {
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        String url = "http://" + server.getAddress().getAddress().getHostAddress() + ":"
                + server.getAddress().getPort();
        server.start();
        try {
            BrokerMetrics metrics = new BrokerMetrics();
            metrics.read(BrokerMetrics.httpClient(), url + "/complete");
            assertThat(metrics.messagesIn(SEGMENT)).isEqualTo(1200);

            BrokerMetrics stalled = new BrokerMetrics();
            assertThatThrownBy(() -> stalled.read(BrokerMetrics.httpClient(), url + "/stalled",
                    Duration.ofMillis(500))).isInstanceOf(IOException.class).hasMessageContaining("within 500 ms");
            assertThat(stalled.messagesIn(SEGMENT)).isNull();
        } finally {
            done.countDown();
            server.stop(0);
        }
    }
}
