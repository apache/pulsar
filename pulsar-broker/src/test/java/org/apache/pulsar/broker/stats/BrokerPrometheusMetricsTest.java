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
package org.apache.pulsar.broker.stats;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerPrometheusMetricsTest {
    @DataProvider
    public Object[][] telemetryModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "telemetryModes")
    public void testRequestFrameMemoryTracking(boolean enableOpenTelemetry) throws Exception {
        try (var context = PulsarTestContext.builder().enableOpenTelemetry(enableOpenTelemetry)
                .configCustomizer(config -> config.setInProgressRequestFrameMemoryLimitEnabled(
                        RequestFrameMemoryMode.TRACKING)).build();
             var disabled = PulsarTestContext.builder().build()) {
            var pulsar = context.getPulsarService();
            var endpoint = new PrometheusMetricsClient("localhost", pulsar.getListenPortHTTP().orElseThrow());
            String prefix = "pulsar_broker_publish_in_progress_buffer_memory_";
            String cluster = pulsar.getConfiguration().getClusterName();
            await().untilAsserted(() -> {
                var metrics = endpoint.getMetrics();
                var usage = metrics.findSingleMetricByNameAndLabels(prefix + "usage_bytes");
                assertThat(usage.tags).containsOnlyKeys("cluster", "pulsar_cluster")
                        .containsEntry("cluster", cluster).containsEntry("pulsar_cluster", cluster);
                assertThat(usage.value).isNotNegative();
                assertThat(metrics.findSingleMetricByNameAndLabels(prefix + "reserved_bytes").value).isNotNegative();
                assertThat(metrics.findSingleMetricByNameAndLabels(prefix + "throttled").value).isZero();
            });

            // A second broker in the same JVM must not expose the first broker's gauges.
            var other = new PrometheusMetricsClient("localhost", disabled.getPulsarService()
                    .getListenPortHTTP().orElseThrow());
            assertThat(other.getMetrics().getNameToDataPoints().keySet()).isNotEmpty()
                    .noneMatch(name -> name.startsWith(prefix));
        }
    }
}
