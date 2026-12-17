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

import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Multimap;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.stats.prometheus.MetricsExports;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class JvmMetricsExportTest extends SharedPulsarBaseTest {

    /** The JVM families whose name differs between the simpleclient hotspot exports and the 1.x JvmMetrics. */
    private static final Map<String, String> RENAMED = Map.of(
            "jvm_memory_bytes_used", "jvm_memory_used_bytes",
            "jvm_memory_bytes_committed", "jvm_memory_committed_bytes",
            "jvm_memory_bytes_max", "jvm_memory_max_bytes",
            "jvm_memory_bytes_init", "jvm_memory_init_bytes",
            "jvm_memory_pool_bytes_used", "jvm_memory_pool_used_bytes",
            "jvm_memory_pool_bytes_committed", "jvm_memory_pool_committed_bytes",
            "jvm_memory_pool_bytes_max", "jvm_memory_pool_max_bytes",
            "jvm_memory_pool_bytes_init", "jvm_memory_pool_init_bytes",
            "jvm_info", "jvm_runtime_info");

    @Test
    public void testBrokerExportsTheJvmMetricsUnderThe1xNames() throws Exception {
        String metrics = scrape();

        RENAMED.forEach((oldName, newName) -> assertThat(metrics)
                .as("broker /metrics declares %s and not %s", newName, oldName)
                .contains("# TYPE " + newName + " ")
                .doesNotContain("# TYPE " + oldName + " "));
        assertThat(metrics)
                .as("the Netty direct memory gauges keep their names")
                .contains("# TYPE jvm_memory_direct_bytes_used gauge\n")
                .contains("# TYPE jvm_memory_direct_bytes_max gauge\n");
    }

    @Test
    public void testBrokerExportsTheNettyDirectMemoryGauges() throws Exception {
        Multimap<String, Metric> metrics = parseMetrics(scrape());
        assertThat(metrics.get("jvm_memory_direct_bytes_max")).singleElement()
                .satisfies(max -> assertThat(max.value).isEqualTo(DirectMemoryUtils.jvmMaxDirectMemory()));
        assertThat(metrics.get("jvm_memory_direct_bytes_used")).singleElement()
                .satisfies(used -> assertThat(used.value).as("-1 means the JVM cannot estimate it")
                        .isGreaterThanOrEqualTo(-1));
        assertRegisteredInThe1xRegistryOnly("jvm_memory_direct_bytes_max");
        assertRegisteredInThe1xRegistryOnly("jvm_memory_direct_bytes_used");
    }

    @Test
    public void testBrokerExportsItsVersionAndCommit() throws Exception {
        assertThat(parseMetrics(scrape()).get("pulsar_version_info")).singleElement().satisfies(versionInfo -> {
            assertThat(versionInfo.tags)
                    .containsEntry("version", PulsarVersion.getVersion())
                    .containsEntry("commit", PulsarVersion.getGitSha());
            assertThat(versionInfo.value).isEqualTo(1.0);
        });
        assertRegisteredInThe1xRegistryOnly("pulsar_version_info");
    }

    /**
     * A broker in this JVM has run {@link MetricsExports#initialize()}, at the latest the one of this test, and that
     * registered the Netty direct memory gauges and then {@code pulsar_version_info} on the default registry. A second
     * call of {@link MetricsExports#register(PrometheusRegistry)} that gets past the gauges therefore fails on the
     * version name. The broker's call gets past them in the same way when a proxy or a standalone functions worker in
     * the JVM registered the gauges before it.
     */
    @Test
    public void testRegisteringOnTheDefaultRegistryAgainGetsPastTheNettyDirectMemoryGauges() {
        // Without the version gauge the call below would succeed and leave its gauges on the registry
        assertRegisteredInThe1xRegistryOnly("pulsar_version_info");
        assertThatThrownBy(() -> MetricsExports.register(PrometheusRegistry.defaultRegistry))
                .as("registering on the default registry again, after the broker registered the Netty direct memory"
                        + " gauges and pulsar_version_info there")
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("pulsar_version_info");
    }

    /**
     * Looks at the two default registries themselves. The broker /metrics does not write the simpleclient one, so
     * a scrape cannot tell whether a family it exports is also registered there.
     */
    private static void assertRegisteredInThe1xRegistryOnly(String family) {
        assertThat(PrometheusRegistry.defaultRegistry.scrape(family::equals))
                .as("%s in the 1.x registry", family)
                .hasSize(1);
        assertThat(Collections.list(CollectorRegistry.defaultRegistry.metricFamilySamples()))
                .as("families in the simpleclient registry")
                .extracting(legacyFamily -> legacyFamily.name)
                .doesNotContain(family);
    }

    private String scrape() throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(getPulsar(), false, false, false, out);
        return out.toString(StandardCharsets.UTF_8);
    }
}
