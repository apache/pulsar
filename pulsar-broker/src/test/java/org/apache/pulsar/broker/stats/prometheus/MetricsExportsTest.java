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
package org.apache.pulsar.broker.stats.prometheus;

import static org.assertj.core.api.Assertions.assertThat;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class MetricsExportsTest {

    private static final String VERSION_INFO = "pulsar_version_info";

    @Test
    public void testRegisterPutsTheNettyDirectMemoryGaugesAndTheVersionOnTheGivenRegistry() {
        PrometheusRegistry registry = new PrometheusRegistry();
        MetricsExports.register(registry);
        assertThat(registry.scrape().stream().map(metric -> metric.getMetadata().getPrometheusName()).toList())
                .as("metrics in a scrape of the registry given to MetricsExports.register")
                .containsExactlyInAnyOrder("jvm_memory_direct_bytes_used", "jvm_memory_direct_bytes_max",
                        VERSION_INFO);
    }
}
