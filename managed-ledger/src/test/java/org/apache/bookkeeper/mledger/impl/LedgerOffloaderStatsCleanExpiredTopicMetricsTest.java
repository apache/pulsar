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
package org.apache.bookkeeper.mledger.impl;

import static org.assertj.core.api.Assertions.assertThat;
import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class LedgerOffloaderStatsCleanExpiredTopicMetricsTest {

    private static final String TOPIC = "persistent://prop/use/ns1/testReadOffloadBytesCleanup";

    private LedgerOffloaderStatsImpl stats;

    @AfterMethod(alwaysRun = true)
    public void closeStats() throws Exception {
        if (stats != null) {
            stats.close();
        }
    }

    @Test
    public void testCleanExpiredTopicMetricsRemovesReadOffloadBytesSeries() throws Exception {
        stats = (LedgerOffloaderStatsImpl) LedgerOffloaderStatsImpl.getInstance(true, null, 60);

        // Reading from an offloaded ledger creates a brk_ledgeroffloader_read_bytes series for the topic.
        stats.recordReadOffloadBytes(TOPIC, 1000);
        assertThat(exportsReadBytesSeries(TOPIC))
                .as("read bytes series of the topic before it expires")
                .isTrue();

        // Make the topic look like it was not accessed for more than the two-minute timeout.
        stats.setTopicAccessTime(TOPIC, System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(3));

        // The scheduled task that cleans expired topic metrics.
        stats.run();

        // Like every other offloader metric, the read bytes series of the topic must disappear.
        assertThat(exportsReadBytesSeries(TOPIC))
                .as("read bytes series of a topic that was not accessed for more than two minutes")
                .isFalse();
    }

    private static boolean exportsReadBytesSeries(String topic) {
        for (Collector.MetricFamilySamples family : Collections.list(
                CollectorRegistry.defaultRegistry.metricFamilySamples())) {
            if (!"brk_ledgeroffloader_read_bytes".equals(family.name)) {
                continue;
            }
            for (Collector.MetricFamilySamples.Sample sample : family.samples) {
                int topicLabel = sample.labelNames.indexOf("topic");
                if (topicLabel >= 0 && topic.equals(sample.labelValues.get(topicLabel))) {
                    return true;
                }
            }
        }
        return false;
    }
}