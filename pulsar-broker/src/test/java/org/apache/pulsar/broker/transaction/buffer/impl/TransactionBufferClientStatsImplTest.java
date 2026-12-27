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
package org.apache.pulsar.broker.transaction.buffer.impl;

import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import io.opentelemetry.api.OpenTelemetry;
import io.prometheus.client.CollectorRegistry;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.impl.transaction.TransactionBufferHandler;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TransactionBufferClientStatsImplTest {
    @DataProvider
    public Object[][] labelModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "labelModes")
    public void testIdleSeries(boolean topicLevel) {
        PulsarService pulsar = mock(PulsarService.class, RETURNS_DEEP_STUBS);
        when(pulsar.getOpenTelemetry().getMeter()).thenReturn(OpenTelemetry.noop().getMeter("test"));
        TransactionBufferHandler handler = mock(TransactionBufferHandler.class);
        AtomicLong clock = new AtomicLong();
        CollectorRegistry registry = new CollectorRegistry();
        String topic = "persistent://public/default/first";
        String sibling = "persistent://public/default/second";
        var stats = TransactionBufferClientStatsImpl.PrometheusStats.newInstance(
                topicLevel, handler, clock::get, registry);
        var first = new TransactionBufferClientStatsImpl(pulsar, handler, stats);
        var second = new TransactionBufferClientStatsImpl(pulsar, handler, stats);
        try {
            first.recordAbortFailed(topic);
            first.recordCommitFailed(topic);
            first.recordAbortLatency(topic, 1);
            first.recordCommitLatency(topic, 1);
            assertEquals(series(registry), 4);

            clock.addAndGet(TimeUnit.MINUTES.toNanos(6));
            second.recordCommitFailed(sibling);
            clock.addAndGet(TimeUnit.MINUTES.toNanos(6));
            first.cleanUp();
            assertEquals(series(registry), topicLevel ? 1 : 4);

            clock.addAndGet(TimeUnit.MINUTES.toNanos(11));
            second.cleanUp();
            assertEquals(series(registry), 0);
            first.recordCommitFailed(topic);
            assertEquals(series(registry), 1);

            // Reuse the same name after expiry but before the scheduled cleanup runs.
            clock.addAndGet(TimeUnit.MINUTES.toNanos(11));
            second.recordAbortFailed(topic);
            first.cleanUp();
            assertEquals(series(registry), 1);
        } finally {
            second.close();
            first.close();
        }
    }

    private static long series(CollectorRegistry registry) {
        // Each label set of a counter has one _total sample, and each label set of a summary has one _count sample.
        return Collections.list(registry.metricFamilySamples())
                .stream().flatMap(family -> family.samples.stream())
                .filter(sample -> sample.name.startsWith("pulsar_txn_tb_client_"))
                .filter(sample -> sample.name.endsWith("_total") || sample.name.endsWith("_count"))
                .filter(sample -> sample.labelValues.contains("public/default"))
                .count();
    }
}
