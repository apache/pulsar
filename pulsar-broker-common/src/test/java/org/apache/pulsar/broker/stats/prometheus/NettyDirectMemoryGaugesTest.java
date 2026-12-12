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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.model.registry.Collector;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import lombok.Cleanup;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NettyDirectMemoryGaugesTest {

    private static final String USED = "jvm_memory_direct_bytes_used";
    private static final String MAX = "jvm_memory_direct_bytes_max";

    @Test
    public void testRegisterPutsEachGaugeOnTheDefaultRegistryOnce() {
        NettyDirectMemoryGauges.register(PrometheusRegistry.defaultRegistry);
        NettyDirectMemoryGauges.register(PrometheusRegistry.defaultRegistry);
        assertThat(scrapeGauges(PrometheusRegistry.defaultRegistry))
                .as("Netty direct memory gauges in a scrape of the default registry after registering on it twice")
                .containsExactlyInAnyOrder(USED, MAX);
    }

    @Test
    public void testGaugesReportTheDirectMemory() {
        PrometheusRegistry registry = new PrometheusRegistry();
        new NettyDirectMemoryGauges(registry).registerOnce();
        assertThat(gaugeValue(registry, MAX))
                .as("value of %s", MAX)
                .isEqualTo(DirectMemoryUtils.jvmMaxDirectMemory());
        assertThat(gaugeValue(registry, USED))
                .as("value of %s, where -1 means the JVM cannot estimate it", USED)
                .isGreaterThanOrEqualTo(-1);
    }

    @DataProvider
    public Object[][] gaugeNames() {
        return new Object[][]{{USED}, {MAX}};
    }

    @Test(dataProvider = "gaugeNames")
    public void testANameThatOtherCodeRegisteredStaysWithThatCode(String takenName) {
        PrometheusRegistry registry = new PrometheusRegistry();
        registerOtherGauge(registry, takenName);
        new NettyDirectMemoryGauges(registry).registerOnce();
        assertThat(scrapeGauges(registry))
                .as("Netty direct memory gauges in a scrape of the registry where other code has %s", takenName)
                .containsExactlyInAnyOrder(USED, MAX);
        assertThat(gaugeValue(registry, takenName))
                .as("value of %s, which other code registered", takenName)
                .isEqualTo(42);
    }

    @Test
    public void testRegisterOnAnotherRegistryThrowsForATakenName() {
        PrometheusRegistry registry = new PrometheusRegistry();
        NettyDirectMemoryGauges.register(registry);
        assertThat(scrapeGauges(registry))
                .as("gauges in a scrape of the registry that the gauges were registered on")
                .containsExactlyInAnyOrder(USED, MAX);
        assertThatThrownBy(() -> NettyDirectMemoryGauges.register(registry))
                .as("registering the gauges a second time on the same registry")
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testRegisterOnAnotherRegistryRegistersUsedBeforeItThrowsForATakenMax() {
        PrometheusRegistry registry = new PrometheusRegistry();
        registerOtherGauge(registry, MAX);
        assertThatThrownBy(() -> NettyDirectMemoryGauges.register(registry))
                .as("registering the gauges on a registry where other code has %s", MAX)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(MAX);
        assertThat(scrapeGauges(registry))
                .as("gauges in a scrape of the registry after registering them failed on %s", MAX)
                .containsExactlyInAnyOrder(USED, MAX);
    }

    @Test
    public void testRegisterOnAnotherRegistryThrowsForATakenUsedBeforeItRegistersMax() {
        PrometheusRegistry registry = new PrometheusRegistry();
        registerOtherGauge(registry, USED);
        assertThatThrownBy(() -> NettyDirectMemoryGauges.register(registry))
                .as("registering the gauges on a registry where other code has %s", USED)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(USED);
        assertThat(scrapeGauges(registry))
                .as("gauges in a scrape of the registry after registering them failed on %s", USED)
                .containsExactly(USED);
    }

    @Test
    public void testRegisteringAgainHandsNoCollectorToTheRegistry() {
        AtomicInteger registrations = new AtomicInteger();
        PrometheusRegistry registry = new PrometheusRegistry() {
            @Override
            public void register(Collector collector) {
                registrations.incrementAndGet();
                super.register(collector);
            }
        };
        NettyDirectMemoryGauges gauges = new NettyDirectMemoryGauges(registry);
        gauges.registerOnce();
        gauges.registerOnce();
        assertThat(registrations).as("collectors handed to the registry in two calls of registerOnce()").hasValue(2);
    }

    /**
     * The proxy's case: it registers the gauges while a broker in the JVM has registered them already. Registering a
     * taken name would show its gauge for an instant only, hence many registrations while many scrapes run.
     */
    @Test
    public void testRegisteringAgainNeverShowsAGaugeTwice() throws Exception {
        PrometheusRegistry registry = new PrometheusRegistry();
        NettyDirectMemoryGauges gauges = new NettyDirectMemoryGauges(registry);
        gauges.registerOnce();

        AtomicBoolean registering = new AtomicBoolean(true);
        AtomicLong scrapeCount = new AtomicLong();
        @Cleanup("shutdownNow")
        ExecutorService scraper = Executors.newSingleThreadExecutor();
        Future<Set<List<String>>> scrapes = scraper.submit(() -> {
            Set<List<String>> scraped = new HashSet<>();
            while (registering.get()) {
                scraped.add(scrapeGauges(registry));
                scrapeCount.incrementAndGet();
            }
            return scraped;
        });
        long scrapesBefore = scrapeCount.get();
        long scrapesWhileRegistering;
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
        try {
            // The registrations stop early if the scraper fails
            int registrations = 0;
            while ((registrations < 10_000 || scrapeCount.get() - scrapesBefore < 1_000)
                    && !scrapes.isDone() && System.nanoTime() < deadline) {
                gauges.registerOnce();
                registrations++;
            }
        } finally {
            scrapesWhileRegistering = scrapeCount.get() - scrapesBefore;
            registering.set(false);
        }

        assertThat(scrapes.get(1, TimeUnit.MINUTES))
                .as("Netty direct memory gauges in the scrapes of the registry while the gauges were registered again")
                .allSatisfy(names -> assertThat(names).as("gauges in one scrape").containsExactlyInAnyOrder(USED, MAX));
        assertThat(scrapesWhileRegistering)
                .as("scrapes of the registry that finished while the gauges were registered again")
                .isGreaterThanOrEqualTo(1_000);
    }

    private static void registerOtherGauge(PrometheusRegistry registry, String name) {
        GaugeWithCallback.builder()
                .name(name)
                .help("registered by other code")
                .callback(callback -> callback.call(42))
                .register(registry);
    }

    /** The names of the Netty direct memory gauges that a scrape of the registry gets, each as often as it gets it. */
    private static List<String> scrapeGauges(PrometheusRegistry registry) {
        return registry
                .scrape(name -> name.equals(USED) || name.equals(MAX))
                .stream()
                .map(gauge -> gauge.getMetadata().getPrometheusName())
                .toList();
    }

    private static double gaugeValue(PrometheusRegistry registry, String name) {
        List<MetricSnapshot> gauges = registry.scrape(name::equals).stream().toList();
        assertThat(gauges).as("%s in a scrape of the registry", name).singleElement().isInstanceOf(GaugeSnapshot.class);
        GaugeSnapshot gauge = (GaugeSnapshot) gauges.get(0);
        assertThat(gauge.getDataPoints()).as("data points of %s", name).hasSize(1);
        return gauge.getDataPoints().get(0).getValue();
    }
}
