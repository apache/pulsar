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

import com.google.common.annotations.VisibleForTesting;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.List;
import java.util.function.LongSupplier;
import lombok.CustomLog;
import org.apache.pulsar.common.stats.JvmMetrics;
import org.apache.pulsar.common.util.DirectMemoryUtils;

/**
 * The {@code jvm_memory_direct_bytes_used} and {@code jvm_memory_direct_bytes_max} gauges, which report the direct
 * memory that Netty counts. The broker, the proxy and the standalone functions worker register them through
 * {@link #register(PrometheusRegistry)} on {@link PrometheusRegistry#defaultRegistry}, which is per JVM. The first
 * call for that registry registers them for the life of the JVM, except for a name that code outside this class
 * registered first: that name stays with that code.
 */
@CustomLog
public final class NettyDirectMemoryGauges {

    private static final NettyDirectMemoryGauges DEFAULT_REGISTRY_GAUGES =
            new NettyDirectMemoryGauges(PrometheusRegistry.defaultRegistry);

    private final PrometheusRegistry registry;

    // Guarded by this
    private boolean registered;

    @VisibleForTesting
    NettyDirectMemoryGauges(PrometheusRegistry registry) {
        this.registry = registry;
    }

    /**
     * Registers the gauges on {@code registry}.
     *
     * <p>On {@link PrometheusRegistry#defaultRegistry} this registers them for the life of the JVM, unless an earlier
     * call has registered them. On any other registry it registers new gauges, for as long as that registry exists,
     * {@code jvm_memory_direct_bytes_used} first.
     *
     * @throws IllegalArgumentException if {@code registry} is not the default registry and one of the names is
     *     registered on it already; a gauge that this call registered before stays registered
     */
    public static void register(PrometheusRegistry registry) {
        if (registry == PrometheusRegistry.defaultRegistry) {
            DEFAULT_REGISTRY_GAUGES.registerOnce();
        } else {
            newGauges().forEach(gauge -> registry.register(gauge.gauge()));
        }
    }

    // Later calls do nothing, so they never hand the registry a taken name: PrometheusRegistry.register() adds a
    // collector before it checks the name and removes it again when the name is taken, so a scrape that runs meanwhile
    // gets the name twice. That can still happen on the first call when code outside this class has registered one of
    // the names. The gauges are never unregistered, because registering them again later could also show them twice:
    // a scrape iterates the registry's collectors while they change, and it may get a gauge that was removed and
    // added again during the iteration both before and after that.
    @VisibleForTesting
    synchronized void registerOnce() {
        if (registered) {
            return;
        }
        registered = true;
        for (NamedGauge gauge : newGauges()) {
            try {
                registry.register(gauge.gauge());
            } catch (IllegalArgumentException nameIsTaken) {
                // Code that does not use this class has registered the name
                log.debug().attr("gauge", gauge.name()).exceptionMessage(nameIsTaken)
                        .log("Prometheus gauge is already registered");
            }
        }
    }

    private record NamedGauge(String name, GaugeWithCallback gauge) {
    }

    private static List<NamedGauge> newGauges() {
        return List.of(
                gauge("jvm_memory_direct_bytes_used", JvmMetrics::getJvmDirectMemoryUsed),
                gauge("jvm_memory_direct_bytes_max", DirectMemoryUtils::jvmMaxDirectMemory));
    }

    private static NamedGauge gauge(String name, LongSupplier currentValue) {
        return new NamedGauge(name, GaugeWithCallback.builder()
                .name(name)
                .help("-")
                .callback(callback -> callback.call(currentValue.getAsLong()))
                .build());
    }
}
