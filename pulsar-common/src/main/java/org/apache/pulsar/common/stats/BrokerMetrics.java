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
package org.apache.pulsar.common.stats;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.metrics.MeterProvider;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.context.propagation.ContextPropagators;

/**
 * Optional broker-local observations for components that can also run outside the broker.
 * Carry the observer alongside the component's telemetry root so clients need neither a dependency
 * on a Prometheus registry nor process-wide state. The configured OpenTelemetry providers are unchanged.
 */
public interface BrokerMetrics {
    BrokerMetrics NOOP = new BrokerMetrics() { };

    static BrokerMetrics from(OpenTelemetry telemetry) {
        return telemetry instanceof WithBrokerMetrics wrapped ? wrapped.metrics() : NOOP;
    }

    default void unackedRangesTruncated() { }

    default void batchDeletedIndexesTruncated() { }

    default void readPermitsAcquired() { }

    default void readPermitsReleased() { }

    default void credentialAcquired(String method, double seconds, String error) { }

    default void tlsLoaded(String purpose, String result, long successEpochSeconds) { }

    /** Bind observations to the owning broker without changing the telemetry of other clients in the JVM. */
    record WithBrokerMetrics(OpenTelemetry delegate, BrokerMetrics metrics) implements OpenTelemetry {
        @Override
        public TracerProvider getTracerProvider() {
            return delegate.getTracerProvider();
        }

        @Override
        public MeterProvider getMeterProvider() {
            return delegate.getMeterProvider();
        }

        @Override
        public LoggerProvider getLogsBridge() {
            return delegate.getLogsBridge();
        }

        @Override
        public ContextPropagators getPropagators() {
            return delegate.getPropagators();
        }
    }
}
