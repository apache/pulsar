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
package org.apache.pulsar.tests.performance.tools;

import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/** Latencies in microseconds that a summary has as percentiles. */
final class LatencyHistograms {
    private static final int SIGNIFICANT_DIGITS = 3;

    private LatencyHistograms() {
    }

    static Histogram create() {
        return new ConcurrentHistogram(PerformanceTool.MAX_LATENCY_MICROS, SIGNIFICANT_DIGITS);
    }

    static void recordNanos(Histogram histogram, long nanos) {
        recordMicros(histogram, TimeUnit.NANOSECONDS.toMicros(nanos));
    }

    static void recordMicros(Histogram histogram, long micros) {
        histogram.recordValue(Math.max(0, Math.min(micros, PerformanceTool.MAX_LATENCY_MICROS)));
    }

    /** The percentiles in milliseconds as a JSON object, or null without values. */
    static String toJson(Histogram micros) {
        return micros.getTotalCount() == 0 ? "null" : String.format(Locale.ROOT,
                "{\"p50\": %.3f, \"p99\": %.3f, \"max\": %.3f}", micros.getValueAtPercentile(50) / 1000.0,
                micros.getValueAtPercentile(99) / 1000.0, micros.getMaxValue() / 1000.0);
    }
}
