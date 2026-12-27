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
import java.util.concurrent.atomic.AtomicLong;
import org.HdrHistogram.ConcurrentHistogram;
import org.HdrHistogram.Histogram;

/**
 * What an application's pods committed with {@code applications.acknowledgmentBatch}. The committed messages include
 * the warmup's, since they decide when a warmup round and the run are complete; the other numbers are the measured
 * batches' only.
 */
final class AcknowledgmentBatches {
    private static final int SIGNIFICANT_DIGITS = 3;

    private final IotScenario.AcknowledgmentBatch settings;
    private final AtomicLong committedMessages = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicLong partialBatches = new AtomicLong();
    private final AtomicLong lastCommitEpochMs = new AtomicLong();
    // System.nanoTime() of the latest commit, the warmup's included
    private final AtomicLong lastCommitNanos = new AtomicLong(System.nanoTime());
    // The messages of each batch
    private final Histogram sizes;
    private final Histogram createMicros = latencies();
    private final Histogram commitMicros = latencies();
    private final Histogram publishToCommitMicros = latencies();

    AcknowledgmentBatches(IotScenario.AcknowledgmentBatch settings) {
        this.settings = settings;
        // A histogram's highest value is at least 2
        sizes = new ConcurrentHistogram(Math.max(2, settings.messages()), SIGNIFICANT_DIGITS);
    }

    private static Histogram latencies() {
        return new ConcurrentHistogram(PerformanceTool.MAX_LATENCY_MICROS, SIGNIFICANT_DIGITS);
    }

    /**
     * Records a committed batch.
     *
     * @param publishEpochMs when each of its messages was published
     * @param measured whether the messages are the measurement's rather than the warmup's
     * @param createNanos how long creating the transaction took; ignored without transactions
     * @param commitNanos how long acknowledging in it and committing it took; ignored without transactions
     */
    void committed(long[] publishEpochMs, boolean measured, long createNanos, long commitNanos,
                   long committedEpochMs) {
        if (measured) {
            sizes.recordValue(publishEpochMs.length);
            if (publishEpochMs.length < settings.messages()) {
                partialBatches.incrementAndGet();
            }
            if (settings.transactional()) {
                record(createMicros, TimeUnit.NANOSECONDS.toMicros(createNanos));
                record(commitMicros, TimeUnit.NANOSECONDS.toMicros(commitNanos));
            }
            for (long published : publishEpochMs) {
                record(publishToCommitMicros, TimeUnit.MILLISECONDS.toMicros(committedEpochMs - published));
            }
            lastCommitEpochMs.accumulateAndGet(committedEpochMs, Math::max);
        }
        lastCommitNanos.accumulateAndGet(System.nanoTime(), (last, now) -> now - last > 0 ? now : last);
        // Last, since the application may finish and write the numbers then
        committedMessages.addAndGet(publishEpochMs.length);
    }

    private static void record(Histogram histogram, long micros) {
        histogram.recordValue(Math.max(0, Math.min(micros, PerformanceTool.MAX_LATENCY_MICROS)));
    }

    void failed() {
        failures.incrementAndGet();
    }

    long committedMessages() {
        return committedMessages.get();
    }

    /** Whether at least {@code messages} are committed, and the latest commit was by the deadline. */
    boolean committedBy(long messages, long deadlineNanos) {
        return committedMessages() >= messages && lastCommitNanos.get() - deadlineNanos <= 0;
    }

    long failures() {
        return failures.get();
    }

    /** The numbers for the application's summary, as a JSON object. */
    String toJson() {
        return "{\n"
                + "    \"committedMessages\": " + committedMessages() + ",\n"
                + "    \"failedCommits\": " + failures() + ",\n"
                + "    \"measuredBatches\": " + sizes.getTotalCount() + ",\n"
                + "    \"measuredPartialBatches\": " + partialBatches.get() + ",\n"
                + "    \"measuredMessages\": " + publishToCommitMicros.getTotalCount() + ",\n"
                + "    \"lastMeasuredCommitEpochMs\": " + lastCommitEpochMs.get() + ",\n"
                + "    \"batchMessages\": {\"min\": " + (sizes.getTotalCount() > 0 ? sizes.getMinValue() : 0)
                + ", \"p10\": " + sizes.getValueAtPercentile(10) + ", \"p50\": " + sizes.getValueAtPercentile(50)
                + ", \"max\": " + sizes.getMaxValue() + "},\n"
                + "    \"createMillis\": " + percentiles(createMicros) + ",\n"
                + "    \"commitMillis\": " + percentiles(commitMicros) + ",\n"
                + "    \"publishToCommitMillis\": " + percentiles(publishToCommitMicros) + "\n  }";
    }

    // Null without values, as the latencies of transactions are without them
    private static String percentiles(Histogram micros) {
        return micros.getTotalCount() == 0 ? "null" : String.format(Locale.ROOT,
                "{\"p50\": %.3f, \"p99\": %.3f, \"max\": %.3f}", micros.getValueAtPercentile(50) / 1000.0,
                micros.getValueAtPercentile(99) / 1000.0, micros.getMaxValue() / 1000.0);
    }
}
