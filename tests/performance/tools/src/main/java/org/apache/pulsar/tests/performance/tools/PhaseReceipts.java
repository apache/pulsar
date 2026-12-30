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

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongBinaryOperator;
import java.util.function.LongSupplier;

/**
 * An application's receipts of one phase's messages, the warmup's or the measurement's. Only the measurement's are
 * reported. The warmup has records of its own so that it runs the same code: otherwise the first measured messages
 * deoptimize it and link its lambdas, in all receiving threads at once, which inflates the reported latency.
 */
final class PhaseReceipts {
    private static final LongBinaryOperator EARLIEST = Math::min;
    private static final LongBinaryOperator LATEST = Math::max;

    // Without a branch for the first receipt, which the measurement's first messages would be the first to take after
    // the warmup, since its records are new
    private final AtomicLong firstEpochMs = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong lastEpochMs = new AtomicLong();
    private final CatchUpTracker catchUp;
    private final SourceGaps sourceGaps;
    private final DeliveryGaps gaps;
    private final SegmentReceipts segments;
    private final SlowMessages slowMessages;

    /**
     * @param sourceGaps with behaviors.brokerRestarts; null without them
     * @param gaps with applications.deliveryGapMillis; null without it
     * @param segments with splits of scalable topics; null without them
     * @param slowMessages with applications.slowMessageMillis; null without it
     */
    PhaseReceipts(CatchUpTracker catchUp, SourceGaps sourceGaps, DeliveryGaps gaps, SegmentReceipts segments,
                  SlowMessages slowMessages) {
        this.catchUp = catchUp;
        this.sourceGaps = sourceGaps;
        this.gaps = gaps;
        this.segments = segments;
        this.slowMessages = slowMessages;
    }

    /**
     * The records of an application's phases, by the phase of a decoded message. The measurement's get the trackers,
     * and the warmup's new ones of the same kind.
     */
    static PhaseReceipts[] ofPhases(CatchUpTracker catchUp, SourceGaps sourceGaps, DeliveryGaps gaps,
                                    SegmentReceipts segments, SlowMessages slowMessages, int sources,
                                    long warmupMessages, Integer deliveryGapMillis) {
        PhaseReceipts[] phases = new PhaseReceipts[2];
        phases[TelemetryMessage.MEASUREMENT] = new PhaseReceipts(catchUp, sourceGaps, gaps, segments,
                slowMessages);
        phases[TelemetryMessage.WARMUP] = new PhaseReceipts(
                new CatchUpTracker(catchUp.topics(), catchUp.thresholdMillis()),
                sourceGaps != null ? new SourceGaps(sources, warmupMessages) : null,
                gaps != null ? new DeliveryGaps(deliveryGapMillis) : null,
                segments != null ? new SegmentReceipts() : null,
                slowMessages != null ? slowMessages.newList() : null);
        return phases;
    }

    /** Tells when the application joined, from which on it catches up. */
    void joined(long epochMs) {
        catchUp.joined(epochMs);
    }

    /** Records when a message was received, for the first and the last receipt. */
    void received(long receivedEpochMs) {
        firstEpochMs.accumulateAndGet(receivedEpochMs, EARLIEST);
        lastEpochMs.accumulateAndGet(receivedEpochMs, LATEST);
    }

    /**
     * Records a receipt from a source, a topic, a partition or a segment.
     *
     * @param first whether it was the message's first receipt
     * @param messages the application's received messages, this one included
     */
    void receivedFrom(String source, int podIndex, long publishEpochMs, long receivedEpochMs, boolean first,
                      LongSupplier messages) {
        if (sourceGaps != null && first) {
            sourceGaps.received(source, publishEpochMs, receivedEpochMs);
        }
        if (gaps != null) {
            gaps.received(source, podIndex, receivedEpochMs);
        }
        catchUp.received(source, publishEpochMs, receivedEpochMs, messages);
    }

    /** The phase's slow messages; null without them. */
    SlowMessages slowMessages() {
        return slowMessages;
    }

    /** Records the end-to-end latency of a message's first receipt from a source. */
    void delivered(String source, int podIndex, long latencyMillis, long receivedEpochMs) {
        if (slowMessages != null) {
            slowMessages.received(source, podIndex, latencyMillis, receivedEpochMs);
        }
    }

    /** Records the first receipt of a message from a segment. */
    void receivedFromSegment(String segmentTopic, long receivedEpochMs) {
        if (segments != null) {
            segments.received(segmentTopic, receivedEpochMs);
        }
    }

    /** When the first message was received, or 0. */
    long firstEpochMs() {
        long first = firstEpochMs.get();
        return first == Long.MAX_VALUE ? 0 : first;
    }

    /** When the last message was received, or 0. */
    long lastEpochMs() {
        return lastEpochMs.get();
    }
}
