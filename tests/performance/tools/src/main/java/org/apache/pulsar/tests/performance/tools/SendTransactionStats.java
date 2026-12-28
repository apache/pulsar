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
import org.HdrHistogram.Histogram;

/**
 * What the gateways sent with {@code gateways.producer.transactions}. The counts of attempts include the warmup's, as
 * the brokers' counters do; the latencies are those of the measured groups that were committed, without the aborted
 * attempts.
 */
final class SendTransactionStats {
    private final IotScenario.SendTransactions settings;
    private final AtomicLong committed = new AtomicLong();
    private final AtomicLong aborted = new AtomicLong();
    private final AtomicLong sentMessages = new AtomicLong();
    private final AtomicLong segments = new AtomicLong();
    private final Histogram createMicros = LatencyHistograms.create();
    private final Histogram commitMicros = LatencyHistograms.create();
    private final Histogram groupMicros = LatencyHistograms.create();
    private final Histogram scheduledMicros = LatencyHistograms.create();

    SendTransactionStats(IotScenario.SendTransactions settings) {
        this.settings = settings;
    }

    /** Counts an attempt that ended, with the number of segments that its messages went to. */
    void ended(boolean abortedAttempt, int attemptSegments) {
        (abortedAttempt ? aborted : committed).incrementAndGet();
        sentMessages.addAndGet(settings.messages());
        segments.addAndGet(attemptSegments);
    }

    /**
     * Records the times of a measured group.
     *
     * @param createNanos how long creating the transaction took; ignored without transactions
     * @param commitNanos how long the commit took, after the last message was stored; ignored without transactions
     * @param groupNanos from the start of the creation to the end of the commit; without transactions, from the first
     *                   message's send until the last one was stored
     */
    void measured(long createNanos, long commitNanos, long groupNanos) {
        if (settings.transactional()) {
            LatencyHistograms.recordNanos(createMicros, createNanos);
            LatencyHistograms.recordNanos(commitMicros, commitNanos);
        }
        LatencyHistograms.recordNanos(groupMicros, groupNanos);
    }

    /** Records the time from when a measured group was due until it ended, which only a rate gives. */
    void measuredFromSchedule(long nanos) {
        LatencyHistograms.recordNanos(scheduledMicros, nanos);
    }

    /** The numbers for the gateways' summary, as a JSON object. */
    String toJson() {
        return "{\n"
                + "    \"mode\": \"" + settings.mode() + "\",\n"
                + "    \"committed\": " + committed.get() + ",\n"
                + "    \"aborted\": " + aborted.get() + ",\n"
                + "    \"sentMessages\": " + sentMessages.get() + ",\n"
                + "    \"segments\": " + segments.get() + ",\n"
                + "    \"measured\": " + groupMicros.getTotalCount() + ",\n"
                + "    \"createMillis\": " + LatencyHistograms.toJson(createMicros) + ",\n"
                + "    \"commitMillis\": " + LatencyHistograms.toJson(commitMicros) + ",\n"
                + "    \"groupMillis\": " + LatencyHistograms.toJson(groupMicros) + ",\n"
                + "    \"scheduledMillis\": " + LatencyHistograms.toJson(scheduledMicros) + "\n  }";
    }
}
