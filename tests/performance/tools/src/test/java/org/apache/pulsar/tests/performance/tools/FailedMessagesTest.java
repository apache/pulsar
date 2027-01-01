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

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.HistogramLogReader;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.testng.annotations.Test;

public class FailedMessagesTest {
    private static final IotScenario.ProcessingFailures FAILURES =
            new IotScenario.ProcessingFailures(0.3, 0.3, null, null, null);

    private static TelemetryMessage.Decoded message(long sequence, boolean measured) {
        return new TelemetryMessage.Decoded(7, sequence, 0, measured ? TelemetryMessage.MEASUREMENT : 0);
    }

    // The first message that fails so many attempts of 5
    private static long sequence(int failedAttempts) {
        for (long sequence = 0;; sequence++) {
            int failed = 0;
            for (int attempt = 0; attempt < 5; attempt++) {
                failed += FAILURES.fails(7, sequence, attempt) ? 1 : 0;
            }
            if (failed == failedAttempts) {
                return sequence;
            }
        }
    }

    @Test
    public void recordsTheTimeUntilAFailedMessageComesAgain() throws Exception {
        Path log = Files.createTempFile("redelivery", ".hdr");
        FailedMessages messages;
        try (HdrLatencyRecorder delay = new HdrLatencyRecorder(log, PerformanceTool.MAX_LATENCY_MICROS)) {
            messages = new FailedMessages(FAILURES, delay);
            long later = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            assertThat(messages.fails(message(sequence(0), true), 0, later)).isFalse();
            // Fails twice and then succeeds. The warmup's don't count
            for (boolean measured : new boolean[] {true, false}) {
                assertThat(messages.fails(message(sequence(2), measured), 0, later)).isTrue();
                assertThat(messages.fails(message(sequence(2), measured), 1, later)).isTrue();
                assertThat(messages.fails(message(sequence(2), measured), 2, later)).isFalse();
            }
        }
        assertThat(messages.toJsonFields(0)).contains("\"failedAttempts\": 4,");
        Histogram all = new Histogram(3);
        try (HistogramLogReader reader = new HistogramLogReader(log.toFile())) {
            while (reader.hasNext()) {
                all.add((Histogram) reader.nextIntervalHistogram());
            }
        }
        assertThat(all.getTotalCount()).isEqualTo(2);
        assertThat(all.getMaxValue()).isBetween(1_000_000L, 2_010_000L);
        Files.delete(log);
    }

    @Test
    public void tellsFurtherCopiesOfADeadLetterFromRedeliveries() {
        FailedMessages messages = new FailedMessages(FAILURES, null);
        long poison = sequence(5);
        assertThat(messages.valid(0, true)).isTrue();
        assertThat(messages.valid(1, true)).isFalse();
        messages.deadLetter(message(poison, true), new MessageIdImpl(1, 1, -1));
        messages.deadLetter(message(poison, true), new MessageIdImpl(1, 1, -1));
        assertThat(messages.valid(1, true)).isTrue();
        // Another copy, received twice
        messages.deadLetter(message(poison, true), new MessageIdImpl(1, 2, -1));
        messages.deadLetter(message(poison, true), new MessageIdImpl(1, 2, -1));
        assertThat(messages.toJsonFields(1)).contains("\"deadLetters\": 1,", "\"repeatedDeadLetters\": 1,");
        assertThat(messages.valid(1, true)).isFalse();
        assertThat(messages.valid(1, false)).isTrue();
        // One that would have succeeded
        messages.deadLetter(message(sequence(2), true), new MessageIdImpl(1, 3, -1));
        assertThat(messages.valid(2, false)).isFalse();
    }
}
