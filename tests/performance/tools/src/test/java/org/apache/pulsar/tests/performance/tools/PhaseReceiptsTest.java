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
import org.testng.annotations.Test;

public class PhaseReceiptsTest {
    private static final String SOURCE = "segment://public/default/telemetry/0000-7fff-1";

    @Test
    public void keepsTheEarliestAndTheLatestReceipt() {
        PhaseReceipts receipts = new PhaseReceipts(new CatchUpTracker(1, 100), null, null, null, null);
        assertThat(receipts.firstEpochMs()).isZero();
        assertThat(receipts.lastEpochMs()).isZero();

        receipts.received(2_000);
        receipts.received(1_000);
        receipts.received(3_000);
        receipts.received(2_500);

        assertThat(receipts.firstEpochMs()).isEqualTo(1_000);
        assertThat(receipts.lastEpochMs()).isEqualTo(3_000);
    }

    @Test
    public void keepsThePhasesApart() {
        CatchUpTracker[] catchUps = {new CatchUpTracker(1, 100), new CatchUpTracker(1, 100)};
        PhaseReceipts[] phases = {new PhaseReceipts(catchUps[0], null, null, null, null),
                new PhaseReceipts(catchUps[1], null, null, null, null)};
        for (PhaseReceipts phase : phases) {
            phase.joined(1_000);
        }
        // a warmup message arrives before and one after the measured message, each soon after its publishing
        long[][] receipts = {{TelemetryMessage.WARMUP, 1_010}, {TelemetryMessage.MEASUREMENT, 1_020},
                {TelemetryMessage.WARMUP, 1_030}};
        for (long[] receipt : receipts) {
            TelemetryMessage.Decoded decoded = TelemetryMessage.decode(TelemetryMessage.encode(1, 1,
                    receipt[0] == TelemetryMessage.MEASUREMENT, TelemetryMessage.HEADER_BYTES));
            PhaseReceipts phase = phases[decoded.phase()];
            phase.received(receipt[1]);
            phase.receivedFrom(SOURCE, 0, receipt[1] - 5, receipt[1], true, () -> receipt[1]);
        }

        assertThat(phases[TelemetryMessage.MEASUREMENT].firstEpochMs()).isEqualTo(1_020);
        assertThat(phases[TelemetryMessage.MEASUREMENT].lastEpochMs()).isEqualTo(1_020);
        assertThat(catchUps[TelemetryMessage.MEASUREMENT].caughtUpEpochMs()).isEqualTo(1_020);
        assertThat(catchUps[TelemetryMessage.MEASUREMENT].messagesWhenCaughtUp()).isEqualTo(1_020);
        assertThat(phases[TelemetryMessage.WARMUP].firstEpochMs()).isEqualTo(1_010);
        assertThat(phases[TelemetryMessage.WARMUP].lastEpochMs()).isEqualTo(1_030);
    }

    @Test
    public void theWarmupHasRecordsOfItsOwn() throws Exception {
        CatchUpTracker catchUp = new CatchUpTracker(1, 100);
        SourceGaps sourceGaps = new SourceGaps(1, 10);
        DeliveryGaps gaps = new DeliveryGaps(500);
        SegmentReceipts segments = new SegmentReceipts();
        SlowMessages slowMessages = new SlowMessages(10);
        PhaseReceipts[] phases = PhaseReceipts.ofPhases(catchUp, sourceGaps, gaps, segments, slowMessages, 1, 10,
                500);
        long now = System.currentTimeMillis();
        for (PhaseReceipts phase : phases) {
            phase.joined(now);
        }
        Path file = Files.createTempFile("segment-receipts", ".csv");
        try {
            for (int phase : new int[] {TelemetryMessage.WARMUP, TelemetryMessage.MEASUREMENT}) {
                boolean measured = phase == TelemetryMessage.MEASUREMENT;
                // The second one ends a time without messages, in which the warmup's second one would be
                long received = now + (measured ? 520 : 20);
                phases[phase].received(received);
                phases[phase].receivedFrom(SOURCE, 0, received - 10, received, true, () -> 7);
                phases[phase].receivedFrom(SOURCE, 0, received + 990, received + 1_000, true, () -> 8);
                phases[phase].receivedFromSegment(SOURCE, received);
                phases[phase].delivered(SOURCE, 0, 10, received);

                segments.write(file);
                assertThat(phases[TelemetryMessage.MEASUREMENT].firstEpochMs()).isEqualTo(measured ? now + 520 : 0);
                assertThat(catchUp.caughtUpEpochMs() > 0).isEqualTo(measured);
                assertThat(slowMessages.result().toJson()).contains("\"messages\": " + (measured ? 1 : 0));
                assertThat(sourceGaps.recoveredEpochMs(now) > 0).isEqualTo(measured);
                assertThat(Files.readAllLines(file)).hasSize(measured ? 2 : 1);
            }
        } finally {
            Files.deleteIfExists(file);
        }
        assertThat(gaps.result().toJson()).contains("\"gaps\": 1", "\"longestMillis\": 1000");
    }

    @Test
    public void recordsTheSlowMessagesOfEachPhaseInAListOfItsOwn() {
        SlowMessages measured = new SlowMessages(10);
        PhaseReceipts[] phases = PhaseReceipts.ofPhases(new CatchUpTracker(1, 100), null, null, null, measured, 1, 10,
                null);
        SlowMessages warmup = phases[TelemetryMessage.WARMUP].slowMessages();
        phases[TelemetryMessage.WARMUP].delivered(SOURCE, 2, 10, 1_000);
        assertThat(warmup.result().listed()).containsExactly(new SlowMessages.SlowMessage(SOURCE, 2, 10, 1_000));
        assertThat(measured.result().listed()).isEmpty();

        phases[TelemetryMessage.MEASUREMENT].delivered(SOURCE, 3, 20, 2_000);
        assertThat(measured.result().listed()).containsExactly(new SlowMessages.SlowMessage(SOURCE, 3, 20, 2_000));
        assertThat(warmup.result().listed()).hasSize(1);
    }

    @Test
    public void countsOnlyFirstReceiptsForTheRecoveryOfASource() {
        SourceGaps sourceGaps = new SourceGaps(1, 10);
        PhaseReceipts receipts = new PhaseReceipts(new CatchUpTracker(1, 100), sourceGaps, null, null, null);
        long now = System.currentTimeMillis();
        receipts.receivedFrom(SOURCE, 0, now + 10, now + 20, false, () -> 7);
        assertThat(sourceGaps.recoveredEpochMs(now)).isZero();
        receipts.receivedFrom(SOURCE, 0, now + 10, now + 30, true, () -> 7);
        assertThat(sourceGaps.recoveredEpochMs(now)).isEqualTo(now + 30);
    }

    @Test
    public void passesReceiptsToTheTrackersOfItsPhase() throws Exception {
        CatchUpTracker catchUp = new CatchUpTracker(1, 100);
        SourceGaps sourceGaps = new SourceGaps(1, 10);
        DeliveryGaps gaps = new DeliveryGaps(500);
        SegmentReceipts segments = new SegmentReceipts();
        PhaseReceipts receipts = new PhaseReceipts(catchUp, sourceGaps, gaps, segments, null);
        long now = System.currentTimeMillis();
        receipts.joined(now);

        receipts.receivedFrom(SOURCE, 0, now + 10, now + 20, true, () -> 7);
        receipts.receivedFromSegment(SOURCE, now + 20);
        // delivered again: an interruption of the source ends with it, but no new message arrived
        receipts.receivedFrom(SOURCE, 0, now + 10, now + 1_020, false, () -> 7);

        assertThat(catchUp.caughtUpEpochMs()).isEqualTo(now + 20);
        assertThat(catchUp.messagesWhenCaughtUp()).isEqualTo(7);
        assertThat(sourceGaps.recoveredEpochMs(now)).isEqualTo(now + 20);
        assertThat(sourceGaps.recoveredEpochMs(now + 15)).isZero();
        assertThat(gaps.result().toJson()).contains("\"gaps\": 1", "\"longestMillis\": 1000");
        Path file = Files.createTempFile("segment-receipts", ".csv");
        try {
            segments.write(file);
            assertThat(Files.readAllLines(file)).hasSize(2);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @Test
    public void worksWithoutTheOptionalTrackers() {
        PhaseReceipts receipts = new PhaseReceipts(new CatchUpTracker(0, 100), null, null, null, null);

        receipts.receivedFrom(SOURCE, 0, 1, 2, true, () -> 1);
        receipts.receivedFromSegment(SOURCE, 2);
    }
}
