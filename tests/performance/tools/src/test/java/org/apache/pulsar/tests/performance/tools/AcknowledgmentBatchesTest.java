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
import static org.assertj.core.api.Assertions.within;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class AcknowledgmentBatchesTest {
    private static AcknowledgmentBatches batches(String mode, int messages) {
        return new AcknowledgmentBatches(new IotScenario.AcknowledgmentBatch(mode, messages, null, null, null));
    }

    private static JsonNode json(AcknowledgmentBatches batches) throws Exception {
        return new ObjectMapper().readTree(batches.toJson());
    }

    @Test
    public void countsTheWarmupOnlyInTheCommittedMessages() throws Exception {
        AcknowledgmentBatches batches = batches("transaction", 2);
        long millis = TimeUnit.MILLISECONDS.toNanos(1);
        batches.committed(new long[] {0, 0}, false, 500 * millis, 500 * millis, 100);
        batches.committed(new long[] {1_000, 1_010}, true, 3 * millis, 7 * millis, 1_020);
        batches.committed(new long[] {2_000}, true, 3 * millis, 7 * millis, 2_020);

        assertThat(batches.committedMessages()).isEqualTo(5);
        JsonNode json = json(batches);
        assertThat(json.path("committedMessages").asLong()).isEqualTo(5);
        assertThat(json.path("measuredMessages").asLong()).isEqualTo(3);
        assertThat(json.path("measuredBatches").asLong()).isEqualTo(2);
        assertThat(json.path("measuredPartialBatches").asLong()).isEqualTo(1);
        assertThat(json.path("lastMeasuredCommitEpochMs").asLong()).isEqualTo(2_020);
        assertThat(json.at("/batchMessages/min").asLong()).isEqualTo(1);
        assertThat(json.at("/batchMessages/max").asLong()).isEqualTo(2);
        assertThat(json.at("/createMillis/p50").asDouble()).isCloseTo(3, within(0.1));
        assertThat(json.at("/commitMillis/p99").asDouble()).isCloseTo(7, within(0.1));
        assertThat(json.at("/publishToCommitMillis/max").asDouble()).isCloseTo(20, within(0.1));
    }

    @Test
    public void tellsWhetherTheLastCommitWasInTime() {
        AcknowledgmentBatches batches = batches("plain", 2);
        batches.committed(new long[] {0, 0}, true, 0, 0, 100);
        long afterTheFirst = System.nanoTime();
        assertThat(batches.committedBy(2, afterTheFirst)).isTrue();
        assertThat(batches.committedBy(3, afterTheFirst)).isFalse();

        while (System.nanoTime() == afterTheFirst) {
            Thread.onSpinWait();
        }
        batches.committed(new long[] {0}, true, 0, 0, 100);
        // However late this is asked, only the time of the commit counts
        assertThat(batches.committedBy(3, afterTheFirst)).isFalse();
        assertThat(batches.committedBy(3, System.nanoTime())).isTrue();
    }

    @Test
    public void hasNoTransactionLatenciesWithoutTransactions() throws Exception {
        AcknowledgmentBatches batches = batches("plain", 1);
        batches.committed(new long[] {1_000}, true, 0, 0, 1_005);

        JsonNode json = json(batches);
        assertThat(json.path("createMillis").isNull()).isTrue();
        assertThat(json.path("commitMillis").isNull()).isTrue();
        assertThat(json.path("measuredPartialBatches").asLong()).isZero();
        assertThat(json.at("/publishToCommitMillis/p50").asDouble()).isCloseTo(5, within(0.1));
    }

    @Test
    public void writesValidJsonWithoutBatches() throws Exception {
        AcknowledgmentBatches batches = batches("transaction", 10);
        batches.failed();

        JsonNode json = json(batches);
        assertThat(json.path("failedCommits").asLong()).isEqualTo(1);
        assertThat(json.at("/batchMessages/min").asLong()).isZero();
        assertThat(json.path("publishToCommitMillis").isNull()).isTrue();
    }
}
