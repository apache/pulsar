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

package org.apache.bookkeeper.mledger;

import static org.assertj.core.api.Assertions.assertThat;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.testng.annotations.Test;

public class PublishTraceRecordingTest {
    @Test
    public void receiptThresholdIsInclusive() {
        assertThat(receiptWithOneMillisecondThreshold(999_999)).isNull();
        assertThat(receiptWithOneMillisecondThreshold(1_000_000)).isNotNull();
        assertThat(receiptWithOneMillisecondThreshold(1_000_001)).isNotNull();
    }

    private static String receiptWithOneMillisecondThreshold(long durationNs) {
        var trace = new PublishTrace(1);
        long finish = trace.getTraceStart() + durationNs;
        return trace.receipt("topic", finish - 1, finish);
    }

    @Test
    public void capAttemptsAndRetainFirstCompletion() throws Exception {
        var trace = new PublishTrace(0);
        for (int attempt = 1; attempt <= 5; attempt++) {
            assertThat(trace.beginWrite(0, 0, true)).isEqualTo(attempt);
            trace.completeWrite(attempt, 0, attempt == 2 ? "superseded" : "timeout");
            trace.completeWrite(attempt, System.nanoTime(), "ok");
        }
        long now = System.nanoTime();
        var event = ObjectMapperFactory.getMapper().reader().readTree(trace.receipt("topic", now, now));
        assertThat(event.get("omitted_attempts").asInt()).isEqualTo(2);
        var writes = event.get("spans").findParents("result");
        assertThat(writes).extracting(span -> span.get("attempt").asInt()).containsExactly(1, 2, 3);
        assertThat(writes).extracting(span -> span.get("result").asText())
                .containsExactly("timeout", "superseded", "timeout");
        assertThat(writes.get(0).get("end_ns").asLong()).isZero();
        assertThat(writes.get(1).has("end_ns")).isFalse();
        var payload = event.get("spans").get(0);
        assertThat(payload.get("stage").asText()).isEqualTo("ml_add_entry_payload_interceptor");
        assertThat(payload.get("start_ns").asLong()).isZero();
        assertThat(payload.get("end_ns").asLong()).isZero();
    }
}
