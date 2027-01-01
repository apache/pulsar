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
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SourceGapsTest {
    private long start;

    // Not when TestNG creates the class: other tests can run for longer than the 20 s until the stops here, whose times
    // would then be before the ones that SourceGaps counts from
    @BeforeMethod
    public void setStart() {
        start = System.currentTimeMillis();
    }

    @Test
    public void writesTheGapsInTheOrderOfTheReceipts() throws Exception {
        SourceGaps gaps = new SourceGaps(1, 10);
        gaps.received("p0", start, start + 100);
        gaps.received("p0", start, start + 150);
        gaps.received("p0", start, start + 400);
        // recorded late by another thread
        gaps.received("p0", start, start + 300);
        gaps.received("p0", start, start + 300);
        gaps.received("p0", start, start + 5_000);
        Path file = Files.createTempFile("gaps", ".csv");
        gaps.write(file);
        assertThat(file).hasContent("topic,firstEpochMs,gapsMillis\np0," + (start + 100) + ",50 150 100 4600\n");
        Files.delete(file);
    }

    @Test
    public void recoversWithAMessagePublishedAfterTheStopFromEverySource() {
        SourceGaps gaps = new SourceGaps(2, 10);
        gaps.received("p0", start, start + 100);
        long stopped = start + 20_000;
        gaps.received("p0", stopped + 100, stopped + 200);
        assertThat(gaps.recoveredEpochMs(stopped)).isZero();
        // published before it
        gaps.received("p1", stopped - 100, stopped + 300);
        assertThat(gaps.recoveredEpochMs(stopped)).isZero();
        gaps.received("p1", stopped + 500, stopped + 5_020);
        // recorded late by another thread, before anybody asks
        gaps.received("p1", stopped + 400, stopped + 5_000);
        gaps.received("p0", stopped + 6_000, stopped + 6_100);
        assertThat(gaps.recoveredEpochMs(stopped)).isEqualTo(stopped + 5_000);
        // the next broker
        assertThat(gaps.recoveredEpochMs(stopped + 10_000)).isZero();
    }

    @Test
    public void recoversWithAReceiptBeforeOneThatIsRecordedMuchLater() {
        SourceGaps gaps = new SourceGaps(1, 10);
        long stopped = start + 20_000;
        gaps.received("p0", stopped + 100, stopped + 200);
        // by a thread that was held up since before the stop
        gaps.received("p0", stopped - 5_100, stopped - 5_000);
        assertThat(gaps.recoveredEpochMs(stopped)).isEqualTo(stopped + 200);
    }

    @Test
    public void growsWithASourceThatHasMoreThanItsShare() throws Exception {
        SourceGaps gaps = new SourceGaps(2, 10);
        for (int i = 1; i <= 100; i++) {
            gaps.received("p0", start, start + i);
        }
        Path file = Files.createTempFile("gaps", ".csv");
        gaps.write(file);
        assertThat(Files.readString(file).trim().split(" ")).hasSize(99);
        Files.delete(file);
    }
}
