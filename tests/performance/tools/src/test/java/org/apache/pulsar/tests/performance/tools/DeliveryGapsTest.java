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
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DeliveryGapsTest {
    private Path directory;

    @BeforeMethod
    public void createDirectory() throws IOException {
        directory = Files.createTempDirectory("gaps");
    }

    @AfterMethod(alwaysRun = true)
    public void deleteDirectory() throws IOException {
        for (String name : new String[] {DeliveryGaps.GAPS_FILE_NAME, DeliveryGaps.SOURCES_FILE_NAME,
                DeliveryGaps.CRASH_FILE_NAME}) {
            Files.deleteIfExists(directory.resolve(name));
        }
        Files.delete(directory);
    }

    @Test
    public void findsTheGapsInTheOrderOfTheReceiptTimes() throws IOException {
        DeliveryGaps gaps = new DeliveryGaps(100);
        gaps.received("s0", 1, 1_000);
        gaps.received("s0", 1, 1_099);
        gaps.received("s1", 0, 1_100);
        gaps.received("s0", 2, 1_199);
        // recorded after a later one: there is no gap between 1,099 and 1,199
        gaps.received("s0", 1, 1_150);
        gaps.received("s0", 2, 1_500);
        // a gap that a later receipt, recorded first, mustn't hide
        gaps.received("s,2", 3, 2_300);
        gaps.received("s,2", 3, 2_000);
        gaps.received("s,2", 4, 2_100);
        DeliveryGaps.Result result = gaps.result();
        result.write(directory);

        assertThat(directory.resolve(DeliveryGaps.GAPS_FILE_NAME)).hasContent(
                "source,last_epoch_ms,last_pod,next_epoch_ms,next_pod,gap_ms\n"
                        + "\"s,2\",2000,3,2100,4,100\n\"s,2\",2100,4,2300,3,200\ns0,1199,2,1500,2,301\n");
        assertThat(directory.resolve(DeliveryGaps.SOURCES_FILE_NAME)).hasContent(
                "source,first_epoch_ms,last_epoch_ms,messages,gaps\n\"s,2\",2000,2300,3,2\ns0,1000,1500,5,1\n"
                        + "s1,1100,1100,1,0\n");
        assertThat(directory.resolve(DeliveryGaps.CRASH_FILE_NAME)).doesNotExist();
        assertThat(result.toJson()).isEqualTo("{\"thresholdMillis\": 100, \"sources\": 3, \"gaps\": 3,"
                + " \"longestMillis\": 301, \"longestSource\": \"s0\", \"lateReceipts\": 0}");
        assertThat(gaps.hasCrash()).isFalse();
        assertThat(result.crashJson()).isEqualTo("null");
    }

    @Test
    public void tellsWhenTheSourcesOfACrashedPodDeliverToAnotherPod() throws IOException {
        DeliveryGaps gaps = new DeliveryGaps(100);
        // each recorded in another order than received, also over the crash
        gaps.received("s0", 1, 1_060);
        gaps.crashing(0, false, () -> 1_010);
        gaps.received("s0", 1, 1_050);
        gaps.received("s0", 0, 1_010);
        gaps.received("s0", 1, 900);
        // no delivery after the crash
        gaps.received("s1", 0, 1_000);
        // of another pod before the crash
        gaps.received("s2", 0, 1_000);
        gaps.received("s2", 1, 1_005);
        gaps.received("s2", 1, 1_040);
        assertThat(gaps.hasCrash()).isFalse();
        gaps.crashed();
        assertThat(gaps.hasCrash()).isTrue();
        DeliveryGaps.Result result = gaps.result();
        assertThat(result.crashJson()).isEqualTo("{\"pod\": 0, \"epochMs\": 1010, \"reconnect\": false,"
                + " \"sources\": 2, \"resumed\": 1, \"firstResumedMillis\": 40, \"lastResumedMillis\": 40,"
                + " \"resumedOnSamePod\": 0}");
        result.write(directory);
        assertThat(directory.resolve(DeliveryGaps.CRASH_FILE_NAME)).hasContent(
                "source,crash_epoch_ms,crashed_pod,last_epoch_ms,other_pod_epoch_ms,other_pod,same_pod_epoch_ms\n"
                        + "s0,1010,0,1010,1050,1,\ns1,1010,0,1000,,,\n");
    }

    @Test
    public void keepsTheDeliveriesToTheSamePodApart() throws IOException {
        DeliveryGaps gaps = new DeliveryGaps(100);
        gaps.received("s0", 0, 1_000);
        gaps.crashing(0, true, () -> 1_010);
        // a message that the client still had, before another pod takes over
        gaps.received("s0", 0, 1_011);
        gaps.received("s0", 2, 3_010);
        gaps.crashed();
        DeliveryGaps.Result result = gaps.result();
        assertThat(result.crashJson()).contains("\"resumed\": 1", "\"firstResumedMillis\": 2000",
                "\"resumedOnSamePod\": 1");
        result.write(directory);
        assertThat(directory.resolve(DeliveryGaps.CRASH_FILE_NAME)).content().endsWith("s0,1010,0,1000,3010,2,1011\n");
    }

    @Test
    public void keepsOnlyTheLatestReceiptsOfASource() throws IOException {
        DeliveryGaps gaps = new DeliveryGaps(100);
        int messages = 10 * DeliveryGaps.BUFFER;
        // 10 ms apart and in pairs recorded the wrong way around, with a crash of pod 0 and 500 ms without a message
        // halfway, after which pod 1 goes on
        long crash = 100 + messages / 2 * 10L;
        for (int i = 0; i < messages; i++) {
            int position = i ^ 1;
            boolean after = position >= messages / 2;
            if (i == messages / 2) {
                gaps.crashing(0, false, () -> crash);
                gaps.crashed();
            }
            gaps.received("s0", after ? 1 : 0, 100 + position * 10L + (after ? 500 : 0));
        }
        // from long before, which is only too late for the gaps
        gaps.received("s0", 0, 0);
        DeliveryGaps.Result result = gaps.result();
        assertThat(result.toJson()).contains("\"gaps\": 1,", "\"longestMillis\": 510", "\"lateReceipts\": 1");
        assertThat(result.crashJson()).contains("\"sources\": 1", "\"firstResumedMillis\": 500");
        result.write(directory);
        assertThat(directory.resolve(DeliveryGaps.SOURCES_FILE_NAME)).content()
                .endsWith("s0,0," + (100 + (messages - 1) * 10L + 500) + "," + (messages + 1) + ",1\n");
    }

    @Test
    public void ordersReceiptsOfTheSameMillisecondAlikeWhenLookedAtLater() {
        DeliveryGaps gaps = new DeliveryGaps(100);
        // the older half is looked at, up to pod 2's receipt
        for (int i = 0; i < DeliveryGaps.BUFFER / 2 - 1; i++) {
            gaps.received("s0", 0, 1_000);
        }
        gaps.received("s0", 2, 1_000);
        for (int i = 0; i < DeliveryGaps.BUFFER / 2; i++) {
            gaps.received("s0", 2, 5_000);
        }
        gaps.received("s0", 1, 1_000);
        gaps.crashing(1, false, () -> 1_000);
        gaps.crashed();
        // pod 2 stays the last one of that millisecond, so pod 1 didn't have the source
        assertThat(gaps.result().crashJson()).contains("\"sources\": 0");
        assertThat(gaps.result().toJson()).contains("\"gaps\": 1", "\"lateReceipts\": 0");
    }
}
