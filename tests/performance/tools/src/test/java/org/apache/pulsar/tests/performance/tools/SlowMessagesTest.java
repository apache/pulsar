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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SlowMessagesTest {
    private static final String SEGMENT = "segment://public/default/iot-0/0000-7fff-1";
    private static final String HEADER = "source,pod,latency_ms,received_epoch_ms";

    @Test
    public void listsTheMessagesFromTheThresholdOn() throws Exception {
        SlowMessages messages = new SlowMessages(100);
        messages.received(SEGMENT, 0, 99, 1_000);
        messages.received(SEGMENT, 1, 100, 2_000);
        messages.received("persistent://public/default/iot,1-partition-0", 2, 2_500, 3_000);

        assertThat(lines(messages)).containsExactly(HEADER, SEGMENT + ",1,100,2000",
                "\"persistent://public/default/iot,1-partition-0\",2,2500,3000");
        assertThat(messages.result().toJson()).isEqualTo("{\"thresholdMillis\": 100, \"messages\": 2, \"listed\": 2}");
    }

    @Test
    public void writesOnlyTheHeaderWithoutSlowMessages() throws Exception {
        SlowMessages messages = new SlowMessages(100);
        messages.received(SEGMENT, 0, 5, 1_000);
        assertThat(lines(messages)).containsExactly(HEADER);
        assertThat(messages.result().toJson()).contains("\"messages\": 0, \"listed\": 0");
    }

    @Test
    public void countsTheMessagesBeyondTheLimit() throws Exception {
        SlowMessages messages = new SlowMessages(100, 2);
        for (int i = 0; i < 5; i++) {
            messages.received(SEGMENT, 0, 100 + i, 1_000 + i);
        }
        assertThat(lines(messages)).containsExactly(HEADER, SEGMENT + ",0,100,1000", SEGMENT + ",0,101,1001");
        assertThat(messages.result().toJson()).contains("\"messages\": 5, \"listed\": 2");

        SlowMessages next = messages.newList();
        assertThat(next.result().toJson()).contains("\"thresholdMillis\": 100, \"messages\": 0, \"listed\": 0");
        next.received(SEGMENT, 0, 99, 1_000);
        for (int i = 0; i < 3; i++) {
            next.received(SEGMENT, 0, 100, 1_000);
        }
        assertThat(next.result().toJson()).contains("\"messages\": 3, \"listed\": 2");
    }

    @DataProvider
    public static Object[][] limits() {
        return new Object[][] {{1_000}, {8_000}};
    }

    @Test(dataProvider = "limits", timeOut = 60_000)
    public void listsEachMessageOnceWithSeveralThreads(int maxListed) throws Exception {
        SlowMessages messages = new SlowMessages(1, maxListed);
        CyclicBarrier start = new CyclicBarrier(4);
        List<Future<?>> recording = new ArrayList<>();
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try {
            for (int pod = 0; pod < 4; pod++) {
                int podIndex = pod;
                recording.add(threads.submit(() -> {
                    start.await();
                    for (int i = 0; i < 2_000; i++) {
                        messages.received(SEGMENT, podIndex, 1, i);
                    }
                    return null;
                }));
            }
            for (Future<?> future : recording) {
                future.get();
            }
        } finally {
            threads.shutdownNow();
        }
        SlowMessages.Result result = messages.result();
        assertThat(result.messages()).isEqualTo(8_000);
        Set<SlowMessages.SlowMessage> recorded = new HashSet<>();
        for (int pod = 0; pod < 4; pod++) {
            for (int i = 0; i < 2_000; i++) {
                recorded.add(new SlowMessages.SlowMessage(SEGMENT, pod, 1, i));
            }
        }
        // As many different ones as there is room for: all of them in the second case
        assertThat(result.listed()).hasSize(maxListed).doesNotHaveDuplicates();
        assertThat(recorded.containsAll(result.listed())).isTrue();
    }

    @Test
    public void keepsAResultAsItWas() {
        SlowMessages messages = new SlowMessages(100);
        messages.received(SEGMENT, 0, 100, 1_000);
        SlowMessages.Result result = messages.result();
        messages.received(SEGMENT, 0, 100, 2_000);
        assertThat(result.listed()).hasSize(1);
        assertThat(result.toJson()).contains("\"messages\": 1, \"listed\": 1");
    }

    private static List<String> lines(SlowMessages messages) throws Exception {
        Path file = Files.createTempFile("slow-messages", ".csv");
        try {
            messages.result().write(file);
            return Files.readAllLines(file);
        } finally {
            Files.delete(file);
        }
    }
}
