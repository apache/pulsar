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

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An application's messages whose end-to-end latency was at least a threshold, each with its source, a topic, a
 * partition or a segment, and the pod that received it. Only each message's first receipt counts, as in the latency
 * log. It lists the first {@link #MAX_LISTED} that are recorded and only counts the others, so that a run in which
 * most messages are slow doesn't fill the heap.
 */
final class SlowMessages {
    static final String FILE_NAME = "slow-messages.csv";
    static final int MAX_LISTED = 100_000;

    record SlowMessage(String source, int podIndex, long latencyMillis, long receivedEpochMs) {
    }

    private final int thresholdMillis;
    private final int maxListed;
    private final Queue<SlowMessage> listed = new ConcurrentLinkedQueue<>();
    private final AtomicLong messages = new AtomicLong();

    SlowMessages(int thresholdMillis) {
        this(thresholdMillis, MAX_LISTED);
    }

    SlowMessages(int thresholdMillis, int maxListed) {
        this.thresholdMillis = thresholdMillis;
        this.maxListed = maxListed;
    }

    /** A new list with the same settings. */
    SlowMessages newList() {
        return new SlowMessages(thresholdMillis, maxListed);
    }

    /** Records the first receipt of a message, if it was slow. */
    void received(String source, int podIndex, long latencyMillis, long receivedEpochMs) {
        if (latencyMillis >= thresholdMillis && messages.incrementAndGet() <= maxListed) {
            listed.add(new SlowMessage(source, podIndex, latencyMillis, receivedEpochMs));
        }
    }

    /**
     * What was recorded until now, once, so that the file and the summary's number of listed messages agree. The number
     * of all can be ahead of the list while a pod still receives, which only happens in a run that fails.
     */
    Result result() {
        List<SlowMessage> rows = List.copyOf(listed);
        return new Result(thresholdMillis, messages.get(), rows);
    }

    record Result(int thresholdMillis, long messages, List<SlowMessage> listed) {
        /** Writes a line for each listed message, about in the order in which they were received. */
        void write(Path path) throws IOException {
            try (BufferedWriter writer = Files.newBufferedWriter(path)) {
                writer.write("source,pod,latency_ms,received_epoch_ms\n");
                for (SlowMessage message : listed) {
                    writer.write(DeliveryGaps.Result.csv(message.source()) + "," + message.podIndex() + ","
                            + message.latencyMillis() + "," + message.receivedEpochMs() + "\n");
                }
            }
        }

        String toJson() {
            return String.format(Locale.ROOT, "{\"thresholdMillis\": %d, \"messages\": %d, \"listed\": %d}",
                    thresholdMillis, messages, listed.size());
        }
    }
}
