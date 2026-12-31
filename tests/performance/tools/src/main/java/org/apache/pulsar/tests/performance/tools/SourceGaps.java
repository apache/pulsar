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
import java.util.Arrays;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * When an application received from each source, a partition or segment, while brokers restart. Only each message's
 * first receipt counts, so redeliveries don't hide that no new message arrives. It keeps every receipt, 8 bytes each,
 * since several threads record them out of order and the restarts' times are only known later.
 *
 * <p>It also tells when every source has delivered a message published after a broker's process ended. A batch has its
 * first message's publish time, and a message that is sent again its original one, so it may see that too late, but not
 * too early.
 */
final class SourceGaps {
    static final String FILE_NAME = "source-gaps.csv";
    // How much later than others a thread usually records its receipt at most
    private static final int LATE_MILLIS = 1_000;

    // Guarded by itself. The times are in milliseconds after the base
    private static final class Source {
        private int[] received;
        private int[] published;
        private int size;

        private Source(int capacity) {
            received = new int[capacity];
            published = new int[capacity];
        }

        private void add(int receivedMillis, int publishedMillis) {
            if (size == received.length) {
                received = Arrays.copyOf(received, size * 2);
                published = Arrays.copyOf(published, size * 2);
            }
            received[size] = receivedMillis;
            published[size++] = publishedMillis;
        }

        // The earliest receipt of a message published after the time, or -1
        private int firstPublishedAfter(int millis) {
            int first = firstPublishedAfter(millis, millis - LATE_MILLIS);
            // A receipt that was recorded later still can hide those before it
            return first >= 0 ? first : firstPublishedAfter(millis, Integer.MIN_VALUE);
        }

        // Looks back until a receipt before the oldest one
        private int firstPublishedAfter(int millis, int oldest) {
            int first = -1;
            for (int i = size - 1; i >= 0 && received[i] >= oldest; i--) {
                if (published[i] > millis && (first < 0 || received[i] < first)) {
                    first = received[i];
                }
            }
            return first;
        }
    }

    private final int sourceCount;
    private final long baseEpochMs = System.currentTimeMillis();
    private final Map<String, Source> sources = new ConcurrentHashMap<>();
    // The sources' names are only known with their first messages
    private final Queue<Source> unused = new ConcurrentLinkedQueue<>();
    private final int capacity;

    /**
     * Allocates everything before the first message, so that no garbage collection for it looks like an interruption.
     *
     * @param messages the measured messages of all the sources. Each has room for a quarter more than its share, and
     *                 grows beyond
     */
    SourceGaps(int sourceCount, long messages) {
        this.sourceCount = sourceCount;
        capacity = Math.toIntExact(messages / sourceCount * 5 / 4 + 16);
        for (int i = 0; i < sourceCount; i++) {
            unused.add(new Source(capacity));
        }
    }

    /** Records the first receipt of a measured message. */
    void received(String topic, long publishEpochMs, long receivedEpochMs) {
        Source source = sources.computeIfAbsent(topic, ignored -> {
            Source next = unused.poll();
            return next != null ? next : new Source(capacity);
        });
        synchronized (source) {
            source.add((int) (receivedEpochMs - baseEpochMs), (int) (publishEpochMs - baseEpochMs));
        }
    }

    /**
     * When the last source delivered its first message published after the broker's process ended, or 0 while one
     * hasn't.
     */
    long recoveredEpochMs(long stoppedEpochMs) {
        if (sources.size() < sourceCount) {
            return 0;
        }
        int latest = 0;
        for (Source source : sources.values()) {
            synchronized (source) {
                int first = source.firstPublishedAfter((int) (stoppedEpochMs - baseEpochMs));
                if (first < 0) {
                    return 0;
                }
                latest = Math.max(latest, first);
            }
        }
        return baseEpochMs + latest;
    }

    /** Writes a line for each source: its first receipt, and the milliseconds from each to the next, but for zeros. */
    void write(Path path) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(path)) {
            writer.write("topic,firstEpochMs,gapsMillis\n");
            for (Map.Entry<String, Source> entry : new TreeMap<>(sources).entrySet()) {
                int[] received;
                synchronized (entry.getValue()) {
                    received = Arrays.copyOf(entry.getValue().received, entry.getValue().size);
                }
                Arrays.sort(received);
                writer.write(DeliveryGaps.Result.csv(entry.getKey()) + "," + (baseEpochMs + received[0]) + ",");
                String separator = "";
                for (int i = 1; i < received.length; i++) {
                    if (received[i] > received[i - 1]) {
                        writer.write(separator + (received[i] - received[i - 1]));
                        separator = " ";
                    }
                }
                writer.write("\n");
            }
        }
    }
}
