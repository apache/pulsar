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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * When an application's measured messages arrived from each source, a topic, a partition or a segment: the first and
 * the last, and each gap between two of them that was at least as long as a threshold, with the pods before and after
 * it. What caused a gap, such as a restart or a split, shows by its time.
 *
 * <p>After a pod's crash, it also tells when each source that the pod had delivered again. The pod that received a
 * source's last message before the crash counts as the one that had it, which is only so with one consumer per source.
 *
 * <p>Threads can record their receipts in another order than they had them. So it keeps each source's latest receipts,
 * {@link #BUFFER} of them at most, and looks at the older half in the order of their times whenever that is full. The
 * memory doesn't grow with the messages, apart from the gaps found. A receipt that comes later than that is counted as
 * late and left out of the gaps.
 */
final class DeliveryGaps {
    static final String GAPS_FILE_NAME = "delivery-gaps.csv";
    static final String SOURCES_FILE_NAME = "source-receipts.csv";
    static final String CRASH_FILE_NAME = "pod-crash.csv";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    // The receipts that a source keeps, 8 KB
    static final int BUFFER = 1024;
    // A receipt is its time and its pod in one number, which sorts by the time
    private static final int POD_BITS = 20;

    private record Crash(int pod, long epochMs, boolean reconnect) {
    }

    private record Gap(long lastEpochMs, int lastPod, long nextEpochMs, int nextPod) {
        long millis() {
            return nextEpochMs - lastEpochMs;
        }
    }

    // A source's latest receipts and what the older ones have shown. Guarded by itself
    private static final class Source {
        private final long[] recent = new long[BUFFER];
        private int count;
        private long messages;
        private long late;
        private long first;
        // The latest of the receipts looked at, -1 before there is one
        private long previous = -1;
        private final List<Gap> gaps = new ArrayList<>();
        // With a crash of the pod that had the source, the last receipt before it and the first ones after it. -1 for
        // none
        private boolean crashSeen;
        private long beforeCrash = -1;
        private long other = -1;
        private long same = -1;

        private synchronized void add(long receipt, DeliveryGaps owner) {
            messages++;
            // Also of one that is too late for the gaps
            first = messages == 1 ? receipt : Math.min(first, receipt);
            if (previous >= 0 && time(receipt) < time(previous)) {
                late++;
                return;
            }
            recent[count++] = receipt;
            if (count == BUFFER) {
                look(BUFFER / 2, owner);
            }
        }

        private synchronized void finish(DeliveryGaps owner) {
            look(count, owner);
        }

        // Looks at the oldest receipts in the order of their times, and drops them
        private void look(int number, DeliveryGaps owner) {
            Arrays.sort(recent, 0, count);
            Crash crash = owner.currentCrash();
            for (int i = 0; i < number; i++) {
                long receipt = recent[i];
                if (previous >= 0 && time(receipt) - time(previous) >= owner.thresholdMillis) {
                    gaps.add(new Gap(time(previous), pod(previous), time(receipt), pod(receipt)));
                }
                // A receipt in the crash's millisecond counts as before it
                if (crash != null && time(receipt) > crash.epochMs()) {
                    seeCrash(crash);
                    if (beforeCrash >= 0) {
                        if (pod(receipt) == crash.pod()) {
                            same = same < 0 ? receipt : same;
                        } else {
                            other = other < 0 ? receipt : other;
                        }
                    }
                }
                // Of receipts in the same millisecond, the one that sorts last, also when it was looked at earlier
                previous = Math.max(previous, receipt);
            }
            System.arraycopy(recent, number, recent, 0, count - number);
            count -= number;
        }

        // With the last receipt before the crash looked at: whether it was the crashed pod's
        private void seeCrash(Crash crash) {
            if (!crashSeen) {
                crashSeen = true;
                beforeCrash = previous >= 0 && pod(previous) == crash.pod() ? previous : -1;
            }
        }
    }

    /** What the receipts show, once the application has finished. */
    final class Result {
        private final Map<String, Source> sorted = new TreeMap<>(sources);

        private Result() {
            sorted.values().forEach(source -> {
                source.finish(DeliveryGaps.this);
                if (crash != null) {
                    // For a source without a receipt after it
                    synchronized (source) {
                        source.seeCrash(crash);
                    }
                }
            });
        }

        private List<Map.Entry<String, Source>> crashed() {
            return sorted.entrySet().stream().filter(entry -> entry.getValue().beforeCrash >= 0).toList();
        }

        /** What the application's summary has of the gaps. */
        String toJson() {
            long longest = 0;
            String longestSource = null;
            long gaps = 0;
            long late = 0;
            for (Map.Entry<String, Source> entry : sorted.entrySet()) {
                gaps += entry.getValue().gaps.size();
                late += entry.getValue().late;
                for (Gap gap : entry.getValue().gaps) {
                    if (gap.millis() > longest) {
                        longest = gap.millis();
                        longestSource = entry.getKey();
                    }
                }
            }
            return "{\"thresholdMillis\": " + thresholdMillis + ", \"sources\": " + sorted.size() + ", \"gaps\": "
                    + gaps + ", \"longestMillis\": " + longest + ", \"longestSource\": " + json(longestSource)
                    + ", \"lateReceipts\": " + late + "}";
        }

        /** What the application's summary has of the crash; null without one. */
        String crashJson() {
            if (!hasCrash()) {
                return "null";
            }
            List<Source> crashed = crashed().stream().map(Map.Entry::getValue).toList();
            long[] other = crashed.stream().filter(source -> source.other >= 0)
                    .mapToLong(source -> time(source.other) - crash.epochMs()).sorted().toArray();
            long same = crashed.stream().filter(source -> source.same >= 0).count();
            return "{\"pod\": " + crash.pod() + ", \"epochMs\": " + crash.epochMs() + ", \"reconnect\": "
                    + crash.reconnect() + ", \"sources\": " + crashed.size() + ", \"resumed\": " + other.length
                    + ", \"firstResumedMillis\": " + (other.length > 0 ? other[0] : 0) + ", \"lastResumedMillis\": "
                    + (other.length > 0 ? other[other.length - 1] : 0) + ", \"resumedOnSamePod\": " + same + "}";
        }

        void write(Path directory) throws IOException {
            List<String> gapLines = new ArrayList<>(List.of(
                    "source,last_epoch_ms,last_pod,next_epoch_ms,next_pod,gap_ms"));
            List<String> sourceLines = new ArrayList<>(List.of("source,first_epoch_ms,last_epoch_ms,messages,gaps"));
            sorted.forEach((name, source) -> {
                source.gaps.forEach(gap -> gapLines.add(csv(name) + "," + gap.lastEpochMs() + "," + gap.lastPod()
                        + "," + gap.nextEpochMs() + "," + gap.nextPod() + "," + gap.millis()));
                sourceLines.add(csv(name) + "," + time(source.first) + "," + time(source.previous) + ","
                        + source.messages + "," + source.gaps.size());
            });
            Files.write(directory.resolve(GAPS_FILE_NAME), gapLines);
            Files.write(directory.resolve(SOURCES_FILE_NAME), sourceLines);
            if (hasCrash()) {
                List<String> crashLines = new ArrayList<>(List.of("source,crash_epoch_ms,crashed_pod,last_epoch_ms,"
                        + "other_pod_epoch_ms,other_pod,same_pod_epoch_ms"));
                crashed().forEach(entry -> {
                    Source source = entry.getValue();
                    crashLines.add(csv(entry.getKey()) + "," + crash.epochMs() + "," + crash.pod() + ","
                            + time(source.beforeCrash) + ","
                            + (source.other >= 0 ? time(source.other) + "," + pod(source.other) : ",") + ","
                            + (source.same >= 0 ? time(source.same) : ""));
                });
                Files.write(directory.resolve(CRASH_FILE_NAME), crashLines);
            }
        }

        private static String json(String text) {
            try {
                return MAPPER.writeValueAsString(text);
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        }

        private static String csv(String text) {
            return text.contains(",") || text.contains("\"") ? "\"" + text.replace("\"", "\"\"") + "\"" : text;
        }
    }

    private final int thresholdMillis;
    private final Map<String, Source> sources = new ConcurrentHashMap<>();
    private final Object crashLock = new Object();
    private volatile Crash crash;
    private volatile boolean crashDone;

    DeliveryGaps(int thresholdMillis) {
        this.thresholdMillis = thresholdMillis;
    }

    /** Records a measured message, also one that was received before. */
    void received(String source, int pod, long receivedEpochMs) {
        sources.computeIfAbsent(source, ignored -> new Source()).add(receivedEpochMs << POD_BITS | pod, this);
    }

    /**
     * Records that a pod is about to lose its connections, before it does, so that the receipts after it are looked at
     * with it. It counts only with {@link #crashed}.
     *
     * @param clock tells the time of the crash, after which a pod that is gone has received nothing
     * @return the time of the crash
     */
    long crashing(int pod, boolean reconnect, LongSupplier clock) {
        // Whoever looks at receipts without the crash does so before its time is taken, so they aren't later than it
        synchronized (crashLock) {
            crash = new Crash(pod, clock.getAsLong(), reconnect);
            return crash.epochMs();
        }
    }

    private Crash currentCrash() {
        synchronized (crashLock) {
            return crash;
        }
    }

    /** Records that the pod has lost its connections. */
    void crashed() {
        crashDone = true;
    }

    boolean hasCrash() {
        return crashDone;
    }

    private static long time(long receipt) {
        return receipt >> POD_BITS;
    }

    private static int pod(long receipt) {
        return (int) (receipt & (1 << POD_BITS) - 1);
    }

    /** Looks at the rest of the receipts, once no more come. */
    Result result() {
        return new Result();
    }
}
