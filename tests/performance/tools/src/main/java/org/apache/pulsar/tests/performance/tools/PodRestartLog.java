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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * An application's restarted pods: when each was closed, and how long closing it and opening it again took. The times
 * are those of the client's calls. They don't say when the other pods took over, or when the pod received again.
 */
final class PodRestartLog {
    static final String FILE_NAME = "pod-restarts.csv";

    private record Restart(long scheduledEpochMs, long startEpochMs, int podIndex, long closeMillis, long openMillis) {
    }

    private final int scheduled;
    // Guarded by itself
    private final List<Restart> restarts = new ArrayList<>();

    /**
     * @param scheduled how many pods the scenario's schedule restarts; 0 without one
     */
    PodRestartLog(int scheduled) {
        this.scheduled = scheduled;
    }

    /** Fails when a scheduled restart would begin too late to count as the one of its round. */
    static void requireInTime(int podIndex, long scheduledEpochMs, long endEpochMs, long nowEpochMs) {
        if (nowEpochMs >= endEpochMs) {
            throw new IllegalStateException(String.format(Locale.ROOT, "Too late to restart pod %d: its restart was due"
                    + " %.1f s ago, and had to begin within %.1f s", podIndex, (nowEpochMs - scheduledEpochMs) / 1000.0,
                    (endEpochMs - scheduledEpochMs) / 1000.0));
        }
    }

    /**
     * Records a pod that is open again.
     *
     * @param scheduledEpochMs when its round was due, which its pods restart in one after the other; the start without
     *                         a schedule
     */
    void restarted(long scheduledEpochMs, long startEpochMs, int podIndex, long closeNanos, long openNanos) {
        synchronized (restarts) {
            restarts.add(new Restart(scheduledEpochMs, startEpochMs, podIndex,
                    TimeUnit.NANOSECONDS.toMillis(closeNanos), TimeUnit.NANOSECONDS.toMillis(openNanos)));
        }
    }

    /** Whether every scheduled restart is done. */
    boolean complete() {
        synchronized (restarts) {
            return restarts.size() >= scheduled;
        }
    }

    String toJson() {
        synchronized (restarts) {
            return "{\"restarted\": " + restarts.size() + ", \"scheduled\": " + scheduled
                    + ", \"maxLateMillis\": " + restarts.stream()
                    .mapToLong(restart -> restart.startEpochMs() - restart.scheduledEpochMs()).max().orElse(0)
                    + ", \"maxCloseMillis\": " + restarts.stream().mapToLong(Restart::closeMillis).max().orElse(0)
                    + ", \"maxOpenMillis\": " + restarts.stream().mapToLong(Restart::openMillis).max().orElse(0) + "}";
        }
    }

    /** Writes a line for each restarted pod, or no file without any. */
    void write(Path path) throws IOException {
        List<String> lines = new ArrayList<>(List.of("scheduled_epoch_ms,start_epoch_ms,pod,close_ms,open_ms"));
        synchronized (restarts) {
            if (restarts.isEmpty()) {
                return;
            }
            restarts.forEach(restart -> lines.add(restart.scheduledEpochMs() + "," + restart.startEpochMs() + ","
                    + restart.podIndex() + "," + restart.closeMillis() + "," + restart.openMillis()));
        }
        Files.write(path, lines);
    }
}
