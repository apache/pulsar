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
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/**
 * Files in the coordination directory with which the launcher tells the applications that a broker's process has ended,
 * and each application tells that it receives from every partition or segment again.
 */
public final class BrokerRestartMarkers {
    private BrokerRestartMarkers() {
    }

    /** Marks the end of a broker's process. The restarts count from 0. */
    public static void markStopped(Path directory, String runId, int restart, long epochMs) throws IOException {
        write(directory.resolve("broker-stopped-" + runId + "-" + restart), epochMs);
    }

    /** When the broker's process ended, or 0 when it hasn't. */
    static long stoppedEpochMs(Path directory, String runId, int restart) throws IOException {
        return read(directory.resolve("broker-stopped-" + runId + "-" + restart));
    }

    /** Marks that the application has received a message published after the stop from every source. */
    public static void markRecovered(Path directory, String runId, int restart, int application, long epochMs)
            throws IOException {
        write(recovered(directory, runId, restart, application), epochMs);
    }

    /** When the application had received from every source again, or 0 when it hasn't. */
    public static long recoveredEpochMs(Path directory, String runId, int restart, int application)
            throws IOException {
        return read(recovered(directory, runId, restart, application));
    }

    private static Path recovered(Path directory, String runId, int restart, int application) {
        return directory.resolve("broker-restart-recovered-" + runId + "-" + restart + "-" + application);
    }

    private static void write(Path marker, long epochMs) throws IOException {
        Files.createDirectories(marker.getParent());
        Path temporary = marker.resolveSibling(marker.getFileName() + ".tmp");
        Files.writeString(temporary, Long.toString(epochMs));
        Files.move(temporary, marker, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private static long read(Path marker) throws IOException {
        try {
            return Long.parseLong(Files.readString(marker).trim());
        } catch (NoSuchFileException e) {
            return 0;
        }
    }
}
