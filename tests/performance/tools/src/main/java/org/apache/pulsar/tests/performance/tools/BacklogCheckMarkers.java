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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Lets the launcher check the subscriptions' backlog while the applications' consumers are still open, with
 * {@code applications.acknowledgmentBatch}: the applications tell that they have committed every message, and close
 * their pods when the launcher tells that the subscriptions have no backlog. Both are files in the coordination
 * directory.
 */
public final class BacklogCheckMarkers {
    /** How much longer than the launcher's check the applications wait for it. */
    public static final long MARGIN_SECONDS = 30;
    private static final long POLL_INTERVAL_MILLIS = 20;

    private BacklogCheckMarkers() {
    }

    /**
     * Has the launcher check the backlog, and waits for it. Returns false, without a check, when the applications
     * haven't committed every message within the workload's timeout: the run then fails, also when their last commit
     * completes before their pods close.
     */
    static boolean check(boolean everyMessageCommitted, Path directory, String runId, long timeoutSeconds)
            throws IOException, InterruptedException, TimeoutException {
        if (!everyMessageCommitted) {
            System.out.println("The applications hadn't committed every message at the workload's timeout, so the"
                    + " subscriptions' backlog isn't checked and the run fails");
            return false;
        }
        markCommitted(directory, runId);
        awaitDrained(directory, runId, System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds));
        return true;
    }

    static void markCommitted(Path directory, String runId) throws IOException {
        mark(committed(directory, runId));
    }

    /** Waits until every application has committed every message. */
    public static void awaitCommitted(Path directory, String runId, long deadlineNanos)
            throws InterruptedException, TimeoutException {
        await(committed(directory, runId), deadlineNanos, "the applications to commit every message");
    }

    public static void markDrained(Path directory, String runId) throws IOException {
        mark(drained(directory, runId));
    }

    /** Waits until the launcher has seen every subscription without a backlog. */
    static void awaitDrained(Path directory, String runId, long deadlineNanos)
            throws InterruptedException, TimeoutException {
        await(drained(directory, runId), deadlineNanos, "the launcher to see the subscriptions without a backlog");
    }

    private static void mark(Path marker) throws IOException {
        Files.createDirectories(marker.getParent());
        Files.writeString(marker, "complete\n");
    }

    private static void await(Path marker, long deadlineNanos, String what)
            throws InterruptedException, TimeoutException {
        while (!Files.exists(marker)) {
            if (deadlineNanos - System.nanoTime() <= 0) {
                throw new TimeoutException("Timed out waiting for " + what);
            }
            Thread.sleep(POLL_INTERVAL_MILLIS);
        }
    }

    private static Path committed(Path directory, String runId) {
        return directory.resolve("committed-" + runId);
    }

    private static Path drained(Path directory, String runId) {
        return directory.resolve("drained-" + runId);
    }
}
