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

import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * A pod that stops processing for some time, as one that hangs: its threads or listeners wait with the message that
 * they have. The client doesn't know, so it goes on taking messages from the broker until its receiver queues are full.
 * Those are the messages that the pod holds.
 */
final class PodStall {
    // Open unless the pod hangs
    private volatile CountDownLatch resumed = new CountDownLatch(0);
    private volatile long startEpochMs = Long.MAX_VALUE;
    private volatile long endEpochMs = Long.MAX_VALUE;
    private volatile boolean held;
    // Guarded by this
    private long heldMessages;
    private long longestWaitMillis;

    /** Hangs for the time, once its start has come, and goes on in any case. Fails when no message had to wait. */
    void run(long dueEpochMs, long seconds) throws InterruptedException {
        Thread.sleep(Math.max(0, dueEpochMs - System.currentTimeMillis()));
        CountDownLatch end = new CountDownLatch(1);
        try {
            startEpochMs = System.currentTimeMillis();
            resumed = end;
            Thread.sleep(TimeUnit.SECONDS.toMillis(seconds));
            if (!held) {
                throw new IllegalStateException("The pod of behaviors.podStall received no message while it hung");
            }
            endEpochMs = System.currentTimeMillis();
        } finally {
            end.countDown();
        }
    }

    /** Waits while the pod hangs, before it processes a message. */
    void await() {
        boolean interrupted = false;
        for (CountDownLatch current = resumed; current.getCount() > 0;) {
            held = true;
            try {
                current.await();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Counts a message that the pod processes for the first time, when it was published before the pod went on. */
    void processed(long publishEpochMs, long nowEpochMs) {
        if (nowEpochMs >= endEpochMs && publishEpochMs < endEpochMs) {
            synchronized (this) {
                heldMessages++;
                longestWaitMillis = Math.max(longestWaitMillis, nowEpochMs - publishEpochMs);
            }
        }
    }

    /** Whether a message has had to wait. */
    boolean held() {
        return held;
    }

    /** Whether the pod hung for the whole time and went on. */
    boolean done() {
        return endEpochMs != Long.MAX_VALUE;
    }

    synchronized String toJson() {
        return String.format(Locale.ROOT, "{\"startEpochMs\": %d, \"endEpochMs\": %d, \"heldMessages\": %d,"
                + " \"longestWaitMillis\": %d}", startEpochMs, endEpochMs, heldMessages, longestWaitMillis);
    }
}
