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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/** Keeps a receiving thread at a number of messages per second at most. It belongs to one thread. */
final class ReceivePace {
    // The thread sleeps when it is this far ahead, rather than before every message
    private static final long STEP_NANOS = TimeUnit.MILLISECONDS.toNanos(5);

    private static final long CLOSING_CHECK_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

    private final double nanosPerMessage;
    private long nextNanos;

    ReceivePace(double messagesPerSecond, long nowNanos) {
        nanosPerMessage = TimeUnit.SECONDS.toNanos(1) / messagesPerSecond;
        nextNanos = nowNanos;
    }

    /** The pace of a thread of the application, or null when it has none. */
    static ReceivePace of(IotScenario scenario, int applicationIndex) {
        Integer rate = scenario.applications().lateReceiveRate();
        // A pod has a consumer for all its partitioned topics, which one thread receives from
        int threads = scenario.scalable()
                ? scenario.scalableConsumersPerPod() * scenario.applications().receiveThreads() : 1;
        return rate == null || scenario.joinSeconds(applicationIndex) == 0 ? null : new ReceivePace(
                (double) rate / scenario.podsPerApplication() / threads, System.nanoTime());
    }

    /** Waits until the thread may receive its next message, or the pod closes or has crashed. */
    void await(BooleanSupplier ending) {
        long now = System.nanoTime();
        long until = now + nextWaitNanos(now);
        for (long wait = until - now; wait > 0 && !ending.getAsBoolean(); wait = until - System.nanoTime()) {
            LockSupport.parkNanos(Math.min(wait, CLOSING_CHECK_NANOS));
        }
    }

    /** Counts a message, and returns how long to wait before it. Time without messages isn't made up for later. */
    long nextWaitNanos(long nowNanos) {
        long ahead = nextNanos - nowNanos;
        if (ahead < 0) {
            nextNanos = nowNanos;
        }
        nextNanos += (long) nanosPerMessage;
        return ahead > STEP_NANOS ? ahead : 0;
    }
}
