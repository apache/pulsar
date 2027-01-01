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

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * When an application that joined after the measurement started catches up: when each of its topics has delivered a
 * measured message received within the threshold of its publishing, after the application joined. An application
 * that joined at the start doesn't catch up. Of partitioned and scalable topics, each partition or segment counts.
 */
final class CatchUpTracker {
    private final int topicCount;
    private final long thresholdMillis;
    // each topic's first receipt of a message within the threshold
    private final Map<String, Long> caughtUpTopics = new ConcurrentHashMap<>();
    private final AtomicLong joinEpochMs = new AtomicLong();
    // when it caught up and its received messages then, published together
    private final AtomicReference<Result> caughtUp = new AtomicReference<>();

    private record Result(long epochMs, long messages) {
    }

    /**
     * @param topicCount how many topics there are, or 0 when it isn't known, with which nothing is tracked
     */
    CatchUpTracker(int topicCount, long thresholdMillis) {
        this.topicCount = topicCount;
        this.thresholdMillis = thresholdMillis;
    }

    /** How many topics, partitions or segments have to catch up, or 0 when it isn't known. */
    int topics() {
        return topicCount;
    }

    /** How many of them have caught up. */
    int caughtUpTopics() {
        return caughtUpTopics.size();
    }

    /** When the first of them caught up, or 0. */
    long firstCaughtUpEpochMs() {
        return caughtUpTopics.values().stream().mapToLong(Long::longValue).min().orElse(0);
    }

    /** Whether it can tell when the application has caught up. */
    boolean tracks() {
        return topicCount > 0;
    }

    void joined(long epochMs) {
        joinEpochMs.set(epochMs);
    }

    /**
     * Records a received message of the phase that this tracks.
     *
     * @param messages the application's received messages, read when it has caught up
     */
    void received(String topic, long publishEpochMs, long receivedEpochMs, LongSupplier messages) {
        if (joinEpochMs.get() == 0 || topicCount == 0 || caughtUp.get() != null
                || receivedEpochMs - publishEpochMs > thresholdMillis) {
            return;
        }
        // Another thread may have recorded a later receipt first
        Long earliest = caughtUpTopics.get(topic);
        if (earliest != null && earliest <= receivedEpochMs) {
            return;
        }
        caughtUpTopics.merge(topic, receivedEpochMs, Math::min);
        if (earliest == null && caughtUpTopics.size() >= topicCount) {
            // the last topic's receipt, which another listener may have recorded after this one
            caughtUp.compareAndSet(null, new Result(Collections.max(caughtUpTopics.values()), messages.getAsLong()));
        }
    }

    long joinEpochMs() {
        return joinEpochMs.get();
    }

    long caughtUpEpochMs() {
        Result result = caughtUp.get();
        return result != null ? result.epochMs() : 0;
    }

    long messagesWhenCaughtUp() {
        Result result = caughtUp.get();
        return result != null ? result.messages() : 0;
    }

    long thresholdMillis() {
        return thresholdMillis;
    }
}
