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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.pulsar.client.api.MessageId;

/**
 * What an application's failed messages did with {@code behaviors.processingFailures}: the failed attempts, the time
 * from each of them until the message came again, and the messages that reached the dead letter topic, which the
 * application also consumes. Those that weren't to fail at every attempt are unexpected there.
 */
final class FailedMessages {
    private record Key(long deviceId, long sequence) {
    }

    private final IotScenario.ProcessingFailures failures;
    private final HdrLatencyRecorder redeliveryDelay;
    private final AtomicLong attempts = new AtomicLong();
    private final AtomicLong unexpectedDeadLetters = new AtomicLong();
    // The client can dead-letter a message again when a reconnection loses the acknowledgment of its first
    // dead-lettering
    private final AtomicLong repeatedDeadLetters = new AtomicLong();
    private final Map<Key, Set<MessageId>> deadLetters = new ConcurrentHashMap<>();
    // When the messages that wait for a redelivery failed, with System.nanoTime()
    private final Map<Key, Long> failedNanos = new ConcurrentHashMap<>();

    /** @param redeliveryDelay gets the time from each failed attempt to the next one, unless it is null */
    FailedMessages(IotScenario.ProcessingFailures failures, HdrLatencyRecorder redeliveryDelay) {
        this.failures = failures;
        this.redeliveryDelay = redeliveryDelay;
    }

    /** Whether the attempt, the first being 0, to process the message fails, which then has to be retried. */
    boolean fails(TelemetryMessage.Decoded message, int attempt, long receivedNanos) {
        if (attempt > 0 && redeliveryDelay != null) {
            Long failed = failedNanos.remove(new Key(message.deviceId(), message.sequence()));
            if (failed != null) {
                redeliveryDelay.recordNanos(receivedNanos - failed, message.measurement());
            }
        }
        if (!failures.fails(message.deviceId(), message.sequence(), attempt)) {
            return false;
        }
        attempts.incrementAndGet();
        if (redeliveryDelay != null) {
            failedNanos.put(new Key(message.deviceId(), message.sequence()), System.nanoTime());
        }
        return true;
    }

    /** Counts a message from the dead letter topic. A copy that is only delivered again doesn't count. */
    void deadLetter(TelemetryMessage.Decoded message, MessageId messageId) {
        Key key = new Key(message.deviceId(), message.sequence());
        failedNanos.remove(key);
        Set<MessageId> copies = deadLetters.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet());
        if (!copies.add(messageId)) {
            return;
        }
        if (copies.size() > 1) {
            repeatedDeadLetters.incrementAndGet();
        } else if (!failures.poison(message.deviceId(), message.sequence())) {
            unexpectedDeadLetters.incrementAndGet();
        }
    }

    /**
     * Whether exactly the expected number of messages is in the dead letter topic, and none that shouldn't be.
     *
     * @param once whether a further copy of a message isn't valid either
     */
    boolean valid(long expectedDeadLetters, boolean once) {
        return deadLetters.size() == expectedDeadLetters && unexpectedDeadLetters.get() == 0
                && (!once || repeatedDeadLetters.get() == 0);
    }

    /** The counts as fields of a JSON object. */
    String toJsonFields(long expectedDeadLetters) {
        return "  \"failedAttempts\": " + attempts.get() + ",\n"
                + "  \"deadLetters\": " + deadLetters.size() + ",\n"
                + "  \"expectedDeadLetters\": " + expectedDeadLetters + ",\n"
                + "  \"unexpectedDeadLetters\": " + unexpectedDeadLetters.get() + ",\n"
                + "  \"repeatedDeadLetters\": " + repeatedDeadLetters.get() + ",\n";
    }
}
