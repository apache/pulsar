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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Receives and processes messages in batches of up to a number of messages. A batch ends early when the time since its
 * first message is over, so that the last messages before a pause aren't kept back. It isn't thread-safe.
 */
final class BatchReceiver<T> {
    /** Where the messages come from. */
    interface Source<T> {
        /** Waits for a message, and returns null when no more come. */
        T receive() throws Exception;

        /** Waits for a message up to the timeout, and returns null without one. */
        T receive(Duration timeout) throws Exception;
    }

    private final Source<T> source;
    private final Predicate<T> process;
    private final int maxMessages;
    private final long maxNanos;
    private final LongSupplier nanoTime;

    /**
     * Creates a receiver.
     *
     * @param process processes a message when it is received, and returns whether it was valid; a batch has only the
     *                valid ones
     */
    BatchReceiver(Source<T> source, Predicate<T> process, int maxMessages, Duration maxTime, LongSupplier nanoTime) {
        this.source = source;
        this.process = process;
        this.maxMessages = maxMessages;
        this.maxNanos = maxTime.toNanos();
        this.nanoTime = nanoTime;
    }

    /** The next batch, which is only empty when no more messages come. */
    List<T> next() throws Exception {
        List<T> batch = new ArrayList<>();
        long deadline = 0;
        while (batch.size() < maxMessages) {
            T message;
            if (batch.isEmpty()) {
                message = source.receive();
                if (message == null) {
                    break;
                }
            } else {
                long remaining = deadline - nanoTime.getAsLong();
                message = remaining > 0 ? source.receive(Duration.ofNanos(remaining)) : null;
                if (message == null) {
                    break;
                }
            }
            long received = nanoTime.getAsLong();
            if (process.test(message)) {
                if (batch.isEmpty()) {
                    deadline = received + maxNanos;
                }
                batch.add(message);
            }
        }
        return batch;
    }
}
