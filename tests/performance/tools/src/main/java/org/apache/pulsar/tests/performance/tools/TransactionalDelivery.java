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

import java.util.BitSet;
import java.util.Locale;

/**
 * An application's check of what the gateways sent with {@code gateways.producer.transactions}: that it received no
 * message of an aborted transaction, and when it has received everything. The gateways end each segment with a marker,
 * which they send without a transaction after their last transaction has ended. A segment's messages arrive in its
 * order, so the ones before the marker, also one that shouldn't be readable, have arrived when it does.
 */
final class TransactionalDelivery {
    private final int segments;
    private final BitSet ended;
    private long abortedMessages;

    TransactionalDelivery(int segments) {
        this.segments = segments;
        ended = new BitSet(segments);
    }

    /** Takes a received message, and returns whether it is one of the workload's, which the application counts. */
    synchronized boolean received(TelemetryMessage.Decoded message) {
        if (message.endOfSegment()) {
            // The marker's sequence is the segment's index
            int segment = Math.toIntExact(message.sequence());
            if (segment >= segments) {
                throw new IllegalArgumentException("The marker of segment " + segment + " of " + segments);
            }
            ended.set(segment);
            return false;
        }
        if (message.aborted()) {
            // Not for the sequence check: the same sequence comes again with the group's committed attempt
            abortedMessages++;
            return false;
        }
        return true;
    }

    /** Whether every segment has ended. */
    synchronized boolean complete() {
        return ended.cardinality() == segments;
    }

    synchronized long abortedMessages() {
        return abortedMessages;
    }

    /** Whether every segment has ended, without a message of an aborted transaction or a duplicate. */
    synchronized boolean valid(int application, DeviceSequenceTracker.Summary summary) {
        boolean valid = complete() && abortedMessages == 0 && summary.duplicates() == 0;
        if (!valid) {
            System.out.println(String.format(Locale.ROOT, "Application %d received the end of %d of %d segments, %,d"
                            + " message(s) of aborted transactions and %,d duplicate(s), of which %,d were redelivered",
                    application, ended.cardinality(), segments, abortedMessages, summary.duplicates(),
                    summary.redeliveredDuplicates()));
        }
        return valid;
    }
}
