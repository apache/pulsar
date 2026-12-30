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
package org.apache.pulsar.client.impl.v5;

import java.util.BitSet;
import java.util.Collection;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;

/**
 * The position, in the vector of a stream consumer's message, of a segment that the consumer shared by entry-bucket
 * when it received the message. It stands only for the messages that this consumer received up to it: the other
 * consumers of the segment have their own ones in between. An ack that covers every message up to the position, as it
 * is right for a segment owned whole, therefore also covers those of a consumer that has left without acking them.
 *
 * <p>It equals the plain message id and is serialized like it: a restored id doesn't tell that its segment was shared.
 */
final class SharedSegmentPosition implements MessageIdAdv {

    private final MessageIdAdv id;
    private final Deliveries deliveries;

    SharedSegmentPosition(MessageId id, Deliveries deliveries) {
        this.id = (MessageIdAdv) id;
        this.deliveries = deliveries;
    }

    /** The plain message id of a position. */
    static MessageId unwrap(MessageId position) {
        return position instanceof SharedSegmentPosition shared ? shared.id : position;
    }

    /** Whether each message that the position stands for has been acked successfully outside of a transaction. */
    boolean isAcked() {
        return deliveries.isAckedUpTo(id);
    }

    @Override
    public long getLedgerId() {
        return id.getLedgerId();
    }

    @Override
    public long getEntryId() {
        return id.getEntryId();
    }

    @Override
    public int getPartitionIndex() {
        return id.getPartitionIndex();
    }

    @Override
    public int getBatchIndex() {
        return id.getBatchIndex();
    }

    @Override
    public int getBatchSize() {
        return id.getBatchSize();
    }

    @Override
    public BitSet getAckSet() {
        return id.getAckSet();
    }

    @Override
    public MessageIdAdv getFirstChunkMessageId() {
        return id.getFirstChunkMessageId();
    }

    @Override
    public byte[] toByteArray() {
        return id.toByteArray();
    }

    @Override
    public int compareTo(MessageId other) {
        return id.compareTo(unwrap(other));
    }

    @Override
    public boolean equals(Object other) {
        return id.equals(other instanceof SharedSegmentPosition shared ? shared.id : other);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public String toString() {
        return id.toString();
    }

    /** What a stream consumer has received from a segment while sharing it, as far as it may still need an ack. */
    static final class Deliveries {

        /** The messages that have neither a successful ack nor one in a transaction. */
        private final ConcurrentSkipListSet<MessageId> unacked = new ConcurrentSkipListSet<>();
        /** The first message that a transaction acked, or null. */
        private final AtomicReference<MessageId> firstAckedInTransaction = new AtomicReference<>();

        void delivered(MessageId id) {
            unacked.add(id);
        }

        void acked(Collection<MessageId> ids) {
            ids.forEach(unacked::remove);
        }

        /**
         * The outcome of the transaction isn't tracked: whether the ack takes effect also depends on the other
         * transactional acks of the subscription.
         */
        void ackedInTransaction(Collection<MessageId> ids) {
            ids.forEach(id -> {
                firstAckedInTransaction.accumulateAndGet(id,
                        (first, acked) -> first == null || acked.compareTo(first) < 0 ? acked : first);
                unacked.remove(id);
            });
        }

        private boolean isAckedUpTo(MessageId position) {
            // In this order, because ackedInTransaction moves an id from the first to the second
            if (!unacked.headSet(position, true).isEmpty()) {
                return false;
            }
            MessageId inTransaction = firstAckedInTransaction.get();
            return inTransaction == null || inTransaction.compareTo(position) > 0;
        }
    }
}
