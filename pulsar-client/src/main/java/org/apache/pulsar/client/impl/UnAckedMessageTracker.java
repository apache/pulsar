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
package org.apache.pulsar.client.impl;

import static com.google.common.base.Preconditions.checkArgument;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.FastThreadLocal;
import io.opentelemetry.api.common.Attributes;
import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import lombok.CustomLog;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;

@CustomLog
public class UnAckedMessageTracker implements Closeable {

    protected final HashMap<MessageId, HashSet<MessageId>> messageIdPartitionMap;
    protected final ArrayDeque<HashSet<MessageId>> timePartitions;

    protected final Lock readLock;
    protected final Lock writeLock;

    public static final UnAckedMessageTrackerDisabled UNACKED_MESSAGE_TRACKER_DISABLED =
            new UnAckedMessageTrackerDisabled();
    protected final long ackTimeoutMillis;
    protected final long tickDurationInMs;
    final int timePartitionCount;
    // An Exclusive or Failover consumer cannot redeliver single messages: when some of its messages time out, it
    // redelivers all of its unacked messages and clears this tracker.
    protected final boolean redeliversAllOnAckTimeout;
    protected final boolean trackChunkDeliveries;

    private final Counter consumerAckTimeoutsCounter;

    private static class UnAckedMessageTrackerDisabled extends UnAckedMessageTracker {
        @Override
        public void clear() {
        }

        @Override
        long size() {
            return 0;
        }

        @Override
        public boolean add(MessageId m) {
            return true;
        }

        @Override
        public boolean add(MessageId messageId, int redeliveryCount) {
            return true;
        }

        @Override
        public boolean remove(MessageId m) {
            return true;
        }

        @Override
        boolean contains(MessageId messageId) {
            return false;
        }

        @Override
        public int removeMessagesTill(MessageId msgId) {
            return 0;
        }

        @Override
        public void close() {
        }
    }

    protected Timeout timeout;

    private UnAckedMessageTracker() {
        readLock = null;
        writeLock = null;
        timePartitions = null;
        messageIdPartitionMap = null;
        this.ackTimeoutMillis = 0;
        this.tickDurationInMs = 0;
        this.timePartitionCount = 0;
        this.redeliversAllOnAckTimeout = false;
        this.trackChunkDeliveries = false;
        this.consumerAckTimeoutsCounter = null;
    }

    // Interceptors can run across a reconnect. Keep the selected sequences with this redelivery only.
    static final class RedeliverySet extends HashSet<MessageId> {
        private transient Map<MessageIdAdv, MessageIdImpl[]> deferred = Collections.emptyMap();

        void defer(ChunkMessageIdImpl id, MessageIdImpl[] chunks) {
            add(id);
            if (deferred.isEmpty()) {
                deferred = new HashMap<>();
            }
            deferred.put(id, chunks);
        }

        Map<MessageIdAdv, MessageIdImpl[]> takeDeferredChunks() {
            var result = deferred;
            deferred = Collections.emptyMap();
            return result;
        }

        @Override
        public void clear() {
            super.clear();
            deferred = Collections.emptyMap();
        }
    }

    protected static final FastThreadLocal<HashSet<MessageId>> TL_MESSAGE_IDS_SET =
            new FastThreadLocal<HashSet<MessageId>>() {
        @Override
        protected HashSet<MessageId> initialValue() throws Exception {
            return new RedeliverySet();
        }
    };

    public UnAckedMessageTracker(PulsarClientImpl client, ConsumerBase<?> consumerBase,
                                 ConsumerConfigurationData<?> conf) {
        this.ackTimeoutMillis = conf.getAckTimeoutMillis();
        this.tickDurationInMs = Math.min(conf.getTickDurationMillis(), conf.getAckTimeoutMillis());
        this.timePartitionCount = getTimePartitionCount(ackTimeoutMillis, tickDurationInMs);
        this.redeliversAllOnAckTimeout = conf.getSubscriptionType() != SubscriptionType.Shared
                && conf.getSubscriptionType() != SubscriptionType.Key_Shared;
        this.trackChunkDeliveries = !redeliversAllOnAckTimeout && conf.getDeadLetterPolicy() != null;
        ReentrantReadWriteLock readWriteLock = new ReentrantReadWriteLock();
        this.readLock = readWriteLock.readLock();
        this.writeLock = readWriteLock.writeLock();

        InstrumentProvider ip = client.instrumentProvider();
        consumerAckTimeoutsCounter = ip.newCounter("pulsar.client.consumer.message.ack.timeout", Unit.Messages,
                "The number of messages that were not acknowledged in the configured timeout period, hence, were "
                        + "requested by the client to be redelivered",
                consumerBase.getTopic(),
                Attributes.builder().put("pulsar.subscription", consumerBase.getSubscription()).build());

        if (conf.getAckTimeoutRedeliveryBackoff() == null) {
            this.messageIdPartitionMap = new HashMap<>();
            this.timePartitions = new ArrayDeque<>();

            for (int i = 0; i < timePartitionCount; i++) {
                timePartitions.add(new HashSet<>(16, 1));
            }
            timeout = client.timer().newTimeout(new TimerTask() {
                @Override
                public void run(Timeout t) throws Exception {
                    if (t.isCancelled()) {
                        return;
                    }

                    Set<MessageId> messageIds = TL_MESSAGE_IDS_SET.get();
                    messageIds.clear();

                    writeLock.lock();
                    try {
                        HashSet<MessageId> headPartition = timePartitions.removeFirst();
                        if (!headPartition.isEmpty()) {
                            consumerAckTimeoutsCounter.add(headPartition.size());
                            log.info().attr("consumerBase", consumerBase)
                                    .attr("count", headPartition.size())
                                    .log("messages will be re-delivered");
                            removeMessagesToRedeliver(headPartition, messageIds, consumerBase, true);
                            if (redeliversAllOnAckTimeout) {
                                // The consumer redelivers the messages tracked after the timed-out ones too, and
                                // drops them from this tracker: report them to onAckTimeoutSend as well. Keep their
                                // chunk mappings: an acknowledgment of one of them must still cover all its chunks
                                timePartitions.forEach(partition -> {
                                    removeMessagesToRedeliver(partition, messageIds, consumerBase, false);
                                    partition.clear();
                                });
                            }
                        }

                        headPartition.clear();
                        timePartitions.addLast(headPartition);
                    } finally {
                        try {
                            timeout = client.timer().newTimeout(this, tickDurationInMs, TimeUnit.MILLISECONDS);
                        } finally {
                            writeLock.unlock();

                            if (!messageIds.isEmpty()) {
                                consumerBase.onAckTimeoutSend(messageIds);
                                consumerBase.redeliverUnacknowledgedMessages(messageIds);
                            }
                        }
                    }
                }
            }, this.tickDurationInMs, TimeUnit.MILLISECONDS);
        } else {
            this.messageIdPartitionMap = null;
            this.timePartitions = null;
        }
    }

    static int getTimePartitionCount(long ackTimeoutMillis, long tickDurationMillis) {
        checkArgument(ackTimeoutMillis > 0 && tickDurationMillis > 0,
                "ackTimeoutMillis and tickDurationMillis must be positive for ack timeout tracking");
        long blankPartitions = (ackTimeoutMillis - 1) / tickDurationMillis + 1;
        checkArgument(blankPartitions < Integer.MAX_VALUE,
                "ackTimeoutMillis (%s) and tickDurationMillis (%s) require too many time partitions",
                ackTimeoutMillis, tickDurationMillis);
        return (int) blankPartitions + 1;
    }

    private void removeMessagesToRedeliver(HashSet<MessageId> partition, Set<MessageId> messageIds,
                                           ConsumerBase<?> consumerBase, boolean timedOut) {
        partition.forEach(messageId -> {
            if (messageId instanceof ChunkMessageIdImpl) {
                if (timedOut) {
                    addChunkedMessageIdsAndRemoveFromSequenceMap(messageId, messageIds, consumerBase);
                } else {
                    addChunkedMessageIds(messageId, messageIds, consumerBase);
                }
            } else {
                messageIds.add(messageId);
            }
            messageIdPartitionMap.remove(messageId);
        });
    }

    public static void addChunkedMessageIdsAndRemoveFromSequenceMap(MessageId messageId, Set<MessageId> messageIds,
                                                                    ConsumerBase<?> consumerBase) {
        var acks = consumerBase instanceof ConsumerImpl<?> consumer ? consumer.chunkRedeliveryTracker() : null;
        if (acks != null && messageId instanceof ChunkMessageIdImpl id && messageIds instanceof RedeliverySet batch) {
            MessageIdImpl[] chunks = consumerBase.unAckedChunkedMessageIdSequenceMap.get(id);
            // A reconnect can replace the delivery while the timeout or negative ack is pending.
            if (chunks == null || chunks[0] != id.getFirstChunkMessageId()) {
                batch.defer(id, null);
            } else if (acks.shouldDeferChunkExpansion(id, chunks)) {
                batch.defer(id, chunks);
            } else if (consumerBase.unAckedChunkedMessageIdSequenceMap.remove(id, chunks)) {
                Collections.addAll(messageIds, chunks);
            }
            return;
        }
        addChunkedMessageIds(messageId, messageIds, consumerBase);
        consumerBase.unAckedChunkedMessageIdSequenceMap.remove(messageId);
    }

    static void addChunkedMessageIds(MessageId messageId, Set<MessageId> messageIds, ConsumerBase<?> consumerBase) {
        MessageIdImpl[] chunkedMsgIds = consumerBase.unAckedChunkedMessageIdSequenceMap.get(messageId);
        if (chunkedMsgIds != null && chunkedMsgIds.length > 0) {
            Collections.addAll(messageIds, chunkedMsgIds);
        }
    }

    public void clear() {
        writeLock.lock();
        try {
            messageIdPartitionMap.clear();
            timePartitions.forEach(tp -> tp.clear());
        } finally {
            writeLock.unlock();
        }
    }

    public boolean add(MessageId messageId) {
        if (messageId == null) {
            return false;
        }

        writeLock.lock();
        try {
            HashSet<MessageId> partition = timePartitions.peekLast();
            if (trackChunkDeliveries && messageId instanceof ChunkMessageIdImpl) {
                // The new delivery needs its own timeout even if the previous delivery has not expired.
                removeFromPartition(messageIdPartitionMap, messageId);
            }
            HashSet<MessageId> previousPartition = messageIdPartitionMap.putIfAbsent(messageId, partition);
            if (previousPartition == null) {
                return partition.add(messageId);
            } else {
                return false;
            }
        } finally {
            writeLock.unlock();
        }
    }

    public boolean add(MessageId messageId, int redeliveryCount) {
        return add(messageId);
    }

    boolean isEmpty() {
        readLock.lock();
        try {
            return messageIdPartitionMap.isEmpty();
        } finally {
            readLock.unlock();
        }
    }

    static <T> boolean removeFromPartition(Map<T, HashSet<T>> partitions, T id) {
        var partition = partitions.remove(id);
        return partition != null && partition.remove(id);
    }

    public boolean remove(MessageId messageId) {
        if (messageId == null) {
            return false;
        }

        writeLock.lock();
        try {
            return removeFromPartition(messageIdPartitionMap, messageId);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Whether this tracker holds the message id. It normally holds an id from the time the application receives the
     * message until the message is acknowledged or its redelivery is requested.
     */
    boolean contains(MessageId messageId) {
        readLock.lock();
        try {
            return messageIdPartitionMap.containsKey(messageId);
        } finally {
            readLock.unlock();
        }
    }

    long size() {
        readLock.lock();
        try {
            return messageIdPartitionMap.size();
        } finally {
            readLock.unlock();
        }
    }

    public int removeMessagesTill(MessageId msgId) {
        writeLock.lock();
        try {
            int removed = 0;
            Iterator<Entry<MessageId, HashSet<MessageId>>> iterator = messageIdPartitionMap.entrySet().iterator();
            while (iterator.hasNext()) {
                Entry<MessageId, HashSet<MessageId>> entry = iterator.next();
                MessageId messageId = entry.getKey();
                if (messageId.compareTo(msgId) <= 0) {
                    entry.getValue().remove(messageId);
                    iterator.remove();
                    removed++;
                }
            }
            return removed;
        } finally {
            writeLock.unlock();
        }
    }

    private void stop() {
        writeLock.lock();
        try {
            if (timeout != null && !timeout.isCancelled()) {
                timeout.cancel();
                timeout = null;
            }
            this.clear();
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void close() {
        stop();
    }
}
