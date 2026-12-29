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

import static org.apache.pulsar.client.impl.UnAckedMessageTracker.addChunkedMessageIdsAndRemoveFromSequenceMap;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.opentelemetry.api.trace.Span;
import it.unimi.dsi.fastutil.longs.Long2ObjectAVLTreeMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectSortedMap;
import it.unimi.dsi.fastutil.longs.LongBidirectionalIterator;
import java.io.Closeable;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.api.TraceableMessageId;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.roaringbitmap.longlong.Roaring64Bitmap;

@CustomLog
class NegativeAcksTracker implements Closeable {

    // timestamp -> ledgerId -> entryId, no need to batch index, if different messages have
    // different timestamp, there will be multiple entries in the map
    // RB Tree -> LongOpenHashMap -> Roaring64Bitmap
    private Long2ObjectSortedMap<Long2ObjectMap<Roaring64Bitmap>> nackedMessages = null;
    private final Long2ObjectMap<Long2ObjectMap<MessageIdAdv>> nackedMessageIds = new Long2ObjectOpenHashMap<>();

    private final ConsumerImpl<?> consumer;
    private final Timer timer;
    private final long nackDelayMs;
    private final RedeliveryBackoff negativeAckRedeliveryBackoff;
    private final int negativeAckPrecisionBitCnt;

    private Timeout timeout;
    // Time at which the pending timeout fires. Only meaningful while timeout is not null.
    private long timeoutDeadlineMs;

    // Set a min delay to allow for grouping nacks within a single batch
    private static final long MIN_NACK_DELAY_MS = 100;

    public NegativeAcksTracker(ConsumerImpl<?> consumer, ConsumerConfigurationData<?> conf) {
        this.consumer = consumer;
        this.timer = consumer.getClient().timer();
        this.nackDelayMs = Math.max(TimeUnit.MICROSECONDS.toMillis(conf.getNegativeAckRedeliveryDelayMicros()),
                MIN_NACK_DELAY_MS);
        this.negativeAckRedeliveryBackoff = conf.getNegativeAckRedeliveryBackoff();
        this.negativeAckPrecisionBitCnt = conf.getNegativeAckPrecisionBitCnt();
    }

    private void triggerRedelivery(Timeout t) {
        Set<MessageId> messagesToRedeliver = new UnAckedMessageTracker.RedeliverySet();
        synchronized (this) {
            if (t != this.timeout) {
                // The timeout was replaced by an earlier one or the tracker was closed
                return;
            }
            if (nackedMessages.isEmpty()) {
                this.timeout = null;
                return;
            }

            long currentTimestamp = System.currentTimeMillis();
            for (long timestamp : nackedMessages.keySet()) {
                if (timestamp > currentTimestamp) {
                    // We are done with all the messages that need to be redelivered
                    break;
                }

                Long2ObjectMap<Roaring64Bitmap> ledgerMap = nackedMessages.get(timestamp);
                for (Long2ObjectMap.Entry<Roaring64Bitmap> ledgerEntry : ledgerMap.long2ObjectEntrySet()) {
                    long ledgerId = ledgerEntry.getLongKey();
                    Roaring64Bitmap entrySet = ledgerEntry.getValue();
                    entrySet.forEach(entryId -> {
                        MessageIdAdv msgId = null;
                        Long2ObjectMap<MessageIdAdv> entryMap = nackedMessageIds.get(ledgerId);
                        if (entryMap != null) {
                            msgId = entryMap.remove(entryId);
                            if (entryMap.isEmpty()) {
                                nackedMessageIds.remove(ledgerId);
                            }
                        }
                        if (msgId == null) {
                            msgId = new MessageIdImpl(ledgerId, entryId, consumer.getPartitionIndex());
                        }
                        addChunkedMessageIdsAndRemoveFromSequenceMap(msgId, messagesToRedeliver, this.consumer);
                        // Expansion already includes the last chunk. Only a tracing interceptor needs the
                        // assembled id as well, to finish the span attached to it.
                        if (msgId.getFirstChunkMessageId() == null
                                || (msgId instanceof TraceableMessageId traced && traced.getTracingSpan() != null)) {
                            messagesToRedeliver.add(msgId);
                        }
                    });
                }
            }

            // remove entries from the nackedMessages map
            LongBidirectionalIterator iterator = nackedMessages.keySet().iterator();
            while (iterator.hasNext()) {
                long timestamp = iterator.nextLong();
                if (timestamp <= currentTimestamp) {
                    iterator.remove();
                } else {
                    break;
                }
            }

            // Schedule the next redelivery if there are still messages to redeliver
            if (!nackedMessages.isEmpty()) {
                long nextTriggerTimestamp = nackedMessages.firstLongKey();
                long delayMs = Math.max(nextTriggerTimestamp - currentTimestamp, 0);
                if (delayMs > 0) {
                    scheduleRedelivery(delayMs);
                } else {
                    scheduleRedelivery(0);
                }
            } else {
                this.timeout = null;
            }
        }

        // release the lock of NegativeAcksTracker before calling consumer.redeliverUnacknowledgedMessages,
        // in which we may acquire the lock of consumer, leading to potential deadlock.
        if (!messagesToRedeliver.isEmpty()) {
            consumer.onNegativeAcksSend(messagesToRedeliver);
            log.info().attr("consumer", consumer)
                    .attr("count", messagesToRedeliver.size())
                    .log("messages will be re-delivered");
            consumer.redeliverUnacknowledgedMessages(messagesToRedeliver);
        }
    }

    public synchronized void add(MessageId messageId) {
        add(messageId, 0);
    }

    public synchronized void add(Message<?> message) {
        add(message.getMessageId(), message.getRedeliveryCount());
    }

    static long trimLowerBit(long timestamp, int bits) {
        return timestamp & (-1L << bits);
    }

    private synchronized void add(MessageId messageId, int redeliveryCount) {
        if (messageId instanceof TraceableMessageId) {
            Span span = ((TraceableMessageId) messageId).getTracingSpan();
            if (span != null || ((MessageIdAdv) messageId).getFirstChunkMessageId() != null) {
                MessageIdAdv msgId = (MessageIdAdv) messageId;
                nackedMessageIds.computeIfAbsent(msgId.getLedgerId(), k -> new Long2ObjectOpenHashMap<>())
                        .put(msgId.getEntryId(), bindChunkDelivery(msgId, span));
            }
        }

        if (nackedMessages == null) {
            nackedMessages = new Long2ObjectAVLTreeMap<>();
        }

        long backoffMs;
        if (negativeAckRedeliveryBackoff != null) {
            backoffMs = TimeUnit.MILLISECONDS.toMillis(negativeAckRedeliveryBackoff.next(redeliveryCount));
        } else {
            backoffMs = nackDelayMs;
        }
        MessageIdAdv messageIdAdv = (MessageIdAdv) messageId;
        long triggerTimestamp = System.currentTimeMillis() + backoffMs;
        long timestamp = trimLowerBit(triggerTimestamp, negativeAckPrecisionBitCnt);
        nackedMessages.computeIfAbsent(timestamp, k -> new Long2ObjectOpenHashMap<>())
                .computeIfAbsent(messageIdAdv.getLedgerId(), k -> new Roaring64Bitmap())
                .add(messageIdAdv.getEntryId());

        if (this.timeout == null) {
            // Schedule a task and group all the redeliveries for same period. Leave a small buffer to allow for
            // nack immediately following the current one will be batched into the same redeliver request.
            scheduleRedelivery(backoffMs);
        } else if (triggerTimestamp < timeoutDeadlineMs) {
            // With a redelivery backoff, this message can be due earlier than the pending timeout. Replace the
            // timeout, otherwise the message would wait for the later one. triggerRedelivery schedules the
            // timeout for the remaining messages once it has run.
            this.timeout.cancel();
            scheduleRedelivery(backoffMs);
        }
    }

    private MessageIdAdv bindChunkDelivery(MessageIdAdv id, Span span) {
        if (MessageIdAdvUtils.isChunkedBatch(id)) {
            MessageIdImpl chunk = MessageIdAdvUtils.discardBatch(id);
            chunk.setTracingSpan(span);
            id = id instanceof TopicMessageIdImpl topic ? new TopicMessageIdImpl(topic.getOwnerTopic(), chunk) : chunk;
        }
        if (id instanceof ChunkMessageIdImpl chunk && consumer.chunkRedeliveryTracker() != null) {
            // A deserialized ID lacks the first chunk reference that identifies this delivery at timeout.
            MessageIdImpl[] chunks = consumer.unAckedChunkedMessageIdSequenceMap.get(id);
            if (chunks != null && chunks[0] != chunk.getFirstChunkMessageId()) {
                var bound = new ChunkMessageIdImpl(chunks[0], chunk);
                bound.setTracingSpan(chunk.getTracingSpan());
                return bound;
            }
        }
        return id;
    }

    private void scheduleRedelivery(long delayMs) {
        this.timeoutDeadlineMs = System.currentTimeMillis() + delayMs;
        this.timeout = timer.newTimeout(this::triggerRedelivery, delayMs, TimeUnit.MILLISECONDS);
    }

    @VisibleForTesting
    synchronized long getNackedMessagesCount() {
        if (nackedMessages == null) {
            return 0;
        }
        return nackedMessages.values().stream().mapToLong(
                ledgerMap -> ledgerMap.values().stream().mapToLong(
                        Roaring64Bitmap::getLongCardinality).sum()).sum();
    }

    @Override
    public synchronized void close() {
        if (timeout != null && !timeout.isCancelled()) {
            timeout.cancel();
            timeout = null;
        }

        if (nackedMessages != null) {
            nackedMessages.clear();
            nackedMessages = null;
        }
        if (nackedMessageIds != null) {
            nackedMessageIds.clear();
        }
    }
}
