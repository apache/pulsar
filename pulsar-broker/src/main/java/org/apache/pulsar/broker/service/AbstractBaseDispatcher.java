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
package org.apache.pulsar.broker.service;

import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetEmpty;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.PulsarCompactorSubscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ReplicatedSubscriptionsSnapshot;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.stats.Rate;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Murmur3_32Hash;
import org.apache.pulsar.compaction.Compactor;
import org.jspecify.annotations.Nullable;

@CustomLog
public abstract class AbstractBaseDispatcher extends EntryFilterSupport implements Dispatcher {

    // Every dispatcher updates this twice per read batch; a striped adder keeps them off one contended atomic.
    private static final LongAdder PENDING_BYTES_TO_DISPATCH = new LongAdder();
    private static final GaugeWithCallback PENDING_BYTES_TO_DISPATCH_GAUGE = GaugeWithCallback.builder()
            .name("pulsar_broker_pending_bytes_to_dispatch")
            .help("Amount of bytes loaded in memory to be dispatched to Consumers")
            .callback(callback -> callback.call(PENDING_BYTES_TO_DISPATCH.sum()))
            .register();

    /**
     * Minimum serialized size of a message in a batched entry: each message starts with the 4-byte size of its
     * {@code SingleMessageMetadata}.
     */
    private static final int MIN_SERIALIZED_BATCHED_MESSAGE_SIZE = 4;

    protected final ServiceConfiguration serviceConfig;
    private final LongAdder filterProcessedMsgs = new LongAdder();
    private final LongAdder filterAcceptedMsgs = new LongAdder();
    private final LongAdder filterRejectedMsgs = new LongAdder();
    private final LongAdder filterRescheduledMsgs = new LongAdder();

    private final LongAdder dispatchThrottledMsgEventsBySubscriptionLimit = new LongAdder();
    private final LongAdder dispatchThrottledMsgEventsByTopicLimit = new LongAdder();
    private final LongAdder dispatchThrottledMsgEventsByBrokerLimit = new LongAdder();
    private final LongAdder dispatchThrottledBytesEventsBySubscriptionLimit = new LongAdder();
    private final LongAdder dispatchThrottledBytesEventsByTopicLimit = new LongAdder();
    private final LongAdder dispatchThrottledBytesEventsByBrokerLimit = new LongAdder();

    protected AbstractBaseDispatcher(Subscription subscription, ServiceConfiguration serviceConfig) {
        super(subscription);
        this.serviceConfig = serviceConfig;
    }


    /**
     * Filter messages that are being sent to a consumers.
     * <p>
     * Messages can be filtered out for multiple reasons:
     * <ul>
     * <li>Checksum or metadata corrupted
     * <li>Message is an internal marker
     * <li>Message is not meant to be delivered immediately
     * </ul>
     *
     * @param entries
     *            a list of entries as read from storage
     *
     * @param batchSizes
     *            an array where the batch size for each entry (the number of messages within an entry) is stored. This
     *            array needs to be of at least the same size as the entries list
     *
     * @param sendMessageInfo
     *            an object where the total size in messages and bytes will be returned back to the caller
     */
    public int filterEntriesForConsumer(List<? extends Entry> entries, EntryBatchSizes batchSizes,
            SendMessageInfo sendMessageInfo, EntryBatchIndexesAcks indexesAcks,
            ManagedCursor cursor, boolean isReplayRead, Consumer consumer) {
        return filterEntriesForConsumer(null, 0, entries, batchSizes,
                sendMessageInfo, indexesAcks, cursor,
                isReplayRead, consumer);
    }

    /**
     * Run {@link #filterEntriesForConsumer} for a dispatcher that has no cursor to rewind, such as a non-persistent
     * dispatcher. When the filtering fails, for example because an {@link EntryFilter} or a
     * {@link BrokerInterceptor} throws, the failure is contained to this dispatch: the entries that are still held
     * are released and counted in {@code msgDrop}, the batch sizes are recycled and {@code false} is returned
     * instead of letting the exception reach the caller, which runs on the connection of the producer.
     *
     * @param msgDrop the rate of dropped messages of the dispatcher
     * @return true if the entries were filtered and the caller must dispatch them, false if they were dropped
     */
    protected boolean tryFilterEntriesForConsumer(List<Entry> entries, EntryBatchSizes batchSizes,
                                                  SendMessageInfo sendMessageInfo, Consumer consumer,
                                                  Rate msgDrop) {
        try {
            filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, consumer);
            return true;
        } catch (Throwable t) {
            log.warn()
                    .attr("consumer", consumer)
                    .exception(t)
                    .log("Failed to filter the entries, dropping them");
            // The entries that the filtering already handled were set to null in the list.
            for (Entry entry : entries) {
                if (entry != null) {
                    try {
                        int totalMsgs = getNumberOfMessagesInBatch(entry);
                        if (totalMsgs > 0) {
                            msgDrop.recordEvent(totalMsgs);
                        }
                    } finally {
                        entry.release();
                    }
                }
            }
            batchSizes.recyle();
            return false;
        }
    }

    /**
     * Filter entries with prefetched message metadata range so that there is no need to peek metadata from Entry.
     *
     * @param metadataArray the optional message metadata array. need check if null pass.
     * @param startOffset the index in `optMetadataArray` of the first Entry's message metadata
     *
     * @see AbstractBaseDispatcher#filterEntriesForConsumer(List, EntryBatchSizes, SendMessageInfo,
     *   EntryBatchIndexesAcks, ManagedCursor, boolean, Consumer)
     */
    @SuppressWarnings("deprecation")
    public int filterEntriesForConsumer(@Nullable MessageMetadata[] metadataArray, int startOffset,
                                        List<? extends Entry> entries, EntryBatchSizes batchSizes,
                                        SendMessageInfo sendMessageInfo,
                                        EntryBatchIndexesAcks indexesAcks, ManagedCursor cursor,
                                        boolean isReplayRead, Consumer consumer) {
        int totalMessages = 0;
        long totalBytes = 0;
        int totalChunkedMessages = 0;
        int totalEntries = 0;
        int totalReadEntries = 0;
        int totalReadMessages = 0;
        int filteredMessageCount = 0;
        int filteredEntryCount = 0;
        long filteredBytesCount = 0;
        // The entry filters can be refreshed while this batch is processed, so use one snapshot of them for all of it.
        final List<EntryFilter> filters = entryFilters;
        final boolean hasFilter = CollectionUtils.isNotEmpty(filters);
        List<Position> entriesToFiltered = hasFilter ? new ArrayList<>() : null;
        List<Position> entriesToRedeliver = hasFilter ? new ArrayList<>() : null;
        try {
        for (int i = 0, entriesSize = entries.size(); i < entriesSize; i++) {
            final Entry entry = entries.get(i);
            if (entry == null) {
                continue;
            }
            ByteBuf metadataAndPayload = entry.getDataBuffer();
            final int metadataIndex = i + startOffset;

            MessageMetadata msgMetadata;
            if (metadataArray != null) {
                msgMetadata = metadataArray[metadataIndex];
            } else if (entry instanceof EntryAndMetadata) {
                msgMetadata = ((EntryAndMetadata) entry).getMetadata();
            } else if (entry.getMessageMetadata() != null) {
                msgMetadata = entry.getMessageMetadata();
            } else {
                msgMetadata = Commands.peekAndCopyMessageMetadata(metadataAndPayload, subscription.toString(), -1);
            }

            if (msgMetadata != null && !hasValidNumMessagesInBatch(msgMetadata, metadataAndPayload)) {
                // A negative num_messages_in_batch value, or one that exceeds the number of messages that fit in
                // the entry's payload, is invalid. Consumers can't parse such an entry and the count would corrupt
                // the permit and pending ack accounting. Skip and acknowledge it in the same way as an entry with
                // unreadable metadata.
                Position pos = entry.getPosition();
                log.debug()
                        .attr("position", pos)
                        .attr("numMessagesInBatch", msgMetadata.getNumMessagesInBatch())
                        .log("Skipping entry with invalid num_messages_in_batch metadata");
                entries.set(i, null);
                entry.release();
                individualAcknowledgeMessageIfNeeded(Collections.singletonList(pos), Collections.emptyMap());
                continue;
            }

            int entryMsgCnt = msgMetadata == null ? 1 : msgMetadata.getNumMessagesInBatch();
            totalReadEntries++;
            totalReadMessages += entryMsgCnt;
            if (hasFilter) {
                this.filterProcessedMsgs.add(entryMsgCnt);
            }

            EntryFilter.FilterResult filterResult = runFiltersForEntry(filters, entry, msgMetadata, consumer);
            if (filterResult == EntryFilter.FilterResult.REJECT) {
                entriesToFiltered.add(entry.getPosition());
                entries.set(i, null);
                // FilterResult will be always `ACCEPTED` when there is No Filter
                // dont need to judge whether `hasFilter` is true or not.
                this.filterRejectedMsgs.add(entryMsgCnt);
                filteredEntryCount++;
                filteredMessageCount += entryMsgCnt;
                filteredBytesCount += metadataAndPayload.readableBytes();
                entry.release();
                continue;
            } else if (filterResult == EntryFilter.FilterResult.RESCHEDULE) {
                entriesToRedeliver.add(entry.getPosition());
                onEntryRescheduled(msgMetadata, consumer);
                entries.set(i, null);
                // FilterResult will be always `ACCEPTED` when there is No Filter
                // dont need to judge whether `hasFilter` is true or not.
                this.filterRescheduledMsgs.add(entryMsgCnt);
                filteredEntryCount++;
                filteredMessageCount += entryMsgCnt;
                filteredBytesCount += metadataAndPayload.readableBytes();
                entry.release();
                continue;
            }
            if (msgMetadata != null && msgMetadata.hasTxnidMostBits()
                    && msgMetadata.hasTxnidLeastBits()) {
                if (Markers.isTxnMarker(msgMetadata)) {
                    if (cursor == null || !cursor.getName().equals(Compactor.COMPACTION_SUBSCRIPTION)) {
                        // because consumer can receive message is smaller than maxReadPosition,
                        // so this marker is useless for this subscription
                        individualAcknowledgeMessageIfNeeded(Collections.singletonList(entry.getPosition()),
                                Collections.emptyMap());
                        entries.set(i, null);
                        entry.release();
                        continue;
                    }
                } else if (((PersistentTopic) subscription.getTopic())
                        .isTxnAborted(new TxnID(msgMetadata.getTxnidMostBits(), msgMetadata.getTxnidLeastBits()),
                                entry.getPosition())) {
                    individualAcknowledgeMessageIfNeeded(Collections.singletonList(entry.getPosition()),
                            Collections.emptyMap());
                    entries.set(i, null);
                    entry.release();
                    continue;
                }
            }

            if (msgMetadata == null || (Markers.isServerOnlyMarker(msgMetadata))) {
                Position pos = entry.getPosition();
                // Message metadata was corrupted or the messages was a server-only marker

                if (Markers.isReplicatedSubscriptionSnapshotMarker(msgMetadata)) {
                    final int readerIndex = metadataAndPayload.readerIndex();
                    processReplicatedSubscriptionSnapshot(pos, metadataAndPayload);
                    metadataAndPayload.readerIndex(readerIndex);
                }

                // Deliver marker to __compaction cursor to avoid compaction task stuck,
                // and filter out them when doing topic compaction.
                if (msgMetadata == null || cursor == null
                        || !cursor.getName().equals(Compactor.COMPACTION_SUBSCRIPTION)) {
                    entries.set(i, null);
                    entry.release();
                    individualAcknowledgeMessageIfNeeded(Collections.singletonList(pos),
                            Collections.emptyMap());
                    continue;
                }
            } else if (trackDelayedDelivery(entry.getLedgerId(), entry.getEntryId(), msgMetadata)) {
                // The message is marked for delayed delivery. Ignore for now.
                entries.set(i, null);
                entry.release();
                continue;
            }

            if (hasFilter) {
                this.filterAcceptedMsgs.add(entryMsgCnt);
            }

            int batchSize = msgMetadata.getNumMessagesInBatch();
            long[] ackSet = null;
            if (indexesAcks != null && cursor != null) {
                ackSet = cursor
                        .getDeletedBatchIndexesAsLongArray(entry.getLedgerId(), entry.getEntryId());
                // some batch messages ack bit sit will be in pendingAck state, so don't send all bit sit to consumer
                if (subscription instanceof PersistentSubscription
                        && ((PersistentSubscription) subscription)
                        .getPendingAckHandle() instanceof PendingAckHandleImpl) {
                    Position position = PositionFactory.create(entry.getLedgerId(), entry.getEntryId());
                    Position positionInPendingAck =
                            ((PersistentSubscription) subscription).getPositionInPendingAck(position);
                    // if this position not in pendingAck state, don't need to do any op
                    if (positionInPendingAck != null) {
                        long[] pendingAckSet = AckSetStateUtil.getAckSetArrayOrNull(positionInPendingAck);
                        if (pendingAckSet != null) {
                            // need to or ackSet in pendingAck state and cursor ackSet which bit sit has been acked
                            if (ackSet != null) {
                                ackSet = andAckSet(ackSet, pendingAckSet);
                            } else {
                                // if actSet is null, use pendingAck ackSet
                                ackSet = pendingAckSet;
                            }
                            // if the result of pendingAckSet(in pendingAckHandle) AND the ackSet(in cursor) is empty
                            // filter this entry
                            if (isAckSetEmpty(ackSet)) {
                                entries.set(i, null);
                                entry.release();
                                continue;
                            }
                        } else {
                            // filter non-batch message in pendingAck state
                            entries.set(i, null);
                            entry.release();
                            continue;
                        }
                    }
                }
                // No explicit null write is needed for a missing ackSet. EntryBatchIndexesAcks is reset before
                // reuse, so absent ack sets are already null.
                if (ackSet != null) {
                    indexesAcks.setIndexesAcks(i, batchSize, ackSet);
                }
            }

            totalEntries++;
            totalMessages += batchSize;
            totalBytes += metadataAndPayload.readableBytes();
            totalChunkedMessages += msgMetadata.hasChunkId() ? 1 : 0;
            batchSizes.setBatchSize(i, batchSize);

            BrokerInterceptor interceptor = subscription.interceptor();
            if (null != interceptor) {
                // keep for compatibility if users has implemented the old interface
                interceptor.beforeSendMessage(subscription, entry, ackSet, msgMetadata);
                interceptor.beforeSendMessage(subscription, entry, ackSet, msgMetadata, consumer);
            }
        }
        } finally {
            settleFilteredEntries(entriesToFiltered, entriesToRedeliver, consumer);
        }

        if (serviceConfig.isDispatchThrottlingForFilteredEntriesEnabled()) {
            acquirePermitsForDeliveredMessages(subscription.getTopic(), cursor, filteredEntryCount,
                    filteredMessageCount, filteredBytesCount);
        }

        if (totalMessages == 0 && totalReadEntries > 0 && totalReadMessages > 0) {
            if (consumer != null) {
                if (consumer.getAvgMessagesPerEntry() <= 0) {
                    consumer.updateAvgMessagesPerEntry(totalReadMessages, totalReadEntries);
                }
            } else {
                List<Consumer> consumers = getConsumers();
                if (consumers != null) {
                    for (Consumer c : consumers) {
                        if (c != null && c.getAvgMessagesPerEntry() <= 0) {
                            c.updateAvgMessagesPerEntry(totalReadMessages, totalReadEntries);
                        }
                    }
                }
            }
        }

        sendMessageInfo.setTotalMessages(totalMessages);
        sendMessageInfo.setTotalBytes(totalBytes);
        sendMessageInfo.setTotalChunkedMessages(totalChunkedMessages);
        return totalEntries;
    }

    /**
     * Called when an entry filter returned RESCHEDULE for an entry that was about to be dispatched to the consumer.
     * The entry is added to the replay queue later by {@link #settleFilteredEntries}.
     */
    protected void onEntryRescheduled(@Nullable MessageMetadata msgMetadata, Consumer consumer) {
    }

    /**
     * Acknowledge the entries the entry filters REJECTed and schedule the redelivery of the entries the entry
     * filters RESCHEDULEd. This runs when the filtering loop completed, and also when it failed midway: the read
     * completion only logs a dispatch failure, so without this the decided outcomes of the processed entries would
     * be lost.
     */
    private void settleFilteredEntries(List<Position> entriesToFiltered, List<Position> entriesToRedeliver,
                                       Consumer consumer) {
        if (CollectionUtils.isNotEmpty(entriesToFiltered)) {
            individualAcknowledgeMessageIfNeeded(entriesToFiltered, Collections.emptyMap());

            int filtered = entriesToFiltered.size();
            Topic topic = subscription.getTopic();
            if (topic instanceof AbstractTopic) {
                ((AbstractTopic) topic).addFilteredEntriesCount(filtered);
            }
        }
        if (CollectionUtils.isNotEmpty(entriesToRedeliver)) {
            this.subscription.getTopic().getBrokerService().getPulsar().getExecutor()
                    .schedule(() -> {
                        // simulate the Consumer rejected the message
                        subscription
                                .redeliverUnacknowledgedMessages(consumer, entriesToRedeliver);
                    }, serviceConfig.getDispatcherEntryFilterRescheduledMessageDelay(), TimeUnit.MILLISECONDS);
        }
    }

    private void individualAcknowledgeMessageIfNeeded(List<Position> positions, Map<String, Long> properties) {
        if (!(subscription instanceof PulsarCompactorSubscription)) {
            subscription.acknowledgeMessageAsync(positions, AckType.Individual, properties);
        }
    }

    protected void acquirePermitsForDeliveredMessages(Topic topic, ManagedCursor cursor, long totalEntries,
                                                      long totalMessagesSent, long totalBytesSent) {
        if (serviceConfig.isDispatchThrottlingOnNonBacklogConsumerEnabled()
                || (cursor != null && !cursor.isActive())) {
            long permits = serviceConfig.isDispatchThrottlingOnBatchMessageEnabled()
                    ? totalEntries : totalMessagesSent;
            topic.getBrokerDispatchRateLimiter().ifPresent(rateLimiter ->
                    rateLimiter.consumeDispatchQuota(permits, totalBytesSent));
            topic.getDispatchRateLimiter().ifPresent(rateLimter ->
                    rateLimter.consumeDispatchQuota(permits, totalBytesSent));
            getRateLimiter().ifPresent(rateLimiter -> rateLimiter.consumeDispatchQuota(permits, totalBytesSent));
        }
    }

    /**
     * Determine whether the number of consumers on the subscription reaches the threshold.
     * @return
     */
    protected abstract boolean isConsumersExceededOnSubscription();

    protected boolean isConsumersExceededOnSubscription(AbstractTopic topic, int consumerSize) {
        if (topic.isSystemTopic()) {
            return false;
        }
        Integer maxConsumersPerSubscription = topic.getHierarchyTopicPolicies().getMaxConsumersPerSubscription().get();
        return maxConsumersPerSubscription != null && maxConsumersPerSubscription > 0
                && maxConsumersPerSubscription <= consumerSize;
    }

    private void processReplicatedSubscriptionSnapshot(Position pos, ByteBuf headersAndPayload) {
        // Remove the protobuf headers
        Commands.skipMessageMetadata(headersAndPayload);

        try {
            ReplicatedSubscriptionsSnapshot snapshot = Markers.parseReplicatedSubscriptionsSnapshot(headersAndPayload);
            subscription.processReplicatedSubscriptionSnapshot(snapshot);
        } catch (Throwable t) {
            log.warn()
                    .attr("pos", pos)

                    .exception(t)
                    .log("Failed to process replicated subscription snapshot at");
            return;
        }
    }

    public void resetCloseFuture() {
        // noop
    }

    protected abstract void reScheduleRead();

    public abstract String getName();

    protected boolean hasAnyDispatchRateLimiter() {
        return subscription.getTopic().getBrokerDispatchRateLimiter().isPresent()
                || subscription.getTopic().getDispatchRateLimiter().isPresent()
                || getRateLimiter().isPresent();
    }

    public Pair<Integer, Long> applyRateLimitsToMessagesAndBytesToRead(int messagesToRead, long bytesToRead) {
        MutablePair<Integer, Long> readLimits = new MutablePair<>(messagesToRead, bytesToRead);
        Topic topic = subscription.getTopic();

        boolean success = true;

        if (topic.getBrokerDispatchRateLimiter().isPresent()) {
            success = applyDispatchRateLimitsToReadLimits(topic.getBrokerDispatchRateLimiter().get(), readLimits,
                    DispatchRateLimiter.Type.BROKER);
        }

        if (success && topic.getDispatchRateLimiter().isPresent()) {
            success = applyDispatchRateLimitsToReadLimits(topic.getDispatchRateLimiter().get(), readLimits,
                    DispatchRateLimiter.Type.TOPIC);
        }

        if (success && getRateLimiter().isPresent()) {
            success = applyDispatchRateLimitsToReadLimits(getRateLimiter().get(), readLimits,
                    DispatchRateLimiter.Type.SUBSCRIPTION);
        }

        return readLimits;
    }

    private boolean applyDispatchRateLimitsToReadLimits(DispatchRateLimiter rateLimiter,
                                                        MutablePair<Integer, Long> readLimits,
                                                        DispatchRateLimiter.Type limiterType) {
        int originalMessagesToRead = readLimits.getLeft();
        long originalBytesToRead = readLimits.getRight();
        // update messagesToRead according to available dispatch rate limit.
        int availablePermitsOnMsg = (int) rateLimiter.getAvailableDispatchRateLimitOnMsg();
        if (availablePermitsOnMsg >= 0) {
            int maxEntriesByRateLimit = availablePermitsOnMsg;
            if (!serviceConfig.isDispatchThrottlingOnBatchMessageEnabled()) {
                if (availablePermitsOnMsg == 0) {
                    maxEntriesByRateLimit = 0;
                } else {
                    int avgMessagesPerEntry = getAvgMessagesPerEntry();
                    maxEntriesByRateLimit = avgMessagesPerEntry > 0
                            ? Math.max(1, availablePermitsOnMsg / avgMessagesPerEntry)
                            : 1;
                }
            }
            readLimits.setLeft(Math.min(readLimits.getLeft(), maxEntriesByRateLimit));
        }
        long availablePermitsOnByte = rateLimiter.getAvailableDispatchRateLimitOnByte();
        if (availablePermitsOnByte >= 0) {
            readLimits.setRight(Math.min(readLimits.getRight(), availablePermitsOnByte));
        }
        if (readLimits.getLeft() < originalMessagesToRead) {
            switch (limiterType) {
                case BROKER -> dispatchThrottledMsgEventsByBrokerLimit.increment();
                case TOPIC -> dispatchThrottledMsgEventsByTopicLimit.increment();
                case SUBSCRIPTION -> dispatchThrottledMsgEventsBySubscriptionLimit.increment();
                default -> {}
            }
        }
        if (readLimits.getRight() < originalBytesToRead) {
            switch (limiterType) {
                case BROKER -> dispatchThrottledBytesEventsByBrokerLimit.increment();
                case TOPIC -> dispatchThrottledBytesEventsByTopicLimit.increment();
                case SUBSCRIPTION -> dispatchThrottledBytesEventsBySubscriptionLimit.increment();
                default -> {}
            }
        }
        if (readLimits.getLeft() == 0 || readLimits.getRight() == 0) {
            log.debug()
                    .attr("name", getName())
                    .attr("limiterType", limiterType.name().toLowerCase())
                    .attr("dispatchRateOnMsg", rateLimiter.getDispatchRateOnMsg())
                    .attr("dispatchRateOnByte", rateLimiter.getDispatchRateOnByte())
                    .attr("backoffMs", MESSAGE_RATE_BACKOFF_MS)
                    .log("message-read exceeded message-rate, scheduling after backoff");
            reScheduleRead();
            readLimits.setLeft(-1);
            readLimits.setRight(-1L);
            return false;
        }
        return true;
    }

    protected int getAvgMessagesPerEntry() {
        List<Consumer> consumers = getConsumers();
        if (consumers != null && !consumers.isEmpty()) {
            int total = 0;
            int count = 0;
            for (Consumer consumer : consumers) {
                if (consumer != null && consumer.getAvgMessagesPerEntry() > 0) {
                    total += consumer.getAvgMessagesPerEntry();
                    count++;
                }
            }
            if (count > 0) {
                return (int) Math.round((double) total / count);
            }
        }
        return 0;
    }

    protected void initConsumerAvgMessagesPerEntry(List<Entry> entries, Consumer consumer) {
        if (consumer == null || consumer.getAvgMessagesPerEntry() > 0 || entries == null || entries.isEmpty()) {
            return;
        }
        int totalReadEntries = 0;
        int totalReadMessages = 0;
        for (Entry entry : entries) {
            if (entry != null) {
                totalReadEntries++;
                MessageMetadata msgMetadata;
                if (entry instanceof EntryAndMetadata entryAndMetadata) {
                    msgMetadata = entryAndMetadata.getMetadata();
                } else {
                    msgMetadata = entry.getMessageMetadata();
                    if (msgMetadata == null) {
                        msgMetadata = Commands.peekMessageMetadata(entry.getDataBuffer(),
                                subscription != null ? subscription.toString() : "", -1);
                    }
                }
                totalReadMessages += msgMetadata == null ? 1
                        : getNumMessagesInBatch(msgMetadata, entry.getDataBuffer());
            }
        }
        if (totalReadEntries > 0 && totalReadMessages > 0) {
            consumer.updateAvgMessagesPerEntry(totalReadMessages, totalReadEntries);
        }
    }

    protected byte[] peekStickyKey(Entry entry) {
        if (entry instanceof EntryAndMetadata entryAndMetadata) {
            return entryAndMetadata.getStickyKey();
        }
        MessageMetadata metadata = entry.getMessageMetadata();
        if (metadata == null) {
            metadata = Commands.peekMessageMetadata(entry.getDataBuffer(), subscription.toString(), -1);
        }
        if (metadata == null) {
            return Commands.NONE_KEY;
        }
        return Commands.resolveStickyKey(metadata);
    }

    /**
     * {@link Murmur3_32Hash#makeHash(byte[])} of {@link #peekStickyKey(Entry)}, which hashes the key where it is in the
     * entry's metadata, as {@link Commands#resolveStickyKeyHash(MessageMetadata)} does.
     */
    protected int peekStickyKeyHash(Entry entry) {
        MessageMetadata metadata;
        if (entry instanceof EntryAndMetadata entryAndMetadata) {
            metadata = entryAndMetadata.getMetadata();
        } else {
            metadata = entry.getMessageMetadata();
            if (metadata == null) {
                metadata = Commands.peekMessageMetadata(entry.getDataBuffer(), subscription.toString(), -1);
            }
        }
        if (metadata == null) {
            return Murmur3_32Hash.getInstance().makeHash(Commands.NONE_KEY);
        }
        return Commands.resolveStickyKeyHash(metadata);
    }

    protected String getSubscriptionName() {
        return subscription == null ? null : subscription.getName();
    }

    protected static boolean canStopReadingAtEndOfTopic(PersistentTopic topic, ManagedCursor cursor) {
        // Keep migration retries and confirm the backlog is empty before stopping.
        return !topic.isMigrated() && !cursor.hasBacklog(true);
    }

    protected void checkAndApplyReachedEndOfTopicOrTopicMigration(List<Consumer> consumers) {
        PersistentTopic topic = (PersistentTopic) subscription.getTopic();
        checkAndApplyReachedEndOfTopicOrTopicMigration(topic, consumers);
    }

    public static void checkAndApplyReachedEndOfTopicOrTopicMigration(PersistentTopic topic, List<Consumer> consumers) {
        if (topic.isMigrated()) {
            // Disconnect takes the subscription lock, so never run it inline under the dispatcher lock.
            topic.getMigratedClusterUrlAsync()
                    .thenAcceptAsync(clusterUrl -> notifyConsumersSafely(topic, consumers, "topicMigrated",
                            consumer -> consumer.topicMigrated(clusterUrl)),
                            topic.getBrokerService().getPulsar().getExecutor())
                    .whenComplete((ignored, error) -> {
                        if (error != null) {
                            log.warn().attr("topic", topic.getName())
                                    .exceptionMessage(FutureUtil.unwrapCompletionException(error))
                                    .log("Failed to notify consumers of topic migration");
                        }
                    });
        } else {
            notifyConsumersSafely(topic, consumers, "reachedEndOfTopic", Consumer::reachedEndOfTopic);
        }
    }

    /**
     * Logs a consumer's notification failure and continues notifying the remaining consumers.
     * The callback type is qualified to distinguish it from the broker Consumer.
     */
    private static void notifyConsumersSafely(PersistentTopic topic, List<Consumer> consumers,
                                             String notification, java.util.function.Consumer<Consumer> notify) {
        consumers.forEach(consumer -> {
            try {
                notify.accept(consumer);
            } catch (Throwable e) {
                Throwable cause = FutureUtil.unwrapCompletionException(e);
                log.warn().attr("topic", topic.getName())
                        .attr("notification", notification)
                        .attr("consumerId", consumer.consumerId())
                        .attr("consumerName", consumer.consumerName())
                        .exception(cause)
                        .log("Failed to notify consumer");
            }
        });
    }

    @Override
    public long getFilterProcessedMsgCount() {
        return this.filterProcessedMsgs.longValue();
    }

    @Override
    public long getFilterAcceptedMsgCount() {
        return this.filterAcceptedMsgs.longValue();
    }

    @Override
    public long getFilterRejectedMsgCount() {
        return this.filterRejectedMsgs.longValue();
    }

    @Override
    public long getFilterRescheduledMsgCount() {
        return this.filterRescheduledMsgs.longValue();
    }

    @Override
    public long getDispatchThrottledMsgEventsBySubscriptionLimit() {
        return dispatchThrottledMsgEventsBySubscriptionLimit.longValue();
    }

    @Override
    public long getDispatchThrottledBytesBySubscriptionLimit() {
        return dispatchThrottledBytesEventsBySubscriptionLimit.longValue();
    }

    @Override
    public long getDispatchThrottledMsgEventsByTopicLimit() {
        return dispatchThrottledMsgEventsByTopicLimit.longValue();
    }

    @Override
    public long getDispatchThrottledBytesEventsByTopicLimit() {
        return dispatchThrottledBytesEventsByTopicLimit.longValue();
    }

    @Override
    public long getDispatchThrottledMsgEventsByBrokerLimit() {
        return dispatchThrottledMsgEventsByBrokerLimit.longValue();
    }

    @Override
    public long getDispatchThrottledBytesEventsByBrokerLimit() {
        return dispatchThrottledBytesEventsByBrokerLimit.longValue();
    }

    protected final void updatePendingBytesToDispatch(long size) {
        PENDING_BYTES_TO_DISPATCH.add(size);
    }

    protected int getNumberOfMessagesInBatch(Entry entry) {
        MessageMetadata msgMetadata = entry.getMessageMetadata();
        if (msgMetadata == null) {
            msgMetadata = Commands.peekMessageMetadata(entry.getDataBuffer(), subscription.toString(), -1);
        }
        if (msgMetadata == null) {
            return -1;
        } else {
            return getNumMessagesInBatch(msgMetadata, entry.getDataBuffer());
        }
    }

    /**
     * Returns the number of messages in the entry as stated by its {@code num_messages_in_batch} metadata field,
     * or {@code 0} if the value is invalid (see {@link #hasValidNumMessagesInBatch}). Such entries are skipped in
     * {@code filterEntriesForConsumer}, so they must not count towards message estimates either.
     */
    protected static int getNumMessagesInBatch(MessageMetadata msgMetadata, ByteBuf metadataAndPayload) {
        return hasValidNumMessagesInBatch(msgMetadata, metadataAndPayload) ? msgMetadata.getNumMessagesInBatch() : 0;
    }

    /**
     * Checks that the {@code num_messages_in_batch} metadata field of an entry is within the range of message
     * counts that the entry can hold.
     *
     * <p>The field is set by the producer and the broker stores it without validation. In a batched entry, each
     * message is serialized as a 4-byte size, its {@code SingleMessageMetadata} and its payload, so a batch payload
     * of {@code B} bytes holds at most {@code B / 4} messages. For an entry that is neither compressed nor
     * encrypted, {@code B} is the size of the stored payload. For a compressed or encrypted entry, {@code B} is
     * bounded by the larger of the stored payload size and the {@code uncompressed_size} metadata field; when that
     * field isn't set, no upper bound is applied.
     *
     * @param msgMetadata the message metadata of the entry
     * @param metadataAndPayload the entry data, starting at the broker entry metadata, checksum or message
     *                           metadata; its reader index is left unchanged
     * @return true if the value isn't negative and doesn't exceed the number of messages that fit in the entry
     */
    @VisibleForTesting
    static boolean hasValidNumMessagesInBatch(MessageMetadata msgMetadata, ByteBuf metadataAndPayload) {
        int numMessagesInBatch = msgMetadata.getNumMessagesInBatch();
        if (numMessagesInBatch <= 1) {
            return numMessagesInBatch >= 0;
        }
        long maxBatchPayloadSize = getPayloadSize(metadataAndPayload);
        if (msgMetadata.getCompression() != CompressionType.NONE || msgMetadata.getEncryptionKeysCount() > 0
                || msgMetadata.hasEncryptionParam()) {
            long uncompressedSize = Integer.toUnsignedLong(msgMetadata.getUncompressedSize());
            if (uncompressedSize == 0) {
                return true;
            }
            maxBatchPayloadSize = Math.max(maxBatchPayloadSize, uncompressedSize);
        }
        return numMessagesInBatch <= maxBatchPayloadSize / MIN_SERIALIZED_BATCHED_MESSAGE_SIZE;
    }

    private static int getPayloadSize(ByteBuf metadataAndPayload) {
        int readerIndex = metadataAndPayload.readerIndex();
        try {
            Commands.skipMessageMetadata(metadataAndPayload);
            return metadataAndPayload.readableBytes();
        } finally {
            metadataAndPayload.readerIndex(readerIndex);
        }
    }
}
