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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.broker.service.StickyKeyConsumerSelector.STICKY_KEY_HASH_NOT_SET;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.util.concurrent.AtomicDouble;
import io.github.merlimat.slog.Logger;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Promise;
import io.opentelemetry.api.common.Attributes;
import it.unimi.dsi.fastutil.objects.ObjectIntPair;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Collectors;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.authentication.AuthenticationDataSubscription;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandConsumerStatsResponse;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.KeyLongValue;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.stats.Rate;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.LongArrayAckSets;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;

/**
 * A Consumer is a consumer currently connected and associated with a Subscription.
 */
public class Consumer {

    private static final Logger LOG = Logger.get(Consumer.class);
    private static final int PENDING_ACK_NOT_FOUND = PendingAcksMap.PENDING_ACK_NOT_FOUND;
    private final Logger log;

    private final Subscription subscription;
    private final SubType subType;
    private final TransportCnx cnx;
    private final String appId;
    private final String topicName;
    private final int partitionIdx;

    private final long consumerId;
    private final int priorityLevel;
    private final boolean readCompacted;
    private final String consumerName;
    private final Rate msgOut;
    private final Rate msgRedeliver;
    private final LongAdder msgOutCounter;
    private final LongAdder msgRedeliverCounter;
    private final LongAdder bytesOutCounter;
    private final LongAdder messageAckCounter;
    private final Rate messageAckRate;

    private final AtomicBoolean usageCountReleased = new AtomicBoolean();
    private volatile long firstMessagesSentTimestamp;
    private volatile long lastConsumedTimestamp;
    private volatile long lastAckedTimestamp;
    private volatile long firstConsumedFlowTimestamp;
    private volatile long lastConsumedFlowTimestamp;
    private Rate chunkedMessageRate;
    private long lastRatesUpdateNanos = System.nanoTime();

    // Represents how many messages we can safely send to the consumer without
    // overflowing its receiving queue. The consumer will use Flow commands to
    // increase its availability
    private static final AtomicIntegerFieldUpdater<Consumer> MESSAGE_PERMITS_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Consumer.class, "messagePermits");
    private volatile int messagePermits = 0;
    /**
     * Guards Flow permit accounting and blocked-consumer state transitions. A Flow command increases the consumer
     * permits before the dispatcher processes the corresponding update asynchronously. Consumer removal can happen
     * between those two operations, so {@link #messagePermits} and {@link #pendingDispatcherFlowPermits} must be
     * observed consistently when calculating how many permits are already included in the dispatcher total.
     *
     * <p>Routing a Flow command to either {@link #messagePermits} or
     * {@link #permitsReceivedWhileConsumerBlocked} must also be atomic with blocking and unblocking the consumer.
     * Otherwise an unblock can drain the blocked permits immediately before a concurrent Flow command adds to them,
     * leaving those permits stranded while the consumer is unblocked.
     *
     * <p>The dispatcher callback is invoked only after this lock is released. This avoids holding the lock while
     * calling into the subscription and preserves the lock order used by dispatcher flow processing and removal.
     */
    private final Object flowPermitAccountingLock = new Object();
    private int pendingDispatcherFlowPermits = 0;
    // It starts keep tracking of messagePermits once consumer gets blocked, as consumer needs two separate counts:
    // messagePermits (1) before and (2) after being blocked: to dispatch only blockedPermit number of messages at the
    // time of redelivery
    private static final AtomicIntegerFieldUpdater<Consumer> PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Consumer.class, "permitsReceivedWhileConsumerBlocked");
    private volatile int permitsReceivedWhileConsumerBlocked = 0;

    private final PendingAcksMap pendingAcks;

    private final ConsumerStatsImpl stats;

    private final boolean isDurable;

    private final boolean isPersistentTopic;

    private static final AtomicIntegerFieldUpdater<Consumer> UNACKED_MESSAGES_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Consumer.class, "unackedMessages");
    private volatile int unackedMessages = 0;
    private volatile boolean blockedConsumerOnUnackedMsgs = false;

    private final Map<String, String> metadata;
    private final String consumerInstanceId;

    private final KeySharedMeta keySharedMeta;

    /**
     * It starts keep tracking the average messages per entry.
     * The initial value is 0, when new value comes, it will update with
     * avgMessagesPerEntry = avgMessagePerEntry * avgPercent + (1 - avgPercent) * new Value.
     */
    private final AtomicDouble avgMessagesPerEntry = new AtomicDouble(0);
    private static final long [] EMPTY_ACK_SET = new long[0];

    private static final double avgPercent = 0.9;
    private final String clientAddress; // IP address only, no port number included
    private final MessageId startMessageId;
    @Getter
    @Setter
    private boolean rollbackRequested;
    private final boolean isAcknowledgmentAtBatchIndexLevelEnabled;

    @Getter
    @Setter
    private volatile long consumerEpoch;

    private long negativeUnackedMsgsTimestamp;

    @Getter
    private final SchemaType schemaType;

    @Getter
    private final Instant connectedSince = Instant.now();

    private volatile Attributes openTelemetryAttributes;
    private static final AtomicReferenceFieldUpdater<Consumer, Attributes> OPEN_TELEMETRY_ATTRIBUTES_FIELD_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(Consumer.class, Attributes.class, "openTelemetryAttributes");

    /** Broker interceptor create/close lifecycle state, see {@link BrokerInterceptorLifecycle}. */
    private volatile int brokerInterceptorState = BrokerInterceptorLifecycle.NEW;
    private static final AtomicIntegerFieldUpdater<Consumer> BROKER_INTERCEPTOR_STATE_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(Consumer.class, "brokerInterceptorState");
    /**
     * Bit i is set when interceptor i (see {@code BrokerInterceptors}) returned normally from {@code consumerCreated}.
     * Bits for interceptors 64 and up go in {@link #brokerInterceptorCreatedOverflow}, which stays null unless more
     * than 64 interceptors are configured. Both are written on the connection event loop before the transition to
     * CREATED, which publishes them.
     */
    private long brokerInterceptorCreatedMask;
    private long[] brokerInterceptorCreatedOverflow;

    @Getter
    @Setter
    private volatile PendingAcksMap.PendingAcksAddHandler pendingAcksAddHandler;
    @Getter
    @Setter
    private volatile PendingAcksMap.PendingAcksRemoveHandler pendingAcksRemoveHandler;

    @Getter
    @Setter
    private volatile java.util.function.BiConsumer<Consumer, ConsumerStatsImpl> drainingHashesConsumerStatsUpdater;

    public Consumer(Subscription subscription, SubType subType, String topicName, long consumerId,
                    int priorityLevel, String consumerName,
                    boolean isDurable, TransportCnx cnx, String appId,
                    Map<String, String> metadata, boolean readCompacted,
                    KeySharedMeta keySharedMeta, MessageId startMessageId, long consumerEpoch) {
        this(subscription, subType, topicName, consumerId, priorityLevel, consumerName, isDurable, cnx, appId,
                metadata, readCompacted, keySharedMeta, startMessageId, consumerEpoch, null);
    }

    public Consumer(Subscription subscription, SubType subType, String topicName, long consumerId,
                    int priorityLevel, String consumerName,
                    boolean isDurable, TransportCnx cnx, String appId,
                    Map<String, String> metadata, boolean readCompacted,
                    KeySharedMeta keySharedMeta, MessageId startMessageId,
                    long consumerEpoch, SchemaType schemaType) {
        this(subscription, subType, topicName, consumerId, priorityLevel, consumerName, isDurable, cnx, appId,
                metadata, readCompacted, keySharedMeta, startMessageId, consumerEpoch, schemaType, null);
    }

    public Consumer(Subscription subscription, SubType subType, String topicName, long consumerId,
                    int priorityLevel, String consumerName,
                    boolean isDurable, TransportCnx cnx, String appId,
                    Map<String, String> metadata, boolean readCompacted,
                    KeySharedMeta keySharedMeta, MessageId startMessageId,
                    long consumerEpoch, SchemaType schemaType, String consumerInstanceId) {
        this.subscription = subscription;
        this.subType = subType;
        this.topicName = topicName;
        this.partitionIdx = TopicName.getPartitionIndex(topicName);
        this.consumerId = consumerId;
        this.priorityLevel = priorityLevel;
        this.readCompacted = readCompacted;
        this.consumerName = consumerName;
        this.isDurable = isDurable;
        this.isPersistentTopic = subscription.getTopic() instanceof PersistentTopic;
        this.keySharedMeta = keySharedMeta;
        this.cnx = cnx;
        this.log = LOG.with()
                .attr("topic", topicName)
                .attr("subscription", subscription.getName())
                .attr("consumerId", consumerId)
                .attr("consumerName", consumerName)
                .attr("cnx", cnx)
                .build();
        this.msgOut = new Rate();
        this.chunkedMessageRate = new Rate();
        this.msgRedeliver = new Rate();
        this.msgRedeliverCounter = new LongAdder();
        this.bytesOutCounter = new LongAdder();
        this.msgOutCounter = new LongAdder();
        this.messageAckCounter = new LongAdder();
        this.messageAckRate = new Rate();
        this.appId = appId;

        // Ensure we start from compacted view
        this.startMessageId = (readCompacted && startMessageId == null) ? MessageId.earliest : startMessageId;

        PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER.set(this, 0);
        MESSAGE_PERMITS_UPDATER.set(this, 0);
        UNACKED_MESSAGES_UPDATER.set(this, 0);

        this.consumerInstanceId = subType == SubType.Failover ? consumerInstanceId : null;
        this.metadata = metadata != null ? metadata : Collections.emptyMap();

        stats = new ConsumerStatsImpl();
        stats.setAddress(cnx.clientSourceAddressAndPort());
        stats.consumerName = consumerName;
        stats.appId = appId;
        stats.setConnectedSince(DateFormatter.format(connectedSince));
        stats.setClientVersion(cnx.getClientVersion());
        stats.metadata = this.metadata;

        if (Subscription.isIndividualAckMode(subType)) {
            this.pendingAcks = new PendingAcksMap(this, this::getPendingAcksAddHandler,
                    this::getPendingAcksRemoveHandler);
        } else {
            // We don't need to keep track of pending acks if the subscription is not shared
            this.pendingAcks = null;
        }

        this.clientAddress = cnx.clientSourceAddress();
        this.consumerEpoch = consumerEpoch;
        this.isAcknowledgmentAtBatchIndexLevelEnabled = subscription.getTopic().getBrokerService()
                .getPulsar().getConfiguration().isAcknowledgmentAtBatchIndexLevelEnabled();

        this.schemaType = schemaType;

        OPEN_TELEMETRY_ATTRIBUTES_FIELD_UPDATER.set(this, null);
    }

    @VisibleForTesting
    Consumer(String consumerName, int availablePermits) {
        this.subscription = null;
        this.subType = null;
        this.cnx = null;
        this.appId = null;
        this.topicName = null;
        this.partitionIdx = 0;
        this.consumerId = 0L;
        this.priorityLevel = 0;
        this.readCompacted = false;
        this.consumerName = consumerName;
        this.msgOut = null;
        this.msgRedeliver = null;
        this.msgRedeliverCounter = null;
        this.msgOutCounter = null;
        this.bytesOutCounter = null;
        this.messageAckCounter = null;
        this.messageAckRate = null;
        this.pendingAcks = null;
        this.stats = null;
        this.isDurable = false;
        this.isPersistentTopic = false;
        this.metadata = null;
        this.consumerInstanceId = null;
        this.keySharedMeta = null;
        this.clientAddress = null;
        this.startMessageId = null;
        this.isAcknowledgmentAtBatchIndexLevelEnabled = false;
        this.schemaType = null;
        this.log = LOG.with().attr("consumerName", consumerName).build();
        MESSAGE_PERMITS_UPDATER.set(this, availablePermits);
        OPEN_TELEMETRY_ATTRIBUTES_FIELD_UPDATER.set(this, null);
    }

    public SubType subType() {
        return subType;
    }

    public long consumerId() {
        return consumerId;
    }

    public String consumerName() {
        return consumerName;
    }

    void notifyActiveConsumerChange(Consumer activeConsumer) {
        log.debug()
                .attr("activeConsumer", activeConsumer)
                .log("Notifying new active consumer for subscription");
        cnx.getCommandSender().sendActiveConsumerChange(consumerId, this == activeConsumer);
    }

    public boolean readCompacted() {
        return readCompacted;
    }

    public Future<Void> sendMessages(final List<? extends Entry> entries, EntryBatchSizes batchSizes,
                                     EntryBatchIndexesAcks batchIndexesAcks,
                                     int totalMessages, long totalBytes, long totalChunkedMessages,
                                     RedeliveryTracker redeliveryTracker) {
        return sendMessages(entries, batchSizes, batchIndexesAcks, totalMessages, totalBytes,
                totalChunkedMessages, redeliveryTracker, DEFAULT_CONSUMER_EPOCH);
    }

    public Future<Void> sendMessages(final List<? extends Entry> entries, EntryBatchSizes batchSizes,
                                     EntryBatchIndexesAcks batchIndexesAcks,
                                     int totalMessages, long totalBytes, long totalChunkedMessages,
                                     RedeliveryTracker redeliveryTracker, long epoch) {
        return sendMessages(entries, null, batchSizes, batchIndexesAcks, totalMessages, totalBytes,
                totalChunkedMessages, redeliveryTracker, epoch);
    }

    /**
     * Dispatch a list of entries to the consumer. <br/>
     * <b>It is also responsible to release entries data and recycle entries object.</b>
     *
     * @return a SendMessageInfo object that contains the detail of what was sent to consumer
     */
    public Future<Void> sendMessages(final List<? extends Entry> entries,
                                     final List<Integer> stickyKeyHashes,
                                     EntryBatchSizes batchSizes,
                                     EntryBatchIndexesAcks batchIndexesAcks,
                                     int totalMessages,
                                     long totalBytes,
                                     long totalChunkedMessages,
                                     RedeliveryTracker redeliveryTracker,
                                     long epoch) {
        this.lastConsumedTimestamp = System.currentTimeMillis();

        if (entries.isEmpty() || totalMessages == 0) {
            log.debug("List of messages is empty, triggering write future immediately");
            batchSizes.recyle();
            if (batchIndexesAcks != null) {
                batchIndexesAcks.recycle();
            }
            final Promise<Void> writePromise = cnx.newPromise();
            writePromise.setSuccess(null);
            return writePromise;
        }
        int unackedMessages = totalMessages;
        int totalEntries = 0;

        for (int i = 0; i < entries.size(); i++) {
            Entry entry = entries.get(i);
            if (entry != null) {
                totalEntries++;
                // Note
                // Must ensure that the message is written to the pendingAcks before sent is first,
                // because this consumer is possible to disconnect at this time.
                if (pendingAcks != null) {
                    int batchSize = batchSizes.getBatchSize(i);
                    int stickyKeyHash;
                    if (stickyKeyHashes == null) {
                        if (entry instanceof EntryAndMetadata entryAndMetadata) {
                            stickyKeyHash = entryAndMetadata.getCachedStickyKeyHash();
                        } else {
                            stickyKeyHash = STICKY_KEY_HASH_NOT_SET;
                        }
                    } else {
                        stickyKeyHash = stickyKeyHashes.get(i);
                    }
                    boolean sendingAllowed;
                    long[] ackSet = batchIndexesAcks == null ? null : batchIndexesAcks.getAckSet(i);
                    int remainingUnacked;
                    if (ackSet != null) {
                        remainingUnacked = LongArrayAckSets.cardinality(ackSet);
                        unackedMessages -= (batchSize - remainingUnacked);
                    } else {
                        remainingUnacked = batchSize;
                    }
                    int replacedRemainingUnacked =
                            pendingAcks.addPendingAckAndGetReplaced(entry.getLedgerId(), entry.getEntryId(),
                                    remainingUnacked, stickyKeyHash);
                    sendingAllowed = replacedRemainingUnacked != PendingAcksMap.PENDING_ACK_ADD_NOT_ALLOWED;
                    if (replacedRemainingUnacked > 0) {
                        // The entry is sent again while it is still pending, for example after an aborted
                        // transaction. Its replaced remaining count is already in unackedMessages.
                        unackedMessages -= replacedRemainingUnacked;
                    }
                    if (!sendingAllowed) {
                        // sending isn't allowed when pending acks doesn't accept adding the entry
                        // this happens when Key_Shared draining hashes contains the stickyKeyHash
                        // because of race conditions, it might be resolved at the time of sending
                        totalEntries--;
                        // the entry never entered pendingAcks, so no ack can ever decrement it
                        unackedMessages -= remainingUnacked;
                        entries.set(i, null);
                        entry.release();
                        log.debug()
                                .attr("ledgerId", entry.getLedgerId())
                                .attr("entryId", entry.getEntryId())
                                .attr("batchSize", batchSize)
                                .log("Skipping sending of entry since adding to pending acks failed");
                    } else {
                        log.debug()
                                .attr("ledgerId", entry.getLedgerId())
                                .attr("entryId", entry.getEntryId())
                                .attr("batchSize", batchSize)
                                .log("Added entry to pendingAcks");
                    }
                }
            }
        }

        // calculate avg message per entry
        updateAvgMessagesPerEntry(totalMessages, totalEntries);

        // reduce permit and increment unackedMsg count with total number of messages in batch-msgs
        int ackedCount = batchIndexesAcks == null ? 0 : batchIndexesAcks.getTotalAckedIndexCount();
        MESSAGE_PERMITS_UPDATER.addAndGet(this, ackedCount - totalMessages);
        log.debug()
                .attr("ackedCount", ackedCount)
                .attr("totalMessages", totalMessages)
                .attr("avgMessagesPerEntry", avgMessagesPerEntry.get())
                .log("Added minus messages to MESSAGE_PERMITS_UPDATER");
        incrementUnackedMessages(unackedMessages);
        Future<Void> writeAndFlushPromise =
                cnx.getCommandSender().sendMessagesToConsumer(consumerId, topicName, subscription, partitionIdx,
                        entries, batchSizes, batchIndexesAcks, redeliveryTracker, epoch);
        writeAndFlushPromise.addListener(status -> {
            // only increment counters after the messages have been successfully written to the TCP/IP connection
            if (status.isSuccess()) {
                if (firstMessagesSentTimestamp == 0) {
                    firstMessagesSentTimestamp =  System.currentTimeMillis();
                }
                msgOut.recordMultipleEvents(totalMessages, totalBytes);
                msgOutCounter.add(totalMessages);
                bytesOutCounter.add(totalBytes);
                chunkedMessageRate.recordMultipleEvents(totalChunkedMessages, 0);
            } else {
                log.debug()
                        .exceptionMessage(status.cause())
                        .log("Sent messages to client failed by IO exception, closing the connection");
            }
        });
        return writeAndFlushPromise;
    }

    private void incrementUnackedMessages(int unackedMessages) {
        if (!Subscription.isIndividualAckMode(subType)) {
            return;
        }

        int updatedUnackedMessages = addAndGetUnackedMessages(unackedMessages);
        int maxUnackedMessages = getMaxUnackedMessages();
        if (maxUnackedMessages <= 0 || updatedUnackedMessages < maxUnackedMessages) {
            return;
        }

        if (!shouldTrackPendingDispatcherFlowPermits()) {
            blockConsumerIfUnackedLimitReached();
            return;
        }

        synchronized (flowPermitAccountingLock) {
            // An ACK can reduce the count after the lock-free candidate check. Recheck while holding the same lock
            // used by unblock so an old dispatch-side snapshot cannot publish a permanently stale blocked state.
            blockConsumerIfUnackedLimitReached();
        }
    }

    @VisibleForTesting
    void incrementUnackedMessagesForTesting(int unackedMessages) {
        incrementUnackedMessages(unackedMessages);
    }

    @VisibleForTesting
    void decrementUnackedMessagesAndReconcileBlockedStateForTesting(int messagesToRemove) {
        decrementUnackedMessagesAndReconcileBlockedState(messagesToRemove);
    }

    void notifyChannelWritable() {
        subscription.notifyChannelWritable(this);
    }

    public boolean isWritable() {
        return cnx.isWritable();
    }

    /**
     * Whether the caller is to take this consumer off its topic's usage count: true for the first caller only, as
     * the consumer's removal from its subscription and a failed subscribe can both happen.
     */
    public boolean releaseUsageCount() {
        return usageCountReleased.compareAndSet(false, true);
    }

    /**
     * Close the consumer if: a. the connection is dropped b. connection is open (graceful close) and there are no
     * pending message acks
     */
    public void close() throws BrokerServiceException {
        close(false);
    }

    public void close(boolean isResetCursor) throws BrokerServiceException {
        try {
            subscription.removeConsumer(this, isResetCursor);
            cnx.removedConsumer(this);
        } finally {
            // removeConsumer throws when the dispatcher no longer has this consumer (e.g. Exclusive/Failover), which
            // must not suppress the close callback: this is the only place it is sent.
            // Broker-initiated close can run under dispatcher/subscription locks; notify off the connection thread.
            // Interceptor close is idempotent via claimBrokerInterceptorClose; repeat closes are required for
            // STICKY Key_Shared selector cleanup when subscribe and disconnect race.
            cnx.scheduleNotifyConsumerClosed(this);
        }
    }

    /**
     * Internal broker API, not for plugin use: records that interceptor {@code interceptorIndex} returned normally from
     * {@code consumerCreated}, so it receives the matching close callback. Called by {@code BrokerInterceptors}.
     */
    public void markBrokerInterceptorCreatedNotified(int interceptorIndex) {
        if (interceptorIndex < Long.SIZE) {
            brokerInterceptorCreatedMask |= 1L << interceptorIndex;
        } else {
            brokerInterceptorCreatedOverflow = BrokerInterceptorLifecycle.setOverflowBit(
                    brokerInterceptorCreatedOverflow, interceptorIndex);
        }
    }

    /** Internal broker API, not for plugin use. See {@link #markBrokerInterceptorCreatedNotified(int)}. */
    public boolean wasBrokerInterceptorCreatedNotified(int interceptorIndex) {
        return BrokerInterceptorLifecycle.isCreatedBitSet(brokerInterceptorCreatedMask,
                brokerInterceptorCreatedOverflow, interceptorIndex);
    }

    /** See {@link BrokerInterceptorLifecycle#startCreate}. */
    boolean startBrokerInterceptorCreate() {
        return BrokerInterceptorLifecycle.startCreate(BROKER_INTERCEPTOR_STATE_UPDATER, this);
    }

    /** See {@link BrokerInterceptorLifecycle#finishCreate}. */
    boolean finishBrokerInterceptorCreate() {
        return BrokerInterceptorLifecycle.finishCreate(BROKER_INTERCEPTOR_STATE_UPDATER, this);
    }

    /** See {@link BrokerInterceptorLifecycle#claimClose}; true only if some {@code consumerCreated} succeeded. */
    boolean claimBrokerInterceptorClose() {
        return BrokerInterceptorLifecycle.claimClose(BROKER_INTERCEPTOR_STATE_UPDATER, this)
                && (brokerInterceptorCreatedMask != 0 || brokerInterceptorCreatedOverflow != null);
    }

    public void disconnect() {
        disconnect(false);
    }

    public void disconnect(boolean isResetCursor) {
        disconnect(isResetCursor, Optional.empty());
    }

    public void disconnect(boolean isResetCursor, Optional<BrokerLookupData> assignedBrokerLookupData) {
        log.info("Disconnecting consumer");
        cnx.closeConsumer(this, assignedBrokerLookupData);
        try {
            close(isResetCursor);
        } catch (BrokerServiceException e) {
            log.warn().exception(e).log("Consumer was already closed");
        }
    }

    public void doUnsubscribe(final long requestId, boolean force) {
        subscription.doUnsubscribe(this, force).thenAccept(v -> {
            log.info("Unsubscribed successfully");
            // close() on the doUnsubscribe path already scheduled consumerClosed on the connection thread.
            cnx.getCommandSender().sendSuccessResponse(requestId);
        }).exceptionally(exception -> {
            log.warn().exception(exception).log("Unsubscribe failed");
            cnx.getCommandSender().sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(exception),
                    exception.getCause().getMessage());
            return null;
        });
    }

    public CompletableFuture<Void> messageAcked(CommandAck ack) {
        return messageAcked(ack, false);
    }

    public CompletableFuture<Void> messageAcked(CommandAck ack, boolean requirePersistedAck) {
        CompletableFuture<Long> future;

        this.lastAckedTimestamp = System.currentTimeMillis();
        Map<String, Long> properties = Collections.emptyMap();
        if (ack.getPropertiesCount() > 0) {
            properties = ack.getPropertiesList().stream()
                .collect(Collectors.toMap(KeyLongValue::getKey, KeyLongValue::getValue));
        }

        if (ack.getAckType() == AckType.Cumulative) {
            if (ack.getMessageIdsCount() != 1) {
                log.warn("Received multi-message ack");
                return CompletableFuture.completedFuture(null);
            }

            if (Subscription.isIndividualAckMode(subType)) {
                log.warn("Received cumulative ack on shared subscription, ignoring");
                return CompletableFuture.completedFuture(null);
            }

            Position position;
            MessageIdData msgId = ack.getMessageIdAt(0);
            if (msgId.getAckSetsCount() > 0) {
                long[] ackSets = new long[msgId.getAckSetsCount()];
                for (int j = 0; j < msgId.getAckSetsCount(); j++) {
                    ackSets[j] = msgId.getAckSetAt(j);
                }
                position = AckSetStateUtil.createPositionWithAckSet(msgId.getLedgerId(), msgId.getEntryId(), ackSets);
            } else {
                position = PositionFactory.create(msgId.getLedgerId(), msgId.getEntryId());
            }

            List<Position> positionsAcked = Collections.singletonList(position);
            if (ack.hasTxnidMostBits() && ack.hasTxnidLeastBits()) {
                future = transactionCumulativeAcknowledge(ack.getTxnidMostBits(),
                        ack.getTxnidLeastBits(), positionsAcked)
                        .thenApply(unused -> 1L);
            } else if (requirePersistedAck) {
                future = subscription.acknowledgeMessageAsync(positionsAcked, AckType.Cumulative, properties)
                        .thenApply(unused -> 1L);
            } else {
                subscription.acknowledgeMessageAsync(positionsAcked, AckType.Cumulative, properties);
                future = CompletableFuture.completedFuture(1L);
            }
        } else {
            future = individualAck(ack, properties, requirePersistedAck);
        }

        return future
                .thenApply(v -> {
                    this.messageAckRate.recordEvent(v);
                    this.messageAckCounter.add(v);
                    return null;
                });
    }

    /**
     * Handles individual acknowledgments, with or without a transaction.
     *
     * <p>Non-transactional acks defer pending ack state updates until persistence succeeds.
     * Transactional acks immediately apply pending ack state updates (preserving the original
     * timing behavior), and additionally schedule per-position cleanup on txn storage completion.
     */
    private CompletableFuture<Long> individualAck(CommandAck ack, Map<String, Long> properties,
                                                  boolean requirePersistedAck) {
        boolean hasTxn = ack.hasTxnidLeastBits() && ack.hasTxnidMostBits();

        if (hasTxn && !isTransactionEnabled()) {
            return FutureUtil.failedFuture(
                    new BrokerServiceException.NotAllowedException("Server don't support transaction ack!"));
        }

        // Txn path needs consumer+position+batchSize tuples for transactionIndividualAcknowledge.
        List<Pair<Consumer, MutablePair<Position, Integer>>> txnPositions =
                hasTxn ? new ArrayList<>() : null;
        // Non-txn path needs plain positions for acknowledgeMessageAsync.
        List<Position> nonTxnPositions = hasTxn ? null : new ArrayList<>(ack.getMessageIdsCount());
        // Deferred completions for non-txn (applied after persistence).
        PendingAckCompletions pendingAckCompletions =
                hasTxn ? null : new PendingAckCompletions(ack.getMessageIdsCount());
        long totalAckCount = 0;

        for (int i = 0; i < ack.getMessageIdsCount(); i++) {
            MessageIdData msgId = ack.getMessageIdAt(i);
            boolean hasAckSet = msgId.getAckSetsCount() > 0;
            // the common case, this consumer's own pending ack, without allocating a pair
            int ownRemainingUnacked = Subscription.isIndividualAckMode(subType)
                    ? getPendingAcks().getRemainingUnacked(msgId.getLedgerId(), msgId.getEntryId())
                    : PENDING_ACK_NOT_FOUND;
            ObjectIntPair<Consumer> ackOwnerConsumerAndBatchSize = ownRemainingUnacked != PENDING_ACK_NOT_FOUND
                    ? null : getAckOwnerConsumerAndBatchSize(msgId.getLedgerId(), msgId.getEntryId());
            Consumer ackOwnerConsumer =
                    ackOwnerConsumerAndBatchSize != null ? ackOwnerConsumerAndBatchSize.left() : this;

            if (hasTxn) {
                // Transactional: use batch size from message ID (not from pendingAcks, which may not
                // exist for non-Shared subscriptions). PendingAckHandleImpl needs the actual batch size
                // to correctly track ack set state.
                int batchSize = msgId.hasBatchSize() ? msgId.getBatchSize() : 0;
                Position position = AckSetStateUtil.createPositionWithAckSet(
                        msgId.getLedgerId(), msgId.getEntryId(), null);
                long ackedCount;
                if (hasAckSet) {
                    long[] ackSets = new long[msgId.getAckSetsCount()];
                    for (int j = 0; j < msgId.getAckSetsCount(); j++) {
                        ackSets[j] = msgId.getAckSetAt(j);
                    }
                    AckSetStateUtil.getAckSetState(position).setAckSet(ackSets);
                    ackedCount = getAckedCountForTransactionAck(batchSize, ackSets);
                } else {
                    ackedCount = 1;
                }
                txnPositions.add(Pair.of(ackOwnerConsumer, MutablePair.of(position, batchSize)));

                // If the transaction is later aborted, PendingAckHandleImpl removes the pending ack of the
                // entry from the consumers and the dispatcher redelivers it, which counts it again.
                if (hasAckSet && ackedCount > 0) {
                    boolean updated = ackOwnerConsumer.updateRemainingUnacked(
                            position.getLedgerId(), position.getEntryId(), (int) ackedCount);
                    if (updated) {
                        ackOwnerConsumer.decrementUnackedMessagesAndReconcileBlockedState((int) ackedCount);
                    }
                } else if (!hasAckSet) {
                    int removed = ackOwnerConsumer.removePendingAckAndGetRemainingUnacked(
                            position.getLedgerId(), position.getEntryId());
                    if (removed != PENDING_ACK_NOT_FOUND) {
                        ackOwnerConsumer.decrementUnackedMessagesAndReconcileBlockedState(removed);
                    }
                }

                totalAckCount += ackedCount;
            } else {
                // Non-transactional: build position and compute acked count, defer state updates.
                Position position = buildPosition(msgId);
                int batchSize = ackOwnerConsumerAndBatchSize != null
                        ? ackOwnerConsumerAndBatchSize.rightInt() : ownRemainingUnacked;
                long ackedCount = computeAckedCount(msgId, position, ackOwnerConsumer, batchSize);

                nonTxnPositions.add(position);
                pendingAckCompletions.add(ackOwnerConsumer, position, hasAckSet, ackedCount);
                totalAckCount += ackedCount;
            }

            if (ack.hasValidationError()) {
                checkAckValidationError(ack, getAckPosition(hasTxn, msgId));
            }
        }

        final long finalTotalAckCount = totalAckCount;

        if (hasTxn) {
            CompletableFuture<Void> txnFuture = transactionIndividualAcknowledge(
                    ack.getTxnidMostBits(), ack.getTxnidLeastBits(),
                    txnPositions.stream().map(Pair::getRight).collect(Collectors.toCollection(ArrayList::new)));
            if (Subscription.isIndividualAckMode(subType)) {
                txnFuture.whenComplete((v, e) ->
                        txnPositions.forEach(positionPair -> {
                            Consumer ackOwnerConsumer = positionPair.getLeft();
                            MutablePair<Position, Integer> posAndBatch = positionPair.getRight();
                            if (AckSetStateUtil.hasAckSet(posAndBatch.getLeft())) {
                                if (((PersistentSubscription) subscription)
                                        .checkIsCanDeleteConsumerPendingAck(posAndBatch.left)) {
                                    removePendingAcks(ackOwnerConsumer, posAndBatch.left);
                                }
                            }
                        }));
            }
            return txnFuture.thenApply(__ -> finalTotalAckCount);
        }

        // Non-transactional
        CompletableFuture<Void> ackFuture = subscription.acknowledgeMessageAsync(
                nonTxnPositions, AckType.Individual, properties);
        if (requirePersistedAck) {
            return ackFuture.thenApply(unused -> {
                applyPendingAckCompletions(pendingAckCompletions);
                return finalTotalAckCount;
            });
        }
        ackFuture.thenRun(() -> applyPendingAckCompletions(pendingAckCompletions));
        return CompletableFuture.completedFuture(finalTotalAckCount);
    }

    /**
     * Get the ack position from the message ID. For txn acks the position is built without ack set,
     * for non-txn acks it includes ack set data.
     */
    private static Position getAckPosition(boolean hasTxn, MessageIdData msgId) {
        if (hasTxn) {
            return AckSetStateUtil.createPositionWithAckSet(msgId.getLedgerId(), msgId.getEntryId(), null);
        }
        if (msgId.getAckSetsCount() > 0) {
            long[] ackSets = new long[msgId.getAckSetsCount()];
            for (int j = 0; j < msgId.getAckSetsCount(); j++) {
                ackSets[j] = msgId.getAckSetAt(j);
            }
            return AckSetStateUtil.createPositionWithAckSet(msgId.getLedgerId(), msgId.getEntryId(), ackSets);
        }
        return PositionFactory.create(msgId.getLedgerId(), msgId.getEntryId());
    }


    /**
     * A command-local snapshot, independent of the position list passed to the subscription.
     * Arrays avoid allocating a completion record per message ID and reduce traversal overhead for grouped ACKs.
     * Built before starting persistence and never mutated or reused once its callback can run.
     */
    @VisibleForTesting
    static final class PendingAckCompletions {
        private final Consumer[] consumers;
        private final Position[] positions;
        private long[] batchAckedCounts;
        private int size;

        PendingAckCompletions(int capacity) {
            consumers = new Consumer[capacity];
            positions = new Position[capacity];
        }

        void add(Consumer consumer, Position position, boolean hasAckSet, long ackedCount) {
            consumers[size] = consumer;
            positions[size] = position;
            if (hasAckSet) {
                if (batchAckedCounts == null) {
                    batchAckedCounts = new long[positions.length];
                }
                // Zero denotes a whole-entry ACK. Non-positive batch deltas must not remove the entry.
                batchAckedCounts[size] = ackedCount > 0 ? ackedCount : -1;
            }
            size++;
        }

        int size() {
            return size;
        }

        Consumer consumerAt(int index) {
            return consumers[index];
        }

        Position positionAt(int index) {
            return positions[index];
        }

        boolean hasAckSetAt(int index) {
            return batchAckedCounts != null && batchAckedCounts[index] != 0;
        }

        long ackedCountAt(int index) {
            return batchAckedCounts[index];
        }
    }

    private void applyPendingAckCompletions(PendingAckCompletions pendingAckCompletions) {
        for (int i = 0; i < pendingAckCompletions.size(); i++) {
            Consumer ackOwnerConsumer = pendingAckCompletions.consumerAt(i);
            Position position = pendingAckCompletions.positionAt(i);
            boolean blockedStateReconciled = false;

            // The cursor merges batch-index ACKs even beyond a mark-delete hole. A completed batch must
            // release its pending entry and account for the remaining unacked count exactly once.
            boolean fullyAcked = !pendingAckCompletions.hasAckSetAt(i)
                    || (Subscription.isIndividualAckMode(subType)
                    && subscription instanceof PersistentSubscription persistentSubscription
                    && persistentSubscription.getCursor().isMessageDeleted(position));
            if (!fullyAcked) {
                if (pendingAckCompletions.ackedCountAt(i) > 0) {
                    boolean updated = ackOwnerConsumer.updateRemainingUnacked(
                            position.getLedgerId(), position.getEntryId(), (int) pendingAckCompletions.ackedCountAt(i));
                    if (updated) {
                        ackOwnerConsumer.decrementUnackedMessagesAndReconcileBlockedState(
                                (int) pendingAckCompletions.ackedCountAt(i));
                        blockedStateReconciled = true;
                    }
                }
            } else {
                int removed = ackOwnerConsumer.removePendingAckAndGetRemainingUnacked(
                        position.getLedgerId(), position.getEntryId());
                if (removed != PENDING_ACK_NOT_FOUND) {
                    ackOwnerConsumer.decrementUnackedMessagesAndReconcileBlockedState(removed);
                    blockedStateReconciled = true;
                }
            }
            if (!blockedStateReconciled) {
                updateBlockedConsumerOnUnackedMsgs(ackOwnerConsumer);
            }

            if (isTransactionEnabled() && Subscription.isIndividualAckMode(subType)) {
                //check if the position can remove from the consumer pending acks.
                // the bit set is empty in pending ack handle.
                if (AckSetStateUtil.hasAckSet(position)) {
                    if (((PersistentSubscription) subscription)
                            .checkIsCanDeleteConsumerPendingAck(position)) {
                        removePendingAcks(ackOwnerConsumer, position);
                    }
                }
            }
        }
    }

    /**
     * Build the position from the message id, syncing batch index ack state if needed.
     */
    private Position buildPosition(MessageIdData msgId) {
        if (msgId.getAckSetsCount() > 0) {
            long[] ackSets = new long[msgId.getAckSetsCount()];
            for (int j = 0; j < msgId.getAckSetsCount(); j++) {
                ackSets[j] = msgId.getAckSetAt(j);
            }
            Position position =
                    AckSetStateUtil.createPositionWithAckSet(msgId.getLedgerId(), msgId.getEntryId(), ackSets);
            if (isTransactionEnabled() && Subscription.isIndividualAckMode(subType)) {
                ((PersistentSubscription) subscription)
                        .syncBatchPositionBitSetForPendingAck(position);
            }
            return position;
        }
        return PositionFactory.create(msgId.getLedgerId(), msgId.getEntryId());
    }

    /**
     * Compute the number of newly acked batch indexes for batch-index level acks.
     */
    private long computeAckedCount(MessageIdData msgId, Position position, Consumer consumer, int batchSize) {
        if (msgId.getAckSetsCount() <= 0) {
            // No batch-index ack set: the entire batch is being acked.
            return batchSize;
        }

        long[] ackSets = new long[msgId.getAckSetsCount()];
        for (int j = 0; j < msgId.getAckSetsCount(); j++) {
            ackSets[j] = msgId.getAckSetAt(j);
        }
        if (!isAcknowledgmentAtBatchIndexLevelEnabled || !Subscription.isIndividualAckMode(subType)
                || !consumer.getPendingAcks().contains(position.getLedgerId(), position.getEntryId())) {
            return 0;
        }
        long[] cursorAckSet = getCursorAckSet(position);
        if (cursorAckSet == null) {
            return batchSize - LongArrayAckSets.cardinality(ackSets);
        }
        return LongArrayAckSets.cardinalityOfDifference(cursorAckSet, ackSets);
    }

    private long getAckedCountForTransactionAck(int batchSize, long[] ackSets) {
        return batchSize - LongArrayAckSets.cardinality(ackSets);
    }

    private void checkAckValidationError(CommandAck ack, Position position) {
        if (ack.hasValidationError()) {
            log.warn()
                    .attr("position", position)
                    .attr("validationError", ack.getValidationError())
                    .log("Received ack for corrupted message");
        }
    }

    /**
     * Retrieves the acknowledgment owner consumer and batch size for the specified ledgerId and entryId, among the
     * other consumers of the subscription: the caller has already looked up this consumer's pending acks.
     *
     * @param ledgerId The ID of the ledger.
     * @param entryId The ID of the entry.
     * @return {@code Pair<Consumer, BatchSize>}, this consumer and 1 when no other consumer has the pending ack
     */
    private ObjectIntPair<Consumer> getAckOwnerConsumerAndBatchSize(long ledgerId, long entryId) {
        if (Subscription.isIndividualAckMode(subType)) {
            // If there are more consumers, this step will consume more CPU, and it should be optimized later.
            for (Consumer consumer : subscription.getConsumers()) {
                if (consumer != this) {
                    int remainingUnacked = consumer.getPendingAcks().getRemainingUnacked(ledgerId, entryId);
                    if (remainingUnacked != PENDING_ACK_NOT_FOUND) {
                        return ObjectIntPair.of(consumer, remainingUnacked);
                    }
                }
            }
        }
        return ObjectIntPair.of(this, 1);
    }

    private long[] getCursorAckSet(Position position) {
        if (!(subscription instanceof PersistentSubscription)) {
            return null;
        }
        return (((PersistentSubscription) subscription).getCursor()).getDeletedBatchIndexesAsLongArray(position);
    }

    private boolean isTransactionEnabled() {
        return subscription instanceof PersistentSubscription
                && ((PersistentTopic) subscription.getTopic())
                .getBrokerService().getPulsar().getConfig().isTransactionCoordinatorEnabled();
    }

    private CompletableFuture<Void> transactionIndividualAcknowledge(
            long txnidMostBits,
            long txnidLeastBits,
            List<MutablePair<Position, Integer>> positionList) {
        if (subscription instanceof PersistentSubscription persistentSubscription) {
            if (readCompacted) {
                // A non-durable compacted cursor can still acknowledge entries from a trimmed ledger.
                // Exclude only positions that the cursor has already deleted before logging the pending ack.
                var cursor = persistentSubscription.getCursor();
                Position first = cursor.getManagedLedger().getFirstPosition();
                if (first != null) {
                    positionList.removeIf(pair -> pair.left.getLedgerId() < first.getLedgerId()
                            && cursor.isMessageDeleted(pair.left));
                    if (positionList.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                }
            }
            TxnID txnID = new TxnID(txnidMostBits, txnidLeastBits);
            return persistentSubscription.transactionIndividualAcknowledge(txnID, positionList);
        } else {
            String error = "Transaction acknowledge only support the `PersistentSubscription`.";
            log.error(error);
            return FutureUtil.failedFuture(new TransactionConflictException(error));
        }
    }

    private CompletableFuture<Void> transactionCumulativeAcknowledge(long txnidMostBits, long txnidLeastBits,
                                                                     List<Position> positionList) {
        if (!isTransactionEnabled()) {
            return FutureUtil.failedFuture(
                    new BrokerServiceException.NotAllowedException("Server don't support transaction ack!"));
        }
        if (subscription instanceof PersistentSubscription persistentSubscription) {
            if (readCompacted) {
                // A compacted consumer can receive a message whose original ledger was trimmed before the
                // subscription was created. If the cursor has already deleted that position, there is nothing
                // to append to the pending ack log or mark-delete on commit.
                var cursor = persistentSubscription.getCursor();
                Position firstPosition = cursor.getManagedLedger().getFirstPosition();
                Position position = positionList.get(0);
                if (firstPosition != null
                        && position.getLedgerId() < firstPosition.getLedgerId()
                        && cursor.isMessageDeleted(position)) {
                    return CompletableFuture.completedFuture(null);
                }
            }
            TxnID txnID = new TxnID(txnidMostBits, txnidLeastBits);
            return persistentSubscription.transactionCumulativeAcknowledge(txnID, positionList);
        } else {
            String error = "Transaction acknowledge only support the `PersistentSubscription`.";
            log.error(error);
            return FutureUtil.failedFuture(new TransactionConflictException(error));
        }
    }

    public void flowPermits(int additionalNumberOfMessages) {
        checkArgument(additionalNumberOfMessages > 0);
        final long currentTs = System.currentTimeMillis();
        if (firstConsumedFlowTimestamp == 0) {
            firstConsumedFlowTimestamp  = currentTs;
        }
        this.lastConsumedFlowTimestamp = currentTs;

        int oldPermits;
        boolean notifyDispatcher;
        boolean blocked;
        if (shouldTrackPendingDispatcherFlowPermits()) {
            synchronized (flowPermitAccountingLock) {
                blockConsumerIfUnackedLimitReached();
                blocked = blockedConsumerOnUnackedMsgs;
                if (blocked) {
                    beforeAddingBlockedFlowPermits();
                    oldPermits = PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER
                            .getAndAdd(this, additionalNumberOfMessages);
                    notifyDispatcher = false;
                } else {
                    oldPermits = addPermitsPendingDispatcherUpdateLocked(additionalNumberOfMessages);
                    notifyDispatcher = true;
                }
            }
        } else {
            // Exclusive, Failover, and non-persistent consumers keep their lock-free Flow path.
            blockConsumerIfUnackedLimitReached();
            blocked = blockedConsumerOnUnackedMsgs;
            if (blocked) {
                beforeAddingBlockedFlowPermits();
                oldPermits = PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER
                        .getAndAdd(this, additionalNumberOfMessages);
                notifyDispatcher = false;
            } else {
                oldPermits = MESSAGE_PERMITS_UPDATER.getAndAdd(this, additionalNumberOfMessages);
                notifyDispatcher = true;
            }
        }

        if (notifyDispatcher) {
            log.debug()
                    .attr("additionalNumberOfMessages", additionalNumberOfMessages)
                    .log("Added message permits before updating dispatcher");
            subscription.consumerFlow(this, additionalNumberOfMessages);
        }

        log.debug()
                .attr("additionalNumberOfMessages", additionalNumberOfMessages)
                .attr("oldPermits", oldPermits)
                .attr("blockedConsumerOnUnackedMsgs", blocked)
                .log("Added more flow control message permits");

    }

    @VisibleForTesting
    void beforeAddingBlockedFlowPermits() {
        // Test hook for deterministically ordering blocked Flow accounting against unblock.
    }

    private void notifyDispatcherOfBlockedPermits(int additionalNumberOfPermits) {
        log.debug()
                .attr("additionalNumberOfPermits", additionalNumberOfPermits)
                .log("Added blocked permits");
        // dispatch pending permits to flow more messages: it will add more permits to dispatcher and consumer
        subscription.consumerFlow(this, additionalNumberOfPermits);
    }

    private int unblockAndTransferBlockedPermits() {
        if (!shouldTrackPendingDispatcherFlowPermits()) {
            int additionalNumberOfPermits =
                    PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER.getAndSet(this, 0);
            MESSAGE_PERMITS_UPDATER.getAndAdd(this, additionalNumberOfPermits);
            blockedConsumerOnUnackedMsgs = false;
            return additionalNumberOfPermits;
        }

        synchronized (flowPermitAccountingLock) {
            return unblockAndTransferBlockedPermitsLocked();
        }
    }

    private int unblockAndTransferBlockedPermitsLocked() {
        int additionalNumberOfPermits =
                PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER.getAndSet(this, 0);
        addPermitsPendingDispatcherUpdateLocked(additionalNumberOfPermits);
        // Publish the unblocked state only after the blocked bucket has been drained into both active counters.
        blockedConsumerOnUnackedMsgs = false;
        return additionalNumberOfPermits;
    }

    public int getAvailablePermits() {
        return MESSAGE_PERMITS_UPDATER.get(this);
    }

    /**
     * Adds permits after a Flow command is accepted and immediately before notifying the dispatcher. The pending
     * count covers the interval until the dispatcher's asynchronous Flow task starts processing the same permits.
     * The caller must hold {@link #flowPermitAccountingLock}.
     */
    private int addPermitsPendingDispatcherUpdateLocked(int additionalNumberOfPermits) {
        pendingDispatcherFlowPermits += additionalNumberOfPermits;
        return MESSAGE_PERMITS_UPDATER.getAndAdd(this, additionalNumberOfPermits);
    }

    private boolean shouldTrackPendingDispatcherFlowPermits() {
        return isPersistentTopic && Subscription.isIndividualAckMode(subType);
    }

    /**
     * Called at the start of the dispatcher's asynchronous Flow task, before checking whether this consumer is still
     * connected. At this point the Flow update is no longer pending: the dispatcher will either add the permits to
     * its total or ignore them because the consumer has already been removed.
     */
    public void completePendingDispatcherFlow(int additionalNumberOfPermits) {
        synchronized (flowPermitAccountingLock) {
            // Preserve the accounting delta across signed int wrap, matching the other permit counters.
            pendingDispatcherFlowPermits -= additionalNumberOfPermits;
        }
    }

    /**
     * Called while the dispatcher removes this consumer. Permits belonging to Flow tasks that have not started yet
     * are excluded because those permits have not been added to the dispatcher total and must not be subtracted from
     * it during removal.
     *
     * <p>This accounting is enabled for persistent Shared and Key_Shared dispatchers. It relies on every dispatcher
     * Flow task calling {@link #completePendingDispatcherFlow(int)} before applying or ignoring the update. For these
     * dispatchers, when observed under the dispatcher monitor, the total available permits equal the sum of this
     * balance over all connected consumers.
     *
     * <p>The returned balance can be negative. A pending Flow makes permits visible on the consumer before its
     * asynchronous dispatcher update runs, so the dispatcher can consume those permits while they are still counted
     * as pending. Subtracting the negative balance during removal is required to restore the dispatcher total; callers
     * must not clamp it to zero.
     */
    public int getAvailablePermitsForDispatcherRemoval() {
        synchronized (flowPermitAccountingLock) {
            return MESSAGE_PERMITS_UPDATER.get(this) - pendingDispatcherFlowPermits;
        }
    }

    /**
     * return 0 if there is no entry dispatched yet.
     */
    public int getAvgMessagesPerEntry() {
        return (int) Math.round(avgMessagesPerEntry.get());
    }

    public void updateAvgMessagesPerEntry(int totalMessages, int totalEntries) {
        if (totalEntries <= 0 || totalMessages <= 0) {
            return;
        }
        if (avgMessagesPerEntry.get() < 1) { //valid avgMessagesPerEntry should always >= 1
            // set init value.
            avgMessagesPerEntry.set(1.0 * totalMessages / totalEntries);
        } else {
            avgMessagesPerEntry.set(avgMessagesPerEntry.get() * avgPercent
                    + (1 - avgPercent) * totalMessages / totalEntries);
        }
    }

    public boolean isBlocked() {
        return blockedConsumerOnUnackedMsgs;
    }

    // A pending read and a cursor advance can both observe the end of the same subscription.
    private static final AtomicIntegerFieldUpdater<Consumer> END_NOTIFIED =
            AtomicIntegerFieldUpdater.newUpdater(Consumer.class, "endNotified");
    private volatile int endNotified;

    public void reachedEndOfTopic() {
        if (END_NOTIFIED.compareAndSet(this, 0, 1)) {
            try {
                cnx.getCommandSender().sendReachedEndOfTopic(consumerId);
            } catch (RuntimeException e) {
                END_NOTIFIED.set(this, 0);
                throw e;
            }
        }
    }

    public void topicMigrated(Optional<ClusterUrl> clusterUrl) {
        if (clusterUrl.isPresent()) {
            ClusterUrl url = clusterUrl.get();
            cnx.getCommandSender().sendTopicMigrated(ResourceType.Consumer, consumerId, url.getBrokerServiceUrl(),
                    url.getBrokerServiceUrlTls());
            // disconnect consumer after sending migrated cluster url
            disconnect();
        }
    }

    public CompletableFuture<Boolean> checkAndApplyTopicMigrationAsync() {
        if (!subscription.isSubscriptionMigrated()) {
            return CompletableFuture.completedFuture(false);
        }
        return AbstractTopic.getMigratedClusterUrlAsync(cnx.getBrokerService().getPulsar(), topicName)
                .thenApply(clusterUrl -> {
                    // topicMigrated() sends the migrated cluster url and disconnects the consumer if present
                    topicMigrated(clusterUrl);
                    return clusterUrl.isPresent();
                });
    }

    private void blockConsumerIfUnackedLimitReached() {
        int maxUnackedMessages = getMaxUnackedMessages();
        if (!blockedConsumerOnUnackedMsgs && Subscription.isIndividualAckMode(subType) && maxUnackedMessages > 0
                && UNACKED_MESSAGES_UPDATER.get(this) >= maxUnackedMessages) {
            beforeSettingBlockedConsumerOnUnackedMessages();
            blockedConsumerOnUnackedMsgs = true;
        }
    }

    @VisibleForTesting
    void beforeSettingBlockedConsumerOnUnackedMessages() {
        // Test hook for deterministically ordering a threshold crossing against an unblock.
    }

    public void updateRates() {
        long now = System.nanoTime();
        // at least 1s, so the burst a new consumer receives while filling its receiver queue
        // isn't extrapolated into a huge per-second rate
        double periodInSeconds = Math.max((now - lastRatesUpdateNanos) / 1e9, 1);
        lastRatesUpdateNanos = now;
        msgOut.calculateRate(periodInSeconds);
        chunkedMessageRate.calculateRate(periodInSeconds);
        msgRedeliver.calculateRate(periodInSeconds);
        messageAckRate.calculateRate(periodInSeconds);

        stats.msgRateOut = msgOut.getRate();
        stats.msgThroughputOut = msgOut.getValueRate();
        stats.msgRateRedeliver = msgRedeliver.getRate();
        stats.messageAckRate = messageAckRate.getValueRate();
        stats.chunkedMessageRate = chunkedMessageRate.getRate();
    }

    @SuppressWarnings("deprecation")
    public void updateStats(ConsumerStatsImpl consumerStats) {
        msgOutCounter.add(consumerStats.msgOutCounter);
        bytesOutCounter.add(consumerStats.bytesOutCounter);
        msgOut.recordMultipleEvents(consumerStats.msgOutCounter, consumerStats.bytesOutCounter);
        lastAckedTimestamp = consumerStats.lastAckedTimestamp;
        lastConsumedTimestamp = consumerStats.lastConsumedTimestamp;
        lastConsumedFlowTimestamp = consumerStats.lastConsumedFlowTimestamp;
        MESSAGE_PERMITS_UPDATER.set(this, consumerStats.availablePermits);
        log.debug()
                .attr("availablePermits", consumerStats.availablePermits)
                .log("Setting consumer's messagePermits");
        unackedMessages = consumerStats.unackedMessages;
        blockedConsumerOnUnackedMsgs = consumerStats.blockedConsumerOnUnackedMsgs;
        avgMessagesPerEntry.set(consumerStats.avgMessagesPerEntry);
    }

    public ConsumerStatsImpl getStats() {
        ConsumerStatsImpl scalarStats = getStatsWithoutDrainingHashes();
        var updater = drainingHashesConsumerStatsUpdater;
        if (updater == null) {
            return scalarStats;
        }
        // Only this request should retain the list of draining hashes.
        ConsumerStatsImpl snapshot = scalarStats.clone();
        updater.accept(this, snapshot);
        return snapshot;
    }

    /** Refresh the scalar stats without reading or modifying draining hash details on the shared stats object. */
    @SuppressWarnings("deprecation")
    public ConsumerStatsImpl getStatsWithoutDrainingHashes() {
        stats.msgOutCounter = msgOutCounter.longValue();
        stats.bytesOutCounter = bytesOutCounter.longValue();
        stats.lastAckedTimestamp = lastAckedTimestamp;
        stats.lastConsumedTimestamp = lastConsumedTimestamp;
        stats.lastConsumedFlowTimestamp = lastConsumedFlowTimestamp;
        stats.firstMessagesSentTimestamp = firstMessagesSentTimestamp;
        stats.firstConsumedFlowTimestamp = firstConsumedFlowTimestamp;
        stats.availablePermits = getAvailablePermits();
        stats.unackedMessages = unackedMessages;
        stats.blockedConsumerOnUnackedMsgs = blockedConsumerOnUnackedMsgs;
        stats.avgMessagesPerEntry = getAvgMessagesPerEntry();
        stats.consumerName = consumerName;
        return stats;
    }

    void populateStatsResponse(CommandConsumerStatsResponse response) {
        response.setMsgRateOut(stats.msgRateOut)
                .setMsgThroughputOut(stats.msgThroughputOut)
                .setMsgRateRedeliver(stats.msgRateRedeliver)
                .setConsumerName(consumerName)
                .setAvailablePermits(getAvailablePermits())
                .setUnackedMessages(unackedMessages)
                .setBlockedConsumerOnUnackedMsgs(blockedConsumerOnUnackedMsgs)
                .setAddress(stats.getAddress())
                .setConnectedSince(stats.getConnectedSince())
                .setMessageAckRate(stats.messageAckRate);
    }

    public long getMsgOutCounter() {
        return msgOutCounter.longValue();
    }

    public long getBytesOutCounter() {
        return bytesOutCounter.longValue();
    }

    public long getMessageAckCounter() {
        return messageAckCounter.sum();
    }

    public long getMessageRedeliverCounter() {
        return msgRedeliverCounter.sum();
    }

    public int getUnackedMessages() {
        return unackedMessages;
    }

    public KeySharedMeta getKeySharedMeta() {
        return keySharedMeta;
    }

    @Override
    public String toString() {
        if (subscription != null && cnx != null) {
            return MoreObjects.toStringHelper(this).add("subscription", subscription).add("consumerId", consumerId)
                    .add("consumerName", consumerName).add("address", this.cnx.toString()).toString();
        } else {
            return MoreObjects.toStringHelper(this).add("consumerId", consumerId)
                    .add("consumerName", consumerName).toString();
        }
    }

    public CompletableFuture<Void> checkPermissionsAsync() {
        TopicName topicName = TopicName.get(subscription.getTopicName());
        if (cnx.getBrokerService().getAuthorizationService() != null) {
            AuthenticationDataSubscription authData =
                    new AuthenticationDataSubscription(cnx.getAuthenticationData(), subscription.getName());
            return cnx.getBrokerService().getAuthorizationService()
                    .allowTopicOperationAsync(topicName, TopicOperation.CONSUME, appId, authData)
                    .handle((ok, e) -> {
                        if (e != null) {
                            log.warn()
                                    .attr("appId", appId)
                                    .exception(e)
                                    .log("Got unexpected error while authorizing");
                        }

                        if (ok == null || !ok) {
                            log.info()
                                    .attr("appId", appId)
                                    .log("Not allowed to consume from topic anymore");
                            disconnect();
                        }
                        return null;
                    });
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj)  {
            return true;
        }
        if (obj instanceof Consumer) {
            Consumer other = (Consumer) obj;
            return consumerId == other.consumerId && Objects.equals(cnx.clientAddress(), other.cnx.clientAddress());
        }
        return false;
    }

    @Override
    public int hashCode() {
        return consumerName.hashCode() + 31 * cnx.hashCode();
    }

    /**
     * first try to remove ack-position from the current_consumer's pendingAcks.
     * if ack-message doesn't present into current_consumer's pendingAcks
     *  a. try to remove from other connected subscribed consumers (It happens when client
     * tries to acknowledge message through different consumer under the same subscription)
     *
     *
     * @param position
     */
    private boolean removePendingAcks(Consumer ackOwnedConsumer, Position position) {
        PendingAcksMap ownedConsumerPendingAcks = ackOwnedConsumer.getPendingAcks();
        if (!ownedConsumerPendingAcks.remove(position.getLedgerId(), position.getEntryId())) {
            // Message was already removed by the other consumer
            return false;
        }
        log.debug()
                .attr("position", position)
                .log("Consumer received ack");
        updateBlockedConsumerOnUnackedMsgs(ackOwnedConsumer);
        return true;
    }

    public void updateBlockedConsumerOnUnackedMsgs(Consumer ackOwnedConsumer) {
        // ACKs on Shared subscriptions can be sent through a consumer other than the message owner.
        ackOwnedConsumer.reconcileBlockedConsumerState(false);
    }

    /**
     * Reconciles a blocked consumer after a dynamic topic or namespace policy update.
     */
    public void reconcileBlockedStateAfterPolicyUpdate() {
        // Policy reconciliation must serialize with a block-state publication even when the lock-free state still
        // looks unblocked. The policy update itself may have changed whether blocking is enabled.
        reconcileBlockedConsumerState(true);
    }

    /**
     * Decrements this consumer's unacked count and reconciles its blocked state. The one decrement that crosses the
     * resume threshold must acquire {@link #flowPermitAccountingLock}, even if the consumer still looks unblocked.
     * This orders the decrement with a concurrent block-state publication: whichever operation acquires the lock
     * second observes and reconciles the first operation's state change.
     */
    private void decrementUnackedMessagesAndReconcileBlockedState(int messagesToRemove) {
        int updatedUnackedMessages = addAndGetUnackedMessages(-messagesToRemove);
        int previousUnackedMessages = updatedUnackedMessages + messagesToRemove;
        int maxUnackedMessages = getMaxUnackedMessages();
        boolean crossedResumeThreshold = maxUnackedMessages > 0
                && previousUnackedMessages > maxUnackedMessages / 2
                && updatedUnackedMessages <= maxUnackedMessages / 2;
        reconcileBlockedConsumerState(crossedResumeThreshold);
    }

    private void reconcileBlockedConsumerState(boolean synchronizeWithBlockStatePublication) {
        boolean trackedPermitAccounting = shouldTrackPendingDispatcherFlowPermits();
        if (trackedPermitAccounting && !synchronizeWithBlockStatePublication) {
            int maxUnackedMessages = getMaxUnackedMessages();
            boolean blockingEnabled = Subscription.isIndividualAckMode(subType) && maxUnackedMessages > 0;
            if (blockingEnabled && UNACKED_MESSAGES_UPDATER.get(this) > maxUnackedMessages / 2) {
                return;
            }
            if (!blockedConsumerOnUnackedMsgs
                    && PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER.get(this) == 0) {
                return;
            }
        }

        int additionalNumberOfPermits;
        if (trackedPermitAccounting) {
            synchronized (flowPermitAccountingLock) {
                if (!shouldUnblockConsumer()) {
                    return;
                }
                additionalNumberOfPermits = unblockAndTransferBlockedPermitsLocked();
            }
        } else {
            if (!shouldUnblockConsumer()) {
                return;
            }
            additionalNumberOfPermits = unblockAndTransferBlockedPermits();
        }
        // A real unblock must wake the dispatcher even if no permits were deferred. Already-active consumers with
        // an empty deferred bucket do not need another Flow task for each acknowledgment.
        notifyDispatcherOfBlockedPermits(additionalNumberOfPermits);
    }

    private boolean shouldUnblockConsumer() {
        int maxUnackedMessages = getMaxUnackedMessages();
        boolean blockingEnabled = Subscription.isIndividualAckMode(subType) && maxUnackedMessages > 0;
        if (blockingEnabled && UNACKED_MESSAGES_UPDATER.get(this) > maxUnackedMessages / 2) {
            return false;
        }
        return blockedConsumerOnUnackedMsgs
                || PERMITS_RECEIVED_WHILE_CONSUMER_BLOCKED_UPDATER.get(this) != 0;
    }

    public PendingAcksMap getPendingAcks() {
        return pendingAcks;
    }

    /**
     * Atomically decrement the remaining unacked count for the specified position
     * by the given acknowledged delta.
     *
     * <p>No-op if {@code pendingAcks} is not initialized.
     *
     * <p>This is a low-level pending-ack operation. It does not update this consumer's aggregate
     * {@code unackedMessages} count or reconcile its blocked state. After a successful update, broker acknowledgement
     * handling inside this class must call {@link #decrementUnackedMessagesAndReconcileBlockedState(int)} on the
     * pending-ack owner.
     *
     * @return {@code true} if the update succeeds or pendingAcks is null;
     *         {@code false} otherwise
     */
    public boolean updateRemainingUnacked(long ledgerId, long entryId, int ackedDelta) {
        if (pendingAcks != null) {
            return pendingAcks.updateRemainingUnacked(ledgerId, entryId, ackedDelta);
        }
        return true;
    }

    /**
     * Atomically remove the pending ack entry and return its stored values.
     *
     * <p>No-op if {@code pendingAcks} is not initialized.
     *
     * <p>This is a low-level pending-ack operation. It does not update this consumer's aggregate
     * {@code unackedMessages} count or reconcile its blocked state. After a successful removal, broker acknowledgement
     * handling inside this class must pass the returned count to
     * {@link #decrementUnackedMessagesAndReconcileBlockedState(int)} on the pending-ack owner.
     *
     * @return the remaining unacked count, or {@link PendingAcksMap#PENDING_ACK_NOT_FOUND} if not found
     */
    public int removePendingAckAndGetRemainingUnacked(long ledgerId, long entryId) {
        if (pendingAcks != null) {
            return pendingAcks.removeAndGetRemainingUnacked(ledgerId, entryId);
        }
        return PENDING_ACK_NOT_FOUND;
    }

    /**
     * Remove all pending acks up to the given mark-delete position and decrement the consumer's unacked message
     * counter by the remaining unacked count for each removed entry.
     *
     * <p>This is used when the cursor's mark-delete position advances past entries that are still in the consumer's
     * pending acks. The remaining unacked count accounts for batch index level acknowledgments — only the truly
     * unacked batch indexes are decremented.
     *
     * @param markDeleteLedgerId the ledger ID up to which to remove pending acks
     * @param markDeleteEntryId the entry ID up to which to remove pending acks
     */
    public void removePendingAcksUpToPositionAndDecrementUnacked(long markDeleteLedgerId, long markDeleteEntryId) {
        if (pendingAcks == null) {
            return;
        }

        MutableInt mutableTotalUnacked = new MutableInt(0);
        pendingAcks.removeAllUpTo(markDeleteLedgerId, markDeleteEntryId,
                (ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
                    mutableTotalUnacked.add(remainingUnacked);
                });
        int totalUnacked = mutableTotalUnacked.intValue();
        if (totalUnacked > 0) {
            decrementUnackedMessagesAndReconcileBlockedState(totalUnacked);
        }
    }

    /**
     * Remove the pending ack of the given entry and decrement the consumer's unacked message counter by its remaining
     * unacked count. This is used when the entry is handed back to the dispatcher for redelivery without the consumer
     * asking for it, for example when a transaction that acknowledged part of the entry is aborted: the entry can be
     * delivered to another consumer, so this consumer must not keep a stale pending ack.
     *
     * @param ledgerId the ledger ID of the entry
     * @param entryId the entry ID of the entry
     */
    public void removePendingAckAndDecrementUnacked(long ledgerId, long entryId) {
        int removed = removePendingAckAndGetRemainingUnacked(ledgerId, entryId);
        if (removed != PENDING_ACK_NOT_FOUND) {
            decrementUnackedMessagesAndReconcileBlockedState(removed);
        }
    }

    public int getPriorityLevel() {
        return priorityLevel;
    }

    public void redeliverUnacknowledgedMessages(long consumerEpoch) {
        log.debug("Consumer received redelivery");

        int blockedPermits;
        if (pendingAcks != null) {
            List<Position> pendingPositions = new ArrayList<>((int) pendingAcks.size());
            MutableInt totalRedeliveryMessages = new MutableInt(0);
            pendingAcks.forEachAndClear((ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
                totalRedeliveryMessages.add(remainingUnacked);
                pendingPositions.add(PositionFactory.create(ledgerId, entryId));
            });

            if (totalRedeliveryMessages.intValue() > 0) {
                addAndGetUnackedMessages(-totalRedeliveryMessages.intValue());
            }
            blockedPermits = unblockAndTransferBlockedPermits();

            msgRedeliver.recordMultipleEvents(totalRedeliveryMessages.intValue(), totalRedeliveryMessages.intValue());
            msgRedeliverCounter.add(totalRedeliveryMessages.intValue());

            subscription.redeliverUnacknowledgedMessages(this, pendingPositions);
        } else {
            clearUnackedMessages();
            blockedPermits = unblockAndTransferBlockedPermits();
            subscription.redeliverUnacknowledgedMessages(this, consumerEpoch);
        }

        notifyDispatcherOfBlockedPermits(blockedPermits);
    }

    public void redeliverUnacknowledgedMessages(List<MessageIdData> messageIds) {
        int totalRedeliveryMessages = 0;
        List<Position> pendingPositions = new ArrayList<>();
        for (MessageIdData msg : messageIds) {
            Position position = PositionFactory.create(msg.getLedgerId(), msg.getEntryId());
            int remainingUnacked = pendingAcks.removeAndGetRemainingUnacked(
                    position.getLedgerId(), position.getEntryId());
            if (remainingUnacked != PENDING_ACK_NOT_FOUND) {
                totalRedeliveryMessages += remainingUnacked;
                pendingPositions.add(position);
            }
        }

        if (totalRedeliveryMessages == 0) {
            // A rejected transactional ACK can leave a zero count with unacked batch indexes.
            // Preserve replay without releasing backpressure or deferred permits.
            if (!pendingPositions.isEmpty()) {
                subscription.redeliverUnacknowledgedMessages(this, pendingPositions);
            }
            return;
        }

        addAndGetUnackedMessages(-totalRedeliveryMessages);
        int blockedPermits = unblockAndTransferBlockedPermits();

        log.debug()
                .attr("totalRedeliveryMessages", totalRedeliveryMessages)
                .attr("size", pendingPositions.size())
                .log("Consumer received msg-redelivery");

        subscription.redeliverUnacknowledgedMessages(this, pendingPositions);
        msgRedeliver.recordMultipleEvents(totalRedeliveryMessages, totalRedeliveryMessages);
        msgRedeliverCounter.add(totalRedeliveryMessages);

        notifyDispatcherOfBlockedPermits(blockedPermits);
    }

    public Subscription getSubscription() {
        return subscription;
    }

    /**
     * Updates the aggregate unacknowledged-message counters without reconciling this consumer's blocked state.
     *
     * <p>Acknowledgement and pending-ack removal paths must use
     * {@link #decrementUnackedMessagesAndReconcileBlockedState(int)} instead. Redelivery paths that use this primitive
     * must immediately complete the corresponding blocked-permit transfer with
     * {@link #unblockAndTransferBlockedPermits()}.
     */
    private int addAndGetUnackedMessages(int ackedMessages) {
        int unackedMsgs = 0;
        if (isPersistentTopic && Subscription.isIndividualAckMode(subType)) {
            subscription.addUnAckedMessages(ackedMessages);
            unackedMsgs = UNACKED_MESSAGES_UPDATER.addAndGet(this, ackedMessages);
        }
        if (unackedMsgs < 0 && System.currentTimeMillis() - negativeUnackedMsgsTimestamp >= 10_000) {
            negativeUnackedMsgsTimestamp = System.currentTimeMillis();
            log.warn()
                    .attr("unackedMsgs", unackedMsgs)
                    .attr("ackedMessages", ackedMessages)
                    .log("Negative unackedMsgs count");
        }
        return unackedMsgs;
    }

    private void clearUnackedMessages() {
        int unaAckedMsgs = UNACKED_MESSAGES_UPDATER.getAndSet(this, 0);
        subscription.addUnAckedMessages(-unaAckedMsgs);
    }

    public boolean isPreciseDispatcherFlowControl() {
        return cnx.isPreciseDispatcherFlowControl();
    }

    public int getMaxUnackedMessages() {
        //Unacked messages check is disabled for non-durable subscriptions.
        if (isDurable && subscription != null) {
            return subscription.getTopic().getHierarchyTopicPolicies().getMaxUnackedMessagesOnConsumer().get();
        } else {
            return 0;
        }
    }


    public TransportCnx cnx() {
        return cnx;
    }

    public String getClientAddress() {
        return clientAddress;
    }

    public String getClientAddressAndPort() {
        return cnx.clientSourceAddressAndPort();
    }

    public String getClientVersion() {
        return cnx.getClientVersion();
    }

    public MessageId getStartMessageId() {
        return startMessageId;
    }

    public Map<String, String> getMetadata() {
        return metadata;
    }

    String consumerInstanceId() {
        return consumerInstanceId;
    }
    public Attributes getOpenTelemetryAttributes() {
        if (openTelemetryAttributes != null) {
            return openTelemetryAttributes;
        }
        return OPEN_TELEMETRY_ATTRIBUTES_FIELD_UPDATER.updateAndGet(this, oldValue -> {
            if (oldValue != null) {
                return oldValue;
            }
            var topicName = TopicName.get(subscription.getTopic().getName());

            var builder = Attributes.builder()
                    .put(OpenTelemetryAttributes.PULSAR_CONSUMER_NAME, consumerName)
                    .put(OpenTelemetryAttributes.PULSAR_CONSUMER_ID, consumerId)
                    .put(OpenTelemetryAttributes.PULSAR_SUBSCRIPTION_NAME, subscription.getName())
                    .put(OpenTelemetryAttributes.PULSAR_SUBSCRIPTION_TYPE, subType.toString())
                    .put(OpenTelemetryAttributes.PULSAR_DOMAIN, topicName.getDomain().toString())
                    .put(OpenTelemetryAttributes.PULSAR_TENANT, topicName.getTenant())
                    .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, topicName.getNamespace())
                    .put(OpenTelemetryAttributes.PULSAR_TOPIC, topicName.getPartitionedTopicName());
            if (topicName.isPartitioned()) {
                builder.put(OpenTelemetryAttributes.PULSAR_PARTITION_INDEX, topicName.getPartitionIndex());
            }
            return builder.build();
        });
    }
}
