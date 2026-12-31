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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.markDelete;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.openCursor;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_IS_REPL_MARKER;
import static org.apache.pulsar.client.impl.GeoReplicationProducerImpl.MSG_PROP_REPL_SOURCE_POSITION;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerReplayTask;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.util.Backoff;

/**
 * Class that contains all the logic to control and perform the deduplication on the broker side.
 */
public class MessageDeduplication {

    private static final Logger LOG = Logger.get(MessageDeduplication.class);
    private final Logger log;

    private final PulsarService pulsar;
    private final PersistentTopic topic;
    private final ManagedLedger managedLedger;
    private final ManagedLedgerReplayTask replayTask;
    private ManagedCursor managedCursor;

    private static final String IS_LAST_CHUNK = "isLastChunk";

    enum Status {

        // Deduplication is initialized
        Initialized,

        // Deduplication is disabled
        Disabled,

        // Initializing deduplication state
        Recovering,

        // Deduplication is in effect
        Enabled,

        // Turning off deduplication
        Removing,

        // Failed to enable/disable
        Failed,
    }

    @VisibleForTesting
    public enum MessageDupStatus {
        // whether a message is a definitely a duplicate or not cannot be determined at this time
        Unknown,
        // message is definitely NOT a duplicate
        NotDup,
        // message is definitely a duplicate
        Dup,
    }

    public static class MessageDupUnknownException extends RuntimeException {
        public MessageDupUnknownException(String topicName, String producerName) {
            super(String.format("[%s][%s]Cannot determine whether the message is a duplicate at this time", topicName,
                    producerName));
        }
    }


    private volatile Status status;
    private CompletableFuture<Void> statusChangeFuture = CompletableFuture.completedFuture(null);
    private final Backoff statusRetryBackoff = Backoff.builder()
            .initialDelay(Duration.ofSeconds(1))
            .maxBackoff(Duration.ofMinutes(1))
            .build();
    private ScheduledFuture<?> statusRetryTask;

    // Map that contains the highest sequenceId that have been sent by each producers. The map will be updated before
    // the messages are persisted
    @VisibleForTesting
    final ConcurrentMap<String, Long> highestSequencedPushed = new ConcurrentHashMap<>();

    // Map that contains the highest sequenceId that have been persistent by each producers. The map will be updated
    // after the messages are persisted
    @VisibleForTesting
    final ConcurrentMap<String, PersistedSequenceId> highestSequencedPersisted = new ConcurrentHashMap<>();

    /**
     * The highest sequence ID persisted for a producer. It's recorded for every persisted message, normally on the
     * topic's managed-ledger thread, so the value is updated in place: replacing the map's entry would lock a bin of
     * the map and box the value for every message. See {@link #setHighestSequencedPersisted(String, long)} for how an
     * update orders with a removal of the entry.
     */
    static final class PersistedSequenceId {
        volatile long value;

        PersistedSequenceId(long value) {
            this.value = value;
        }
    }

    // Number of persisted entries after which to store a snapshot of the sequence ids map
    private final int snapshotInterval;

    // Counter of number of entries stored after last snapshot was taken
    private int snapshotCounter;

    // The timestamp when the snapshot was taken by the scheduled task last time
    private volatile long lastSnapshotTimestamp = 0L;

    // Max number of producer for which to persist the sequence id information
    private final int maxNumberOfProducers;

    // Map used to track the inactive producer along with the timestamp of their last activity
    private final ConcurrentMap<String, Long> inactiveProducers = new ConcurrentHashMap<>();

    private final String replicatorPrefix;

    private final Object snapshotLock = new Object();
    private CompletableFuture<Void> currentSnapshot;

    public MessageDeduplication(PulsarService pulsar, PersistentTopic topic, ManagedLedger managedLedger) {
        this.pulsar = pulsar;
        this.topic = topic;
        this.managedLedger = managedLedger;
        this.status = Status.Initialized;
        this.snapshotInterval = pulsar.getConfiguration().getBrokerDeduplicationEntriesInterval();
        this.maxNumberOfProducers = pulsar.getConfiguration().getBrokerDeduplicationMaxNumberOfProducers();
        this.snapshotCounter = 0;
        this.replicatorPrefix = pulsar.getConfiguration().getReplicatorPrefix();
        this.replayTask = new ManagedLedgerReplayTask("MessageDeduplication", pulsar.getExecutor(), 100);
        this.log = LOG.with().attr("topic", topic.getName()).build();
    }

    public Status getStatus() {
        return status;
    }

    /**
     * Check the status of deduplication. If the configuration has changed, it will enable/disable deduplication,
     * returning a future to track the completion of the task
     */
    public CompletableFuture<Void> checkStatus() {
        if (topic.isClosed()) {
            return CompletableFuture.completedFuture(null);
        }
        boolean shouldBeEnabled = topic.isDeduplicationEnabled();
        synchronized (this) {
            if (status == Status.Recovering) {
                if (!shouldBeEnabled) {
                    return statusChangeFuture.handle((__, e) -> null).thenCompose(__ -> checkStatus());
                }
                return statusChangeFuture;
            }
            if (status == Status.Removing) {
                // If there's already a transition happening, check later for status
                pulsar.getExecutor().schedule(this::checkStatus, 1, TimeUnit.MINUTES);
                return CompletableFuture.completedFuture(null);
            }
            if (status == Status.Initialized && !shouldBeEnabled) {
                status = Status.Removing;
                managedLedger.asyncDeleteCursor(PersistentTopic.DEDUPLICATION_CURSOR_NAME,
                        new DeleteCursorCallback() {
                            @Override
                            public void deleteCursorComplete(Object ctx) {
                                synchronized (MessageDeduplication.this) {
                                    status = Status.Disabled;
                                    resetStatusRetry();
                                }
                                log.info("Deleted deduplication cursor");
                            }

                            @Override
                            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                                if (exception instanceof ManagedLedgerException.CursorNotFoundException) {
                                    synchronized (MessageDeduplication.this) {
                                        status = Status.Disabled;
                                        resetStatusRetry();
                                    }
                                } else {
                                    log.error()
                                            .exception(exception)
                                            .log("Deleted deduplication cursor error");
                                    synchronized (MessageDeduplication.this) {
                                        status = Status.Failed;
                                        scheduleStatusRetry();
                                    }
                                }
                            }
                        }, null);
            }

            if ((status == Status.Enabled || status == Status.Failed) && !shouldBeEnabled) {
                // Disabled deduping
                CompletableFuture<Void> future = new CompletableFuture<>();
                status = Status.Removing;
                managedLedger.asyncDeleteCursor(PersistentTopic.DEDUPLICATION_CURSOR_NAME,
                        new DeleteCursorCallback() {

                            @Override
                            public void deleteCursorComplete(Object ctx) {
                                synchronized (MessageDeduplication.this) {
                                    status = Status.Disabled;
                                    managedCursor = null;
                                    highestSequencedPushed.clear();
                                    highestSequencedPersisted.clear();
                                    resetStatusRetry();
                                }
                                future.complete(null);
                                log.info("Disabled deduplication");
                            }

                            @Override
                            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                                // It's ok for disable message deduplication.
                                if (exception instanceof ManagedLedgerException.CursorNotFoundException) {
                                    synchronized (MessageDeduplication.this) {
                                        status = Status.Disabled;
                                        managedCursor = null;
                                        highestSequencedPushed.clear();
                                        highestSequencedPersisted.clear();
                                        resetStatusRetry();
                                    }
                                    future.complete(null);
                                } else {
                                    log.warn()
                                            .exceptionMessage(exception)
                                            .log("Failed to disable deduplication");
                                    synchronized (MessageDeduplication.this) {
                                        status = Status.Failed;
                                        scheduleStatusRetry();
                                    }
                                    future.completeExceptionally(exception);
                                }
                            }
                        }, null);

                return future;
            } else if ((status == Status.Disabled || status == Status.Initialized || status == Status.Failed)
                    && shouldBeEnabled) {
                // Enable deduping
                status = Status.Recovering;
                final CompletableFuture<Void> future;
                try {
                    future = openCursor(managedLedger, PersistentTopic.DEDUPLICATION_CURSOR_NAME)
                            .thenCompose(this::replayCursor);
                } catch (Throwable e) {
                    status = Status.Failed;
                    statusChangeFuture = CompletableFuture.failedFuture(e);
                    log.error().exception(e).log("Failed to enable deduplication");
                    scheduleStatusRetry();
                    return statusChangeFuture;
                }
                statusChangeFuture = future.whenComplete((__, e) -> {
                    if (e != null) {
                        log.error().exception(e).log("Failed to enable deduplication");
                        synchronized (MessageDeduplication.this) {
                            status = Status.Failed;
                            scheduleStatusRetry();
                        }
                    } else {
                        synchronized (MessageDeduplication.this) {
                            resetStatusRetry();
                        }
                    }
                });
                return statusChangeFuture;
            } else {
                // Nothing to do, we are in the correct state
                return CompletableFuture.completedFuture(null);
            }
        }
    }

    private void scheduleStatusRetry() {
        if (topic.isClosed() || (statusRetryTask != null && !statusRetryTask.isDone())) {
            return;
        }
        long delayMs = statusRetryBackoff.next().toMillis();
        log.debug().attr("delayMs", delayMs).log("Scheduling deduplication status retry");
        statusRetryTask = pulsar.getExecutor().schedule(this::retryCheckStatus, delayMs, TimeUnit.MILLISECONDS);
    }

    private void retryCheckStatus() {
        synchronized (this) {
            statusRetryTask = null;
            checkStatus();
        }
    }

    private void resetStatusRetry() {
        statusRetryBackoff.reset();
        if (statusRetryTask != null) {
            statusRetryTask.cancel(false);
            statusRetryTask = null;
        }
    }

    private CompletableFuture<Void> replayCursor(ManagedCursor cursor) {
        managedCursor = cursor;
        cursor.rewind();
        snapshotCounter = 0;
        highestSequencedPushed.clear();
        highestSequencedPersisted.clear();
        inactiveProducers.clear();
        // Load the sequence ids from the snapshot in the cursor properties
        managedCursor.getProperties().forEach((k, v) -> {
            producerRemoved(k);
            highestSequencedPushed.put(k, v);
            setHighestSequencedPersisted(k, v);
        });
        // Replay all the entries and apply all the sequence ids updates
        final long startTimeReplayDedup = System.currentTimeMillis();
        log.info()
                .attr("numberOfEntries", managedCursor.getNumberOfEntries())
                .log("Replaying entries for deduplication");
        return replayTask.replay(cursor, (__, buffer) -> {
            final var metadata = Commands.parseMessageMetadata(buffer);
            // Only the last chunk advances the deduplication sequence ID.
            if (metadata.getNumChunksFromMsg() > 1
                    && metadata.getChunkId() != metadata.getNumChunksFromMsg() - 1) {
                return;
            }
            final var producerName = metadata.getProducerName();
            final var sequenceId = Math.max(metadata.getHighestSequenceId(), metadata.getSequenceId());
            highestSequencedPushed.put(producerName, sequenceId);
            setHighestSequencedPersisted(producerName, sequenceId);
            producerRemoved(producerName);
        }).thenCompose(optPosition -> {
            if (optPosition.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            snapshotCounter = replayTask.getNumEntriesProcessed();
            if (snapshotCounter >= snapshotInterval) {
                log.info("Taking snapshot of sequence ids map");
                return takeSnapshot(optPosition.get());
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenRun(() -> {
            status = Status.Enabled;
            log.info().attr("cost ms", System.currentTimeMillis() - startTimeReplayDedup).log("Enabled deduplication");
        });
    }

    public boolean isEnabled() {
        return status == Status.Enabled;
    }

    /**
     * Assess whether the message was already stored in the topic.
     *
     * @return true if the message should be published or false if it was recognized as a duplicate
     */
    public MessageDupStatus isDuplicate(PublishContext publishContext, ByteBuf headersAndPayload) {
        setContextPropsIfRepl(publishContext, headersAndPayload);
        if (!isEnabled() || publishContext.isMarkerMessage()) {
            return MessageDupStatus.NotDup;
        }
        if (publishContext.getProducerName() == null) {
            // The sequence IDs are tracked per producer: a publish without a producer, through the REST produce API,
            // isn't deduplicated
            return MessageDupStatus.NotDup;
        }
        if (Producer.isRemoteOrShadow(publishContext.getProducerName(), replicatorPrefix)) {
            if (!publishContext.supportsReplDedupByLidAndEid()){
                return isDuplicateReplV1(publishContext, headersAndPayload);
            } else {
                return isDuplicateReplV2(publishContext, headersAndPayload);
            }
        }
        return isDuplicateNormal(publishContext, headersAndPayload, false);
    }

    public MessageDupStatus isDuplicateReplV1(PublishContext publishContext, ByteBuf headersAndPayload) {
        // Message is coming from replication, we need to use the original producer name and sequence id
        // for the purpose of deduplication and not rely on the "replicator" name.
        int readerIndex = headersAndPayload.readerIndex();
        MessageMetadata md = Commands.parseMessageMetadata(headersAndPayload);
        headersAndPayload.readerIndex(readerIndex);

        String producerName = md.getProducerName();
        long sequenceId = md.getSequenceId();
        long highestSequenceId = Math.max(md.getHighestSequenceId(), sequenceId);
        publishContext.setOriginalProducerName(producerName);
        publishContext.setOriginalSequenceId(sequenceId);
        publishContext.setOriginalHighestSequenceId(highestSequenceId);
        return isDuplicateNormal(publishContext, headersAndPayload, true);
    }

    private void setContextPropsIfRepl(PublishContext publishContext, ByteBuf headersAndPayload) {
        // Case-1: is a replication marker.
        if (publishContext.isMarkerMessage()) {
            // Message is coming from replication, we need to use the replication's producer name, ledger id and entry
            // id for the purpose of deduplication.
            MessageMetadata md = Commands.peekMessageMetadata(headersAndPayload, "Check-Deduplicate", -1);
            if (md != null && md.hasMarkerType() && Markers.isReplicationMarker(md.getMarkerType())) {
                publishContext.setProperty(MSG_PROP_IS_REPL_MARKER, "");
            }
            return;
        }

        // Case-2: is a replicated message.
        if (Producer.isRemoteOrShadow(publishContext.getProducerName(), replicatorPrefix)) {
            // Message is coming from replication, we need to use the replication's producer name, source cluster's
            // ledger id and entry id for the purpose of deduplication.
            int readerIndex = headersAndPayload.readerIndex();
            MessageMetadata md = Commands.parseMessageMetadata(headersAndPayload);
            headersAndPayload.readerIndex(readerIndex);

            List<KeyValue> kvPairList = md.getPropertiesList();
            for (KeyValue kvPair : kvPairList) {
                if (kvPair.getKey().equals(MSG_PROP_REPL_SOURCE_POSITION)) {
                    if (!kvPair.getValue().contains(":")) {
                        log.warn()
                                .attr("producerName", publishContext.getProducerName())
                                .attr("MSG_PROP_REPL_SOURCE_POSITION", MSG_PROP_REPL_SOURCE_POSITION)
                                .attr("value", kvPair.getValue())
                                .log("Unexpected");
                        break;
                    }
                    String[] ledgerIdAndEntryId = kvPair.getValue().split(":");
                    if (ledgerIdAndEntryId.length != 2 || !StringUtils.isNumeric(ledgerIdAndEntryId[0])
                            || !StringUtils.isNumeric(ledgerIdAndEntryId[1])) {
                        log.warn()
                                .attr("producerName", publishContext.getProducerName())
                                .attr("MSG_PROP_REPL_SOURCE_POSITION", MSG_PROP_REPL_SOURCE_POSITION)
                                .attr("value", kvPair.getValue())
                                .log("Unexpected");
                        break;
                    }
                    long[] positionPair = new long[]{Long.valueOf(ledgerIdAndEntryId[0]).longValue(),
                            Long.valueOf(ledgerIdAndEntryId[1]).longValue()};
                    publishContext.setProperty(MSG_PROP_REPL_SOURCE_POSITION, positionPair);
                    break;
                }
            }
        }
    }

    public MessageDupStatus isDuplicateReplV2(PublishContext publishContext, ByteBuf headersAndPayload) {
        Object positionPairObj = publishContext.getProperty(MSG_PROP_REPL_SOURCE_POSITION);
        if (positionPairObj == null || !(positionPairObj instanceof long[])) {
            log.error()
                    .attr("producerName", publishContext.getProducerName())
                    .attr("supportsReplDedupByLidAndEid", publishContext.supportsReplDedupByLidAndEid())
                    .attr("sequenceId", publishContext.getSequenceId())
                    .attr("propKey", MSG_PROP_REPL_SOURCE_POSITION)
                    .log("Message cannot determine whether it is duplicated due to the acquired message "
                            + "props being invalid, prop not in expected format");
            return MessageDupStatus.Unknown;
        }

        long[] positionPair = (long[]) positionPairObj;
        long replSequenceLId = positionPair[0];
        long replSequenceEId = positionPair[1];

        String lastSequenceLIdKey = publishContext.getProducerName() + "_LID";
        String lastSequenceEIdKey = publishContext.getProducerName() + "_EID";
        synchronized (highestSequencedPushed) {
            Long lastSequenceLIdPushed = highestSequencedPushed.get(lastSequenceLIdKey);
            Long lastSequenceEIdPushed = highestSequencedPushed.get(lastSequenceEIdKey);
            if (lastSequenceLIdPushed != null && lastSequenceEIdPushed != null
                && (replSequenceLId < lastSequenceLIdPushed.longValue()
                        || (replSequenceLId == lastSequenceLIdPushed.longValue()
                        && replSequenceEId <= lastSequenceEIdPushed.longValue()))) {
                log.debug()
                        .attr("producerName", publishContext.getProducerName())
                        .attr("replSequenceLId", replSequenceLId)
                        .attr("replSequenceEId", replSequenceEId)
                        .attr("lastSequenceLIdPushed", lastSequenceLIdPushed)
                        .attr("lastSequenceEIdPushed", lastSequenceEIdPushed)
                        .log("Message identified as duplicated");

                // Also need to check sequence ids that has been persisted.
                // If current message's seq id is smaller or equals to the
                // "lastSequenceLIdPersisted:lastSequenceEIdPersisted" than its definitely a dup
                // If current message's seq id is between "lastSequenceLIdPushed:lastSequenceEIdPushed" and
                // "lastSequenceLIdPersisted:lastSequenceEIdPersisted", then we cannot be sure whether the message
                // is a dup or not we should return an error to the producer for the latter case so that it can retry
                // at a future time
                Long lastSequenceLIdPersisted = getHighestSequencedPersisted(lastSequenceLIdKey);
                Long lastSequenceEIdPersisted = getHighestSequencedPersisted(lastSequenceEIdKey);
                log.debug()
                        .attr("producerName", publishContext.getProducerName())
                        .attr("replSequenceLId", replSequenceLId)
                        .attr("replSequenceEId", replSequenceEId)
                        .attr("lastSequenceLIdPersisted", lastSequenceLIdPersisted)
                        .attr("lastSequenceEIdPersisted", lastSequenceEIdPersisted)
                        .log("Message identified as duplicated producer=. publishing:, latest" + "persisted");
                if (lastSequenceLIdPersisted != null && lastSequenceEIdPersisted != null
                    && (replSequenceLId < lastSequenceLIdPersisted.longValue()
                        || (replSequenceLId == lastSequenceLIdPersisted.longValue()
                            && replSequenceEId <= lastSequenceEIdPersisted))) {
                    return MessageDupStatus.Dup;
                } else {
                    return MessageDupStatus.Unknown;
                }
            }
            highestSequencedPushed.put(lastSequenceLIdKey, replSequenceLId);
            highestSequencedPushed.put(lastSequenceEIdKey, replSequenceEId);
        }
        log.debug()
                .attr("producerName", publishContext.getProducerName())
                .attr("replSequenceLId", replSequenceLId)
                .attr("replSequenceEId", replSequenceEId)
                .log("Message identified as non-duplicated producer=. publishing");
        return MessageDupStatus.NotDup;
    }

    public MessageDupStatus isDuplicateNormal(PublishContext publishContext, ByteBuf headersAndPayload,
                                              boolean useOriginalProducerName) {
        String producerName = publishContext.getProducerName();
        if (useOriginalProducerName) {
            producerName = publishContext.getOriginalProducerName();
        }
        long sequenceId = publishContext.getSequenceId();
        long highestSequenceId = Math.max(publishContext.getHighestSequenceId(), sequenceId);
        long chunkID = -1;
        long totalChunk = -1;
        if (publishContext.isChunked()) {
            int readerIndex = headersAndPayload.readerIndex();
            MessageMetadata md = Commands.parseMessageMetadata(headersAndPayload);
            headersAndPayload.readerIndex(readerIndex);
            chunkID = md.getChunkId();
            totalChunk = md.getNumChunksFromMsg();
        }
        // All chunks of a message use the same message metadata and sequence ID,
        // so we only need to check the sequence ID for the last chunk in a chunk message.
        if (chunkID != -1 && chunkID != totalChunk - 1) {
            publishContext.setProperty(IS_LAST_CHUNK, Boolean.FALSE);
            return MessageDupStatus.NotDup;
        }
        // A producer that disconnects and reconnects quickly can publish from two threads. Update its sequence
        // atomically without serializing unrelated producers on one topic-wide monitor.
        Long newHighestSequenceId = null;
        while (true) {
            Long lastSequenceIdPushed = highestSequencedPushed.get(producerName);
            if (lastSequenceIdPushed != null && sequenceId <= lastSequenceIdPushed) {
                log.debug()
                        .attr("producerName", producerName)
                        .attr("sequenceId", sequenceId)
                        .attr("lastSequenceIdPushed", lastSequenceIdPushed)
                        .log("Message identified as duplicated");

                // Also need to check sequence ids that has been persisted.
                // If current message's seq id is smaller or equals to the
                // lastSequenceIdPersisted than its definitely a dup
                // If current message's seq id is between lastSequenceIdPersisted and
                // lastSequenceIdPushed, then we cannot be sure whether the message is a dup or not
                // we should return an error to the producer for the latter case so that it can retry at a future time
                Long lastSequenceIdPersisted = getHighestSequencedPersisted(producerName);
                if (lastSequenceIdPersisted != null && sequenceId <= lastSequenceIdPersisted) {
                    return MessageDupStatus.Dup;
                } else {
                    return MessageDupStatus.Unknown;
                }
            }
            if (newHighestSequenceId == null) {
                newHighestSequenceId = highestSequenceId;
            }
            if (lastSequenceIdPushed == null) {
                if (highestSequencedPushed.putIfAbsent(producerName, newHighestSequenceId) == null) {
                    break;
                }
            } else if (highestSequencedPushed.replace(producerName, lastSequenceIdPushed,
                    newHighestSequenceId)) {
                break;
            }
        }
        // Only put sequence ID into highestSequencedPushed and
        // highestSequencedPersisted until receive and persistent the last chunk.
        if (chunkID != -1 && chunkID == totalChunk - 1) {
            publishContext.setProperty(IS_LAST_CHUNK, Boolean.TRUE);
        }
        return MessageDupStatus.NotDup;
    }

    /**
     * Call this method whenever a message is persisted to get the chance to trigger a snapshot.
     */
    public void recordMessagePersisted(PublishContext publishContext, Position position) {
        if (!isEnabled() || publishContext.isMarkerMessage()) {
            return;
        }
        String producerName = publishContext.getProducerName();
        if (producerName == null) {
            // Not deduplicated (see isDuplicate), but the entry counts toward the snapshot interval: the snapshot moves
            // the deduplication cursor, which bounds the replay on recovery and holds back the trimming of the ledgers
            increaseSnapshotCounterAndTakeSnapshotIfNeeded(position);
        } else if (producerName.startsWith(replicatorPrefix) && publishContext.supportsReplDedupByLidAndEid()) {
            recordMessagePersistedRepl(publishContext, position);
        } else {
            recordMessagePersistedNormal(publishContext, position);
        }
    }

    public void recordMessagePersistedRepl(PublishContext publishContext, Position position) {
        Object positionPairObj = publishContext.getProperty(MSG_PROP_REPL_SOURCE_POSITION);
        if (positionPairObj == null || !(positionPairObj instanceof long[])) {
            log.error()
                    .attr("producerName", publishContext.getProducerName())
                    .attr("supportsReplDedupByLidAndEid", publishContext.supportsReplDedupByLidAndEid())
                    .attr("sequenceId", publishContext.getSequenceId())
                    .attr("MSG_PROP_REPL_SOURCE_POSITION", MSG_PROP_REPL_SOURCE_POSITION)
                    .log("Can not persist highest sequence-id due to the acquired messages"
                            + "props are invalid. producer=. supportsReplDedupByLidAndEid:, sequence-id,"
                            + "prop-: not in expected format");
            recordMessagePersistedNormal(publishContext, position);
            return;
        }
        long[] positionPair = (long[]) positionPairObj;
        long replSequenceLId = positionPair[0];
        long replSequenceEId = positionPair[1];
        String lastSequenceLIdKey = publishContext.getProducerName() + "_LID";
        String lastSequenceEIdKey = publishContext.getProducerName() + "_EID";
        setHighestSequencedPersisted(lastSequenceLIdKey, replSequenceLId);
        setHighestSequencedPersisted(lastSequenceEIdKey, replSequenceEId);
        increaseSnapshotCounterAndTakeSnapshotIfNeeded(position);
    }

    public void recordMessagePersistedNormal(PublishContext publishContext, Position position) {
        String producerName = publishContext.getProducerName();
        long sequenceId = publishContext.getSequenceId();
        long highestSequenceId = publishContext.getHighestSequenceId();
        if (publishContext.getOriginalProducerName() != null) {
            // In case of replicated messages, this will be different from the current replicator producer name
            producerName = publishContext.getOriginalProducerName();
            sequenceId = publishContext.getOriginalSequenceId();
            highestSequenceId = publishContext.getOriginalHighestSequenceId();
        }
        Boolean isLastChunk = (Boolean) publishContext.getProperty(IS_LAST_CHUNK);
        if (isLastChunk == null || isLastChunk) {
            setHighestSequencedPersisted(producerName, Math.max(highestSequenceId, sequenceId));
        }
        increaseSnapshotCounterAndTakeSnapshotIfNeeded(position);
    }

    private void increaseSnapshotCounterAndTakeSnapshotIfNeeded(Position position) {
        if (++snapshotCounter >= snapshotInterval) {
            snapshotCounter = 0;
            takeSnapshot(position);
        } else {
            log.debug()
                    .attr("snapshotCounter", snapshotCounter)
                    .attr("snapshotInterval", snapshotInterval)
                    .log("Waiting for sequence-id snapshot");
        }
    }

    public void resetHighestSequenceIdPushed() {
        if (!isEnabled()) {
            return;
        }

        highestSequencedPushed.clear();
        highestSequencedPersisted.forEach((producer, persisted) ->
                highestSequencedPushed.put(producer, persisted.value));
    }

    private CompletableFuture<Void> takeSnapshot(Position position) {
        log.debug("Taking snapshot of sequence ids map");
        CompletableFuture<Void> future = startSnapshot(position);
        if (future == null) {
            log.warn()
                    .attr("position", position)
                    .log("There is a pending snapshot when taking snapshot for");
            return CompletableFuture.completedFuture(null);
        }
        return future;
    }

    private CompletableFuture<Void> startSnapshot(Position position) {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        synchronized (snapshotLock) {
            if (currentSnapshot != null) {
                return null;
            }
            currentSnapshot = completion;
        }

        Map<String, Long> snapshot = snapshotPersistedSequenceIds();

        final var cursor = managedCursor;
        if (cursor == null) {
            log.warn()
                    .attr("position", position)
                    .log("Cursor is null when taking snapshot for");
            finishSnapshot(completion, null);
            return completion;
        }
        markDelete(cursor, position, snapshot).whenComplete((__, e) -> {
            if (e != null) {
                log.warn()
                        .attr("position", position)
                        .exception(e)
                        .log("Failed to store new deduplication snapshot at");
            } else {
                log.debug()
                        .attr("position", position)
                        .log("Stored new deduplication snapshot at");
                lastSnapshotTimestamp = System.currentTimeMillis();
            }
            finishSnapshot(completion, e);
        });
        return completion;
    }

    private void finishSnapshot(CompletableFuture<Void> completion, Throwable error) {
        synchronized (snapshotLock) {
            currentSnapshot = null;
        }
        if (error == null) {
            completion.complete(null);
        } else {
            completion.completeExceptionally(error);
        }
    }

    /**
     * Stores a snapshot of the persisted sequence IDs at the last confirmed entry, ignoring the periodic snapshot
     * interval, so that the deduplication cursor can be advanced without losing its state. If a snapshot is already
     * in progress, waits for it before storing this one, because it may not cover the current last confirmed entry.
     *
     * @return a future completed with {@code true} when the snapshot was stored or the cursor already covers the last
     *         confirmed entry, or {@code false} if deduplication is disabled, a non-marker write is still pending, or
     *         the snapshot could not be stored
     */
    public CompletableFuture<Boolean> takeSnapshotForCursorAdvance() {
        if (!isEnabled() || topic.getPendingNonMarkerWriteOps().get() > 0) {
            return CompletableFuture.completedFuture(false);
        }
        Position position = managedLedger.getLastConfirmedEntry();
        ManagedCursor cursor = managedCursor;
        if (position == null || cursor == null) {
            return CompletableFuture.completedFuture(false);
        }
        Position markDeletedPosition = cursor.getMarkDeletedPosition();
        if (markDeletedPosition != null && position.compareTo(markDeletedPosition) <= 0) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Void> future = startSnapshot(position);
        if (future == null) {
            CompletableFuture<Void> active;
            synchronized (snapshotLock) {
                active = currentSnapshot;
            }
            if (active == null) {
                return CompletableFuture.completedFuture(null)
                        .thenCompose(__ -> takeSnapshotForCursorAdvance());
            }
            return active.handle((__, e) -> null)
                    .thenCompose(__ -> takeSnapshotForCursorAdvance());
        }
        return future.handle((__, e) -> e == null);
    }

    /**
     * Topic will call this method whenever a producer connects.
     */
    public void producerAdded(String producerName) {
        if (!isEnabled()) {
            return;
        }

        // Producer is no-longer inactive
        inactiveProducers.remove(producerName);
    }

    /**
     * Topic will call this method whenever a producer disconnects.
     */
    public void producerRemoved(String producerName) {
        if (!isEnabled()) {
            return;
        }

        // Producer is no-longer active
        inactiveProducers.put(producerName, System.currentTimeMillis());
    }

    /**
     * Remove from hash maps all the producers that were inactive for more than the configured amount of time.
     */
    public synchronized void purgeInactiveProducers() {
        long minimumActiveTimestamp = System.currentTimeMillis() - TimeUnit.MINUTES
                .toMillis(pulsar.getConfiguration().getBrokerDeduplicationProducerInactivityTimeoutMinutes());

        // if not enabled just clear all inactive producer record.
        if (!isEnabled()) {
            if (!inactiveProducers.isEmpty()) {
                inactiveProducers.clear();
            }
            return;
        }

        Iterator<Map.Entry<String, Long>> mapIterator = inactiveProducers.entrySet().iterator();
        AtomicBoolean hasInactive = new AtomicBoolean();
        while (mapIterator.hasNext()) {
            Map.Entry<String, Long> entry = mapIterator.next();
            String producerName = entry.getKey();
            long lastActiveTimestamp = entry.getValue();

            if (lastActiveTimestamp < minimumActiveTimestamp) {
                log.info()
                        .attr("producerName", producerName)
                        .log("Purging dedup information for producer");
                // The iterator can retain an expired entry after a reconnect removes it. Recheck inactivity
                // and remove the sequence IDs atomically with producerAdded/producerRemoved for this name,
                // so a newly registered producer cannot publish before its old state has been purged.
                inactiveProducers.computeIfPresent(producerName, (name, inactiveSince) -> {
                    if (inactiveSince < minimumActiveTimestamp) {
                        highestSequencedPushed.remove(name);
                        highestSequencedPersisted.remove(name);
                        hasInactive.set(true);
                        return null;
                    }
                    return inactiveSince;
                });
            }
        }
        if (hasInactive.get() && isEnabled()) {
            takeSnapshot(getManagedCursor().getMarkDeletedPosition());
        }
    }

    /**
     * The highest persisted sequence IDs of up to {@code maxNumberOfProducers} producers, to store in the cursor's
     * properties. The properties don't need an order, so the producers' names aren't sorted.
     */
    Map<String, Long> snapshotPersistedSequenceIds() {
        Map<String, Long> snapshot = Maps.newHashMapWithExpectedSize(
                Math.max(0, Math.min(highestSequencedPersisted.size(), maxNumberOfProducers)));
        highestSequencedPersisted.forEach((producerName, persisted) -> {
            if (snapshot.size() < maxNumberOfProducers) {
                snapshot.put(producerName, persisted.value);
            }
        });
        return snapshot;
    }

    /**
     * Records the highest sequence ID persisted for a producer, updating its entry in place.
     *
     * <p>A purge of inactive producers or a clear that removes the entry after the lookup orders after the update:
     * the update's value is removed with the entry, as a put of the value before the removal would have been. The
     * entry isn't put back, so a removal that has completed stays in effect, and a producer that reuses the name
     * doesn't inherit a sequence ID it hasn't persisted.
     */
    void setHighestSequencedPersisted(String producerName, long sequenceId) {
        setHighestSequencedPersisted(highestSequencedPersisted, producerName, sequenceId);
    }

    @VisibleForTesting
    static void setHighestSequencedPersisted(ConcurrentMap<String, PersistedSequenceId> highestSequencedPersisted,
                                             String producerName, long sequenceId) {
        PersistedSequenceId persisted = highestSequencedPersisted.get(producerName);
        if (persisted == null) {
            highestSequencedPersisted.put(producerName, new PersistedSequenceId(sequenceId));
        } else {
            persisted.value = sequenceId;
        }
    }

    /**
     * Returns the highest sequence ID persisted for a producer, or null when there's none.
     */
    Long getHighestSequencedPersisted(String producerName) {
        PersistedSequenceId persisted = highestSequencedPersisted.get(producerName);
        return persisted != null ? persisted.value : null;
    }

    public long getLastPublishedSequenceId(String producerName) {
        Long sequenceId = highestSequencedPushed.get(producerName);
        return sequenceId != null ? sequenceId : -1;
    }

    public void takeSnapshot() {
        if (!isEnabled()) {
            return;
        }

        Integer interval = topic.getHierarchyTopicPolicies().getDeduplicationSnapshotIntervalSeconds().get();
        long currentTimeStamp = System.currentTimeMillis();
        if (interval == null || interval <= 0
                || currentTimeStamp - lastSnapshotTimestamp < TimeUnit.SECONDS.toMillis(interval)) {
            return;
        }
        Position position = managedLedger.getLastConfirmedEntry();
        if (position == null) {
            return;
        }
        // Don't snapshot while a non-marker write is still in flight: the last confirmed entry can already cover
        // an entry whose sequence id recordMessagePersisted has not run for yet. Snapshotting at it would store a
        // map that misses that sequence id, so a resend of it would not be recognised as a duplicate after
        // recovery. Marker writes are excluded: they never record a sequence id, so a pending marker cannot
        // create this window, and waiting for it would only delay cursor progress. The entry-count snapshot
        // path is unaffected, so the cursor still advances on busy topics.
        if (topic.getPendingNonMarkerWriteOps().get() > 0) {
            log.debug("Skipping deduplication snapshot while non-marker writes are pending");
            return;
        }
        Position markDeletedPosition = managedCursor.getMarkDeletedPosition();
        if (markDeletedPosition != null && position.compareTo(markDeletedPosition) <= 0) {
            return;
        }
        takeSnapshot(position);
    }

    @VisibleForTesting
    ManagedCursor getManagedCursor() {
        return managedCursor;
    }

    @VisibleForTesting
    Map<String, Long> getInactiveProducers() {
        return inactiveProducers;
    }
}
