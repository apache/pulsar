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
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerReplayTask;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;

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
    private volatile SnapshotState snapshotState;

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

    @VisibleForTesting
    record ReplSourcePosition(long ledgerId, long entryId, boolean verified) {
        ReplSourcePosition(long ledgerId, long entryId) {
            this(ledgerId, entryId, true);
        }
    }

    private volatile Status status;
    private CompletableFuture<Void> statusChangeFuture = CompletableFuture.completedFuture(null);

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
        private static final AtomicLongFieldUpdater<PersistedSequenceId> VALUE_UPDATER =
                AtomicLongFieldUpdater.newUpdater(PersistedSequenceId.class, "value");

        volatile long value;

        PersistedSequenceId(long value) {
            this.value = value;
        }

        void advanceTo(long sequenceId) {
            VALUE_UPDATER.accumulateAndGet(this, sequenceId, Math::max);
        }
    }

    @VisibleForTesting
    final Map<String, ReplSourcePosition> highestReplPositionPushed = new ConcurrentHashMap<>();

    @VisibleForTesting
    final Map<String, ReplSourcePosition> highestReplPositionPersisted = new ConcurrentHashMap<>();

    // Number of persisted entries after which to store a snapshot of the sequence ids map
    private final int snapshotInterval;

    // Independent snapshot limits for producer sequence IDs and replication source positions.
    private final int maxNumberOfProducers;

    // Map used to track the inactive producer along with the timestamp of their last activity
    private final ConcurrentMap<String, Long> inactiveProducers = new ConcurrentHashMap<>();

    private final String replicatorPrefix;

    private static final String REPL_LEDGER_ID_SUFFIX = "_LID";
    private static final String REPL_ENTRY_ID_SUFFIX = "_EID";
    private static final String REPL_POSITION_PROOF_PREFIX = "\0pulsar.repl-position:";
    private static final long REPL_POSITION_PROOF_VALUE = Long.MIN_VALUE;

    private enum SnapshotType {
        LIVE, REPLAY, REFRESH
    }

    private static final class SnapshotState {
        final ManagedCursor cursor;
        final AtomicBoolean taking = new AtomicBoolean();
        final AtomicLong entries = new AtomicLong();
        volatile long snapshottedEntries;
        volatile long lastSnapshotTimestamp;

        SnapshotState(ManagedCursor cursor) {
            this.cursor = cursor;
        }
    }

    public MessageDeduplication(PulsarService pulsar, PersistentTopic topic, ManagedLedger managedLedger) {
        this.pulsar = pulsar;
        this.topic = topic;
        this.managedLedger = managedLedger;
        this.status = Status.Initialized;
        this.snapshotInterval = pulsar.getConfiguration().getBrokerDeduplicationEntriesInterval();
        this.maxNumberOfProducers = pulsar.getConfiguration().getBrokerDeduplicationMaxNumberOfProducers();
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
                                status = Status.Disabled;
                                log.info("Deleted deduplication cursor");
                            }

                            @Override
                            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                                if (exception instanceof ManagedLedgerException.CursorNotFoundException) {
                                    status = Status.Disabled;
                                } else {
                            log.error()
                                    .exception(exception)
                                    .log("Deleted deduplication cursor error");
                            // Leave Removing so the next checkStatus() retries the delete
                            status = Status.Failed;
                        }
                    }
                }, null);
            }

            if ((status == Status.Enabled || status == Status.Failed) && !shouldBeEnabled) {
                // Disabled deduping
                CompletableFuture<Void> future = new CompletableFuture<>();
                status = Status.Removing;
                snapshotState = null;
                managedLedger.asyncDeleteCursor(PersistentTopic.DEDUPLICATION_CURSOR_NAME,
                        new DeleteCursorCallback() {

                            @Override
                            public void deleteCursorComplete(Object ctx) {
                                clearDeduplicationState();
                                status = Status.Disabled;
                                future.complete(null);
                                log.info("Disabled deduplication");
                            }

                            @Override
                            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                                // It's ok for disable message deduplication.
                                if (exception instanceof ManagedLedgerException.CursorNotFoundException) {
                                    clearDeduplicationState();
                                    status = Status.Disabled;
                                    future.complete(null);
                                } else {
                                    log.warn()
                                            .exceptionMessage(exception)
                                            .log("Failed to disable deduplication");
                                    status = Status.Failed;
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
                    // Recovering stops new publishes before the duplicate check. Finish publishes already admitted
                    // under the previous state before choosing the replay boundary.
                    future = topic.sealDeduplicationWrites().thenCompose(safe -> {
                        if (!safe || topic.isClosingOrDeleting()) {
                            return CompletableFuture.failedFuture(new ManagedLedgerException(
                                    "Topic closed during deduplication recovery"));
                        }
                        return openCursor(managedLedger, PersistentTopic.DEDUPLICATION_CURSOR_NAME)
                                .thenCompose(this::replayCursor);
                    });
                } catch (Throwable e) {
                    status = Status.Failed;
                    statusChangeFuture = CompletableFuture.failedFuture(e);
                    log.error().exception(e).log("Failed to enable deduplication");
                    return statusChangeFuture;
                }
                statusChangeFuture = future.whenComplete((__, e) -> {
                    if (e != null) {
                        status = Status.Failed;
                        log.error().exception(e).log("Failed to enable deduplication");
                    }
                });
                return statusChangeFuture;
            } else {
                // Nothing to do, we are in the correct state
                return CompletableFuture.completedFuture(null);
            }
        }
    }

    private void clearDeduplicationState() {
        highestSequencedPushed.clear();
        highestSequencedPersisted.clear();
        highestReplPositionPushed.clear();
        highestReplPositionPersisted.clear();
    }

    private CompletableFuture<Void> replayCursor(ManagedCursor cursor) {
        SnapshotState state = new SnapshotState(cursor);
        snapshotState = state;
        cursor.rewind();
        clearDeduplicationState();
        inactiveProducers.clear();
        // Load the sequence ids from the snapshot in the cursor properties
        Position checkpoint = cursor.getMarkDeletedPosition();
        recoverDeduplicationStateFromSnapshot(cursor.getProperties());
        Map<String, ReplSourcePosition> replayedReplPositions = new HashMap<>();
        // Replay all the entries and apply all the sequence ids updates
        final long startTimeReplayDedup = System.currentTimeMillis();
        log.info()
                .attr("numberOfEntries", cursor.getNumberOfEntries())
                .log("Replaying entries for deduplication");
        return replayTask.replay(cursor, (__, buffer) -> {
            final var metadata = Commands.parseMessageMetadata(buffer);
            recoverDeduplicationStateFromMetadata(metadata, replayedReplPositions);
        }).thenCompose(optPosition -> readLegacyCheckpointEvidence(checkpoint, replayedReplPositions)
                .thenApply(__ -> optPosition)).thenCompose(optPosition -> {
            replayedReplPositions.forEach((producerName, replayed) -> {
                ReplSourcePosition prior = highestReplPositionPersisted.get(producerName);
                // An unverified legacy pair can combine coordinates from different source entries.
                recoverReplWatermark(producerName,
                        prior != null && prior.verified() ? maxReplPosition(prior, replayed) : replayed);
            });
            // Shadow topics read the source ledger itself, whose metadata does not contain the position
            // added by the shadow replicator. The physical replay/snapshot boundary is authoritative,
            // including when an old snapshot has a missing or incorrect watermark and replay is empty.
            recoverShadowWatermark(optPosition.orElseGet(cursor::getMarkDeletedPosition));
            if (optPosition.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            int replayedEntries = replayTask.getNumEntriesProcessed();
            state.entries.set(replayedEntries);
            if (replayedEntries >= snapshotInterval) {
                log.info("Taking snapshot of sequence ids map");
                return takeSnapshot(state, optPosition.get(), SnapshotType.REPLAY, replayedEntries);
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenRun(() -> {
            status = Status.Enabled;
            log.info().attr("cost ms", System.currentTimeMillis() - startTimeReplayDedup).log("Enabled deduplication");
        });
    }

    private CompletableFuture<Void> readLegacyCheckpointEvidence(Position checkpoint,
                                                                  Map<String, ReplSourcePosition> replayed) {
        if (checkpoint == null || topic.getShadowSourceTopic().isPresent()
                || highestReplPositionPersisted.values().stream().allMatch(ReplSourcePosition::verified)) {
            return CompletableFuture.completedFuture(null);
        }
        // Recovery can normalize the cursor to the beginning of an empty successor ledger.
        Position evidence = checkpoint.getEntryId() < 0 ? managedLedger.getPreviousPosition(checkpoint) : checkpoint;
        if (evidence.getEntryId() < 0 || !managedLedger.getLedgersInfo().containsKey(evidence.getLedgerId())) {
            return CompletableFuture.completedFuture(null);
        }

        // The still-retained checkpoint entry can establish a source position without trusting the legacy pair.
        CompletableFuture<Void> result = new CompletableFuture<>();
        managedLedger.asyncReadEntry(evidence, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    MessageMetadata metadata = Commands.parseMessageMetadata(entry.getDataBuffer());
                    if (!metadata.hasMarkerType()) {
                        String producerName = getReplProducerName(metadata);
                        ReplSourcePosition prior = producerName == null ? null
                                : highestReplPositionPersisted.get(producerName);
                        if (prior != null && !prior.verified()) {
                            long[] position = getReplSourcePosition(metadata, producerName);
                            if (position != null) {
                                replayed.merge(producerName, new ReplSourcePosition(position[0], position[1]),
                                        MessageDeduplication::maxReplPosition);
                            }
                        }
                    }
                } catch (RuntimeException error) {
                    log.debug().attr("position", evidence).exception(error)
                            .log("Could not read the source position at the deduplication checkpoint");
                } finally {
                    entry.release();
                    result.complete(null);
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                // A legacy checkpoint can refer to a trimmed ledger.
                log.debug().attr("position", evidence).exception(exception)
                        .log("Could not verify the legacy deduplication checkpoint");
                result.complete(null);
            }
        }, null);
        // Resume recovery and snapshot creation on the broker executor after the ledger read.
        return result.thenApplyAsync(__ -> null, pulsar.getExecutor());
    }

    private void recoverShadowWatermark(Position position) {
        if (position == null || position.getLedgerId() < 0) {
            return;
        }
        topic.getShadowSourceTopic().ifPresent(sourceTopic -> {
            String producerName = ShadowReplicator.getShadowProducerName(replicatorPrefix,
                    sourceTopic.toString(), topic.getName());
            // A cursor at an empty ledger after source trimming can correct a stale snapshot pair.
            long entryId = position.getEntryId();
            if (entryId >= 0 || (entryId == -1 && highestReplPositionPersisted.containsKey(producerName))) {
                recoverReplWatermark(producerName, new ReplSourcePosition(position.getLedgerId(), entryId));
            }
        });
    }

    @VisibleForTesting
    void recoverDeduplicationStateFromSnapshot(Map<String, Long> snapshot) {
        snapshot.forEach((key, value) -> {
            if (isReplPositionProof(key, value)) {
                return;
            }
            // Historical snapshots use the same key space for sequence IDs and replication positions.
            highestSequencedPushed.put(key, value);
            setHighestSequencedPersisted(key, value);
            producerRemoved(key);

            String producerName = replicationProducerNameFromSnapshotKey(key);
            if (producerName == null) {
                return;
            }
            if (key.endsWith(REPL_LEDGER_ID_SUFFIX)) {
                Long entryId = snapshot.get(producerName + REPL_ENTRY_ID_SUFFIX);
                if (entryId != null) {
                    boolean verified = snapshot.getOrDefault(replPositionProofKey(producerName, value, entryId), 0L)
                            == REPL_POSITION_PROOF_VALUE;
                    recoverReplWatermark(producerName, new ReplSourcePosition(value, entryId, verified));
                } else {
                    logIncompleteReplSourcePositionSnapshot(producerName, value, null);
                }
            } else if (!snapshot.containsKey(producerName + REPL_LEDGER_ID_SUFFIX)) {
                logIncompleteReplSourcePositionSnapshot(producerName, null, value);
            }
        });
    }

    public boolean isEnabled() {
        return status == Status.Enabled;
    }

    boolean isRecovering() {
        return status == Status.Recovering;
    }

    /**
     * Assess whether the message was already stored in the topic.
     *
     * @return true if the message should be published or false if it was recognized as a duplicate
     */
    public MessageDupStatus isDuplicate(PublishContext publishContext, ByteBuf headersAndPayload) {
        setContextPropsIfRepl(publishContext, headersAndPayload);
        if (isRecovering()) {
            return MessageDupStatus.Unknown;
        }
        if (!isEnabled() || publishContext.isMarkerMessage()) {
            return MessageDupStatus.NotDup;
        }
        if (publishContext.getProducerName() == null) {
            // The sequence IDs are tracked per producer: a publish without a producer, through the REST produce API,
            // isn't deduplicated
            return MessageDupStatus.NotDup;
        }
        if (Producer.isRemoteOrShadow(publishContext.getProducerName(), replicatorPrefix)) {
            if (!publishContext.supportsReplDedupByLidAndEid()) {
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

            long[] position = getReplSourcePosition(md, publishContext.getProducerName());
            if (position != null) {
                publishContext.setProperty(MSG_PROP_REPL_SOURCE_POSITION, position);
            }
        }
    }

    private long[] getReplSourcePosition(MessageMetadata md, String producerName) {
        List<KeyValue> kvPairList = md.getPropertiesList();
        for (KeyValue kvPair : kvPairList) {
            if (kvPair.getKey().equals(MSG_PROP_REPL_SOURCE_POSITION)) {
                String[] ledgerIdAndEntryId = kvPair.getValue().split(":", -1);
                if (ledgerIdAndEntryId.length != 2) {
                    logUnexpectedReplSourcePosition(producerName, kvPair.getValue());
                    return null;
                }
                try {
                    long ledgerId = Long.parseLong(ledgerIdAndEntryId[0]);
                    long entryId = Long.parseLong(ledgerIdAndEntryId[1]);
                    if (ledgerId >= 0 && entryId >= 0) {
                        return new long[]{ledgerId, entryId};
                    }
                } catch (NumberFormatException e) {
                    logUnexpectedReplSourcePosition(producerName, kvPair.getValue());
                    return null;
                }
                logUnexpectedReplSourcePosition(producerName, kvPair.getValue());
                return null;
            }
        }
        return null;
    }

    private long[] getReplSourcePosition(PublishContext publishContext) {
        Object positionPairObj = publishContext.getProperty(MSG_PROP_REPL_SOURCE_POSITION);
        if (!(positionPairObj instanceof long[]) || ((long[]) positionPairObj).length < 2) {
            return null;
        }
        return (long[]) positionPairObj;
    }

    private void logInvalidReplSourcePosition(PublishContext publishContext, String message) {
        log.error()
                .attr("producerName", publishContext.getProducerName())
                .attr("supportsReplDedupByLidAndEid", publishContext.supportsReplDedupByLidAndEid())
                .attr("sequenceId", publishContext.getSequenceId())
                .attr("propKey", MSG_PROP_REPL_SOURCE_POSITION)
                .log(message);
    }

    private void recoverReplWatermark(String producerName, ReplSourcePosition position) {
        highestReplPositionPushed.put(producerName, position);
        highestReplPositionPersisted.put(producerName, position);
    }

    private void recordReplWatermarkPersisted(String producerName, long ledgerId, long entryId) {
        highestReplPositionPersisted.merge(producerName, new ReplSourcePosition(ledgerId, entryId),
                (prior, persisted) -> prior.verified() ? maxReplPosition(prior, persisted) : persisted);
    }

    private static ReplSourcePosition maxReplPosition(ReplSourcePosition current, ReplSourcePosition candidate) {
        if (!current.verified() && candidate.verified()
                && current.ledgerId() == candidate.ledgerId() && current.entryId() == candidate.entryId()) {
            return candidate;
        }
        return isReplPositionAtOrBefore(candidate.ledgerId(), candidate.entryId(), current) ? current : candidate;
    }

    private static boolean isReplPositionAtOrBefore(long ledgerId, long entryId, ReplSourcePosition watermark) {
        return ledgerId < watermark.ledgerId()
                || (ledgerId == watermark.ledgerId() && entryId <= watermark.entryId());
    }

    private void logUnexpectedReplSourcePosition(String producerName, String value) {
        log.warn()
                .attr("producerName", producerName)
                .attr("MSG_PROP_REPL_SOURCE_POSITION", MSG_PROP_REPL_SOURCE_POSITION)
                .attr("value", value)
                .log("Unexpected");
    }

    private void logIncompleteReplSourcePositionSnapshot(String producerName, Long ledgerId, Long entryId) {
        log.debug()
                .attr("producerName", producerName)
                .attr("ledgerId", ledgerId)
                .attr("entryId", entryId)
                .log("Snapshot key has no matching replication position component; retaining its sequence state");
    }

    private void recoverProducerSequenceIdFromMetadata(MessageMetadata md) {
        // Only the last chunk advances the producer sequence ID. V2 positions still track every entry.
        if (md.getNumChunksFromMsg() > 1 && md.getChunkId() != md.getNumChunksFromMsg() - 1) {
            return;
        }
        final var producerName = md.getProducerName();
        final var sequenceId = Math.max(md.getHighestSequenceId(), md.getSequenceId());
        // Replay is in log order. A purged producer can reuse its name with a lower sequence id.
        highestSequencedPushed.put(producerName, sequenceId);
        setHighestSequencedPersisted(producerName, sequenceId);
        producerRemoved(producerName);
    }

    @VisibleForTesting
    void recoverDeduplicationStateFromMetadata(MessageMetadata md,
                                               Map<String, ReplSourcePosition> replayedReplPositions) {
        // The source-position property is also present when a modern source negotiates V1.
        // Preserve sequence recovery for historical entries whose negotiated mode was not persisted.
        recoverProducerSequenceIdFromMetadata(md);
        if (md.hasMarkerType()) {
            return;
        }
        String replProducerName = getReplProducerName(md);
        if (replProducerName != null) {
            long[] replSourcePosition = getReplSourcePosition(md, replProducerName);
            if (replSourcePosition != null) {
                replayedReplPositions.merge(replProducerName,
                        new ReplSourcePosition(replSourcePosition[0], replSourcePosition[1]),
                        MessageDeduplication::maxReplPosition);
            }
        }
    }

    @VisibleForTesting
    String getReplProducerName(MessageMetadata md) {
        if (topic.getShadowSourceTopic().isPresent()) {
            // Any replication metadata here belongs to the source topic's upstream cluster.
            // Shadow recovery uses its own physical ledger position after replay completes.
            return null;
        }
        if (md.hasReplicatedFrom()) {
            return GeoPersistentReplicator.getGeoProducerName(replicatorPrefix, md.getReplicatedFrom(),
                    pulsar.getConfiguration().getClusterName());
        }
        if (Producer.isRemoteOrShadow(md.getProducerName(), replicatorPrefix)) {
            return md.getProducerName();
        }
        return null;
    }

    public MessageDupStatus isDuplicateReplV2(PublishContext publishContext, ByteBuf headersAndPayload) {
        long[] replSourcePosition = getReplSourcePosition(publishContext);
        if (replSourcePosition == null) {
            logInvalidReplSourcePosition(publishContext, "Message cannot determine whether it is duplicated due to "
                    + "the acquired message props being invalid, prop not in expected format");
            return MessageDupStatus.Unknown;
        }

        long replSequenceLId = replSourcePosition[0];
        long replSequenceEId = replSourcePosition[1];
        String producerName = publishContext.getProducerName();
        ReplSourcePosition lastPushed;
        ReplSourcePosition lastPersisted = null;
        MessageDupStatus status;
        synchronized (highestReplPositionPushed) {
            lastPushed = highestReplPositionPushed.get(producerName);
            if (lastPushed != null && lastPushed.verified()
                    && isReplPositionAtOrBefore(replSequenceLId, replSequenceEId, lastPushed)) {
                lastPersisted = highestReplPositionPersisted.get(producerName);
                status = lastPersisted != null && lastPersisted.verified()
                        && isReplPositionAtOrBefore(replSequenceLId, replSequenceEId, lastPersisted)
                        ? MessageDupStatus.Dup : MessageDupStatus.Unknown;
            } else {
                status = MessageDupStatus.NotDup;
                highestReplPositionPushed.put(producerName,
                        new ReplSourcePosition(replSequenceLId, replSequenceEId));
            }
        }
        log.debug()
                .attr("producerName", producerName)
                .attr("replSequenceLId", replSequenceLId)
                .attr("replSequenceEId", replSequenceEId)
                .attr("lastPushed", lastPushed)
                .attr("lastPersisted", lastPersisted)
                .attr("dupStatus", status)
                .log("Checked replicated message deduplication status");
        return status;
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
        long[] replSourcePosition = getReplSourcePosition(publishContext);
        if (replSourcePosition == null) {
            logInvalidReplSourcePosition(publishContext, "Can not persist highest sequence-id due to the acquired "
                    + "message props being invalid, prop not in expected format");
            recordMessagePersistedNormal(publishContext, position);
            return;
        }
        recordReplWatermarkPersisted(publishContext.getProducerName(), replSourcePosition[0], replSourcePosition[1]);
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
            recordHighestSequencedPersisted(producerName, Math.max(highestSequenceId, sequenceId));
        }
        increaseSnapshotCounterAndTakeSnapshotIfNeeded(position);
    }

    private void increaseSnapshotCounterAndTakeSnapshotIfNeeded(Position position) {
        SnapshotState state = snapshotState;
        if (state == null) {
            return;
        }
        long entries = state.entries.incrementAndGet();
        long pendingEntries = entries - state.snapshottedEntries;
        if (pendingEntries >= snapshotInterval) {
            takeCountSnapshot(state, position, entries);
        } else {
            log.debug()
                    .attr("snapshotCounter", pendingEntries)
                    .attr("snapshotInterval", snapshotInterval)
                    .log("Waiting for sequence-id snapshot");
        }
    }

    private void takeCountSnapshot(SnapshotState state, Position position, long entries) {
        // Count-triggered callbacks can run out of order, so sample the storage boundary after the count.
        Position lastConfirmed = managedLedger.getLastConfirmedEntry();
        Position candidate = position == null || (lastConfirmed != null && lastConfirmed.compareTo(position) > 0)
                ? lastConfirmed : position;
        if (candidate != null && canAdvanceSnapshot(state, candidate)) {
            takeSnapshot(state, candidate, SnapshotType.LIVE, entries);
        }
    }

    private boolean canAdvanceSnapshot(SnapshotState state, Position candidate) {
        // A failed or rate-limited mark-delete can move the logical cursor before the update is durable.
        Position logical = state.cursor.getMarkDeletedPosition();
        Position durable = state.cursor.getPersistentMarkDeletedPosition();
        return (logical == null || candidate.compareTo(logical) >= 0)
                && (durable == null || candidate.compareTo(durable) > 0);
    }

    public void resetHighestSequenceIdPushed() {
        if (!isEnabled()) {
            return;
        }

        highestSequencedPushed.clear();
        highestSequencedPersisted.forEach((producer, persisted) ->
                highestSequencedPushed.put(producer, persisted.value));
        highestReplPositionPushed.clear();
        highestReplPositionPushed.putAll(highestReplPositionPersisted);
    }

    private CompletableFuture<Void> takeSnapshot(SnapshotState state, Position position, SnapshotType type,
                                                 long entries) {
        log.debug("Taking snapshot of sequence ids map");

        if (!ownsSnapshotCursor(state, position)) {
            return CompletableFuture.completedFuture(null);
        }
        if (!state.taking.compareAndSet(false, true)) {
            log.debug()
                    .attr("position", position)
                    .log("There is a pending snapshot when taking snapshot for");
            return CompletableFuture.completedFuture(null);
        }

        CompletableFuture<Boolean> ready;
        try {
            // For a live snapshot the candidate position precedes the cohort swap. Appends acquired by the next
            // cohort cannot be part of the candidate prefix.
            ready = type == SnapshotType.LIVE
                    ? topic.sealDeduplicationWrites() : CompletableFuture.completedFuture(true);
        } catch (RuntimeException e) {
            ready = CompletableFuture.failedFuture(e);
        }
        return ready.thenCompose(safe -> {
            if (!safe || !ownsSnapshotCursor(state, position)) {
                return CompletableFuture.completedFuture(false);
            }
            if (type == SnapshotType.LIVE && !canAdvanceSnapshot(state, position)) {
                return CompletableFuture.completedFuture(false);
            }
            Map<String, Long> snapshot = snapshotPersistedSequenceIds();
            if (!ownsSnapshotCursor(state, position)) {
                return CompletableFuture.completedFuture(false);
            }
            return markDelete(state.cursor, position, snapshot).thenApply(__ -> {
                Position durable = state.cursor.getPersistentMarkDeletedPosition();
                return durable != null && durable.compareTo(position) >= 0;
            });
        }).whenComplete((persisted, error) -> {
            if (error != null) {
                log.warn().attr("position", position).exception(error)
                        .log("Failed to store new deduplication snapshot");
            } else if (persisted) {
                log.debug().attr("position", position).log("Stored new deduplication snapshot");
                if (type != SnapshotType.REFRESH) {
                    state.lastSnapshotTimestamp = System.currentTimeMillis();
                    state.snapshottedEntries = Math.max(state.snapshottedEntries, entries);
                }
            }
            state.taking.set(false);
            if (Boolean.TRUE.equals(persisted) && type == SnapshotType.LIVE) {
                schedulePendingCountSnapshot(state);
            }
        }).thenApply(__ -> null);
    }

    private void schedulePendingCountSnapshot(SnapshotState state) {
        if (state != snapshotState || state.entries.get() - state.snapshottedEntries < snapshotInterval) {
            return;
        }
        // Entries may have completed while this snapshot was pending. Retry their count trigger outside the
        // cursor callback, even if no further publishes arrive and periodic snapshots are disabled.
        try {
            pulsar.getExecutor().execute(() -> {
                long entries = state.entries.get();
                if (state == snapshotState && entries - state.snapshottedEntries >= snapshotInterval) {
                    takeCountSnapshot(state, null, entries);
                }
            });
        } catch (RejectedExecutionException e) {
            log.debug().exceptionMessage(e).log("Unable to schedule a pending count-triggered snapshot");
        }
    }

    private boolean ownsSnapshotCursor(SnapshotState state, Position position) {
        SnapshotState current = snapshotState;
        if (state == current) {
            return true;
        }
        log.debug().attr("position", position)
                .log(current == null ? "Cursor is null when taking snapshot for" : "Deduplication cursor changed");
        return false;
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
                        // Replication positions have a separate lifecycle in highestReplPosition*.
                        highestSequencedPushed.remove(name);
                        highestSequencedPersisted.remove(name);
                        hasInactive.set(true);
                        return null;
                    }
                    return inactiveSince;
                });
            }
        }
        SnapshotState state = snapshotState;
        if (hasInactive.get() && state != null && isEnabled()) {
            takeSnapshot(state, state.cursor.getMarkDeletedPosition(), SnapshotType.REFRESH, 0);
        }
    }

    private String replicationProducerNameFromSnapshotKey(String producerName) {
        if (Producer.isRemoteOrShadow(producerName, replicatorPrefix)) {
            if (producerName.endsWith(REPL_LEDGER_ID_SUFFIX)) {
                return producerName.substring(0, producerName.length() - REPL_LEDGER_ID_SUFFIX.length());
            } else if (producerName.endsWith(REPL_ENTRY_ID_SUFFIX)) {
                return producerName.substring(0, producerName.length() - REPL_ENTRY_ID_SUFFIX.length());
            }
        }
        return null;
    }

    private static String replPositionProofKey(String producerName, long ledgerId, long entryId) {
        // Bind the proof to both coordinates. An older writer can carry this key forward as sequence state.
        return REPL_POSITION_PROOF_PREFIX + ledgerId + ":" + entryId + ":" + producerName;
    }

    private static boolean isReplPositionProof(String key, long value) {
        return value == REPL_POSITION_PROOF_VALUE && key.startsWith(REPL_POSITION_PROOF_PREFIX);
    }

    /**
     * Builds cursor properties with independent limits on producer sequence IDs and replication positions.
     */
    Map<String, Long> snapshotPersistedSequenceIds() {
        Map<String, Long> snapshot = Maps.newHashMapWithExpectedSize(
                Math.max(0, Math.min(highestSequencedPersisted.size(), maxNumberOfProducers)));
        boolean geoTopic = topic.getShadowSourceTopic().isEmpty();
        int replicationProducerCount = 0;
        for (Map.Entry<String, ReplSourcePosition> entry : highestReplPositionPersisted.entrySet()) {
            if (replicationProducerCount >= maxNumberOfProducers) {
                break;
            }
            String producerName = entry.getKey();
            ReplSourcePosition replSourcePosition = entry.getValue();
            snapshot.put(producerName + REPL_LEDGER_ID_SUFFIX, replSourcePosition.ledgerId());
            snapshot.put(producerName + REPL_ENTRY_ID_SUFFIX, replSourcePosition.entryId());
            if (geoTopic && replSourcePosition.verified()) {
                String proofKey = replPositionProofKey(producerName, replSourcePosition.ledgerId(),
                        replSourcePosition.entryId());
                if (!highestSequencedPersisted.containsKey(proofKey)) {
                    snapshot.put(proofKey, REPL_POSITION_PROOF_VALUE);
                }
            }
            replicationProducerCount++;
        }
        // A replayed entry can need both sequence and position state because its negotiated replication mode
        // was not persisted. Give each kind its own budget so inferred positions cannot evict V1 sequence state.
        int producerCount = 0;
        for (Map.Entry<String, PersistedSequenceId> entry : highestSequencedPersisted.entrySet()) {
            String producerName = entry.getKey();
            // Historical snapshots also load complete replication pairs as raw sequence keys. Such aliases
            // must not consume ordinary producers' capacity, including when their pair was omitted by the
            // replication-producer limit. Preserve suffix-shaped V1 names without a matching position pair.
            String replicationProducerName = replicationProducerNameFromSnapshotKey(producerName);
            if (snapshot.containsKey(producerName) || (replicationProducerName != null
                    && highestReplPositionPersisted.containsKey(replicationProducerName))) {
                continue;
            }
            if (producerCount >= maxNumberOfProducers) {
                break;
            }
            snapshot.put(producerName, entry.getValue().value);
            producerCount++;
        }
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

    private void recordHighestSequencedPersisted(String producerName, long sequenceId) {
        PersistedSequenceId persisted = highestSequencedPersisted.get(producerName);
        if (persisted == null) {
            persisted = highestSequencedPersisted.putIfAbsent(producerName, new PersistedSequenceId(sequenceId));
        }
        if (persisted != null) {
            // Transactional publish callbacks can run outside the managed ledger thread.
            persisted.advanceTo(sequenceId);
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
        SnapshotState state = snapshotState;
        if (state == null || !isEnabled()) {
            return;
        }

        Integer interval = topic.getHierarchyTopicPolicies().getDeduplicationSnapshotIntervalSeconds().get();
        long currentTimeStamp = System.currentTimeMillis();
        if (interval == null || interval <= 0
                || currentTimeStamp - state.lastSnapshotTimestamp < TimeUnit.SECONDS.toMillis(interval)) {
            return;
        }
        long entries = state.entries.get();
        Position position = managedLedger.getLastConfirmedEntry();
        if (position == null) {
            return;
        }
        if (!canAdvanceSnapshot(state, position)) {
            return;
        }
        takeSnapshot(state, position, SnapshotType.LIVE, entries);
    }

    @VisibleForTesting
    ManagedCursor getManagedCursor() {
        SnapshotState state = snapshotState;
        return state != null ? state.cursor : null;
    }

    @VisibleForTesting
    void setManagedCursor(ManagedCursor managedCursor) {
        snapshotState = managedCursor != null ? new SnapshotState(managedCursor) : null;
    }

    @VisibleForTesting
    Map<String, Long> getInactiveProducers() {
        return inactiveProducers;
    }
}
