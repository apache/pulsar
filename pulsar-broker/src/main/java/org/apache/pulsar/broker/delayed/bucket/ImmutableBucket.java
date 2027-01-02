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
package org.apache.pulsar.broker.delayed.bucket;

import static org.apache.bookkeeper.mledger.util.Futures.executeWithRetry;
import static org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX;
import static org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker.NULL_LONG_PROMISE;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.pulsar.broker.delayed.proto.DelayedIndex;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.LongBitmaps;

@CustomLog
class ImmutableBucket {

    static final String DELIMITER = "_";
    static final int MaxRetryTimes = 3;

    private final BucketContext ctx;

    @Getter
    private final long startLedgerId;

    @Getter
    private final long endLedgerId;

    @Getter
    @Setter
    private Map<Long, LongBitmap> delayedIndexBitMap = new Long2ObjectOpenHashMap<>();

    // Volatile: written by the snapshot-create completion callback, read by the tracker's
    // loadDueSegments to serve segments while the create is still in flight.
    @Setter
    private volatile List<SnapshotSegment> snapshotSegments;

    boolean merging = false;

    // Set when a merge cannot read this bucket's snapshot segments, so later merges skip it
    // instead of selecting the same unreadable bucket forever.
    @Getter
    @Setter
    private volatile boolean mergeFailed;

    // Set when the durable cursor record was confirmed not to reference this bucket's replacement
    // ledger, so a publication that failed after allocating it may be reclaimed. The deferred
    // delete path consumes the decision instead of inferring it again from the cached properties.
    // Volatile: written from the save's completion callbacks, read from the clear() path.
    private volatile boolean unreferencedConfirmed;

    @Setter
    @Getter
    List<Long> firstScheduleTimestamps = new ArrayList<>();

    @Getter
    @Setter
    private long numberBucketDelayedMessages;

    @Getter
    @Setter
    private int lastSegmentEntryId;

    @Getter
    @Setter
    private volatile int currentSegmentEntryId;

    @Getter
    @Setter
    private volatile long snapshotLength;

    @Setter
    private volatile Long bucketId;

    @Setter
    private volatile CompletableFuture<Long> snapshotCreateFuture;

    // Set when a delete has claimed this bucket, so a late create-failure callback does not
    // requeue indexes the delete is about to remove. Volatile for visibility: the set can be
    // observed before the delete's synchronized sections run, which is harmless.
    private volatile boolean deleteStarted;

    boolean isDeleteStarted() {
        return deleteStarted;
    }

    // Last position of the segment loaded most recently, used to chain the next segment once the
    // segment has been consumed by delivery. -1 when no loaded segment is resident. Mutated under
    // the tracker lock, so the fields are not volatile.
    private long loadedSegmentLastTimestamp = -1;
    private long loadedSegmentLastLedgerId = -1;
    private long loadedSegmentLastEntryId = -1;

    void setLoadedSegmentLastIndex(long timestamp, long ledgerId, long entryId) {
        this.loadedSegmentLastTimestamp = timestamp;
        this.loadedSegmentLastLedgerId = ledgerId;
        this.loadedSegmentLastEntryId = entryId;
    }

    boolean hasLoadedSegmentLastIndex() {
        return loadedSegmentLastLedgerId >= 0;
    }

    long getLoadedSegmentLastTimestamp() {
        return loadedSegmentLastTimestamp;
    }

    long getLoadedSegmentLastLedgerId() {
        return loadedSegmentLastLedgerId;
    }

    long getLoadedSegmentLastEntryId() {
        return loadedSegmentLastEntryId;
    }

    void clearLoadedSegmentLastIndex() {
        this.loadedSegmentLastTimestamp = -1;
        this.loadedSegmentLastLedgerId = -1;
        this.loadedSegmentLastEntryId = -1;
    }

    ImmutableBucket(BucketContext ctx, long startLedgerId, long endLedgerId) {
        this.ctx = ctx;
        this.startLedgerId = startLedgerId;
        this.endLedgerId = endLedgerId;
    }

    String bucketKey() {
        return String.join(DELIMITER, DELAYED_BUCKET_KEY_PREFIX, String.valueOf(startLedgerId),
                String.valueOf(endLedgerId));
    }

    Optional<CompletableFuture<Long>> getSnapshotCreateFuture() {
        return Optional.ofNullable(snapshotCreateFuture);
    }

    Optional<Long> getBucketId() {
        return Optional.ofNullable(bucketId);
    }

    long getAndUpdateBucketId() {
        Optional<Long> bucketIdOptional = getBucketId();
        if (bucketIdOptional.isPresent()) {
            return bucketIdOptional.get();
        }

        String bucketIdStr = ctx.cursor().getCursorProperties().get(bucketKey());
        long bucketId = Long.parseLong(bucketIdStr);
        setBucketId(bucketId);
        return bucketId;
    }

    CompletableFuture<Long> asyncSaveBucketSnapshot(
            BucketDelayedMessageIndexStats stats, SnapshotMetadata snapshotMetadata,
            List<SnapshotSegment> bucketSnapshotSegments) {
        final String bucketKey = bucketKey();
        final String cursorName = Codec.decode(ctx.cursor().getName());
        final String dispatcher = ctx.dispatcherName();
        final String topicName = dispatcher.substring(0, dispatcher.lastIndexOf(" / " + cursorName));
        return deleteSupersededSnapshotLedger(bucketKey, stats)
                .thenCompose(ignored -> executeWithRetry(
                        () -> ctx.bucketSnapshotStorage().createBucketSnapshot(snapshotMetadata,
                                        bucketSnapshotSegments, bucketKey, topicName, cursorName)
                                .whenComplete((__, ex) -> {
                                    if (ex != null) {
                                        log.warn()
                                                .attr("dispatcher", dispatcher)
                                                .attr("bucketKey", bucketKey)
                                                .exception(ex)
                                                .log("Failed to create bucket snapshot");
                                    }
                                }), BucketSnapshotPersistenceException.class, MaxRetryTimes))
                .thenCompose(newBucketId -> {
                    setBucketId(newBucketId);

                    // Durable cursor publication is the success point: the superseded ledger
                    // is already deleted, so a swallowed failure would leave recovery unable
                    // to open any snapshot for this bucket. When the durable record proves the
                    // publication never landed, the replacement ledger is reclaimed, so repeated
                    // publication failures cannot accumulate orphaned ledgers.
                    return putBucketKeyId(bucketKey, newBucketId)
                            .thenApply(ignored -> newBucketId)
                            .handle((publishedId, ex) -> {
                                if (ex == null) {
                                    return CompletableFuture.completedFuture(publishedId);
                                }
                                return completeFailedPublication(ex, bucketKey, newBucketId, stats);
                            })
                            .thenCompose(future -> future);
                });
    }

    /**
     * The property is the only durable reference to the superseded ledger: delete it before the
     * replacement is allocated, or fail the save so the reference survives for a retry.
     */
    private CompletableFuture<Void> deleteSupersededSnapshotLedger(String bucketKey,
                                                                   BucketDelayedMessageIndexStats stats) {
        String supersededBucketIdStr = ctx.cursor().getCursorProperties().get(bucketKey);
        if (supersededBucketIdStr == null) {
            return CompletableFuture.completedFuture(null);
        }
        final long supersededBucketId;
        try {
            supersededBucketId = Long.parseLong(supersededBucketIdStr);
        } catch (NumberFormatException e) {
            log.warn()
                    .attr("bucketKey", bucketKey)
                    .attr("bucketId", supersededBucketIdStr)
                    .log("Skipping the superseded snapshot ledger delete, the bucket id is malformed");
            return CompletableFuture.completedFuture(null);
        }
        long deleteStartTime = System.currentTimeMillis();
        stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.delete);
        return executeWithRetry(() -> ctx.bucketSnapshotStorage().deleteBucketSnapshot(supersededBucketId),
                BucketSnapshotPersistenceException.class, MaxRetryTimes)
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.error()
                                .attr("dispatcher", ctx.dispatcherName())
                                .attr("bucketId", supersededBucketId)
                                .attr("bucketKey", bucketKey)
                                .exception(ex)
                                .log("Failed to delete superseded bucket snapshot");
                        stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.delete);
                    } else {
                        stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.delete,
                                System.currentTimeMillis() - deleteStartTime);
                    }
                });
    }

    private CompletableFuture<Void> putBucketKeyId(String bucketKey, Long bucketId) {
        if (bucketId == null) {
            return FutureUtil.failedFuture(new NullPointerException("Expected bucketId should not be null"));
        }
        return ctx.sequencer().sequential(() ->
                executeWithRetry(() -> ctx.cursor().putCursorProperty(bucketKey, String.valueOf(bucketId)),
                        ManagedLedgerException.BadVersionException.class, MaxRetryTimes));
    }

    /**
     * Removes the property only while it still references the deleted ledger: the check and the
     * removal are one cursor update, so a save that publishes a replacement for the same bucket
     * key while the delete is in flight cannot lose its only durable reference.
     */
    private CompletableFuture<Void> removeBucketCursorPropertyIfStillReferences(String bucketKey,
                                                                                long bucketId) {
        return ctx.sequencer().sequential(() -> executeWithRetry(
                () -> ctx.cursor().updateCursorProperties(properties -> {
                    if (String.valueOf(bucketId).equals(properties.get(bucketKey))) {
                        properties.remove(bucketKey);
                    }
                    return properties;
                }), ManagedLedgerException.BadVersionException.class, MaxRetryTimes));
    }

    public Optional<List<SnapshotSegment>> getSnapshotSegments() {
        return Optional.ofNullable(snapshotSegments);
    }

    CompletableFuture<List<DelayedIndex>> asyncLoadNextBucketSnapshotEntry() {
        final long bucketId = getAndUpdateBucketId();
        final int nextSegmentEntryId = currentSegmentEntryId + 1;
        if (nextSegmentEntryId > lastSegmentEntryId) {
            return CompletableFuture.completedFuture(null);
        }

        return executeWithRetry(
                () -> ctx.bucketSnapshotStorage().getBucketSnapshotSegment(bucketId, nextSegmentEntryId,
                        nextSegmentEntryId).whenComplete((___, ex) -> {
                    if (ex != null) {
                        log.warn()
                                .attr("dispatcher", ctx.dispatcherName())
                                .attr("bucketKey", bucketKey())
                                .attr("bucketId", bucketId)
                                .attr("segmentEntryId", nextSegmentEntryId)
                                .exception(ex)
                                .log("Failed to get bucket snapshot segment");
                    }
                }), BucketSnapshotPersistenceException.class, MaxRetryTimes)
                .thenCompose(bucketSnapshotSegments -> {
                    if (CollectionUtils.isEmpty(bucketSnapshotSegments)) {
                        return CompletableFuture.completedFuture(Collections.emptyList());
                    }

                    SnapshotSegment snapshotSegment =
                            bucketSnapshotSegments.get(0);
                    // Do not advance currentSegmentEntryId here: the caller must queue the
                    // indexes and advance the pointer under the tracker lock, or a concurrent
                    // dispatch round could observe the segment as loaded before its positions
                    // are deliverable and let later timestamps overtake it.
                    return CompletableFuture.completedFuture(snapshotSegment.getIndexesList());
                });
    }

    /**
     * Recovers the bucket from its snapshot metadata only: segments are loaded lazily when they
     * become due, so recovery must not read any segment entry. Segments already past the cutoff
     * time are skipped exactly as before — their messages are not tracked and are delivered by
     * the normal read path.
     *
     * @return {@code true} if the bucket still holds segments that are not due yet (the bucket is
     *         kept and lazily loaded), {@code false} if every segment is already due (the snapshot
     *         is obsolete and the caller should delete it).
     */
    CompletableFuture<Boolean> asyncRecoverBucketSnapshotEntry(Supplier<Long> cutoffTimeSupplier) {
        final long bucketId = getAndUpdateBucketId();
        final long cutoffTime = cutoffTimeSupplier.get();
        final String bucketKey = bucketKey();
        return executeWithRetry(() -> ctx.bucketSnapshotStorage().getBucketSnapshotMetadata(bucketId)
                        .whenComplete((___, ex) -> {
                            if (ex != null) {
                                log.warn()
                                        .attr("dispatcher", ctx.dispatcherName())
                                        .attr("bucketKey", bucketKey)
                                        .attr("bucketId", bucketId)
                                        .exception(ex)
                                        .log("Failed to get bucket snapshot metadata");
                            }
                        }), BucketSnapshotPersistenceException.class, MaxRetryTimes)
                .thenApply(snapshotMetadata -> {
                    int metadataListSize = snapshotMetadata.getMetadataListCount();

                    // Skip all already reach schedule time snapshot segments
                    int nextSnapshotEntryIndex = 0;
                    while (nextSnapshotEntryIndex < metadataListSize
                            && snapshotMetadata.getMetadataAt(nextSnapshotEntryIndex)
                                    .getMaxScheduleTimestamp() <= cutoffTime) {
                        nextSnapshotEntryIndex++;
                    }

                    this.setLastSegmentEntryId(metadataListSize);
                    this.recoverDelayedIndexBitMapAndNumber(nextSnapshotEntryIndex, snapshotMetadata);
                    List<Long> firstScheduleTimestamps = new ArrayList<>();
                    for (int i = 0; i < metadataListSize; i++) {
                        firstScheduleTimestamps.add(
                                snapshotMetadata.getMetadataAt(i).getMinScheduleTimestamp());
                    }
                    this.setFirstScheduleTimestamps(firstScheduleTimestamps);
                    // No segment is resident after recovery; the next lazy load fetches segment
                    // nextSnapshotEntryIndex + 1, the first one that is not due yet.
                    this.setCurrentSegmentEntryId(nextSnapshotEntryIndex);

                    return nextSnapshotEntryIndex < metadataListSize;
                })
                .thenCompose(hasFutureSegments -> hasFutureSegments
                        ? this.asyncUpdateSnapshotLength()
                                .thenAccept(this::setSnapshotLength)
                                .thenApply(__ -> true)
                        : CompletableFuture.completedFuture(false));
    }

    /**
     * Earliest delivery timestamp of the next unloaded segment, or -1 when every segment has
     * been loaded. {@code firstScheduleTimestamps} is zero-based while segment ids start at 1,
     * so index {@code currentSegmentEntryId} describes segment {@code currentSegmentEntryId + 1}.
     */
    long getNextUnloadedSegmentTimestamp() {
        if (currentSegmentEntryId >= lastSegmentEntryId) {
            return -1;
        }
        return firstScheduleTimestamps.get(currentSegmentEntryId);
    }

    /**
     * Segments considered loaded for merge eligibility. A lazy bucket (no segment resident yet,
     * {@code currentSegmentEntryId == 0}) counts as one loaded segment, so a single-segment
     * bucket stays unmergeable exactly as with eager loading. After recovery with {@code k}
     * skipped due segments the bucket is eligible one segment earlier than the eager baseline
     * (the first not-due segment is not pre-loaded); this is safe because merging reads every
     * segment from storage anyway.
     */
    int mergeEligibilityLoadedSegments() {
        return Math.max(currentSegmentEntryId, 1);
    }

    /**
     * Recover delayed index bit map and message numbers.
     */
    private void recoverDelayedIndexBitMapAndNumber(int startSnapshotIndex,
                                                    SnapshotMetadata snapshotMetadata) {
        delayedIndexBitMap.clear(); // cleanup dirty bm
        final var numberMessages = new MutableLong(0);
        for (int i = startSnapshotIndex; i < snapshotMetadata.getMetadataListCount(); i++) {
            snapshotMetadata.getMetadataAt(i).forEachDelayedIndexBitMap((ledgerId, bs) -> {
                final ByteBuf buf = Unpooled.wrappedBuffer(bs);
                try {
                    final LongBitmap sbm = LongBitmaps.deserialize(buf);
                    numberMessages.add(sbm.cardinality());
                    delayedIndexBitMap.compute(ledgerId, (lId, bm) -> {
                        if (bm == null) {
                            return sbm;
                        }
                        bm.or(sbm);
                        return bm;
                    });
                } finally {
                    buf.release();
                }
            });
        }
        setNumberBucketDelayedMessages(numberMessages.longValue());
    }

    CompletableFuture<List<SnapshotSegment>> getAllSnapshotSegments() {
        if (lastSegmentEntryId < 1) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        return executeWithRetry(() -> {
            return ctx.bucketSnapshotStorage().getBucketSnapshotSegment(getAndUpdateBucketId(), 1,
                    lastSegmentEntryId).whenComplete((__, ex) -> {
                if (ex != null) {
                    log.warn()
                            .attr("dispatcher", ctx.dispatcherName())
                            .attr("bucketKey", bucketKey())
                            .attr("lastSegmentEntryId", lastSegmentEntryId)
                            .exception(ex)
                            .log("Failed to get all bucket snapshot segments for merge");
                }
            });
        }, BucketSnapshotPersistenceException.class, MaxRetryTimes);
    }

    CompletableFuture<Void> asyncDeleteBucketSnapshot(BucketDelayedMessageIndexStats stats) {
        String bucketKey = bucketKey();
        deleteStarted = true;
        CompletableFuture<Optional<Long>> bucketIdFuture = resolveBucketIdForDelete();

        return bucketIdFuture.thenCompose(optionalBucketId -> {
            if (optionalBucketId.isEmpty()) {
                // A failed creation left no snapshot to delete: not a delete attempt, so no metric.
                return CompletableFuture.completedFuture(null);
            }
            long deleteStartTime = System.currentTimeMillis();
            stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.delete);
            long bucketId = optionalBucketId.get();
            return executeWithRetry(() -> ctx.bucketSnapshotStorage().deleteBucketSnapshot(bucketId),
                    BucketSnapshotPersistenceException.class, MaxRetryTimes)
                    .whenComplete((__, ex) -> {
                        if (ex != null) {
                            log.error()
                                    .attr("dispatcher", ctx.dispatcherName())
                                    .attr("bucketId", bucketId)
                                    .attr("bucketKey", bucketKey)
                                    .exception(ex)
                                    .log("Failed to delete bucket snapshot");

                            stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.delete);
                        } else {
                            log.info()
                                    .attr("dispatcher", ctx.dispatcherName())
                                    .attr("bucketId", bucketId)
                                    .attr("bucketKey", bucketKey)
                                    .log("Delete bucket snapshot finish");

                            stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.delete,
                                    System.currentTimeMillis() - deleteStartTime);
                        }
                    })
                    .thenCompose(__ -> removeBucketCursorPropertyIfStillReferences(bucketKey, bucketId));
        });
    }

    /**
     * Settles a failed cursor publication of a replacement snapshot ledger. The cached properties
     * are only a fast path: a version conflict alone does not prove the write was rejected — the
     * publication may have committed through a store-side retry and lost its reply, and a later
     * cursor update then leaves the retry conflicting on version. Before reclaiming the
     * replacement, the durable record must confirm it is unreferenced; when the record proves the
     * publication landed, the save completes with the published id.
     */
    private CompletableFuture<Long> completeFailedPublication(
            Throwable ex, String bucketKey, long newBucketId, BucketDelayedMessageIndexStats stats) {
        if (String.valueOf(newBucketId).equals(ctx.cursor().getCursorProperties().get(bucketKey))) {
            // The publication landed despite the failure.
            return CompletableFuture.completedFuture(newBucketId);
        }
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (!(cause instanceof ManagedLedgerException.BadVersionException)) {
            // The write's outcome is ambiguous: it may have committed even though the callback
            // reported a failure. Deleting the replacement could remove the ledger the durable
            // property now references, so keep it for clear() or the residual-snapshot cleanup;
            // the deferred path retries the durable confirmation.
            return FutureUtil.failedFuture(wrapPublicationFailure(ex));
        }
        CompletionException failure = wrapPublicationFailure(ex);
        return confirmStoreRecordState(bucketKey, newBucketId)
                .thenCompose(state -> {
                    if (state == StoreRecordState.CONFIRMED_REFERENCED) {
                        // The store record proves the publication landed through a retry whose
                        // reply was lost: complete the save with the published id.
                        return CompletableFuture.<Long>completedFuture(newBucketId);
                    }
                    if (state == StoreRecordState.UNKNOWN) {
                        // The record could not be confirmed: keep the replacement (nothing may be
                        // reclaimed or retired on an unconfirmed state) and fail the save, so a
                        // merge keeps its source snapshots and the deferred cleanup stays
                        // retriable.
                        return FutureUtil.failedFuture(failure);
                    }
                    // The durable record proves the replacement is unreferenced: reclaim it.
                    unreferencedConfirmed = true;
                    long reclaimStartTime = System.currentTimeMillis();
                    stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.delete);
                    executeWithRetry(
                            () -> ctx.bucketSnapshotStorage().deleteBucketSnapshot(newBucketId),
                            BucketSnapshotPersistenceException.class, MaxRetryTimes)
                            .whenComplete((__, deleteEx) -> {
                                if (deleteEx != null) {
                                    log.warn()
                                            .attr("dispatcher", ctx.dispatcherName())
                                            .attr("bucketKey", bucketKey)
                                            .attr("bucketId", newBucketId)
                                            .exception(deleteEx)
                                            .log("Failed to reclaim the unpublished snapshot ledger");
                                    stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.delete);
                                } else {
                                    stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.delete,
                                            System.currentTimeMillis() - reclaimStartTime);
                                    // The unpublished ledger is gone: drop the cached id so the
                                    // create-failure callback does not also queue this bucket for a
                                    // redundant clear() retry (resolveBucketIdForDelete would then
                                    // resolve an already-deleted ledger).
                                    setBucketId(null);
                                }
                            });
                    return FutureUtil.failedFuture(failure);
                });
    }

    /**
     * The outcome of confirming the cursor record through the store: the record references the
     * bucket id, it provably does not, or the confirmation could not complete and the truth is
     * unknown. An unknown publication must stay distinct from a confirmed one: reporting it as
     * successful would let a merge retire its source snapshots while the replacement has no
     * durable reference, leaving a reload able to recover none of them.
     */
    private enum StoreRecordState {
        CONFIRMED_REFERENCED, CONFIRMED_UNREFERENCED, UNKNOWN
    }

    /**
     * Confirms through the store whether the cursor record references the given bucket id,
     * without depending on the cached properties. A no-change conditional update probes the
     * record; when the cached snapshot is stale the compare-and-swap fails with a version
     * conflict and the cursor's failure refresh runs, so the single retry re-evaluates the probe
     * against the refreshed snapshot. A probe that still fails reports UNKNOWN: the caller keeps
     * the ledger and treats the publication as failed, so nothing is deleted or retired on an
     * unconfirmed state.
     */
    private CompletableFuture<StoreRecordState> confirmStoreRecordState(String bucketKey, long bucketId) {
        AtomicBoolean referenced = new AtomicBoolean();
        return executeWithRetry(() ->
                        ctx.cursor().updateCursorProperties(properties -> {
                            referenced.set(String.valueOf(bucketId).equals(properties.get(bucketKey)));
                            return properties;
                        }), ManagedLedgerException.BadVersionException.class, 1)
                .thenApply(ignored -> referenced.get()
                        ? StoreRecordState.CONFIRMED_REFERENCED : StoreRecordState.CONFIRMED_UNREFERENCED)
                .exceptionally(ex -> {
                    log.warn()
                            .attr("dispatcher", ctx.dispatcherName())
                            .attr("bucketKey", bucketKey)
                            .attr("bucketId", bucketId)
                            .exception(ex)
                            .log("Failed to confirm the cursor record before settling a failed"
                                    + " snapshot publication; the publication stays unconfirmed");
                    return StoreRecordState.UNKNOWN;
                });
    }

    private static CompletionException wrapPublicationFailure(Throwable ex) {
        return ex instanceof CompletionException ? (CompletionException) ex : new CompletionException(ex);
    }

    private CompletableFuture<Optional<Long>> resolveBucketIdForDelete() {
        Optional<CompletableFuture<Long>> snapshotCreateFuture = getSnapshotCreateFuture();
        if (snapshotCreateFuture.isPresent()) {
            return snapshotCreateFuture.get().handle((bucketId, ex) -> {
                if (ex == null) {
                    setBucketId(bucketId);
                    return CompletableFuture.completedFuture(Optional.of(bucketId));
                }
                // Creation failed. A replacement ledger allocated before the failure is reclaimed
                // only when the durable record proves the property does not reference it: after a
                // write whose reply was lost the cached map can still show the pre-write value,
                // and deleting from that inference can remove the ledger the property points at.
                Long cached = this.bucketId;
                if (cached == null) {
                    return CompletableFuture.completedFuture(Optional.<Long>empty());
                }
                if (unreferencedConfirmed) {
                    // The save's failure path already confirmed it against the durable record.
                    return CompletableFuture.completedFuture(Optional.of(cached));
                }
                return confirmStoreRecordState(bucketKey(), cached)
                        .thenCompose(state -> {
                            if (state == StoreRecordState.UNKNOWN) {
                                // The record could not be confirmed: fail the resolution so the
                                // bucket stays queued in the cleanup and the next clear() retries,
                                // instead of reporting the cleanup complete on an unknown state.
                                return FutureUtil.failedFuture(new ManagedLedgerException(
                                        "The cursor record for bucket " + bucketKey()
                                                + " could not be confirmed"));
                            }
                            // Both confirmed outcomes delete: an unreferenced ledger is reclaimed,
                            // and a referenced one is exactly the durable state this cleanup is
                            // asked to remove — the normal delete path removes the snapshot and
                            // its cursor property together, so clear() cannot report the cleanup
                            // complete while the referenced state survives it.
                            return CompletableFuture.completedFuture(Optional.of(cached));
                        });
            }).thenCompose(future -> future);
        }
        try {
            return CompletableFuture.completedFuture(Optional.of(getAndUpdateBucketId()));
        } catch (Exception e) {
            return FutureUtil.failedFuture(e);
        }
    }

    CompletableFuture<Void> clear(BucketDelayedMessageIndexStats stats) {
        delayedIndexBitMap.clear();
        return getSnapshotCreateFuture().orElse(NULL_LONG_PROMISE).exceptionally(e -> null)
                .thenCompose(__ -> asyncDeleteBucketSnapshot(stats));
    }

    protected CompletableFuture<Long> asyncUpdateSnapshotLength() {
        long bucketId = getAndUpdateBucketId();
        return ctx.bucketSnapshotStorage().getBucketSnapshotLength(bucketId).whenComplete((length, ex) -> {
            if (ex != null) {
                log.error()
                        .attr("dispatcher", ctx.dispatcherName())
                        .attr("bucketId", bucketId)
                        .attr("bucketKey", bucketKey())
                        .exception(ex)
                        .log("Failed to get snapshot length");
            }
        });
    }
}
