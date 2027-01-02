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

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.apache.pulsar.broker.delayed.bucket.ImmutableBucket.DELIMITER;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;
import com.google.common.collect.TreeRangeMap;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.annotation.concurrent.ThreadSafe;
import lombok.Getter;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.util.Errors;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.pulsar.broker.delayed.AbstractDelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryContext;
import org.apache.pulsar.broker.delayed.DispatcherDelayedDeliveryContext;
import org.apache.pulsar.broker.delayed.proto.DelayedIndex;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.common.policies.data.stats.TopicMetricBean;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.LongBitmap;
import org.apache.pulsar.common.util.collections.TripleLongPriorityQueue;

@ThreadSafe
public class BucketDelayedDeliveryTracker extends AbstractDelayedDeliveryTracker {

    private static final Logger LOG = Logger.get(BucketDelayedDeliveryTracker.class);
    protected final Logger log;

    public static final String DELAYED_BUCKET_KEY_PREFIX = CURSOR_INTERNAL_PROPERTY_PREFIX + "delayed.bucket";

    static final CompletableFuture<Long> NULL_LONG_PROMISE = CompletableFuture.completedFuture(null);

    static final int AsyncOperationTimeoutSeconds = 60;

    private static final int MAX_MERGE_NUM = 4;

    private final long minIndexCountPerBucket;

    private final long timeStepPerBucketSnapshotSegmentInMillis;

    private final int maxIndexesPerBucketSnapshotSegment;

    private final int maxNumBuckets;

    @Getter
    @VisibleForTesting
    private final BucketContext ctx;

    @Getter
    @VisibleForTesting
    private final MutableBucket lastMutableBucket;

    @Getter
    @VisibleForTesting
    private final TripleLongPriorityQueue sharedBucketPriorityQueue;

    @Getter
    @VisibleForTesting
    private final RangeMap<Long, ImmutableBucket> immutableBuckets;

    @Getter
    @VisibleForTesting
    private final BucketDelayedMessageIndex index = new BucketDelayedMessageIndex();

    @Getter
    @VisibleForTesting
    private final AtomicLong bucketsCount = new AtomicLong(0);

    @Getter
    @VisibleForTesting
    private final AtomicLong totalSnapshotLengthBytes = new AtomicLong(0);

    private final BucketDelayedMessageIndexStats stats;

    // Segment loads started by loadDueSegments that have not settled yet. A new batch of loads
    // starts only once this set is empty (done futures are pruned); delivery itself is gated by
    // the position barrier in getScheduledMessages, not by the batch. Mutated under the tracker
    // lock.
    private final Set<CompletableFuture<Void>> pendingLoads = new HashSet<>();

    // Drained buckets whose snapshot delete is in flight; guards against stacking concurrent
    // deletes for the same bucket across dispatch rounds. Entries remove themselves on completion.
    private final Set<ImmutableBucket> pendingDrainedDeletes = ConcurrentHashMap.newKeySet();

    // Drained buckets whose snapshot delete failed and must be retried by a later dispatch round
    // (the round picks them up after the delivery loop). Empty while the deletes succeed, so the
    // loadDueSegments fast path is not affected. Mutated under the tracker lock.
    private final Set<ImmutableBucket> drainedDeleteRetries = new HashSet<>();

    private final Set<CompletableFuture<Void>> pendingDeletes = ConcurrentHashMap.newKeySet();

    // Ledger ids popped by the current dispatch round, for drained cleanup and the consumption
    // chain. Both containers are reused and cleared under the tracker lock, so the round neither
    // allocates a set nor creates an iterator; the list holds each ledger once, in pop order.
    private final LongArrayList poppedLedgers = new LongArrayList();
    private final LongOpenHashSet poppedLedgerSet = new LongOpenHashSet();

    // Number of clear() calls currently resetting the tracker. Dispatch rounds must not start new
    // segment loads while any reset is in progress: their completion would publish indexes into a
    // shared queue that a clear() has already emptied. A counter, not a flag, so overlapping clear()
    // calls cannot leave a window where the second reset looks like it is not running. Mutated under
    // the tracker lock.
    private int clearInProgress;
    private boolean closed;
    private final Map<ImmutableBucket, Runnable> rebuildCancellations = new HashMap<>();

    // Buckets no longer in immutableBuckets whose snapshot is still stored: a failed delete, or the source
    // buckets of a failed merge. clear() deletes them.
    private final Set<ImmutableBucket> uncleanedBuckets = new HashSet<>();

    private volatile CompletableFuture<Void> trimFuture;

    @VisibleForTesting
    CompletableFuture<Void> getTrimFuture() {
        return trimFuture;
    }

    /**
     * Returns true while a segment load started by a dispatch round is still in flight. Test-only:
     * a tight loop of dispatch rounds can starve the completion callback, so tests wait for the
     * read to settle instead of measuring scheduler speed.
     */
    @VisibleForTesting
    synchronized boolean hasInFlightSegmentLoad() {
        for (CompletableFuture<Void> load : pendingLoads) {
            if (!load.isDone()) {
                return true;
            }
        }
        return false;
    }

    public BucketDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher,
                                        Timer timer, long tickTimeMillis,
                                        boolean isDelayedDeliveryDeliverAtTimeStrict,
                                        BucketSnapshotStorage bucketSnapshotStorage,
                                        long minIndexCountPerBucket, long timeStepPerBucketSnapshotSegmentInMillis,
                                        int maxIndexesPerBucketSnapshotSegment, int maxNumBuckets)
            throws RecoverDelayedDeliveryTrackerException {
        this(new DispatcherDelayedDeliveryContext(dispatcher), timer, tickTimeMillis, Clock.systemUTC(),
                isDelayedDeliveryDeliverAtTimeStrict, bucketSnapshotStorage, minIndexCountPerBucket,
                timeStepPerBucketSnapshotSegmentInMillis, maxIndexesPerBucketSnapshotSegment, maxNumBuckets);
    }

    public BucketDelayedDeliveryTracker(AbstractPersistentDispatcherMultipleConsumers dispatcher,
                                        Timer timer, long tickTimeMillis, Clock clock,
                                        boolean isDelayedDeliveryDeliverAtTimeStrict,
                                        BucketSnapshotStorage bucketSnapshotStorage,
                                        long minIndexCountPerBucket, long timeStepPerBucketSnapshotSegmentInMillis,
                                        int maxIndexesPerBucketSnapshotSegment, int maxNumBuckets)
            throws RecoverDelayedDeliveryTrackerException {
        this(new DispatcherDelayedDeliveryContext(dispatcher), timer, tickTimeMillis, clock,
                isDelayedDeliveryDeliverAtTimeStrict, bucketSnapshotStorage, minIndexCountPerBucket,
                timeStepPerBucketSnapshotSegmentInMillis, maxIndexesPerBucketSnapshotSegment, maxNumBuckets);
    }

    @VisibleForTesting
    public BucketDelayedDeliveryTracker(DelayedDeliveryContext context,
                                        Timer timer, long tickTimeMillis, Clock clock,
                                        boolean isDelayedDeliveryDeliverAtTimeStrict,
                                        BucketSnapshotStorage bucketSnapshotStorage,
                                        long minIndexCountPerBucket, long timeStepPerBucketSnapshotSegmentInMillis,
                                        int maxIndexesPerBucketSnapshotSegment, int maxNumBuckets)
            throws RecoverDelayedDeliveryTrackerException {
        this(context, timer, tickTimeMillis, clock, isDelayedDeliveryDeliverAtTimeStrict, bucketSnapshotStorage,
                minIndexCountPerBucket, timeStepPerBucketSnapshotSegmentInMillis, maxIndexesPerBucketSnapshotSegment,
                maxNumBuckets, true);
    }

    public BucketDelayedDeliveryTracker(DelayedDeliveryContext context,
                                        Timer timer, long tickTimeMillis, Clock clock,
                                        boolean isDelayedDeliveryDeliverAtTimeStrict,
                                        BucketSnapshotStorage bucketSnapshotStorage,
                                        long minIndexCountPerBucket, long timeStepPerBucketSnapshotSegmentInMillis,
                                        int maxIndexesPerBucketSnapshotSegment, int maxNumBuckets,
                                        boolean recoverBucketSnapshot)
            throws RecoverDelayedDeliveryTrackerException {
        super(context, timer, tickTimeMillis, clock, isDelayedDeliveryDeliverAtTimeStrict);
        this.log = LOG.with().ctx(super.log).build();
        this.minIndexCountPerBucket = minIndexCountPerBucket;
        this.timeStepPerBucketSnapshotSegmentInMillis = timeStepPerBucketSnapshotSegmentInMillis;
        this.maxIndexesPerBucketSnapshotSegment = maxIndexesPerBucketSnapshotSegment;
        this.maxNumBuckets = maxNumBuckets;
        this.sharedBucketPriorityQueue = new TripleLongPriorityQueue();
        this.immutableBuckets = TreeRangeMap.create();
        this.ctx = new BucketContext(context.getName(), context.getCursor(), FutureUtil.Sequencer.create(),
                bucketSnapshotStorage);
        this.lastMutableBucket = new MutableBucket(ctx);
        this.stats = new BucketDelayedMessageIndexStats();

        if (recoverBucketSnapshot) {
            recoverBucketSnapshot();
        }
    }

    /**
     * Recover the bucket snapshots without blocking the caller. On failure the tracker is closed.
     */
    public CompletableFuture<BucketDelayedDeliveryTracker> recoverBucketSnapshotAsync(
            ScheduledExecutorService timeoutExecutor) {
        return recoverBucketSnapshotAsync(timeoutExecutor, new CompletableFuture<>());
    }

    public CompletableFuture<BucketDelayedDeliveryTracker> recoverBucketSnapshotAsync(
            ScheduledExecutorService timeoutExecutor, CompletableFuture<Void> skipRecovery) {
        try {
            CompletableFuture<Long> recoverFuture = recoverBucketSnapshot0(skipRecovery);
            FutureUtil.addTimeoutHandling(recoverFuture, Duration.ofSeconds(AsyncOperationTimeoutSeconds * 5L),
                    timeoutExecutor, () -> FutureUtil.createTimeoutException(
                            "Timeout", getClass(), "recoverBucketSnapshotAsync(...)"));
            return recoverFuture.thenApply(__ -> this).whenComplete((__, ex) -> {
                if (ex != null) {
                    log.warn()
                            .attr("timeoutSeconds", AsyncOperationTimeoutSeconds * 5)
                            .exception(FutureUtil.unwrapCompletionException(ex))
                            .log("Failed to recover delayed message index bucket snapshot asynchronously, "
                                    + "closing tracker");
                    closeAsync();
                }
            });
        } catch (Throwable t) {
            log.warn()
                    .exception(t)
                    .log("Failed to start delayed message index bucket snapshot recovery asynchronously, "
                            + "closing tracker");
            closeAsync();
            return FutureUtil.failedFuture(t);
        }
    }

    public void recoverBucketSnapshot() throws RecoverDelayedDeliveryTrackerException {
        try {
            recoverBucketSnapshot0().get(AsyncOperationTimeoutSeconds * 5, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            log.error()
                    .exception(e)
                    .log("Failed to recover delayed message index bucket snapshot.");
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            close();
            throw new RecoverDelayedDeliveryTrackerException(e);
        }
    }

    private CompletableFuture<Long> recoverBucketSnapshot0() {
        return recoverBucketSnapshot0(new CompletableFuture<>());
    }

    private synchronized CompletableFuture<Long> recoverBucketSnapshot0(CompletableFuture<Void> skipRecovery) {
        ManagedCursor cursor = ctx.cursor();
        Map<String, String> cursorProperties = cursor.getCursorProperties();
        if (MapUtils.isEmpty(cursorProperties)) {
            log.info("Recover delayed message index bucket snapshot finish, don't find bucket snapshot");
            return CompletableFuture.completedFuture(0L);
        }
        Map<Range<Long>, ImmutableBucket> toBeDeletedBucketMap = new HashMap<>();
        List<ImmutableBucket> recoveryBuckets = new ArrayList<>();
        cursorProperties.keySet().forEach(key -> {
            if (key.startsWith(DELAYED_BUCKET_KEY_PREFIX)) {
                String[] keys = key.split(DELIMITER);
                checkArgument(keys.length == 3);
                ImmutableBucket immutableBucket =
                        new ImmutableBucket(ctx, Long.parseLong(keys[1]), Long.parseLong(keys[2]));
                recoveryBuckets.add(immutableBucket);
                putAndCleanOverlapRange(Range.closed(immutableBucket.getStartLedgerId(),
                        immutableBucket.getEndLedgerId()), immutableBucket, toBeDeletedBucketMap);
            }
        });

        Map<Range<Long>, ImmutableBucket> immutableBucketMap = immutableBuckets.asMapOfRanges();
        if (immutableBucketMap.isEmpty()) {
            log.info("Recover delayed message index bucket snapshot finish, don't find bucket snapshot");
            return CompletableFuture.completedFuture(0L);
        }

        if (skipRecovery.isDone()) {
            return CompletableFuture.completedFuture(prepareRecoveryBucketsForClear(recoveryBuckets));
        }

        Map<Range<Long>, CompletableFuture<Boolean>>
                futures = new HashMap<>(immutableBucketMap.size());
        for (Map.Entry<Range<Long>, ImmutableBucket> entry : immutableBucketMap.entrySet()) {
            Range<Long> key = entry.getKey();
            futures.put(key, handleRecoverBucketSnapshotEntry(entry.getValue()));
        }

        // Only one continuation can publish recovered state. Completing the skip signal also prevents
        // reads that finish later from restoring indexes or deleting a replacement snapshot's property.
        return FutureUtil.waitForAll(futures.values()).applyToEither(skipRecovery, result -> result).thenApply(__ -> {
            synchronized (this) {
                if (skipRecovery.isDone()) {
                    return prepareRecoveryBucketsForClear(recoveryBuckets);
                }
                for (Map.Entry<Range<Long>, CompletableFuture<Boolean>> entry : futures.entrySet()) {
                    // the future is completed since waitForAll completed normally
                    boolean hasFutureSegments = entry.getValue().getNow(false);
                    if (!hasFutureSegments) {
                        // Every segment is already due: the messages are delivered by the normal read
                        // path, so the snapshot is obsolete. This also covers the not-exist case.
                        toBeDeletedBucketMap.put(entry.getKey(), immutableBucketMap.get(entry.getKey()));
                    }
                }

                for (Map.Entry<Range<Long>, ImmutableBucket> mapEntry : toBeDeletedBucketMap.entrySet()) {
                    Range<Long> key = mapEntry.getKey();
                    ImmutableBucket immutableBucket = mapEntry.getValue();
                    removeBucket(key);
                    trackDelete(immutableBucket, immutableBucket.asyncDeleteBucketSnapshot(stats));
                }

                long totalLength = 0;
                for (ImmutableBucket bucket : immutableBucketMap.values()) {
                    index.restore(bucket.getDelayedIndexBitMap());
                    totalLength += bucket.getSnapshotLength();
                }
                totalSnapshotLengthBytes.set(totalLength);
                bucketsCount.set(immutableBuckets.asMapOfRanges().size());
                // Recovery sets each bucket's currentSegmentEntryId on the storage executor after
                // the bucket was put, so the cached minimum cannot be trusted from the put alone.
                invalidateMinUnloadedSegmentTimestamp();

                log.info()
                        .attr("buckets", immutableBucketMap.size())
                        .attr("numberDelayedMessages", index.size())
                        .log("Recover delayed message index bucket snapshot finish");

                return index.size();
            }
        });
    }

    private long prepareRecoveryBucketsForClear(List<ImmutableBucket> recoveryBuckets) {
        // Pending reads may still mutate their private buckets. Detach those buckets without clearing
        // their bitmaps, and retain every snapshot (including overlaps) for clear() to delete and retry.
        uncleanedBuckets.addAll(recoveryBuckets);
        immutableBuckets.clear();
        drainedDeleteRetries.clear();
        bucketsCount.set(0);
        totalSnapshotLengthBytes.set(0);
        return 0L;
    }

    /**
     * Handle the BucketNotExistException when recover bucket snapshot entry.
     * A bucket that does not exist completes with {@code false}, so it is added to
     * `toBeDeletedBucketMap` and deleted from `immutableBuckets` in the next step.
     */
    private CompletableFuture<Boolean> handleRecoverBucketSnapshotEntry(ImmutableBucket bucket) {
        CompletableFuture<Boolean> f = new CompletableFuture<>();
        bucket.asyncRecoverBucketSnapshotEntry(this::getCutoffTime)
                .whenComplete((v, e) -> {
                    if (e == null) {
                        f.complete(v);
                    } else {
                        // Dependent stages wrap checked exceptions in CompletionException, so unwrap
                        // before matching the not-exist case.
                        if (FutureUtil.unwrapCompletionException(e) instanceof BucketNotExistException) {
                            // If the bucket does not exist, complete with false: the bucket will be
                            // deleted from `immutableBuckets` in the next step.
                            f.complete(false);
                        } else {
                            f.completeExceptionally(e);
                        }
                    }
                });
        return f;
    }

    private synchronized void putAndCleanOverlapRange(Range<Long> range, ImmutableBucket immutableBucket,
                                                      Map<Range<Long>, ImmutableBucket> toBeDeletedBucketMap) {
        Map<Range<Long>, ImmutableBucket> subRangeMap = immutableBuckets.subRangeMap(range).asMapOfRanges();
        boolean canPut = false;
        if (!subRangeMap.isEmpty()) {
            for (Map.Entry<Range<Long>, ImmutableBucket> rangeEntry : subRangeMap.entrySet()) {
                // Use original key instead of truncated key for encloses check
                ImmutableBucket bucket = rangeEntry.getValue();
                Range<Long> originalKey = Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId());

                if (range.encloses(originalKey)) {
                    toBeDeletedBucketMap.put(originalKey, bucket);
                    canPut = true;
                } else if (originalKey.encloses(range)) {
                    toBeDeletedBucketMap.put(range, immutableBucket);
                }
            }
        } else {
            canPut = true;
        }

        if (canPut) {
            putBucket(range, immutableBucket);
        }
    }

    @Override
    public void run(Timeout timeout) throws Exception {
        synchronized (this) {
            if (timeout == null || timeout.isCancelled()) {
                return;
            }
            lastMutableBucket.moveScheduledMessageToSharedQueue(getCutoffTime(), sharedBucketPriorityQueue);
        }
        super.run(timeout);
    }

    private void afterCreateImmutableBucket(ImmutableBucket immutableBucket, long startTime) {
        if (immutableBucket != null) {
            putBucket(Range.closed(immutableBucket.getStartLedgerId(), immutableBucket.getEndLedgerId()),
                    immutableBucket);

            immutableBucket.getSnapshotCreateFuture().ifPresent(createFuture -> {
                CompletableFuture<Long> future = createFuture.whenComplete((bucketId, ex) -> {
                    if (ex == null) {
                        synchronized (BucketDelayedDeliveryTracker.this) {
                            // Publish the drop of the resident segment list under the tracker lock:
                            // loadDueSegments reads it to serve segments before the create completes.
                            immutableBucket.setSnapshotSegments(null);
                        }
                        immutableBucket.asyncUpdateSnapshotLength()
                                .thenAccept(newLength -> {
                                    synchronized (BucketDelayedDeliveryTracker.this) {
                                        updateBucketSnapshotLength(immutableBucket, newLength);
                                    }
                                });
                        log.info()
                                .attr("bucketKey", immutableBucket.bucketKey())
                                .log("Create bucket snapshot finish, bucketKey");

                        stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.create,
                                System.currentTimeMillis() - startTime);
                        return;
                    }

                    log.error()
                            .attr("bucketKey", immutableBucket.bucketKey())
                            .exception(ex)
                            .log("Failed to create bucket snapshot");
                    stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.create);

                    // Downgrade to memory mode, unless a trim or clear has already claimed the
                    // bucket: the delete owns the cleanup, and re-queuing the indexes would
                    // resurrect entries it is about to remove.
                    synchronized (BucketDelayedDeliveryTracker.this) {
                        if (immutableBucket.isDeleteStarted() || immutableBuckets.asMapOfRanges()
                                .get(Range.closed(immutableBucket.getStartLedgerId(),
                                        immutableBucket.getEndLedgerId())) != immutableBucket) {
                            log.warn()
                                    .attr("bucketKey", immutableBucket.bucketKey())
                                    .log("Skip re-queueing segments after a failed bucket snapshot create: "
                                            + "the bucket was already claimed by a delete or replaced "
                                            + "in the range map");
                            return;
                        }
                        immutableBucket.getSnapshotSegments().ifPresent(snapshotSegments -> {
                            // The segments up to currentSegmentEntryId were already served into the
                            // shared queue and may already be delivered: re-queueing them again
                            // would leave duplicates that no later round cleans up once the index
                            // is empty. Re-queue only the segments that were not served yet.
                            for (SnapshotSegment snapshotSegment : snapshotSegments.subList(
                                    immutableBucket.getCurrentSegmentEntryId(), snapshotSegments.size())) {
                                for (DelayedIndex delayedIndex : snapshotSegment.getIndexesList()) {
                                    sharedBucketPriorityQueue.add(delayedIndex.getTimestamp(),
                                            delayedIndex.getLedgerId(), delayedIndex.getEntryId());
                                }
                            }
                            immutableBucket.setSnapshotSegments(null);
                        });

                        immutableBucket.setCurrentSegmentEntryId(immutableBucket.getLastSegmentEntryId());
                        removeBucket(
                                Range.closed(immutableBucket.getStartLedgerId(), immutableBucket.getEndLedgerId()));

                        // A save that allocated a replacement ledger but never published it (for
                        // example a cursor publication failure) leaves that ledger unreferenced
                        // by the cursor property: keep the bucket in uncleanedBuckets so that
                        // clear() retries the reclaim through resolveBucketIdForDelete().
                        Long unpublishedBucketId = immutableBucket.getBucketId().orElse(null);
                        if (unpublishedBucketId != null && !String.valueOf(unpublishedBucketId).equals(
                                ctx.cursor().getCursorProperties().get(immutableBucket.bucketKey()))) {
                            uncleanedBuckets.add(immutableBucket);
                        }
                    }
                });
                immutableBucket.setSnapshotCreateFuture(future);
            });
        }
    }

    @Override
    public synchronized boolean addMessage(long ledgerId, long entryId, long deliverAt) {
        if (deliverAt < 0 || deliverAt <= getCutoffTime()) {
            removeIndexBit(ledgerId, entryId);
            return false;
        }

        if (containsMessage(ledgerId, entryId)) {
            return true;
        }

        // Replay can fill gaps before recovered buckets. Keep those messages in the shared queue
        // so sealing the mutable bucket cannot overwrite a recovered range.
        boolean afterLastBucket = immutableBuckets.asMapOfRanges().isEmpty()
                || ledgerId > immutableBuckets.span().upperEndpoint();

        // Create bucket snapshot
        if (afterLastBucket && ledgerId > lastMutableBucket.endLedgerId
                && lastMutableBucket.size() >= minIndexCountPerBucket
                && !lastMutableBucket.isEmpty()) {
            long createStartTime = System.currentTimeMillis();
            stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.create);
            ImmutableBucket immutableBucket = lastMutableBucket.sealBucketAndAsyncPersistent(
                    stats, this.timeStepPerBucketSnapshotSegmentInMillis,
                    this.maxIndexesPerBucketSnapshotSegment);
            afterCreateImmutableBucket(immutableBucket, createStartTime);
            lastMutableBucket.resetLastMutableBucketRange();

            if (maxNumBuckets > 0 && bucketsCount.get() > maxNumBuckets
                    && (trimFuture == null || trimFuture.isDone())) {
                trimFuture = asyncTrimImmutableBuckets()
                        .thenCompose(ignore -> asyncMergeBucketSnapshot())
                        .whenComplete((ignore, t) -> {
                            if (t != null) {
                                log.warn().exception(t).log("Failed to trim or merge bucket snapshots");
                            }
                        });
            }
        }

        if (ledgerId >= lastMutableBucket.endLedgerId && afterLastBucket) {
            lastMutableBucket.addMessage(ledgerId, entryId, deliverAt);
        } else {
            // Message index belongs to previous bucket range or the current mutable bucket range,
            // enter sharedBucketPriorityQueue directly
            sharedBucketPriorityQueue.add(deliverAt, ledgerId, entryId);
        }
        index.track(ledgerId, entryId);
            log.debug()
                    .attr("ledgerId", ledgerId)
                    .attr("entryId", entryId)
                    .attr("deliveryInMs", deliverAt - clock.millis())
                    .log("Add message");
                updateTimer();

        return true;
    }

    @VisibleForTesting
    synchronized List<ImmutableBucket> selectMergedBuckets(final List<ImmutableBucket> values, int mergeNum) {
        if (values.size() < 2 || mergeNum < 2) {
            return Collections.emptyList();
        }
        int actualMergeNum = Math.min(mergeNum, values.size());
        long minNumberMessages = Long.MAX_VALUE;
        long minScheduleTimestamp = Long.MAX_VALUE;
        int minIndex = -1;
        for (int i = 0; i + (actualMergeNum - 1) < values.size(); i++) {
            List<ImmutableBucket> immutableBuckets = values.subList(i, i + actualMergeNum);
            if (immutableBuckets.stream().allMatch(bucket -> {
                // We should skip the bucket which last segment already been load to memory,
                // avoid record replicated index.
                return bucket.getLastSegmentEntryId() > bucket.mergeEligibilityLoadedSegments()
                        && !bucket.merging
                        && !bucket.isMergeFailed();
            })) {
                long numberMessages = immutableBuckets.stream()
                        .mapToLong(bucket -> bucket.getNumberBucketDelayedMessages())
                        .sum();
                if (numberMessages <= minNumberMessages) {
                    minNumberMessages = numberMessages;
                    // Snapshot segment IDs start at 1 while the timestamp list is zero-based.
                    // The next unloaded segment is currentSegmentEntryId + 1, at list index
                    // currentSegmentEntryId.
                    long scheduleTimestamp = immutableBuckets.stream()
                            .mapToLong(bucket -> bucket.getFirstScheduleTimestamps()
                                       .get(bucket.getCurrentSegmentEntryId()))
                            .min().getAsLong();
                    if (scheduleTimestamp < minScheduleTimestamp) {
                        minScheduleTimestamp = scheduleTimestamp;
                        minIndex = i;
                    }
                }
            }
        }

        if (minIndex >= 0) {
            return values.subList(minIndex, minIndex + actualMergeNum);
        } else if (actualMergeNum > 2) {
            return selectMergedBuckets(values, actualMergeNum - 1);
        } else {
            return Collections.emptyList();
        }
    }

    private synchronized CompletableFuture<Void> asyncMergeBucketSnapshot() {
        if (maxNumBuckets <= 0 || bucketsCount.get() <= maxNumBuckets) {
            return CompletableFuture.completedFuture(null);
        }
        List<ImmutableBucket> immutableBucketList = immutableBuckets.asMapOfRanges().values().stream().toList();
        List<ImmutableBucket> toBeMergeImmutableBuckets = selectMergedBuckets(immutableBucketList, MAX_MERGE_NUM);

        if (toBeMergeImmutableBuckets.isEmpty()) {
            log.warn("Can't find able merged buckets");
            return CompletableFuture.completedFuture(null);
        }

        final String bucketsStr = toBeMergeImmutableBuckets.stream().map(ImmutableBucket::bucketKey).collect(
                Collectors.joining(",")).replaceAll(DELAYED_BUCKET_KEY_PREFIX + "_", "");
        log.info()
                .attr("bucketKeys", bucketsStr)
                .log("Merging bucket snapshot, bucketKeys");
        for (ImmutableBucket immutableBucket : toBeMergeImmutableBuckets) {
            immutableBucket.merging = true;
        }

        AtomicBoolean mergeAborted = new AtomicBoolean();
        long mergeStartTime = System.currentTimeMillis();
        stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.merge);
        return asyncMergeBucketSnapshot(toBeMergeImmutableBuckets, mergeAborted).whenComplete((__, ex) -> {
            synchronized (this) {
                for (ImmutableBucket immutableBucket : toBeMergeImmutableBuckets) {
                    immutableBucket.merging = false;
                }
            }
            if (ex != null) {
                log.error()
                        .attr("bucketKeys", bucketsStr)
                        .exception(ex)
                        .log("Failed to merge bucket snapshot, bucketKeys");

                stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.merge);
            } else if (mergeAborted.get()) {
                log.debug()
                        .attr("bucketKeys", bucketsStr)
                        .log("Merge bucket snapshot aborted, the covered ranges changed");
            } else {
                log.info()
                        .attr("bucketKeys", bucketsStr)
                        .attr("bucketNum", bucketsCount.get())
                        .log("Merge bucket snapshot finish");

                stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.merge,
                        System.currentTimeMillis() - mergeStartTime);
            }
        });
    }

    private synchronized CompletableFuture<Void> asyncMergeBucketSnapshot(List<ImmutableBucket> buckets,
                                                                          AtomicBoolean mergeAborted) {
        List<CompletableFuture<Long>> createFutures =
                buckets.stream().map(bucket -> bucket.getSnapshotCreateFuture().orElse(NULL_LONG_PROMISE))
                        .toList();

        return FutureUtil.waitForAll(createFutures).thenCompose(__ -> {
            List<CompletableFuture<List<SnapshotSegment>>> getAllSnapshotFutures =
                    buckets.stream().map(bucket -> bucket.getAllSnapshotSegments()
                            .whenComplete((segments, ex) -> handleMergeSegmentLoadFailure(bucket, ex))).toList();

            return FutureUtil.waitForAll(getAllSnapshotFutures)
                    .thenApply(ignore -> {
                        return CombinedSegmentDelayedIndexQueue.wrap(
                                getAllSnapshotFutures.stream().map(CompletableFuture::join).toList());
                    })
                    .thenCompose(combinedDelayedIndexQueue -> {
                        synchronized (BucketDelayedDeliveryTracker.this) {
                            // Revalidate under the lock: a bucket sealed into a ledger gap
                            // between the selected inputs and this install would be silently
                            // displaced by the enclosing range — its indexes would be in neither
                            // the merged snapshot nor any source.
                            long mergedStartLedgerId = buckets.get(0).getStartLedgerId();
                            long mergedEndLedgerId = buckets.get(buckets.size() - 1).getEndLedgerId();
                            Collection<ImmutableBucket> covered = immutableBuckets
                                    .subRangeMap(Range.closed(mergedStartLedgerId, mergedEndLedgerId))
                                    .asMapOfRanges().values();
                            if (covered.size() != buckets.size() || !covered.containsAll(buckets)) {
                                mergeAborted.set(true);
                                return CompletableFuture.completedFuture(null);
                            }
                            long createStartTime = System.currentTimeMillis();
                            stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.create);
                            ImmutableBucket mergedBucket = lastMutableBucket.createImmutableBucketAndAsyncPersistent(
                                    stats, timeStepPerBucketSnapshotSegmentInMillis,
                                    maxIndexesPerBucketSnapshotSegment, combinedDelayedIndexQueue,
                                    buckets.get(0).getStartLedgerId(),
                                    buckets.get(buckets.size() - 1).getEndLedgerId());

                            // Merge bit map to new bucket
                            Long2ObjectMap<LongBitmap> delayedIndexBitMap =
                                    new Long2ObjectOpenHashMap<>(buckets.get(0).getDelayedIndexBitMap());
                            for (int i = 1; i < buckets.size(); i++) {
                                buckets.get(i).getDelayedIndexBitMap().forEach((ledgerId, bitMapB) -> {
                                    delayedIndexBitMap.compute(ledgerId, (k, bitMap) -> {
                                        if (bitMap == null) {
                                            return bitMapB;
                                        }

                                        bitMap.or(bitMapB);
                                        return bitMap;
                                    });
                                });
                            }

                            mergedBucket.setDelayedIndexBitMap(delayedIndexBitMap);

                            afterCreateImmutableBucket(mergedBucket, createStartTime);

                            for (ImmutableBucket bucket : buckets) {
                                removeBucket(Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId()));
                            }

                            // A failed merged-bucket creation completes exceptionally: keep
                            // the source snapshots so their delayed indexes stay recoverable, and let
                            // clear() delete them.
                            return mergedBucket.getSnapshotCreateFuture()
                                    .orElse(NULL_LONG_PROMISE)
                                    .handle((mergedBucketId, ex) -> ex != null)
                                    .thenCompose(createFailed -> createFailed
                                            ? keepUncleaned(buckets)
                                            : FutureUtil.waitForAll(
                                            buckets.stream()
                                                    .map(bucket -> trackDelete(bucket,
                                                            bucket.asyncDeleteBucketSnapshot(stats)))
                                                    .toList()));
                        }
                    });
        });
    }

    private void handleMergeSegmentLoadFailure(ImmutableBucket bucket, Throwable ex) {
        if (ex == null) {
            return;
        }
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (!(cause instanceof BucketSnapshotPersistenceException)
                && !(cause instanceof BucketNotExistException)) {
            return;
        }
        synchronized (this) {
            bucket.setMergeFailed(true);
        }
        log.warn()
                .attr("bucketKey", bucket.bucketKey())
                .exception(cause)
                .log("Exclude bucket from future merges because its snapshot segments cannot be loaded");
    }

    @Override
    public synchronized boolean hasMessageAvailable() {
        long cutoffTime = getCutoffTime();

        boolean hasMessageAvailable = getNumberOfDelayedMessages() > 0 && nextDeliveryTime() <= cutoffTime;
        if (!hasMessageAvailable) {
            updateTimer();
        }
        return hasMessageAvailable;
    }

    @Override
    protected synchronized long nextDeliveryTime() {
        long timestamp = Long.MAX_VALUE;
        if (!lastMutableBucket.isEmpty()) {
            timestamp = lastMutableBucket.nextDeliveryTime();
        }
        if (!sharedBucketPriorityQueue.isEmpty()) {
            timestamp = Math.min(timestamp, sharedBucketPriorityQueue.peekN1());
        }
        // Segments that are not loaded yet keep only their earliest delivery timestamp in memory;
        // it must take part in the timer target, otherwise the load would never be triggered.
        // The minimum is cached: addMessage calls this via updateTimer on the hot write path, and
        // scanning every bucket does not scale to thousands of sealed buckets. All invalidation
        // points (bucket added/removed, segment loaded) run under this same lock. Read the cache
        // here rather than through the wrapper: the bucket scan must stay out of this hot method
        // so that it inlines into nextDeliveryTime under the tracker lock.
        long minUnloaded = cachedMinUnloadedSegmentTimestamp;
        if (minUnloaded == MIN_UNLOADED_DIRTY) {
            recomputeSegmentHeadState();
            minUnloaded = cachedMinUnloadedSegmentTimestamp;
        }
        if (minUnloaded >= 0) {
            timestamp = Math.min(timestamp, minUnloaded);
        }
        // numberDelayedMessages can be > 0 while no source holds a timestamp (e.g. remaining
        // messages live in segments of a bucket whose creation is still in flight). Returning
        // Long.MAX_VALUE signals "no imminent delivery" without throwing on the empty queues.
        return timestamp;
    }

    /** Sentinel for {@link #cachedMinUnloadedSegmentTimestamp}: the cache must be recomputed. */
    private static final long MIN_UNLOADED_DIRTY = Long.MIN_VALUE;

    /** Sentinel for the minimum itself: every segment of every bucket is loaded. */
    private static final long MIN_UNLOADED_NONE = -1;

    private long cachedMinUnloadedSegmentTimestamp = MIN_UNLOADED_DIRTY;

    private long minUnloadedSegmentTimestamp() {
        if (cachedMinUnloadedSegmentTimestamp == MIN_UNLOADED_DIRTY) {
            recomputeSegmentHeadState();
        }
        return cachedMinUnloadedSegmentTimestamp;
    }

    private void invalidateMinUnloadedSegmentTimestamp() {
        cachedMinUnloadedSegmentTimestamp = MIN_UNLOADED_DIRTY;
    }

    // Position boundary for delivery: the earliest position that may still be undelivered. A
    // position strictly below this (timestamp, ledgerId, entryId) tuple can be popped without
    // overtaking an unloaded segment, even when several buckets share one deliverAt. The old
    // segment-last-index map gave the same guarantee by stopping the whole round at the boundary.
    private static final long NO_BARRIER = Long.MAX_VALUE;
    private long cachedBarrierTimestamp = NO_BARRIER;
    private long cachedBarrierLedgerId = NO_BARRIER;
    private long cachedBarrierEntryId = NO_BARRIER;

    /** Ensures the cached boundary is current and returns its timestamp. */
    private long barrierTimestamp() {
        if (cachedMinUnloadedSegmentTimestamp == MIN_UNLOADED_DIRTY) {
            recomputeSegmentHeadState();
        }
        return cachedBarrierTimestamp;
    }

    /**
     * Cold path: rescans every bucket once and refreshes the minimum timestamp and boundary.
     *
     * <p>Relies on segments being consecutive slices of the (timestamp, ledgerId, entryId) order:
     * {@link MutableBucket} splits the queue in pop order, so a loaded segment's last position is a
     * strict lower bound for every position of the next segment. Merge, recovery and
     * delayed-index-recovery must preserve that order.
     */
    private void recomputeSegmentHeadState() {
        long min = MIN_UNLOADED_NONE;
        long bTs = NO_BARRIER;
        long bLedger = NO_BARRIER;
        long bEntry = NO_BARRIER;
        for (ImmutableBucket bucket : immutableBuckets.asMapOfRanges().values()) {
            long nextUnloadedSegmentTimestamp = bucket.getNextUnloadedSegmentTimestamp();
            if (nextUnloadedSegmentTimestamp >= 0
                    && (min < 0 || nextUnloadedSegmentTimestamp < min)) {
                min = nextUnloadedSegmentTimestamp;
            }
            if (nextUnloadedSegmentTimestamp < 0) {
                // Everything is loaded: no unloaded segment can overtake this bucket's positions.
                continue;
            }
            long cTs;
            long cLedger;
            long cEntry;
            if (bucket.hasLoadedSegmentLastIndex()) {
                // Positions up to the loaded segment's last index are deliverable; the next one
                // waits for the next segment.
                cTs = bucket.getLoadedSegmentLastTimestamp();
                cLedger = bucket.getLoadedSegmentLastLedgerId();
                cEntry = bucket.getLoadedSegmentLastEntryId() == Long.MAX_VALUE
                        ? Long.MAX_VALUE : bucket.getLoadedSegmentLastEntryId() + 1;
            } else {
                // No resident segment: the first possible position is at the next segment's
                // earliest timestamp, in the bucket's ledger range.
                cTs = nextUnloadedSegmentTimestamp;
                cLedger = bucket.getStartLedgerId();
                cEntry = 0;
            }
            if (comparePosition(cTs, cLedger, cEntry, bTs, bLedger, bEntry) < 0) {
                bTs = cTs;
                bLedger = cLedger;
                bEntry = cEntry;
            }
        }
        cachedMinUnloadedSegmentTimestamp = min;
        cachedBarrierTimestamp = bTs;
        cachedBarrierLedgerId = bLedger;
        cachedBarrierEntryId = bEntry;
    }

    private static int comparePosition(long ts1, long ledger1, long entry1,
                                       long ts2, long ledger2, long entry2) {
        int compare = Long.compare(ts1, ts2);
        if (compare != 0) {
            return compare;
        }
        compare = Long.compare(ledger1, ledger2);
        return compare != 0 ? compare : Long.compare(entry1, entry2);
    }

    @Override
    public long getNumberOfDelayedMessages() {
        return index.size();
    }

    @Override
    public long getBufferMemoryUsage() {
        return this.lastMutableBucket.getBufferMemoryUsage() + sharedBucketPriorityQueue.bytesCapacity();
    }

    @Override
    public synchronized NavigableSet<Position> getScheduledMessages(int maxMessages) {
        long cutoffTime = getCutoffTime();
        Long firstLiveLedgerId = firstActiveLedgerId();

        lastMutableBucket.moveScheduledMessageToSharedQueue(cutoffTime, sharedBucketPriorityQueue);

        // Start another batch of segment loads only when the previous one settled: a bucket whose
        // load is still in flight must not load the same segment again while that read is in flight.
        if (checkPendingLoadDone()) {
            loadDueSegments(cutoffTime);
        }

        // Positions strictly below the earliest position that may still be undelivered can be
        // popped safely (progressive catch-up). The boundary is a position, not just a timestamp,
        // so a shared deliverAt block is delivered bucket by bucket instead of loading the whole
        // block before the first message goes out.
        long barrierTimestamp = barrierTimestamp();
        long barrierLedgerId = cachedBarrierLedgerId;
        long barrierEntryId = cachedBarrierEntryId;

        NavigableSet<Position> positions = new TreeSet<>();
        int n = maxMessages;
        poppedLedgers.clear();
        poppedLedgerSet.clear();

        while (n > 0 && !sharedBucketPriorityQueue.isEmpty()) {
            long timestamp = sharedBucketPriorityQueue.peekN1();
            if (timestamp > cutoffTime) {
                break;
            }
            long ledgerId = sharedBucketPriorityQueue.peekN2();
            long entryId = sharedBucketPriorityQueue.peekN3();
            if (comparePosition(timestamp, ledgerId, entryId,
                    barrierTimestamp, barrierLedgerId, barrierEntryId) >= 0) {
                break;
            }

            boolean orphaned = firstLiveLedgerId != null && ledgerId < firstLiveLedgerId;

            sharedBucketPriorityQueue.pop();
            if (poppedLedgerSet.add(ledgerId)) {
                poppedLedgers.add(ledgerId);
            }

            if (orphaned) {
                removeIndexBit(ledgerId, entryId);
                continue;
            }

            // Dedup: queue may carry the same position twice (resident load + failed-create requeue,
            // or seal + merge); only the first delivery of each position decrements the counter via
            // removeIndexBit.
            if (removeIndexBit(ledgerId, entryId)) {
                positions.add(PositionFactory.create(ledgerId, entryId));
                --n;
            }
        }

        loadConsumedBucketsNextSegment(cutoffTime);
        maybeDeleteDrainedBuckets();

        updateTimer();
        // An empty round can be the only round that could have advanced the boundary: the
        // dispatcher stops when it receives no positions, updateTimer() cancels a due timer
        // without re-arming it, and no load is in flight to re-trigger the read loop. Schedule an
        // immediate round so the bucket that now owns the boundary gets loaded.
        if (positions.isEmpty() && maxMessages > 0 && clearInProgress == 0 && checkPendingLoadDone()) {
            long minUnloaded = minUnloadedSegmentTimestamp();
            if (minUnloaded >= 0 && minUnloaded <= cutoffTime) {
                rescheduleTimer(0);
            }
        }

        return positions;
    }

    /**
     * Deletes the snapshots of buckets that this round's deliveries (or orphan skips) may have
     * drained, plus the deletes a previous round failed. A bucket whose last tracked position was
     * popped has no later round that would detect it — the timer stops once nothing is due — so
     * the check runs after the delivery loop rather than in the load scan.
     */
    private void maybeDeleteDrainedBuckets() {
        if (!drainedDeleteRetries.isEmpty()) {
            // Only populated after a failed delete; copy because a synchronous retry removes itself.
            for (ImmutableBucket bucket : new ArrayList<>(drainedDeleteRetries)) {
                maybeDeleteDrainedBucket(bucket);
            }
        }
        for (int i = 0; i < poppedLedgers.size(); i++) {
            ImmutableBucket bucket = immutableBuckets.get(poppedLedgers.getLong(i));
            // Only a fully loaded bucket can be drained: an unloaded segment may still hold
            // tracked positions.
            if (bucket != null && bucket.getNextUnloadedSegmentTimestamp() < 0) {
                maybeDeleteDrainedBucket(bucket);
            }
        }
    }

    /**
     * Releases the segment boundary of every bucket whose loaded segment this round fully
     * consumed (its last position is no longer tracked), then loads at most the bucket that now
     * owns the earliest undelivered position. This is the consumption back-pressure that bounds a
     * bucket to one resident segment: the next segment is fetched only after delivery drained the
     * current one, and only when its position is the next one to deliver. Other segments load in
     * later rounds when their position reaches the boundary.
     */
    private void loadConsumedBucketsNextSegment(long cutoffTime) {
        if (clearInProgress > 0) {
            return;
        }
        List<ImmutableBucket> consumedBuckets = null;
        for (int i = 0; i < poppedLedgers.size(); i++) {
            long ledgerId = poppedLedgers.getLong(i);
            ImmutableBucket bucket = immutableBuckets.get(ledgerId);
            if (bucket == null || !bucket.hasLoadedSegmentLastIndex()
                    || bucket.getLoadedSegmentLastLedgerId() != ledgerId) {
                continue;
            }
            if (index.contains(ledgerId, bucket.getLoadedSegmentLastEntryId())) {
                // The loaded segment's last position is still queued and undelivered.
                continue;
            }
            bucket.clearLoadedSegmentLastIndex();
            if (consumedBuckets == null) {
                consumedBuckets = new ArrayList<>();
            }
            consumedBuckets.add(bucket);
        }
        if (consumedBuckets == null) {
            return;
        }
        invalidateMinUnloadedSegmentTimestamp();
        long boundaryTimestamp = barrierTimestamp();
        long boundaryLedgerId = cachedBarrierLedgerId;
        long boundaryEntryId = cachedBarrierEntryId;
        for (ImmutableBucket bucket : consumedBuckets) {
            long nextUnloadedSegmentTimestamp = bucket.getNextUnloadedSegmentTimestamp();
            if (nextUnloadedSegmentTimestamp < 0 || nextUnloadedSegmentTimestamp > cutoffTime
                    || bucket.merging) {
                continue;
            }
            if (comparePosition(nextUnloadedSegmentTimestamp, bucket.getStartLedgerId(), 0,
                    boundaryTimestamp, boundaryLedgerId, boundaryEntryId) != 0) {
                // Another bucket owns the earliest undelivered position; this segment waits.
                continue;
            }
            if (!sharedBucketPriorityQueue.isEmpty()) {
                long headTimestamp = sharedBucketPriorityQueue.peekN1();
                long headLedgerId = sharedBucketPriorityQueue.peekN2();
                long headEntryId = sharedBucketPriorityQueue.peekN3();
                if (comparePosition(headTimestamp, headLedgerId, headEntryId,
                        boundaryTimestamp, boundaryLedgerId, boundaryEntryId) < 0) {
                    // Deliverable positions remain below the boundary.
                    continue;
                }
            }
            loadNextSegment(bucket);
            break;
        }
    }

    /**
     * Loads segments for the buckets whose earliest unloaded timestamp is due. Only the bucket
     * that owns the delivery boundary starts a storage read, so the scan starts at most one read
     * per round; the post-delivery consumption chain may start one more. Delivery is gated by the
     * position boundary in {@link #getScheduledMessages}, not by this method, and a segment whose
     * load is in flight only holds back positions at or after its first possible position. Segments of a bucket whose
     * snapshot creation has not completed yet are served from the resident in-memory segment
     * list synchronously — there is no durable copy to read yet, and delivery must not wait for
     * the persistence to finish. All of a bucket's due resident segments are served in this
     * round: serving one per round could strand the rest when a single deliverAt spans several
     * segments and the round delivers nothing and starts no load.
     */
    private void loadDueSegments(long cutoffTime) {
        // clear() captured the in-flight loads and is about to empty the shared queue; starting
        // another load now would make its completion publish entries after the reset.
        if (clearInProgress > 0) {
            return;
        }
        // Fast path: the cached minimum says no unloaded segment is due — either the earliest one
        // lies in the future or every segment is loaded — so no bucket can need a load and the
        // per-bucket scan is skipped. Drained buckets are detected after the delivery loop, not here.
        long minUnloaded = minUnloadedSegmentTimestamp();
        if (minUnloaded < 0 || minUnloaded > cutoffTime) {
            return;
        }
        List<ImmutableBucket> buckets = new ArrayList<>(immutableBuckets.asMapOfRanges().values());
        if (buckets.isEmpty()) {
            return;
        }
        // The boundary computed before the scan decides which fully unloaded bucket owns the
        // earliest undelivered position. Resident segments served during the scan can invalidate
        // it; a stale (lower) boundary only delays the next load to the following round.
        long boundaryTimestamp = barrierTimestamp();
        long boundaryLedgerId = cachedBarrierLedgerId;
        long boundaryEntryId = cachedBarrierEntryId;
        for (int i = 0; i < buckets.size(); i++) {
            ImmutableBucket bucket = buckets.get(i);
            long nextUnloadedSegmentTimestamp = bucket.getNextUnloadedSegmentTimestamp();
            if (nextUnloadedSegmentTimestamp > cutoffTime || bucket.merging) {
                // Not due yet, or the merged bucket owns the segment chain until the merge settles.
                continue;
            }
            // Resident segments are already in memory and are dropped when the create completes;
            // serving them does not need a storage read. Storage reads are back-pressured: a bucket
            // with a loaded segment loads the next one through consumption chaining, and a fully
            // unloaded bucket loads only when it owns the earliest undelivered position and nothing
            // deliverable remains below it. Starting a load for every due bucket would grow the
            // queue to the whole due backlog while consumers lag.
            if (bucket.getSnapshotSegments().isEmpty()) {
                if (bucket.hasLoadedSegmentLastIndex()) {
                    continue;
                }
                if (comparePosition(nextUnloadedSegmentTimestamp, bucket.getStartLedgerId(), 0,
                        boundaryTimestamp, boundaryLedgerId, boundaryEntryId) != 0) {
                    continue;
                }
                if (!sharedBucketPriorityQueue.isEmpty()) {
                    long headTimestamp = sharedBucketPriorityQueue.peekN1();
                    long headLedgerId = sharedBucketPriorityQueue.peekN2();
                    long headEntryId = sharedBucketPriorityQueue.peekN3();
                    if (comparePosition(headTimestamp, headLedgerId, headEntryId,
                            boundaryTimestamp, boundaryLedgerId, boundaryEntryId) < 0) {
                        // Deliverable positions remain below the boundary; load this segment later.
                        continue;
                    }
                }
            }
            // Serve every due resident segment: they are already in memory, so there is no load
            // to wait for and no round gap. A storage read ends the bucket's turn this round.
            while (bucket.getNextUnloadedSegmentTimestamp() >= 0
                    && bucket.getNextUnloadedSegmentTimestamp() <= cutoffTime && !bucket.merging) {
                if (loadNextSegment(bucket)) {
                    break;
                }
                if (!bucket.getSnapshotSegments().isPresent()) {
                    break;
                }
            }
        }
    }

    /**
     * Makes the next unloaded segment of the bucket deliverable. Resident segments are served
     * synchronously; storage reads are started without waiting, and the completion of the batch
     * re-triggers the dispatch rounds.
     *
     * @return true when a storage read was started for this bucket
     */
    private boolean loadNextSegment(ImmutableBucket bucket) {
        List<SnapshotSegment> residentSegments = bucket.getSnapshotSegments().orElse(null);
        if (residentSegments != null) {
            serveResidentSegment(bucket, residentSegments);
            return false;
        }

        if (!bucket.getSnapshotCreateFuture().orElse(NULL_LONG_PROMISE).isDone()) {
            log.info()
                    .attr("bucketKey", bucket.bucketKey())
                    .log("Skip load to wait for bucket snapshot create finish");
            return false;
        }

        loadSegmentFromStorage(bucket);
        return true;
    }

    /**
     * Serves the next segment from the resident in-memory list while the snapshot creation is
     * still in flight: there is no durable copy to read yet, and delivery must not wait for the
     * persistence to finish.
     */
    private void serveResidentSegment(ImmutableBucket bucket, List<SnapshotSegment> residentSegments) {
        int nextSegmentId = bucket.getCurrentSegmentEntryId() + 1;
        SnapshotSegment segment = residentSegments.get(nextSegmentId - 1);
        bucket.setCurrentSegmentEntryId(nextSegmentId);
        DelayedIndex lastIndex = segment.getIndexeAt(segment.getIndexesCount() - 1);
        bucket.setLoadedSegmentLastIndex(lastIndex.getTimestamp(), lastIndex.getLedgerId(),
                lastIndex.getEntryId());
        invalidateMinUnloadedSegmentTimestamp();
        for (DelayedIndex delayedIndex : segment.getIndexesList()) {
            sharedBucketPriorityQueue.add(delayedIndex.getTimestamp(), delayedIndex.getLedgerId(),
                    delayedIndex.getEntryId());
        }
    }

    /** Fetches the next segment from storage and queues its indexes when the read completes. */
    private void loadSegmentFromStorage(ImmutableBucket bucket) {
        long loadStartTime = System.currentTimeMillis();
        stats.recordTriggerEvent(BucketDelayedMessageIndexStats.Type.load);
        final int segmentEntryId = bucket.getCurrentSegmentEntryId() + 1;
        CompletableFuture<Void> loadFuture = bucket.asyncLoadNextBucketSnapshotEntry()
                .thenAccept(indexList -> {
                    synchronized (BucketDelayedDeliveryTracker.this) {
                        if (CollectionUtils.isEmpty(indexList)) {
                            removeBucket(Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId()));
                            // Don't hold delivery on the delete; clear() waits for it.
                            trackDelete(bucket, bucket.asyncDeleteBucketSnapshot(stats));
                            return;
                        }
                        for (DelayedIndex index : indexList) {
                            sharedBucketPriorityQueue.add(index.getTimestamp(), index.getLedgerId(),
                                    index.getEntryId());
                        }
                        // Advance the pointer only after the positions are queued: getScheduledMessages
                        // uses the loaded-segment boundary as an ordering barrier, and advancing it
                        // outside this lock (or before queueing) would let later timestamps overtake
                        // the segment that this read is still publishing.
                        DelayedIndex lastIndex = indexList.get(indexList.size() - 1);
                        bucket.setLoadedSegmentLastIndex(lastIndex.getTimestamp(), lastIndex.getLedgerId(),
                                lastIndex.getEntryId());
                        bucket.setCurrentSegmentEntryId(segmentEntryId);
                        invalidateMinUnloadedSegmentTimestamp();
                    }
                }).exceptionallyCompose(error -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(error);
                    boolean missingEntry = cause instanceof BucketSnapshotPersistenceException
                            && cause.getCause() instanceof BKException bk
                            && (bk.getCode() == BKException.Code.NoSuchEntryException
                                    || Errors.isNoSuchLedgerExistsException(bk.getCode()));
                    if (cause instanceof BucketNotExistException || missingEntry) {
                        return rebuildBucket(bucket);
                    }
                    return CompletableFuture.failedFuture(error);
                }).whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.error()
                                .attr("bucketKey", bucket.bucketKey())
                                .attr("segmentEntryId", segmentEntryId)
                                .exception(ex)
                                .log("Failed to load bucket snapshot segment");

                        stats.recordFailEvent(BucketDelayedMessageIndexStats.Type.load);
                    } else {
                        log.info()
                                .attr("bucketKey", bucket.bucketKey())
                                .attr("segmentEntryId", segmentEntryId)
                                .log("Load next bucket snapshot segment finish");

                        stats.recordSuccessEvent(BucketDelayedMessageIndexStats.Type.load,
                                System.currentTimeMillis() - loadStartTime);
                    }
                });
        pendingLoads.add(loadFuture);
        // Once the load is done, start the next dispatch round: the loaded messages can already
        // be due, and the timer would only run at its next tick. Not from the callback above, as
        // the round could then run before the load completes, and skip. A failed load is retried
        // at the timer's next tick.
        loadFuture.whenComplete((__, ex) -> {
            synchronized (BucketDelayedDeliveryTracker.this) {
                if (closed || clearInProgress > 0) {
                    return;
                }
            }
            if (ex != null) {
                rescheduleTimer(0);
            } else {
                context.triggerReadMoreEntries();
            }
        });
    }

    // The bitmap covers the entire bucket, including positions already delivered. Recover only
    // outstanding positions, one topic entry at a time, and keep the ordering barrier until all
    // timestamps are known. Retry only the failed read so the completed prefix stays intact.
    private CompletableFuture<Void> rebuildBucket(ImmutableBucket bucket) {
        Range<Long> range = Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId());
        List<DelayedIndex> pending = new ArrayList<>();
        synchronized (this) {
            if (closed || clearInProgress > 0 || !isCurrentBucket(range, bucket)) {
                return CompletableFuture.completedFuture(null);
            }
            bucket.getDelayedIndexBitMap().forEach((ledgerId, bitmap) -> bitmap.forEachLong(entryId -> {
                if (index.contains(ledgerId, entryId)) {
                    pending.add(new DelayedIndex().setLedgerId(ledgerId).setEntryId(entryId));
                }
            }));
        }
        CompletableFuture<Void> reads = CompletableFuture.completedFuture(null);
        for (DelayedIndex position : pending) {
            reads = reads.thenCompose(__ -> {
                CompletableFuture<Void> result = new CompletableFuture<>();
                readWithRetry(bucket, position, result, 1000);
                return result;
            });
        }
        return reads.thenRun(() -> {
            synchronized (this) {
                if (closed || clearInProgress > 0 || !isCurrentBucket(range, bucket)) {
                    return;
                }
                for (DelayedIndex position : pending) {
                    if (!position.hasTimestamp() || context.getCursor().isMessageDeleted(
                            PositionFactory.create(position.getLedgerId(), position.getEntryId()))) {
                        removeIndexBit(position.getLedgerId(), position.getEntryId());
                    } else if (index.contains(position.getLedgerId(), position.getEntryId())) {
                        sharedBucketPriorityQueue.add(position.getTimestamp(), position.getLedgerId(),
                                position.getEntryId());
                    }
                }
                bucket.setCurrentSegmentEntryId(bucket.getLastSegmentEntryId());
                invalidateMinUnloadedSegmentTimestamp();
                maybeDeleteDrainedBucket(bucket);
            }
        });
    }

    // Keep the load pending during backoff so neither a dispatch round nor a timer tick
    // can start another rebuild. Each retry completes the same future, even after many failures.
    private void readWithRetry(ImmutableBucket bucket, DelayedIndex position, CompletableFuture<Void> result,
                               long delayMillis) {
        Position key = PositionFactory.create(position.getLedgerId(), position.getEntryId());
        Range<Long> range = Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId());
        synchronized (this) {
            if (result.isDone()) {
                return;
            }
            rebuildCancellations.remove(bucket);
            Long firstLiveLedger = firstActiveLedgerId();
            if (closed || clearInProgress > 0 || !isCurrentBucket(range, bucket)
                    || (firstLiveLedger != null && key.getLedgerId() < firstLiveLedger)
                    || !index.contains(key.getLedgerId(), key.getEntryId())
                    || context.getCursor().isMessageDeleted(key)) {
                result.complete(null);
                return;
            }
        }
        FutureUtil.supplySafely(() -> readDeliveryTime(position, key)).whenComplete((__, error) -> {
            if (error == null) {
                result.complete(null);
                return;
            }
            synchronized (BucketDelayedDeliveryTracker.this) {
                if (closed || clearInProgress > 0 || !isCurrentBucket(range, bucket)
                        || context.getCursor().isMessageDeleted(key)) {
                    result.complete(null);
                    return;
                }
                log.warn().attr("position", key).attr("retryDelayMillis", delayMillis).exception(error)
                        .log("Failed to recover delayed delivery time");
                try {
                    Timeout retry = timer.newTimeout(ignored -> readWithRetry(bucket, position, result,
                            Math.min(60000, delayMillis * 2)), delayMillis, TimeUnit.MILLISECONDS);
                    rebuildCancellations.put(bucket, () -> {
                        retry.cancel();
                        result.complete(null);
                    });
                } catch (RuntimeException e) {
                    result.completeExceptionally(e);
                }
            }
        });
    }

    private CompletableFuture<Void> readDeliveryTime(DelayedIndex position, Position key) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        context.getCursor().getManagedLedger().asyncReadEntry(key, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    var metadata = Commands.peekMessageMetadata(entry.getDataBuffer(), null, -1);
                    if (metadata == null || !metadata.hasDeliverAtTime()) {
                        throw new IllegalStateException("Missing delivery time at " + key);
                    }
                    position.setTimestamp(metadata.getDeliverAtTime());
                } catch (Exception e) {
                    result.completeExceptionally(e);
                    return;
                } finally {
                    entry.release();
                }
                result.complete(null);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }

    /**
     * Deletes the snapshot of a bucket whose segments are all loaded once no tracked position of
     * the bucket remains: every message it indexed has been delivered (or orphan-skipped), so the
     * snapshot is obsolete. The delete runs through {@link #trackDelete}, so {@link #clear()}
     * waits for it instead of issuing a second one for the same bucket. A failed delete is
     * retried by the next dispatch round.
     */
    private void maybeDeleteDrainedBucket(ImmutableBucket bucket) {
        if (pendingDrainedDeletes.contains(bucket)) {
            return;
        }
        for (long ledgerId : bucket.getDelayedIndexBitMap().keySet()) {
            if (index.containsLedger(ledgerId)) {
                return;
            }
        }
        if (!pendingDrainedDeletes.add(bucket)) {
            return;
        }
        ManagedLedger managedLedger = context.getCursor().getManagedLedger();
        String ledgerName = managedLedger != null ? managedLedger.getName() : null;
        trackDelete(bucket, deleteBucketSnapshot(ledgerName,
                Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId()), bucket))
                .whenComplete((__, ex) -> {
                    synchronized (BucketDelayedDeliveryTracker.this) {
                        drainedDeleteRetries.remove(bucket);
                        pendingDrainedDeletes.remove(bucket);
                        if (ex != null && immutableBuckets.asMapOfRanges()
                                .get(Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId())) == bucket) {
                            // The bucket is still there: the next dispatch round must retry the
                            // delete, and nothing else may schedule that round anymore.
                            drainedDeleteRetries.add(bucket);
                            rescheduleTimer(0);
                        }
                    }
                });
    }

    private synchronized boolean checkPendingLoadDone() {
        if (pendingLoads.isEmpty()) {
            return true;
        }
        pendingLoads.removeIf(CompletableFuture::isDone);
        return pendingLoads.isEmpty();
    }

    private synchronized CompletableFuture<Void> keepUncleaned(List<ImmutableBucket> buckets) {
        uncleanedBuckets.addAll(buckets);
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Track the snapshot delete of a bucket, so that {@link #clear()} waits for it and retries it
     * if it failed.
     */
    private CompletableFuture<Void> trackDelete(ImmutableBucket bucket, CompletableFuture<Void> deleteFuture) {
        // Record the failure in the returned stage itself, so that it is visible to whoever waits on it.
        CompletableFuture<Void> tracked = deleteFuture.whenComplete((__, ex) -> {
            synchronized (BucketDelayedDeliveryTracker.this) {
                // A bucket that is still current in the range map is retried by clear() (which
                // deletes every mapped bucket) or by the drained-bucket retry round; recording it
                // here would leave a stale entry once a later retry succeeds and make clear()
                // delete an already-deleted ledger again.
                if (ex != null && immutableBuckets.asMapOfRanges()
                        .get(Range.closed(bucket.getStartLedgerId(), bucket.getEndLedgerId())) != bucket) {
                    uncleanedBuckets.add(bucket);
                }
            }
        });
        synchronized (this) {
            pendingDeletes.add(tracked);
        }
        tracked.whenComplete((__, ex) -> pendingDeletes.remove(tracked));
        return tracked;
    }

    @Override
    public boolean shouldPauseAllDeliveries() {
        return false;
    }

    private void cancelRebuildRetries() {
        var cancellations = new ArrayList<>(rebuildCancellations.values());
        rebuildCancellations.clear();
        cancellations.forEach(Runnable::run);
    }

    @Override
    public synchronized CompletableFuture<Void> clear() {
        // Dispatch rounds must not start new loads while the reset is in progress: those completions
        // would publish into the queue that is being emptied and would not be awaited here.
        clearInProgress++;
        cancelRebuildRetries();
        // Wait for in-flight trim/merge and pending load/delete work before resetting state.
        CompletableFuture<Void> before = trimFuture != null && !trimFuture.isDone()
                ? trimFuture : CompletableFuture.completedFuture(null);
        trimFuture = before
                .exceptionally(t -> {
                    log.warn().exception(t).log("Trim/merge buckets failed, but still clear");
                    return null;
                })
                .thenCompose(__ -> {
                    List<CompletableFuture<?>> pending = new ArrayList<>();
                    synchronized (BucketDelayedDeliveryTracker.this) {
                        if (!pendingLoads.isEmpty()) {
                            pending.addAll(pendingLoads);
                        }
                        pending.addAll(pendingDeletes);
                    }
                    // A failed delete is retried below, so only wait for the pending work to settle.
                    return FutureUtil.waitForAll(pending)
                            .exceptionally(t -> {
                                log.warn().exception(t)
                                        .log("Pending delayed delivery work failed, but still clear");
                                return null;
                            })
                            .thenCompose(ignore -> {
                                synchronized (BucketDelayedDeliveryTracker.this) {
                                    CompletableFuture<Void> future = cleanImmutableBuckets();
                                    sharedBucketPriorityQueue.clear();
                                    index.clear();
                                    lastMutableBucket.clear();
                                    return future;
                                }
                            });
                })
                .whenComplete((__, t) -> {
                    synchronized (BucketDelayedDeliveryTracker.this) {
                        clearInProgress--;
                    }
                });
        return trimFuture;
    }

    @Override
    public void close() {
        // Block for AutoCloseable / synchronous callers; asynchronous callers should use closeAsync().
        closeAsync().join();
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        List<CompletableFuture<Long>> completableFutures;
        synchronized (this) {
            closed = true;
            cancelRebuildRetries();
            super.close();
            lastMutableBucket.close();
            sharedBucketPriorityQueue.close();
            completableFutures = immutableBuckets.asMapOfRanges().values().stream()
                    .map(bucket -> bucket.getSnapshotCreateFuture().orElse(NULL_LONG_PROMISE)).toList();
        }
        return FutureUtil.waitForAll(completableFutures)
                .exceptionally(e -> {
                    log.warn().exception(e).log("Failed wait to snapshot generate");
                    return null;
                });
    }

    private CompletableFuture<Void> cleanImmutableBuckets() {
        Map<Range<Long>, ImmutableBucket> bucketsToDelete =
                new HashMap<>(immutableBuckets.asMapOfRanges());

        // Take the buckets kept from earlier failures before the deletes below start: a delete that fails
        // right away re-adds its bucket to uncleanedBuckets, and it must not be deleted a second time in
        // this clear().
        List<ImmutableBucket> retries = new ArrayList<>(uncleanedBuckets);
        uncleanedBuckets.clear();

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        bucketsToDelete.forEach((range, bucket) -> {
            removeBucket(range);
            futures.add(trackDelete(bucket, bucket.clear(stats)));
        });

        // Delete the snapshots of buckets that are no longer tracked. A bucket whose delete fails again is
        // kept for the next clear(), and clear() fails so that the caller does not assume the old delayed
        // state is gone.
        for (ImmutableBucket bucket : retries) {
            futures.add(trackDelete(bucket, bucket.asyncDeleteBucketSnapshot(stats)));
        }

        return FutureUtil.waitForAll(futures);
    }

    private boolean removeIndexBit(long ledgerId, long entryId) {
        return index.untrack(ledgerId, entryId);
    }

    public synchronized boolean containsMessage(long ledgerId, long entryId) {
        return index.contains(ledgerId, entryId);
    }

    public Map<String, TopicMetricBean> genTopicMetricMap() {
        stats.recordNumOfBuckets((int) (bucketsCount.get() + 1));
        stats.recordDelayedMessageIndexLoaded(this.sharedBucketPriorityQueue.size() + this.lastMutableBucket.size());
        stats.recordBucketSnapshotSizeBytes(totalSnapshotLengthBytes.get());
        return stats.genTopicMetricMap();
    }

    /**
     * Delete orphaned bucket snapshots whose ledger range lies entirely before the earliest
     * surviving ledger. Buckets are deleted sequentially; the chain stops on first failure
     * to avoid wasted work when storage is unavailable.
     */
    private synchronized CompletableFuture<Void> asyncTrimImmutableBuckets() {
        Long firstLedgerId = firstActiveLedgerId();
        if (null == firstLedgerId) {
            return CompletableFuture.completedFuture(null);
        }
        ManagedLedger ledger = context.getCursor().getManagedLedger();

        Map<Range<Long>, ImmutableBucket> toBeDeletedBuckets = new HashMap<>();
        // subRangeMap returns clipped intersection ranges. Snapshot deletion must use the original
        // bucket range, so only select buckets whose complete range precedes the first live ledger.
        immutableBuckets.asMapOfRanges().forEach((range, bucket) -> {
            if (range.upperEndpoint() < firstLedgerId) {
                toBeDeletedBuckets.put(range, bucket);
            }
        });

        if (toBeDeletedBuckets.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        String ledgerName = ledger.getName();
        CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
        for (Map.Entry<Range<Long>, ImmutableBucket> entry : toBeDeletedBuckets.entrySet()) {
            chain = chain.thenCompose(__ ->
                    deleteBucketSnapshot(ledgerName, entry.getKey(), entry.getValue()));
        }
        return chain;
    }

    private CompletableFuture<Void> deleteBucketSnapshot(String ledgerName,
                                                           Range<Long> range, ImmutableBucket bucket) {
        synchronized (this) {
            if (!isCurrentBucket(range, bucket)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        return bucket.asyncDeleteBucketSnapshot(stats)
                .handle((__, t) -> {
                    if (t != null) {
                        log.warn().attr("LedgerName", ledgerName)
                                .attr("BucketKey", bucket.bucketKey())
                                .log("Failed to delete bucket snapshot");
                        throw new CompletionException(t);
                    }
                    synchronized (this) {
                        if (!isCurrentBucket(range, bucket)) {
                            return null;
                        }
                        removeBucket(range);
                        bucket.getDelayedIndexBitMap().forEach((ledgerId, bitmap) ->
                                bitmap.forEachLong(entryId -> index.untrack(ledgerId, entryId)));
                    }
                    return null;
                });
    }

    private boolean isCurrentBucket(Range<Long> range, ImmutableBucket expectedBucket) {
        ImmutableBucket currentBucket = immutableBuckets.asMapOfRanges().get(range);
        return currentBucket == expectedBucket;
    }

    private Long firstActiveLedgerId() {
        ManagedCursor cursor = context.getCursor();
        Position mdp = cursor.getMarkDeletedPosition();
        return mdp == null ? null : mdp.getLedgerId();
    }

    private void putBucket(Range<Long> range, ImmutableBucket bucket) {
        long removedLength = immutableBuckets.subRangeMap(range).asMapOfRanges().values().stream()
                .mapToLong(ImmutableBucket::getSnapshotLength)
                .sum();

        immutableBuckets.put(range, bucket);
        bucketsCount.set(immutableBuckets.asMapOfRanges().size());
        totalSnapshotLengthBytes.addAndGet(bucket.getSnapshotLength() - removedLength);
        invalidateMinUnloadedSegmentTimestamp();
    }

    private void removeBucket(Range<Long> range) {
        // Use exact key matching - all callers should provide exact keys
        ImmutableBucket bucket = immutableBuckets.asMapOfRanges().get(range);

        if (bucket != null) {
            // Remove even if snapshot length is 0 (for newly created buckets)
            immutableBuckets.asMapOfRanges().remove(range);
            Runnable cancel = rebuildCancellations.remove(bucket);
            if (cancel != null) {
                cancel.run();
            }
            drainedDeleteRetries.remove(bucket);
            bucketsCount.set(immutableBuckets.asMapOfRanges().size());
            totalSnapshotLengthBytes.addAndGet(-bucket.getSnapshotLength());
            invalidateMinUnloadedSegmentTimestamp();
        }
    }

    private void updateBucketSnapshotLength(ImmutableBucket bucket, long newLength) {
        if (!immutableBuckets.asMapOfRanges().containsValue(bucket)) {
            return;
        }
        long oldLength = bucket.getSnapshotLength();
        bucket.setSnapshotLength(newLength);
        totalSnapshotLengthBytes.addAndGet(newLength - oldLength);
    }
}
