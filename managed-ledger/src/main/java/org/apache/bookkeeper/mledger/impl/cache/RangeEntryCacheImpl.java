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
package org.apache.bookkeeper.mledger.impl.cache;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.createManagedLedgerException;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.apache.pulsar.common.allocator.PulsarByteBufAllocator.ML_CACHE_ALLOCATOR_NAME;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntSupplier;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReferenceCountedEntry;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * Cache data payload for entries of all ledgers.
 */
public class RangeEntryCacheImpl implements EntryCache {
    private static final ByteBufAllocator ALLOCATOR = PulsarByteBufAllocator.getOrCreate(ML_CACHE_ALLOCATOR_NAME);

    /**
     * Overhead per-entry to take into account the envelope.
     */
    public static final long BOOKKEEPER_READ_OVERHEAD_PER_ENTRY = 64;
    public static final int DEFAULT_ESTIMATED_ENTRY_SIZE = 10 * 1024;
    private static final boolean DEFAULT_CACHE_INDIVIDUAL_READ_ENTRY = false;

    private final RangeEntryCacheManagerImpl manager;
    final ManagedLedgerImpl ml;
    private final Logger log;
    private ManagedLedgerInterceptor interceptor;
    private final RangeCache entries;
    private final boolean cacheEntries;
    // inserts the managed ledger's added entries, which come in order on the managed ledger's executor
    private final RangeCache.Inserter addedEntriesInserter;
    private final PendingReadsManager pendingReadsManager;

    private static final double MB = 1024 * 1024;

    private final LongAdder totalAddedEntriesSize = new LongAdder();
    private final LongAdder totalAddedEntriesCount = new LongAdder();
    private final EntryLengthFunction entryLengthFunction;

    public RangeEntryCacheImpl(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml,
                               RangeCacheRemovalQueue rangeCacheRemovalQueue, EntryLengthFunction entryLengthFunction) {
        this(manager, ml, rangeCacheRemovalQueue, entryLengthFunction, null);
    }

    RangeEntryCacheImpl(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml,
                        RangeCacheRemovalQueue rangeCacheRemovalQueue, EntryLengthFunction entryLengthFunction,
                        PendingReadsManager pendingReadsManager) {
        this(manager, ml, rangeCacheRemovalQueue, entryLengthFunction, pendingReadsManager, true);
    }

    static RangeEntryCacheImpl forReadOnlyLedger(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml,
                                                RangeCacheRemovalQueue rangeCacheRemovalQueue,
                                                EntryLengthFunction entryLengthFunction) {
        // Keep storage retry and limiting for the reader. Pending reads may finish after close, so this
        // unregistered cache does not retain entries or contribute to the factory's entry cache size.
        return new RangeEntryCacheImpl(manager, ml, rangeCacheRemovalQueue, entryLengthFunction, null, false);
    }

    private RangeEntryCacheImpl(RangeEntryCacheManagerImpl manager, ManagedLedgerImpl ml,
                                RangeCacheRemovalQueue rangeCacheRemovalQueue, EntryLengthFunction entryLengthFunction,
                                PendingReadsManager pendingReadsManager, boolean cacheEntries) {
        this.manager = manager;
        this.ml = ml;
        Logger mlLogger = ml.getLogger();
        this.log = mlLogger != null
                ? Logger.get(RangeEntryCacheImpl.class).with().ctx(mlLogger).build()
                : Logger.get(RangeEntryCacheImpl.class);
        this.pendingReadsManager = pendingReadsManager == null ? new PendingReadsManager(this) : pendingReadsManager;
        this.entryLengthFunction = entryLengthFunction;
        this.interceptor = ml.getManagedLedgerInterceptor();
        this.cacheEntries = cacheEntries;
        this.entries = new RangeCache(rangeCacheRemovalQueue);
        this.addedEntriesInserter = entries.newInserter();

        log.debug("Initialized managed-ledger entry cache");
    }

    @VisibleForTesting
    ManagedLedgerImpl getManagedLedger() {
        return ml;
    }

    @VisibleForTesting
    ManagedLedgerConfig getManagedLedgerConfig() {
        return ml.getConfig();
    }

    @VisibleForTesting
    RangeCache getEntries() {
        return entries;
    }

    @Override
    public String getName() {
        return ml.getName();
    }

    @Override
    public InflightReadsLimiter getPendingReadsLimiter() {
        return manager.getInflightReadsLimiter();
    }

    @Override
    public boolean insert(Entry entry) {
        return insert(entry, manager.isCopyEntriesInCache(), manager.isMarkSharedPublishEntries(),
                addedEntriesInserter);
    }

    /**
     * Inserts consecutive entries in order, such as the entries of a read from storage, with an inserter of their own,
     * so that they don't displace the page where the managed ledger adds its entries. Cached entries are immutable,
     * so an entry that is already cached, such as one that an overlapping read inserted, is skipped before it's
     * copied; the cached entry takes its expected read count.
     *
     * @param entriesToInsert the entries to cache, in order
     * @param copy whether to copy the entries' data into cache owned buffers, always the case when the cache is
     *             configured to copy entries
     * @return the number of entries that were inserted
     */
    public int insert(List<? extends Entry> entriesToInsert, boolean copy) {
        boolean shouldCopy = copy || manager.isCopyEntriesInCache();
        RangeCache.Inserter inserter = entries.newInserter();
        int inserted = 0;
        for (Entry entry : entriesToInsert) {
            if (!inserter.updateIfCached(entry.getPosition(), cached -> takeExpectedReadCount(cached, entry))
                    && insert(entry, shouldCopy, false, inserter)) {
                inserted++;
            }
        }
        return inserted;
    }

    /**
     * Inserts the entry, retaining its buffer or, when {@code copy} is set, copying it into a cache owned buffer.
     * Storage reads copy the entries read with the BookKeeper batch read API, whose buffers are slices of a
     * response frame that stays allocated as long as any of its entries is cached.
     *
     * @param entry the entry to cache
     * @param copy whether to copy the entry data into a cache owned buffer, always the case when the cache is
     *             configured to copy entries
     * @param markIfShared whether a shared entry is eligible for publish-pressure cleanup
     * @param inserter the inserter of the entries that this entry is inserted in order with
     * @return whether the entry was inserted
     */
    private boolean insert(Entry entry, boolean copy, boolean markIfShared, RangeCache.Inserter inserter) {
        if (!cacheEntries) {
            return false;
        }
        int entryLength = entryLengthFunction.getEntryLength(ml, entry);

        log.debug().attr("position", entry.getPosition())
                .attr("size", entryLength).log("Adding entry to cache");

        ByteBuf cachedData;
        if (copy) {
            cachedData = copyEntry(entry);
            if (cachedData == null) {
                return false;
            }
        } else {
            // Use retain here to have the same counter increase as in the copy entry scenario
            cachedData = entry.getDataBuffer().retain();
        }

        Position position = entry.getPosition();
        // A MessageMetadata instance keeps a reference to the buffer it was parsed from and decodes its string and
        // bytes fields from it lazily, so it may only be shared with the cached entry when that entry keeps the
        // same buffer alive. When the payload is copied into a cache owned buffer, the source buffer is released
        // while the cached entry is still in the cache, so the metadata has to be parsed from the copy instead.
        EntryImpl cacheEntry =
                EntryImpl.createWithRetainedDuplicate(position, cachedData, entry.getReadCountHandler(),
                            copy ? null : entry.getMessageMetadata());
        cachedData.release();
        cacheEntry.setSharedPublishCacheEntry(!copy && markIfShared);
        if (inserter.put(position, cacheEntry, entryLength)) {
            totalAddedEntriesSize.add(entryLength);
            totalAddedEntriesCount.increment();
            manager.entryAdded(entryLength);
            return true;
        } else {
            // the cache already has the entry, which takes the expected read count of this addition
            inserter.updateIfCached(position, cached -> takeExpectedReadCount(cached, entry));
            // entry was not inserted into cache, we need to discard it; nobody read the discarded duplicate, so its
            // release doesn't count as a read of the expected read count that it shares with the added entry
            cacheEntry.setDecreaseReadCountOnRelease(false);
            cacheEntry.release();
            return false;
        }
    }

    private static void takeExpectedReadCount(ReferenceCountedEntry cached, Entry latest) {
        if (cached instanceof EntryImpl cachedEntry) {
            cachedEntry.updateExpectedReadCount(latest.getReadCountHandler());
        }
    }

    private ByteBuf copyEntry(Entry entry) {
        // Copy the entry into a buffer owned by the cache. The reason is that the incoming entry is retaining a buffer
        // from netty, usually allocated in 64Kb chunks. So if we just retain the entry without copying it, we might
        // retain actually the full 64Kb even for a small entry
        int size = entry.getLength();
        ByteBuf cachedData = null;
        try {
            cachedData = ALLOCATOR.directBuffer(size, size);
        } catch (Throwable t) {
            log.warn().exceptionMessage(t)
                    .log("Failed to allocate buffer for entry cache");
            return null;
        }

        if (size > 0) {
            ByteBuf entryBuf = entry.getDataBuffer();
            int readerIdx = entryBuf.readerIndex();
            cachedData.writeBytes(entryBuf);
            entryBuf.readerIndex(readerIdx);
        }

        return cachedData;
    }

    @Override
    public void invalidateEntries(final Position lastPosition) {
        final Position firstPosition = PositionFactory.create(-1, 0);

        if (firstPosition.compareTo(lastPosition) > 0) {
            log.debug().attr("firstPosition", firstPosition)
                    .attr("lastPosition", lastPosition)
                    .log("Attempted to invalidate entries in an invalid range");
            return;
        }

        removeRangeAndNotify(firstPosition, lastPosition);
    }

    @Override
    public void invalidateAllEntries(long ledgerId) {
        final Position firstPosition = PositionFactory.create(ledgerId, 0);
        final Position lastPosition = PositionFactory.create(ledgerId + 1, 0);

        log.debug().attr("ledgerId", ledgerId)
                .log("Invalidating all entries on ledger");
        removeRangeAndNotify(firstPosition, lastPosition);
        pendingReadsManager.invalidateLedger(ledgerId);
    }

    void clearSharedPublishEntries() {
        var removed = entries.removeSharedPublishEntries();
        manager.entriesRemoved(removed.getRight(), removed.getLeft());
    }

    private void removeRangeAndNotify(Position firstPosition, Position lastPosition) {
        Pair<Integer, Long> removed = entries.removeRange(firstPosition, lastPosition, false);
        int entriesRemoved = removed.getLeft();
        long sizeRemoved = removed.getRight();
        log.trace()
                .attr("firstPosition", firstPosition)
                .attr("lastPosition", lastPosition)
                .attr("entriesRemoved", entriesRemoved)
                .attr("sizeRemoved", sizeRemoved)
                .log("Invalidated entries in range");
        manager.entriesRemoved(sizeRemoved, entriesRemoved);
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, Position position, final ReadEntryCallback callback,
            final Object ctx) {
        asyncReadEntry(lh, position, DEFAULT_EXPECTED_READ_COUNT, callback, ctx);
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, Position position, int expectedReadCount,
            final ReadEntryCallback callback, final Object ctx) {
        int readCount = expectedReadCount != DEFAULT_EXPECTED_READ_COUNT ? expectedReadCount
                : DEFAULT_CACHE_INDIVIDUAL_READ_ENTRY ? 1 : EntryImpl.NO_EXPECTED_READ_COUNT;
        try {
            asyncReadEntriesByPosition(lh, position, position, 1, NO_MAX_SIZE_LIMIT,
                    () -> readCount,
                    new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    if (entries.isEmpty()) {
                        callback.readEntryFailed(new ManagedLedgerException("Could not read given position"), ctx);
                    } else {
                        callback.readEntryComplete(entries.get(0), ctx);
                    }
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    callback.readEntryFailed(exception, ctx);
                }
            }, ctx, true);
        } catch (Throwable t) {
            log.warn().attr("ledgerId", lh.getId())
                    .attr("position", position)
                    .exception(t)
                    .log("Failed to read entries");
            // invalidate all entries related to ledger from the cache (it might happen if entry gets corrupt
            // (entry.data is already deallocate due to any race-condition) so, invalidate cache and next time read from
            // the bookie)
            invalidateAllEntries(lh.getId());
            callback.readEntryFailed(createManagedLedgerException(t), ctx);
        }
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
            IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx) {
        try {
            asyncReadEntry0(lh, firstEntry, lastEntry, maxSizeBytes, expectedReadCount, callback, ctx, true);
        } catch (Throwable t) {
            log.warn().attr("ledgerId", lh.getId())
                    .attr("firstEntry", firstEntry)
                    .attr("lastEntry", lastEntry)
                    .exception(t)
                    .log("Failed to read entries");
            // invalidate all entries related to ledger from the cache (it might happen if entry gets corrupt
            // (entry.data is already deallocate due to any race-condition) so, invalidate cache and next time read from
            // the bookie)
            invalidateAllEntries(lh.getId());
            callback.readEntriesFailed(createManagedLedgerException(t), ctx);
        }
    }

    @Override
    public void asyncReadEntry(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
                               IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx,
                               boolean failFastWhenThrottled) {
        if (!failFastWhenThrottled) {
            asyncReadEntry(lh, firstEntry, lastEntry, maxSizeBytes, expectedReadCount, callback, ctx);
            return;
        }
        final long ledgerId = lh.getId();
        final int numberOfEntries = (int) (lastEntry - firstEntry) + 1;
        InflightReadsLimiter pendingReadsLimiter = getPendingReadsLimiter();
        if (pendingReadsLimiter.isDisabled()) {
            asyncReadEntry0(lh, firstEntry, lastEntry, maxSizeBytes, expectedReadCount, callback, ctx, false);
            return;
        }
        long estimatedReadSize = numberOfEntries * getEstimatedEntrySize(lh);
        Optional<InflightReadsLimiter.Handle> handle = pendingReadsLimiter.tryAcquire(estimatedReadSize);
        if (handle.isEmpty()) {
            log.debug().attr("ledgerId", ledgerId)
                    .attr("firstEntry", firstEntry)
                    .attr("lastEntry", lastEntry)
                    .attr("estimatedReadSize", estimatedReadSize)
                    .log("Failing batched range read fast: inflight reads limiter permits"
                            + " are not immediately available");
            callback.readEntriesFailed(InflightReadsLimiter.permitsNotAcquiredException(
                    ledgerId, getName(), estimatedReadSize, numberOfEntries), ctx);
            return;
        }
        try {
            doAsyncReadEntriesWithAcquiredPermits(lh, PositionFactory.create(ledgerId, firstEntry),
                    PositionFactory.create(ledgerId, lastEntry), numberOfEntries, maxSizeBytes,
                    expectedReadCount, callback, ctx, handle.get(), estimatedReadSize);
        } catch (Throwable t) {
            log.error().attr("ledgerId", ledgerId)
                    .exception(t)
                    .log("Failed to read entries after acquiring the inflight reads limiter permits");
            // invalidate all entries related to ledger from the cache (it might happen if entry gets corrupt
            // (entry.data is already deallocate due to any race-condition) so, invalidate cache and next time read from
            // the bookie)
            invalidateAllEntries(ledgerId);
            pendingReadsLimiter.release(handle.get());
            callback.readEntriesFailed(ManagedLedgerException.getManagedLedgerException(t), ctx);
        }
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    void asyncReadEntry0(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
            IntSupplier expectedReadCount, final ReadEntriesCallback callback, Object ctx, boolean acquirePermits) {
        final long ledgerId = lh.getId();
        final int numberOfEntries = (int) (lastEntry - firstEntry) + 1;
        final Position firstPosition = PositionFactory.create(ledgerId, firstEntry);
        final Position lastPosition = PositionFactory.create(ledgerId, lastEntry);
        asyncReadEntriesByPosition(lh, firstPosition, lastPosition, numberOfEntries, maxSizeBytes, expectedReadCount,
                callback, ctx, acquirePermits);
    }

    void asyncReadEntriesByPosition(ReadHandle lh, Position firstPosition, Position lastPosition, int numberOfEntries,
                                    long maxSizeBytes, IntSupplier expectedReadCount,
                                    final ReadEntriesCallback originalCallback, Object ctx, boolean acquirePermits) {
        checkArgument(firstPosition.getLedgerId() == lastPosition.getLedgerId(),
                "Invalid range. Entries %s and %s should be in the same ledger.",
                firstPosition, lastPosition);
        checkArgument(firstPosition.getLedgerId() == lh.getId(),
                "Invalid ReadHandle. The ledger %s of the range positions should match the handle's ledger %s.",
                firstPosition.getLedgerId(), lh.getId());

        log.debug().attr("numberOfEntries", numberOfEntries)
                .attr("firstPosition", firstPosition)
                .attr("lastPosition", lastPosition)
                .log("Reading entries in range");

        InflightReadsLimiter pendingReadsLimiter = getPendingReadsLimiter();
        if (!acquirePermits || pendingReadsLimiter.isDisabled() || pendingReadsLimiter.hasReplayPermits(ctx)) {
            doAsyncReadEntriesByPosition(lh, firstPosition, lastPosition, numberOfEntries, maxSizeBytes,
                    expectedReadCount, originalCallback, ctx);
        } else {
            long estimatedEntrySize = getEstimatedEntrySize(lh);
            long estimatedReadSize = numberOfEntries * estimatedEntrySize;
            log.debug().attr("estimatedReadSize", estimatedReadSize)
                    .attr("numberOfEntries", numberOfEntries)
                    .attr("estimatedEntrySize", estimatedEntrySize)
                    .log("Estimated read size");
            Optional<InflightReadsLimiter.Handle> optionalHandle =
                    pendingReadsLimiter.acquire(estimatedReadSize, handle -> {
                        // permits were not immediately available, callback will be executed when permits are acquired
                        // or timeout
                        ml.getExecutor().execute(() -> {
                            doAsyncReadEntriesWithAcquiredPermits(lh, firstPosition, lastPosition, numberOfEntries,
                                    maxSizeBytes, expectedReadCount, originalCallback, ctx, handle, estimatedReadSize);
                        });
                    });
            // permits were immediately available and acquired
            if (optionalHandle.isPresent()) {
                doAsyncReadEntriesWithAcquiredPermits(lh, firstPosition, lastPosition, numberOfEntries, maxSizeBytes,
                        expectedReadCount, originalCallback, ctx, optionalHandle.get(), estimatedReadSize);
            }
        }
    }

    void doAsyncReadEntriesWithAcquiredPermits(ReadHandle lh, Position firstPosition, Position lastPosition,
                                               int numberOfEntries, long maxSizeBytes, IntSupplier expectedReadCount,
                                               final ReadEntriesCallback originalCallback, Object ctx,
                                               InflightReadsLimiter.Handle handle, long estimatedReadSize) {
        if (!handle.success()) {
            String message = String.format(
                    "Couldn't acquire enough permits on the max reads in flight limiter to read from ledger "
                            + "%d, %s, estimated read size %d bytes for %d entries (check "
                            + "managedLedgerMaxReadsInFlightPermitsAcquireQueueSize (direct config), "
                            + "managedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis and "
                            + "managedLedgerMaxReadsInFlightSizeInMB)", lh.getId(), getName(),
                    estimatedReadSize, numberOfEntries);
            originalCallback.readEntriesFailed(new ManagedLedgerException.TooManyRequestsException(message), ctx);
            return;
        }
        InflightReadsLimiter pendingReadsLimiter = getPendingReadsLimiter();
        ReadEntriesCallback wrappedCallback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx2) {
                if (!entries.isEmpty()) {
                    // release permits only when entries have been handled
                    AtomicInteger remainingCount = new AtomicInteger(entries.size());
                    Runnable releasePermits = () -> {
                        if (remainingCount.decrementAndGet() <= 0) {
                            pendingReadsLimiter.release(handle);
                        }
                    };
                    for (Entry entry : entries) {
                        if (entry != null) {
                            ((EntryImpl) entry).onDeallocate(releasePermits);
                        } else {
                            // A null slot has no entry that will ever deallocate: return its share of
                            // the permits immediately. The batch is still delivered to the original
                            // callback, whose null-slot guard fails the read explicitly and releases
                            // the valid entries (whose hooks then return the remaining permits).
                            releasePermits.run();
                        }
                    }
                } else {
                    pendingReadsLimiter.release(handle);
                }
                originalCallback.readEntriesComplete(entries, ctx2);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx2) {
                pendingReadsLimiter.release(handle);
                originalCallback.readEntriesFailed(exception, ctx2);
            }
        };
        doAsyncReadEntriesByPosition(lh, firstPosition, lastPosition, numberOfEntries, maxSizeBytes,
                expectedReadCount, wrappedCallback, ctx);
    }

    void doAsyncReadEntriesByPosition(ReadHandle lh, Position firstPosition, Position lastPosition, int numberOfEntries,
                                      long maxSizeBytes, IntSupplier expectedReadCount,
                                      final ReadEntriesCallback callback, Object ctx) {
        CachedEntries cachedEntries = new CachedEntries(firstPosition.getEntryId(), numberOfEntries,
                ml.getConfig().isPulsarMessageEntries() ? ml.getName() : null);
        if (firstPosition.compareTo(lastPosition) == 0) {
            ReferenceCountedEntry cachedEntry = entries.get(firstPosition);
            if (cachedEntry != null) {
                try {
                    cachedEntries.accept(cachedEntry);
                } finally {
                    cachedEntry.release();
                }
            }
        } else {
            entries.forEachInRange(firstPosition, lastPosition, cachedEntries);
        }

        if (cachedEntries.count > 0) {
            final List<Entry> entriesToReturn = cachedEntries.entries;
            manager.getMlFactoryMBean().recordCacheHits(cachedEntries.count, cachedEntries.totalSize);
            log.debug().attr("numberOfEntries", numberOfEntries)
                    .attr("firstPosition", firstPosition)
                    .attr("lastPosition", lastPosition)
                    .log("Cache hit for entries");

            if (cachedEntries.count == numberOfEntries) {
                callback.readEntriesComplete(entriesToReturn, ctx);
            } else {
                // read missing ranges
                long firstEntryInRange = -1;
                List<CompletableFuture<List<Entry>>> futures = new ArrayList<>();
                for (int i = 0; i < numberOfEntries; i++) {
                    if (entriesToReturn.get(i) == null) {
                        if (firstEntryInRange == -1) {
                            firstEntryInRange = firstPosition.getEntryId() + i;
                        }
                    } else {
                        if (firstEntryInRange != -1) {
                            futures.add(
                                    readMissingEntriesAsync(lh, firstEntryInRange, firstPosition.getEntryId() + i - 1,
                                            maxSizeBytes, expectedReadCount, ctx));
                            firstEntryInRange = -1;
                        }
                    }
                }
                if (firstEntryInRange != -1) {
                    futures.add(
                            readMissingEntriesAsync(lh, firstEntryInRange, lastPosition.getEntryId(),
                                    maxSizeBytes, expectedReadCount, ctx));
                }
                FutureUtil.waitForAll(futures).whenComplete((__, t) -> {
                    if (t != null) {
                        // release cached entries placed in entriesToReturn
                        EntryImpl.releaseDiscarded(entriesToReturn);
                        // release entries for futures which were completed successfully
                        for (CompletableFuture<List<Entry>> future : futures) {
                            if (!future.isCompletedExceptionally()) {
                                EntryImpl.releaseDiscarded(future.getNow(null));
                            }
                        }
                        log.warn().exception(t)
                                .log("Failed to read missing entries"
                                        + " from bookkeeper, retrying by reading all");
                        // Read all the entries from bookkeeper
                        pendingReadsManager.readEntries(lh, firstPosition.getEntryId(), lastPosition.getEntryId(),
                                maxSizeBytes, expectedReadCount,
                                wholeRangeReadCallback(lh, firstPosition, lastPosition, callback), ctx);
                        return;
                    }
                    for (CompletableFuture<List<Entry>> future : futures) {
                        List<Entry> readEntries = future.getNow(null);
                        if (readEntries != null && !readEntries.isEmpty()) {
                            for (Entry entry : readEntries) {
                                if (entry == null) {
                                    // defense in depth: the completeness check in
                                    // readMissingEntriesAsync keeps incomplete answers,
                                    // including the null slots of a nested mixed read,
                                    // from reaching this merge
                                    continue;
                                }
                                // the offset stays long: an entry id far beyond the range, as
                                // only a contract-breaking ReadHandle returns, would truncate
                                // into the range's index space and take over the slot
                                long offset = entry.getPosition().getEntryId() - firstPosition.getEntryId();
                                if (offset >= 0 && offset < entriesToReturn.size()
                                        && entriesToReturn.get((int) offset) == null) {
                                    entriesToReturn.set((int) offset, entry);
                                } else {
                                    // The entry is unexpected: it is either positioned outside
                                    // the requested range, or it duplicates an already-filled
                                    // slot — a storage read answering beyond its missing
                                    // sub-range would otherwise overwrite the slot's entry,
                                    // leaking it. The dropped entry has no other owner: the
                                    // future's list is the sole reference, and unlike the
                                    // failure path above (which releases every
                                    // successfully-read entry), nothing downstream would
                                    // release it — release it here to avoid leaking its buffer.
                                    log.warn().attr("entryPosition", entry.getPosition())
                                            .attr("firstPosition", firstPosition)
                                            .attr("lastPosition", lastPosition)
                                            .log("Received an unexpected entry, dropping it");
                                    releaseUndeliveredEntry(entry);
                                }
                            }
                        }
                    }
                    callback.readEntriesComplete(entriesToReturn, ctx);
                });
            }
        } else {
            // Read all the entries from bookkeeper
            pendingReadsManager.readEntries(lh, firstPosition.getEntryId(), lastPosition.getEntryId(),
                    maxSizeBytes, expectedReadCount, callback, ctx);
        }
    }

    /**
     * Releases an entry that is dropped without being delivered to a reader. The drop must not
     * count as a read on the expected-read count the entry shares with the cached copy that
     * {@code readFromStorage} inserted — otherwise the cached entry becomes eligible for
     * eviction before its expected readers got to it — while the deallocation hooks still run.
     * The same treatment {@link PendingReadsManager} gives to entries that do not represent a
     * delivery.
     */
    private static void releaseUndeliveredEntry(Entry entry) {
        ((EntryImpl) entry).setDecreaseReadCountOnRelease(false);
        entry.release();
    }

    /** Builds the final sparse result directly, allocating its list only after the first cache hit. */
    static final class CachedEntries implements Consumer<ReferenceCountedEntry> {
        private final long firstEntryId;
        private final int numberOfEntries;
        private final String managedLedgerName;
        List<Entry> entries;
        private int count;
        private long totalSize;

        CachedEntries(long firstEntryId, int numberOfEntries, String managedLedgerName) {
            this.firstEntryId = firstEntryId;
            this.numberOfEntries = numberOfEntries;
            this.managedLedgerName = managedLedgerName;
        }

        @Override
        public void accept(ReferenceCountedEntry entry) {
            if (entries == null) {
                entries = new ArrayList<>(numberOfEntries);
                for (int i = 0; i < numberOfEntries; i++) {
                    entries.add(null);
                }
            }
            // The visitor retains the cached entry while parsing. Initialize on the shared cached entry
            // before copying, so fanout readers reuse one instance, which is decoded when it's parsed.
            if (managedLedgerName != null && entry.getMessageMetadata() == null) {
                ((EntryImpl) entry).initializeMessageMetadataIfNeeded(managedLedgerName);
            }
            int index = (int) (entry.getPosition().getEntryId() - firstEntryId);
            entries.set(index, EntryImpl.create(entry));
            count++;
            totalSize += entry.getLength();
        }
    }

    @Override
    public boolean readAhead(ReadHandle lh, long firstEntry, long lastEntry, long maxSizeBytes,
                             BooleanSupplier cacheKeepsEntries, IntSupplier expectedReadCount, Runnable onComplete) {
        if (!cacheEntries || entries.exists(lh.getId(), firstEntry) || manager.isAtEvictionWatermark()) {
            return false;
        }
        long estimatedEntrySize = Math.max(1, getEstimatedEntrySize(lh));
        // At most maxSizeBytes in all, by the estimated entry size: the storage read bounds each request, not the sum;
        // without a size limit, the range as it is
        long readAheadLastEntry = maxSizeBytes > 0
                ? Math.min(lastEntry, firstEntry + Math.max(1, maxSizeBytes / estimatedEntrySize) - 1) : lastEntry;
        // Before the checks that take locks and permits: when cursors at the same position read ahead, as when many
        // subscriptions connect at once, the first one's read of the range is pending for the others
        if (pendingReadsManager.isOverlappingReadPending(lh.getId(), firstEntry, readAheadLastEntry)
                || !cacheKeepsEntries.getAsBoolean()) {
            return false;
        }
        InflightReadsLimiter pendingReadsLimiter = getPendingReadsLimiter();
        long estimatedReadSize = (readAheadLastEntry - firstEntry + 1) * estimatedEntrySize;
        Optional<InflightReadsLimiter.Handle> handle =
                pendingReadsLimiter.tryAcquireWhenBelowUtilizationThreshold(estimatedReadSize);
        if (handle.isEmpty()) {
            return false;
        }
        boolean started = false;
        try {
            // Only as the owner of its storage read: joining another read could release the read ahead's entries
            // in that read's failure handling, which counts them as reads of the cached entries
            started = pendingReadsManager.readEntriesIfNotPending(lh, firstEntry, readAheadLastEntry, maxSizeBytes,
                    expectedReadCount, new ReadEntriesCallback() {
                    @Override
                    public void readEntriesComplete(List<Entry> readEntries, Object ctx) {
                        try {
                            // The cache keeps the entries for the cursors that will read them; releasing the
                            // read ahead's own copies doesn't count as a read of them
                            for (Entry entry : readEntries) {
                                if (entry != null) {
                                    ((EntryImpl) entry).setDecreaseReadCountOnRelease(false);
                                    entry.release();
                                }
                            }
                        } finally {
                            pendingReadsLimiter.release(handle.get());
                            onComplete.run();
                        }
                    }

                    @Override
                    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                        log.debug().attr("ledgerId", lh.getId()).attr("firstEntry", firstEntry)
                                .attr("lastEntry", readAheadLastEntry).exceptionMessage(exception)
                                .log("Read ahead failed");
                        pendingReadsLimiter.release(handle.get());
                        onComplete.run();
                    }
                }, null);
        } catch (Throwable t) {
            log.debug().attr("ledgerId", lh.getId()).exceptionMessage(t).log("Couldn't start a read ahead");
        } finally {
            if (!started) {
                pendingReadsLimiter.release(handle.get());
            }
        }
        return started;
    }

    private CompletableFuture<List<Entry>> readMissingEntriesAsync(ReadHandle lh,
                                                                   long firstEntry, long lastEntry,
                                                                   long maxSizeBytes, IntSupplier expectedReadCount,
                                                                   Object ctx) {
        CompletableFuture<List<Entry>> future = new CompletableFuture<>();
        pendingReadsManager.readEntries(lh, firstEntry, lastEntry, maxSizeBytes, expectedReadCount,
                new ReadEntriesCallback() {
                    @Override
                    public void readEntriesComplete(List<Entry> readEntries, Object readCtx) {
                        // A storage read returns the entries of the range it was asked for, or fails;
                        // the batch read path even rejects a non-contiguous answer, handing an empty
                        // result over only when nothing came back at all (#26709, "Where a null slot
                        // comes from"). An answer that leaves a requested entry out — short, sparse,
                        // or at other positions, as only a pluggable ReadHandle implementation can
                        // return — is treated as the read failure it should have been, after
                        // discarding the entries it did return: the mixed read's failed-read fallback
                        // then discards what it collected and re-reads the whole range. Any order
                        // of the entries and any surplus beyond the requested range are a legitimate
                        // answer's — an offloaded-ledger grouped read starts at its segment's start
                        // entry and answers with its segments in last-to-first order — and stay for
                        // the merge to place and drop (#26708).
                        if (isCompleteRangeAnswer(readEntries, lh.getId(), firstEntry, lastEntry)) {
                            future.complete(readEntries);
                        } else {
                            EntryImpl.releaseDiscarded(readEntries);
                            future.completeExceptionally(new ManagedLedgerException(
                                    "The read of entries " + firstEntry + " to " + lastEntry + " of ledger "
                                            + lh.getId() + " returned an incomplete result"));
                        }
                    }

                    @Override
                    public void readEntriesFailed(ManagedLedgerException exception, Object readCtx) {
                        future.completeExceptionally(exception);
                    }
                }, ctx);
        return future;
    }

    /**
     * Checks that the answer carries an entry for every position of the requested range of the
     * ledger, whatever order it carries them in and whatever surplus it carries besides: a
     * grouped read of an offloaded ledger starts at its segment's start entry and answers with
     * its segments' entries in last-to-first segment order (#26708). Anything that leaves a
     * requested position without an entry — fewer entries, null slots, or entries at other
     * positions, as only a ReadHandle implementation that breaks the read contract can return —
     * leaves the read a gap or a null slot.
     */
    private static boolean isCompleteRangeAnswer(List<Entry> readEntries, long ledgerId,
                                                 long firstEntry, long lastEntry) {
        int expectedCount = (int) (lastEntry - firstEntry + 1);
        if (readEntries.size() < expectedCount) {
            // The answer cannot carry an entry for every requested position.
            return false;
        }
        // The range is covered only when every requested position is answered.
        BitSet answeredPositions = new BitSet(expectedCount);
        for (Entry entry : readEntries) {
            if (entry == null || entry.getLedgerId() != ledgerId) {
                return false;
            }
            long entryId = entry.getEntryId();
            if (entryId >= firstEntry && entryId <= lastEntry) {
                answeredPositions.set((int) (entryId - firstEntry));
            }
        }
        return answeredPositions.cardinality() == expectedCount;
    }

    /**
     * Delivers the answer of the whole-range re-read a rejected leg triggered only when it is the
     * complete requested range: the storage that answered the leg incompletely may answer the
     * re-read gapped as well, and a delivered gap would advance the reader past the entries it
     * skips, where the delivery's null-slot guard of #26709 fails null slots but not gaps. An
     * incomplete answer is discarded and fails the read, as that guard fails the null slots. A
     * complete answer may carry the range out of order or with surplus entries beyond it, as an
     * offloaded-ledger grouped read answers with: only the requested range is delivered, in
     * ascending order, and each surplus entry is released without counting its drop as a read
     * (#26708).
     */
    private ReadEntriesCallback wholeRangeReadCallback(ReadHandle lh, Position firstPosition,
                                                       Position lastPosition,
                                                       ReadEntriesCallback callback) {
        long ledgerId = lh.getId();
        long firstEntry = firstPosition.getEntryId();
        long lastEntry = lastPosition.getEntryId();
        return new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> readEntries, Object ctx) {
                if (isCompleteRangeAnswer(readEntries, ledgerId, firstEntry, lastEntry)) {
                    deliverCompleteRangeAnswer(readEntries, firstEntry, lastEntry, callback, ctx);
                    return;
                }
                log.warn().attr("firstPosition", firstPosition)
                        .attr("lastPosition", lastPosition)
                        .log("The whole range re-read returned an incomplete result, failing the read");
                EntryImpl.releaseDiscarded(readEntries);
                callback.readEntriesFailed(new ManagedLedgerException(
                        "The read of entries " + firstEntry + " to " + lastEntry + " of ledger " + ledgerId
                                + " returned an incomplete result"), ctx);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                callback.readEntriesFailed(exception, ctx);
            }
        };
    }

    /**
     * Delivers a complete answer as the requested range, in ascending order: the answer itself
     * when it already is the exact range in order, otherwise the requested entries placed at
     * their positions — an offloaded-ledger grouped read answers with its segments in
     * last-to-first order — with each surplus or duplicate entry released the way the mixed
     * read's assembly releases its dropped entries.
     */
    private static void deliverCompleteRangeAnswer(List<Entry> readEntries, long firstEntry, long lastEntry,
                                                   ReadEntriesCallback callback, Object ctx) {
        int expectedCount = (int) (lastEntry - firstEntry + 1);
        boolean answerIsTheRangeInOrder = readEntries.size() == expectedCount;
        for (int i = 0; answerIsTheRangeInOrder && i < expectedCount; i++) {
            answerIsTheRangeInOrder = readEntries.get(i).getEntryId() == firstEntry + i;
        }
        if (answerIsTheRangeInOrder) {
            callback.readEntriesComplete(readEntries, ctx);
            return;
        }
        Entry[] entriesToDeliver = new Entry[expectedCount];
        for (Entry entry : readEntries) {
            // the offset stays long: an entry id far beyond the range would truncate into the
            // range's index space and take over the slot
            long offset = entry.getEntryId() - firstEntry;
            if (offset >= 0 && offset < expectedCount && entriesToDeliver[(int) offset] == null) {
                entriesToDeliver[(int) offset] = entry;
            } else {
                releaseUndeliveredEntry(entry);
            }
        }
        callback.readEntriesComplete(Arrays.asList(entriesToDeliver), ctx);
    }

    @VisibleForTesting
    public long getEstimatedEntrySize(ReadHandle lh) {
        if (lh.getLength() == 0 || lh.getLastAddConfirmed() < 0) {
            // No entries stored.
            return Math.max(getAvgEntrySize(), DEFAULT_ESTIMATED_ENTRY_SIZE) + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        }
        return Math.max(1, lh.getLength() / (lh.getLastAddConfirmed() + 1)) + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
    }

    private long getAvgEntrySize() {
        long totalAddedEntriesCount = this.totalAddedEntriesCount.sum();
        long totalAddedEntriesSize = this.totalAddedEntriesSize.sum();
        return totalAddedEntriesCount != 0 ? totalAddedEntriesSize / totalAddedEntriesCount : 0;
    }

    /**
     * Reads the entries from Storage.
     * @param lh the handle
     * @param firstEntry the first entry
     * @param lastEntry the last entry
     * @param maxSizeBytes the size limit of the read that triggered this call, bounding each batch read request
     * @param expectedReadCount if we should put the entry into the cache
     * @return a handle to the operation
     */
    CompletableFuture<List<Entry>> readFromStorage(ReadHandle lh, long firstEntry, long lastEntry,
                                                   long maxSizeBytes, IntSupplier expectedReadCount) {
        return readFromStorage(lh, firstEntry, lastEntry, maxSizeBytes, expectedReadCount, true);
    }

    private CompletableFuture<List<Entry>> readFromStorage(ReadHandle lh, long firstEntry, long lastEntry,
                                                          long maxSizeBytes, IntSupplier expectedReadCount,
                                                          boolean allowRetry) {
        final int entriesToRead = (int) (lastEntry - firstEntry) + 1;
        final boolean batchRead = ml.isBatchReadEnabled();
        CompletableFuture<List<Entry>> readResult = ReadEntryUtils.readAsync(ml, lh, firstEntry, lastEntry,
                        batchRead, maxSizeBytes)
                .thenApply(
                        ledgerEntries -> {
                            requireNonNull(ml.getName());
                            requireNonNull(ml.getExecutor());

                            try {
                                // We got the entries, we need to transform them to a List<> type
                                long totalSize = 0;
                                int expectedReadCountVal = expectedReadCount.getAsInt();
                                final List<Entry> entriesToReturn = new ArrayList<>(entriesToRead);
                                for (LedgerEntry e : ledgerEntries) {
                                    EntryImpl entry = EntryImpl.create(e, interceptor, expectedReadCountVal);
                                    if (ml.getConfig().isPulsarMessageEntries()) {
                                        entry.initializeMessageMetadataIfNeeded(ml.getName());
                                    }
                                    entriesToReturn.add(entry);
                                    totalSize += entry.getLength();
                                }
                                if (cacheEntries && expectedReadCountVal >= 0) {
                                    insert(entriesToReturn, batchRead);
                                }

                                ml.getMbean().recordReadEntriesOpsCacheMisses(entriesToReturn.size(), totalSize);
                                manager.getMlFactoryMBean().recordCacheMiss(entriesToReturn.size(), totalSize);
                                ml.getMbean().addReadEntriesSample(entriesToReturn.size(), totalSize);

                                return entriesToReturn;
                            } finally {
                                ledgerEntries.close();
                            }
                        });

        return readResult.handle((entries, exception) -> {
            if (exception == null) {
                return CompletableFuture.completedFuture(entries);
            }

            Throwable cause = FutureUtil.unwrapCompletionException(exception);
            if (allowRetry && cause instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
                log.info().attr("ledgerId", lh.getId())
                        .log("Read handle closed for ledger, reopening");
                pendingReadsManager.invalidateLedger(lh.getId());
                return ml.reopenReadHandle(lh.getId())
                        .thenCompose(reopened -> readFromStorage(reopened, firstEntry, lastEntry, maxSizeBytes,
                                expectedReadCount, false));
            }

            if (cause instanceof BKException
                    && ((BKException) cause).getCode() == BKException.Code.TooManyRequestsException) {
                return CompletableFuture.<List<Entry>>failedFuture(cause);
            }
            pendingReadsManager.invalidateLedger(lh.getId());
            if (!allowRetry) {
                ml.invalidateLedgerHandle(lh);
                return CompletableFuture.<List<Entry>>failedFuture(cause);
            }
            // The cached handle keeps the ensembles the ledger had when it was opened: read again once if the ledger
            // was re-replicated since, instead of failing the read and making the cursor back off
            return ml.reopenLedgerHandleIfReplicated(lh).thenCompose(reopened -> {
                if (reopened == null) {
                    return CompletableFuture.<List<Entry>>failedFuture(cause);
                }
                log.debug().attr("ledgerId", lh.getId())
                        .log("Read failed on a handle with outdated ensembles, reading again with the current ones");
                return readFromStorage(reopened, firstEntry, lastEntry, maxSizeBytes, expectedReadCount, false);
            });
        }).thenCompose(Function.identity());
    }

    @Override
    public void clear() {
        Pair<Integer, Long> removedPair = entries.clear();
        manager.entriesRemoved(removedPair.getRight(), removedPair.getLeft());
        pendingReadsManager.clear();
    }

    @Override
    public boolean hasEntry(Position position) {
        return entries.exists(position);
    }

    @Override
    public long getSize() {
        return entries.getSize();
    }

}
