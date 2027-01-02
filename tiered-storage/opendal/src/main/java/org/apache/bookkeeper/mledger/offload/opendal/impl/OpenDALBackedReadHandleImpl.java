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
package org.apache.bookkeeper.mledger.offload.opendal.impl;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.LastConfirmedAndEntry;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerEntry;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.impl.LedgerEntriesImpl;
import org.apache.bookkeeper.client.impl.LedgerEntryImpl;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.OffloadedLedgerHandle;
import org.apache.bookkeeper.mledger.offload.opendal.BackedInputStream;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlock;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockBuilder;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexEntry;
import org.apache.bookkeeper.mledger.offload.opendal.impl.OpenDALBackedInputStreamImpl.ObjectNotFoundException;
import org.apache.opendal.Capability;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.ReadOptions;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.TopicName;

/**
 * {@link ReadHandle} implementation backed by OpenDAL for v1 offloaded ledgers.
 */
@CustomLog
public class OpenDALBackedReadHandleImpl implements ReadHandle, OffloadedLedgerHandle {

    protected static final AtomicIntegerFieldUpdater<OpenDALBackedReadHandleImpl> PENDING_READ_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(OpenDALBackedReadHandleImpl.class, "pendingRead");

    private static final long MAX_OFFSET_PROBE =
            Long.getLong("pulsar.opendal.readhandleimpl.offsetprobe.max", 1024);
    private static final long MIN_LEARNED_OFFSET_INTERVAL_BYTES = 64 * 1024;
    private static final long DEFAULT_LEARNED_OFFSET_INTERVAL_BYTES = learnedOffsetIntervalBytes(
            Long.getLong("pulsar.opendal.readhandleimpl.learnedoffset.interval.bytes", 1024 * 1024));

    private final long ledgerId;
    private final OffloadIndexBlock index;
    private final LedgerMetadata ledgerMetadata;
    private final BackedInputStream inputStream;
    private final DataInputStream dataStream;
    private final ExecutorService executor;
    private final OffsetsCache entryOffsetsCache;
    private final long[] indexedEntryIds;
    private final ConcurrentSkipListMap<Long, Long> learnedOffsets = new ConcurrentSkipListMap<>();
    private final long learnedOffsetIntervalBytes;
    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();

    public enum State {
        Opened,
        Closed
    }

    private volatile State state;
    private volatile int pendingRead;
    private volatile long lastAccessTimestamp = System.currentTimeMillis();

    @VisibleForTesting
    OpenDALBackedReadHandleImpl(long ledgerId, OffloadIndexBlock index,
                                BackedInputStream inputStream, ExecutorService executor,
                                OffsetsCache entryOffsetsCache) {
        this.ledgerId = ledgerId;
        this.index = index;
        this.ledgerMetadata = index.getLedgerMetadata();
        this.inputStream = inputStream;
        this.dataStream = new DataInputStream(inputStream);
        this.executor = executor;
        this.entryOffsetsCache = entryOffsetsCache;
        this.indexedEntryIds = collectIndexedEntryIds(ledgerId, index);
        this.learnedOffsetIntervalBytes = DEFAULT_LEARNED_OFFSET_INTERVAL_BYTES;
        this.state = State.Opened;
    }

    private static long learnedOffsetIntervalBytes(long configuredIntervalBytes) {
        return configuredIntervalBytes <= 0 ? 0 : Math.max(MIN_LEARNED_OFFSET_INTERVAL_BYTES, configuredIntervalBytes);
    }

    private static long[] collectIndexedEntryIds(long ledgerId, OffloadIndexBlock index) {
        List<Long> entryIds = new ArrayList<>();
        try {
            long entryId = index.getLedgerMetadata().getLastEntryId();
            while (entryId >= 0) {
                OffloadIndexEntry indexEntry = index.getIndexEntryForEntry(entryId);
                if (indexEntry == null || indexEntry.getEntryId() > entryId) {
                    break;
                }
                entryIds.add(indexEntry.getEntryId());
                entryId = indexEntry.getEntryId() - 1;
            }
        } catch (Exception e) {
            log.warn().attr("ledgerId", ledgerId).exception(e)
                    .log("Failed to collect indexed entry ids of offloaded ledger");
            return new long[0];
        }
        long[] result = new long[entryIds.size()];
        for (int i = 0; i < result.length; i++) {
            result[i] = entryIds.get(result.length - 1 - i);
        }
        return result;
    }

    @Override
    public long getIndexedEntryIdFloor(long entryId) {
        int i = Arrays.binarySearch(indexedEntryIds, entryId);
        if (i >= 0) {
            return entryId;
        }
        return i == -1 ? -1 : indexedEntryIds[-i - 2];
    }

    @Override
    public long getIndexedEntryIdCeiling(long entryId) {
        int i = Arrays.binarySearch(indexedEntryIds, entryId);
        if (i >= 0) {
            return entryId;
        }
        int insertionPoint = -i - 1;
        return insertionPoint == indexedEntryIds.length ? -1 : indexedEntryIds[insertionPoint];
    }

    @Override
    public long getId() {
        return ledgerId;
    }

    @Override
    public LedgerMetadata getLedgerMetadata() {
        return ledgerMetadata;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        if (closeFuture.get() != null || !closeFuture.compareAndSet(null, new CompletableFuture<>())) {
            return closeFuture.get();
        }

        CompletableFuture<Void> promise = closeFuture.get();
        executor.execute(() -> {
            try {
                index.close();
                inputStream.close();
                state = State.Closed;
                promise.complete(null);
            } catch (IOException t) {
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    private class ReadTask implements Runnable {
        private final long firstEntry;
        private final long lastEntry;
        private final CompletableFuture<LedgerEntries> promise;
        private int seekedAndTryTimes = 0;
        private long learnedOffsetFloor;
        private boolean learnedOffsetFloorKnown = false;

        ReadTask(long firstEntry, long lastEntry, CompletableFuture<LedgerEntries> promise) {
            this.firstEntry = firstEntry;
            this.lastEntry = lastEntry;
            this.promise = promise;
        }

        @Override
        public void run() {
            if (state == State.Closed) {
                promise.completeExceptionally(new ManagedLedgerException.OffloadReadHandleClosedException());
                return;
            }

            List<LedgerEntry> entryCollector = new ArrayList<>();
            try {
                if (firstEntry > lastEntry || firstEntry < 0 || lastEntry > getLastAddConfirmed()) {
                    promise.completeExceptionally(new BKException.BKIncorrectParameterException());
                    return;
                }
                long entriesToRead = (lastEntry - firstEntry) + 1;
                long expectedEntryId = firstEntry;
                seekToEntryOffset(firstEntry);
                seekedAndTryTimes++;

                while (entriesToRead > 0) {
                    long currentPosition = inputStream.getCurrentPosition();
                    int length = dataStream.readInt();
                    if (length < 0) {
                        seekToEntryOffset(expectedEntryId);
                        continue;
                    }
                    long entryId = dataStream.readLong();
                    if (entryId == expectedEntryId) {
                        entryOffsetsCache.put(ledgerId, entryId, currentPosition);
                        ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(length, length);
                        entryCollector.add(LedgerEntryImpl.create(ledgerId, entryId, length, buf));
                        int toWrite = length;
                        while (toWrite > 0) {
                            toWrite -= buf.writeBytes(dataStream, toWrite);
                        }
                        entriesToRead--;
                        expectedEntryId++;
                    } else {
                        handleUnexpectedEntryId(expectedEntryId, entryId);
                    }
                }
                promise.complete(LedgerEntriesImpl.create(entryCollector));
            } catch (Throwable t) {
                log.error().attr("firstEntry", firstEntry).attr("lastEntry", lastEntry)
                        .attr("ledgerId", ledgerId)
                        .attr("position", inputStream.getCurrentPosition()).exception(t)
                        .log("Failed to read entries from OpenDAL offloader");
                if (t instanceof ObjectNotFoundException) {
                    promise.completeExceptionally(new BKException.BKNoSuchLedgerExistsException());
                } else {
                    promise.completeExceptionally(t);
                }
                entryCollector.forEach(LedgerEntry::close);
            }
        }

        private void handleUnexpectedEntryId(long expectedId, long actEntryId) throws Exception {
            long maxTryTimes = Math.max(3, (lastEntry - firstEntry + 1) >> 2);
            if (seekedAndTryTimes > maxTryTimes) {
                throw new BKException.BKUnexpectedConditionException();
            }
            seekToEntryOffset(expectedId);
            seekedAndTryTimes++;
        }

        private void skipPreviousEntry(long startEntryId, long expectedEntryId) throws IOException, BKException {
            boolean learnOffsets = learnedOffsetIntervalBytes > 0 && expectedEntryId - startEntryId > 1;
            long nextExpectedEntryId = startEntryId;
            while (nextExpectedEntryId < expectedEntryId) {
                long offset = inputStream.getCurrentPosition();
                int len = dataStream.readInt();
                if (len < 0) {
                    throw new BKException.BKUnexpectedConditionException();
                }
                long entryId = dataStream.readLong();
                if (entryId == nextExpectedEntryId) {
                    entryOffsetsCache.put(ledgerId, entryId, offset);
                    if (learnOffsets) {
                        learnOffset(entryId, offset);
                    }
                    long skipped = inputStream.skip(len);
                    if (skipped != len) {
                        throw new BKException.BKUnexpectedConditionException();
                    }
                    nextExpectedEntryId++;
                } else {
                    throw new BKException.BKUnexpectedConditionException();
                }
            }
        }

        private void learnOffset(long entryId, long offset) {
            if (!learnedOffsetFloorKnown) {
                Map.Entry<Long, Long> floor = learnedOffsets.floorEntry(entryId);
                learnedOffsetFloor = floor != null ? floor.getValue() : Long.MIN_VALUE;
                learnedOffsetFloorKnown = true;
            }
            if (learnedOffsetFloor != Long.MIN_VALUE && offset - learnedOffsetFloor < learnedOffsetIntervalBytes) {
                return;
            }
            Map.Entry<Long, Long> next = learnedOffsets.higherEntry(entryId);
            if (next != null && next.getValue() - offset < learnedOffsetIntervalBytes) {
                learnedOffsetFloor = next.getValue();
                return;
            }
            learnedOffsets.put(entryId, offset);
            learnedOffsetFloor = offset;
        }

        private void seekToEntryOffset(long expectedEntryId) throws IOException, BKException {
            learnedOffsetFloorKnown = false;
            Long cachedPreciseIndex = entryOffsetsCache.getIfPresent(ledgerId, expectedEntryId);
            if (cachedPreciseIndex != null) {
                inputStream.seek(cachedPreciseIndex);
                return;
            }
            OffloadIndexEntry indexOfNearestEntry = index.getIndexEntryForEntry(expectedEntryId);
            if (indexOfNearestEntry.getEntryId() == expectedEntryId) {
                inputStream.seek(indexOfNearestEntry.getDataOffset());
                return;
            }
            Map.Entry<Long, Long> learned = learnedOffsets.floorEntry(expectedEntryId);
            if (learned != null && learned.getKey() < indexOfNearestEntry.getEntryId()) {
                learned = null;
            }
            if (learned != null && learned.getKey() == expectedEntryId) {
                inputStream.seek(learned.getValue());
                return;
            }
            long probeFloor = Math.max(indexOfNearestEntry.getEntryId(), expectedEntryId - MAX_OFFSET_PROBE);
            if (learned != null) {
                probeFloor = Math.max(probeFloor, learned.getKey() + 1);
            }
            for (long probe = expectedEntryId - 1; probe >= probeFloor; probe--) {
                Long cachedOffset = entryOffsetsCache.getIfPresent(ledgerId, probe);
                if (cachedOffset != null) {
                    inputStream.seek(cachedOffset);
                    skipPreviousEntry(probe, expectedEntryId);
                    return;
                }
            }
            if (learned != null) {
                inputStream.seek(learned.getValue());
                skipPreviousEntry(learned.getKey(), expectedEntryId);
                return;
            }
            if (indexOfNearestEntry.getEntryId() < expectedEntryId) {
                inputStream.seek(indexOfNearestEntry.getDataOffset());
                skipPreviousEntry(indexOfNearestEntry.getEntryId(), expectedEntryId);
            } else {
                throw new BKException.BKUnexpectedConditionException();
            }
        }
    }

    @Override
    public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
        CompletableFuture<LedgerEntries> promise = new CompletableFuture<>();
        PENDING_READ_UPDATER.incrementAndGet(this);
        promise.whenComplete((__, ex) -> {
            lastAccessTimestamp = System.currentTimeMillis();
            PENDING_READ_UPDATER.decrementAndGet(OpenDALBackedReadHandleImpl.this);
        });
        executor.execute(new ReadTask(firstEntry, lastEntry, promise));
        return promise;
    }

    @Override
    public CompletableFuture<LedgerEntries> readUnconfirmedAsync(long firstEntry, long lastEntry) {
        return readAsync(firstEntry, lastEntry);
    }

    @Override
    public CompletableFuture<Long> readLastAddConfirmedAsync() {
        return CompletableFuture.completedFuture(getLastAddConfirmed());
    }

    @Override
    public CompletableFuture<Long> tryReadLastAddConfirmedAsync() {
        return CompletableFuture.completedFuture(getLastAddConfirmed());
    }

    @Override
    public long getLastAddConfirmed() {
        return getLedgerMetadata().getLastEntryId();
    }

    @Override
    public long getLength() {
        return getLedgerMetadata().getLength();
    }

    @Override
    public boolean isClosed() {
        return getLedgerMetadata().isClosed();
    }

    @Override
    public CompletableFuture<LastConfirmedAndEntry> readLastAddConfirmedAndEntryAsync(long entryId,
                                                                                      long timeOutInMillis,
                                                                                      boolean parallel) {
        CompletableFuture<LastConfirmedAndEntry> promise = new CompletableFuture<>();
        promise.completeExceptionally(new UnsupportedOperationException());
        return promise;
    }

    public static ReadHandle open(ScheduledExecutorService executor,
                                  Operator operator, String key, String indexKey,
                                  boolean validateUserMetadata,
                                  long ledgerId, int readBufferSize,
                                  LedgerOffloaderStats offloaderStats, String managedLedgerName,
                                  OffsetsCache entryOffsetsCache)
            throws IOException, BKException.BKNoSuchLedgerExistsException {
        int retryCount = 3;
        OffloadIndexBlock index = null;
        IOException lastException = null;
        String topicName = managedLedgerName != null
                ? TopicName.fromPersistenceNamingEncoding(managedLedgerName) : null;
        Capability cap = operator.info.capability;
        boolean checkVersion = validateUserMetadata && cap.writeWithUserMetadata;

        while (retryCount-- > 0) {
            long readIndexStartTime = System.nanoTime();
            Metadata indexMeta;
            try {
                indexMeta = operator.stat(indexKey);
            } catch (OpenDALException e) {
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    log.error().attr("indexKey", indexKey).log("Index key not found in OpenDAL storage");
                    throw new BKException.BKNoSuchLedgerExistsException();
                }
                throw new IOException("Failed to stat index object " + indexKey, e);
            }
            if (checkVersion) {
                OpenDALDataBlockUtils.checkVersion(indexKey, indexMeta);
            }

            ReadOptions.ReadOptionsBuilder readOpt = ReadOptions.builder();
            if (cap.readWithIfMatch && indexMeta.etag != null) {
                readOpt.ifMatch(indexMeta.etag);
            }
            byte[] indexBytes;
            try {
                indexBytes = operator.read(indexKey, readOpt.build());
            } catch (OpenDALException e) {
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    throw new BKException.BKNoSuchLedgerExistsException();
                }
                lastException = new IOException("Failed to read index object " + indexKey, e);
                continue;
            }
            if (offloaderStats != null && topicName != null) {
                offloaderStats.recordReadOffloadIndexLatency(topicName,
                        System.nanoTime() - readIndexStartTime, TimeUnit.NANOSECONDS);
            }

            OffloadIndexBlockBuilder indexBuilder = OffloadIndexBlockBuilder.create();
            try (InputStream payloadStream = new ByteArrayInputStream(indexBytes)) {
                index = (OffloadIndexBlock) indexBuilder.fromStream(payloadStream);
            } catch (IOException e) {
                log.warn().attr("indexKey", indexKey).attr("retriesLeft", retryCount)
                        .exception(e).log("Failed to parse index block from OpenDAL index object");
                lastException = e;
                continue;
            }
            lastException = null;
            break;
        }
        if (lastException != null) {
            throw lastException;
        }

        // Validate data object userMetadata once on open and bind its ETag/version for range refills.
        String expectedEtag = null;
        String expectedVersion = null;
        if (checkVersion || cap.readWithIfMatch || cap.readWithIfVersionMatch) {
            try {
                Metadata dataMeta = operator.stat(key);
                if (checkVersion) {
                    OpenDALDataBlockUtils.checkVersion(key, dataMeta);
                }
                expectedEtag = dataMeta.etag;
                expectedVersion = dataMeta.version;
            } catch (OpenDALException e) {
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    throw new BKException.BKNoSuchLedgerExistsException();
                }
                throw new IOException("Failed to stat data object " + key, e);
            }
        }

        BackedInputStream inputStream = new OpenDALBackedInputStreamImpl(
                operator, key, index.getDataObjectLength(), readBufferSize,
                expectedEtag, expectedVersion, offloaderStats, managedLedgerName);

        return new OpenDALBackedReadHandleImpl(ledgerId, index, inputStream, executor, entryOffsetsCache);
    }

    @VisibleForTesting
    public State getState() {
        return this.state;
    }

    @Override
    public long lastAccessTimestamp() {
        return lastAccessTimestamp;
    }

    @Override
    public int getPendingRead() {
        return PENDING_READ_UPDATER.get(this);
    }
}
