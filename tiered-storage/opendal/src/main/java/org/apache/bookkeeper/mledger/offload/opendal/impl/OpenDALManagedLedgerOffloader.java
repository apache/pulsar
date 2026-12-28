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

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import lombok.CustomLog;
import lombok.NonNull;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.LedgerOffloader.OffloadHandle.OfferEntryResult;
import org.apache.bookkeeper.mledger.LedgerOffloaderStats;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.OffloadedLedgerMetadata;
import org.apache.bookkeeper.mledger.OffloadedLedgerMetadataConsumer;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.OffloadSegmentInfoImpl;
import org.apache.bookkeeper.mledger.offload.opendal.BlockAwareSegmentInputStream;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlock;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlock.IndexInputStream;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockBuilder;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockV2;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockV2Builder;
import org.apache.bookkeeper.mledger.offload.opendal.provider.OpenDALOffloadConfiguration;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.proto.OffloadSegment;
import org.apache.commons.lang3.StringUtils;
import org.apache.opendal.Capability;
import org.apache.opendal.ListOptions;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.OperatorOutputStream;
import org.apache.opendal.WriteOptions;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * Tiered Storage {@link LedgerOffloader} backed by Apache OpenDAL.
 */
@CustomLog
public class OpenDALManagedLedgerOffloader implements LedgerOffloader {

    private static final String MANAGED_LEDGER_NAME = "ManagedLedgerName";
    private static final String DEFAULT_BUCKET_KEY = "__default__";

    private final OrderedScheduler scheduler;
    private final OrderedScheduler readExecutor;
    private final OpenDALOffloadConfiguration config;
    private final OffloadPolicies policies;
    private final Map<String, String> userMetadata;
    private final OffsetsCache entryOffsetsCache;
    private final LedgerOffloaderStats offloaderStats;
    private final ConcurrentMap<String, Operator> operators = new ConcurrentHashMap<>();

    // Streaming offload state
    private OffloadSegmentInfoImpl segmentInfo;
    private final AtomicLong bufferLength = new AtomicLong(0);
    private final AtomicLong segmentLength = new AtomicLong(0);
    private final long maxBufferLength;
    private final ConcurrentLinkedQueue<Entry> offloadBuffer = new ConcurrentLinkedQueue<>();
    private CompletableFuture<OffloadResult> offloadResult;
    private volatile Position lastOfferedPosition = PositionFactory.LATEST;
    private final Duration maxSegmentCloseTime;
    private final long minSegmentCloseTimeMillis;
    private final long segmentBeginTimeMillis;
    private final long maxSegmentLength;
    private final int streamingBlockSize;
    private volatile ManagedLedger ml;
    private OffloadIndexBlockV2Builder streamingIndexBuilder;
    private OperatorOutputStream streamingOutputStream;
    private String streamingDataBlockKey;
    private String streamingDataIndexKey;

    public static OpenDALManagedLedgerOffloader create(OpenDALOffloadConfiguration config,
                                                       Map<String, String> userMetadata,
                                                       OrderedScheduler scheduler,
                                                       OrderedScheduler readExecutor,
                                                       LedgerOffloaderStats offloaderStats,
                                                       OffsetsCache entryOffsetsCache) {
        return new OpenDALManagedLedgerOffloader(config, scheduler, readExecutor,
                userMetadata, offloaderStats, entryOffsetsCache);
    }

    OpenDALManagedLedgerOffloader(OpenDALOffloadConfiguration config,
                                  OrderedScheduler scheduler,
                                  OrderedScheduler readExecutor,
                                  Map<String, String> userMetadata,
                                  LedgerOffloaderStats offloaderStats,
                                  OffsetsCache entryOffsetsCache) {
        this.scheduler = scheduler;
        this.readExecutor = readExecutor;
        this.config = config;
        this.userMetadata = userMetadata != null ? userMetadata : Collections.emptyMap();
        Properties properties = new Properties();
        properties.putAll(config.getConfigProperties());
        this.policies = OffloadPoliciesImpl.create(properties);
        this.streamingBlockSize = config.getMinBlockSizeInBytes();
        this.maxSegmentCloseTime = Duration.ofSeconds(config.getMaxSegmentTimeInSecond());
        this.maxSegmentLength = config.getMaxSegmentSizeInBytes();
        this.minSegmentCloseTimeMillis = Duration.ofSeconds(config.getMinSegmentTimeInSecond()).toMillis();
        this.maxBufferLength = Math.max(config.getWriteBufferSizeInBytes(), config.getMinBlockSizeInBytes());
        this.entryOffsetsCache = entryOffsetsCache;
        this.segmentBeginTimeMillis = System.currentTimeMillis();
        this.offloaderStats = offloaderStats;

        log.debug().attr("driver", config.getDriver())
                .attr("scheme", config.getScheme())
                .attr("bucket", config.getBucket())
                .attr("endpoint", config.getServiceEndpoint())
                .attr("region", config.getRegion())
                .log("Constructed OpenDAL offload driver");
    }

    private Operator getOperator(Map<String, String> offloadDriverMetadata) {
        String bucketOverride = null;
        if (offloadDriverMetadata != null) {
            String metaBucket = offloadDriverMetadata.get(OpenDALOffloadConfiguration.METADATA_FIELD_BUCKET);
            if (StringUtils.isNotBlank(metaBucket) && !metaBucket.equals(config.getBucket())) {
                bucketOverride = metaBucket;
            }
        }
        String cacheKey = bucketOverride != null ? bucketOverride : DEFAULT_BUCKET_KEY;
        final String resolvedBucket = bucketOverride;
        return operators.computeIfAbsent(cacheKey, k -> config.createOperator(resolvedBucket));
    }

    @Override
    public String getOffloadDriverName() {
        return config.getDriver();
    }

    @Override
    public Map<String, String> getOffloadDriverMetadata() {
        return config.getOffloadDriverMetadata();
    }

    @Override
    public CompletableFuture<Void> checkStorageAsync(Duration timeout) {
        return FutureUtil.supplySafely(() -> CompletableFuture.runAsync(() -> {
            try (Operator diagnosticOp = config.createDiagnosticOperator(timeout)) {
                String key = "pulsar-offload-check-" + UUID.randomUUID();
                try {
                    diagnosticOp.write(key, new byte[] {0});
                } finally {
                    try {
                        diagnosticOp.delete(key);
                    } catch (Throwable cleanupError) {
                        log.warn().attr("key", key).exception(cleanupError)
                                .log("Failed to clean up OpenDAL storage check probe object");
                    }
                }
            } catch (Exception error) {
                throw new CompletionException(error);
            }
        }, scheduler));
    }

    private WriteOptions buildWriteOptions(Operator operator, Map<String, String> extraMetadata,
                                           String role, boolean multiPart) {
        Capability cap = operator.info.capability;
        WriteOptions.WriteOptionsBuilder builder = WriteOptions.builder();
        if (cap.writeWithUserMetadata) {
            builder.userMetadata(OpenDALDataBlockUtils.buildObjectUserMetadata(userMetadata, extraMetadata, role));
        }
        if (multiPart && cap.writeCanMulti) {
            builder.chunk(config.getMaxBlockSizeInBytes());
            builder.concurrent(config.getWriteConcurrency());
        }
        return builder.build();
    }

    @Override
    public CompletableFuture<Void> offload(ReadHandle readHandle,
                                           UUID uuid,
                                           Map<String, String> extraMetadata) {
        final String managedLedgerName = extraMetadata != null ? extraMetadata.get(MANAGED_LEDGER_NAME) : null;
        final String topicName = managedLedgerName != null
                ? TopicName.fromPersistenceNamingEncoding(managedLedgerName) : null;
        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.chooseThread(readHandle.getId()).execute(() -> {
            if (!readHandle.isClosed() || readHandle.getLastAddConfirmed() < 0) {
                promise.completeExceptionally(
                        new IllegalArgumentException("An empty or open ledger should never be offloaded"));
                return;
            }
            Operator operator = getOperator(null);
            OffloadIndexBlockBuilder indexBuilder = OffloadIndexBlockBuilder.create()
                    .withLedgerMetadata(readHandle.getLedgerMetadata())
                    .withDataBlockHeaderLength(BlockAwareSegmentInputStreamImpl.getHeaderSize());
            String dataBlockKey = OpenDALDataBlockUtils.dataBlockOffloadKey(readHandle.getId(), uuid);
            String indexBlockKey = OpenDALDataBlockUtils.indexBlockOffloadKey(readHandle.getId(), uuid);

            long dataObjectLength = 0;
            OperatorOutputStream dataOut = null;
            try {
                WriteOptions dataWriteOptions = buildWriteOptions(operator, extraMetadata, "data", true);
                dataOut = operator.createOutputStream(dataBlockKey, dataWriteOptions);

                long startEntry = 0;
                int partId = 1;
                long entryBytesWritten = 0;
                long ledgerLength = readHandle.getLength();
                if (ledgerLength <= 0) {
                    ledgerLength = BlockAwareSegmentInputStreamImpl.readLedgerLength(
                            readHandle, this.offloaderStats, topicName);
                }

                while (startEntry <= readHandle.getLastAddConfirmed()) {
                    int blockSize = BlockAwareSegmentInputStreamImpl.calculateBlockSize(
                            config.getMaxBlockSizeInBytes(), readHandle, ledgerLength, startEntry, entryBytesWritten);

                    try (BlockAwareSegmentInputStream blockStream = new BlockAwareSegmentInputStreamImpl(
                            readHandle, startEntry, blockSize, this.offloaderStats, managedLedgerName)) {
                        long transferred = blockStream.transferTo(dataOut);
                        if (transferred != blockSize) {
                            throw new IOException(String.format(
                                    "Transferred %d bytes for data block %d of ledger %d, expected %d",
                                    transferred, partId, readHandle.getId(), blockSize));
                        }
                        indexBuilder.addBlock(startEntry, partId, blockSize);

                        if (blockStream.getEndEntryId() == -1) {
                            throw new IOException(String.format(
                                    "The data block of %d bytes starting at entry %d of ledger %d holds no entry",
                                    blockSize, startEntry, readHandle.getId()));
                        }
                        startEntry = blockStream.getEndEntryId() + 1;
                        entryBytesWritten += blockStream.getBlockEntryBytesCount();
                        partId++;
                        if (topicName != null) {
                            this.offloaderStats.recordOffloadBytes(topicName, blockStream.getBlockEntryBytesCount());
                        }
                    }
                    dataObjectLength += blockSize;
                }

                dataOut.close();
                dataOut = null;
                verifyUploadedDataObject(operator, dataBlockKey, dataObjectLength);
            } catch (Throwable t) {
                if (dataOut != null) {
                    try {
                        dataOut.abort();
                    } catch (Throwable abortErr) {
                        log.error().attr("key", dataBlockKey).exception(abortErr)
                                .log("Failed to abort OpenDAL upload");
                    }
                }
                if (topicName != null) {
                    this.offloaderStats.recordWriteToStorageError(topicName);
                    this.offloaderStats.recordOffloadError(topicName);
                }
                promise.completeExceptionally(t);
                return;
            }

            // Upload index block
            try (OffloadIndexBlock index = indexBuilder.withDataObjectLength(dataObjectLength).build();
                 IndexInputStream indexStream = index.toStream()) {
                byte[] indexBytes = indexStream.readAllBytes();
                WriteOptions indexWriteOptions = buildWriteOptions(operator, extraMetadata, "index", false);
                operator.write(indexBlockKey, indexBytes, indexWriteOptions);
                promise.complete(null);
            } catch (Throwable t) {
                try {
                    operator.delete(dataBlockKey);
                } catch (Throwable deleteErr) {
                    log.error().attr("key", dataBlockKey).exception(deleteErr)
                            .log("Failed to delete orphaned data object after index upload failure");
                }
                if (topicName != null) {
                    this.offloaderStats.recordWriteToStorageError(topicName);
                    this.offloaderStats.recordOffloadError(topicName);
                }
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    private void verifyUploadedDataObject(Operator operator, String dataBlockKey, long expectedLength)
            throws IOException {
        Metadata dataObject;
        try {
            dataObject = operator.stat(dataBlockKey);
        } catch (OpenDALException e) {
            throw new IOException("Uploaded data object missing after commit: " + dataBlockKey, e);
        }
        if (dataObject.contentLength != expectedLength) {
            throw new IOException(String.format(
                    "Uploaded data object %s has %d bytes, expected %d bytes",
                    dataBlockKey, dataObject.contentLength, expectedLength));
        }
    }

    @Override
    public CompletableFuture<OffloadHandle> streamingOffload(@NonNull ManagedLedger ml, UUID uuid, long beginLedger,
                                                             long beginEntry,
                                                             Map<String, String> driverMetadata) {
        if (this.ml != null) {
            return CompletableFuture.failedFuture(new RuntimeException("streamingOffload should only be called once"));
        }
        try {
            this.ml = ml;
            this.segmentInfo = new OffloadSegmentInfoImpl(uuid, beginLedger, beginEntry, config.getDriver(),
                    driverMetadata);
            this.offloadResult = new CompletableFuture<>();
            Operator operator = getOperator(null);
            this.streamingIndexBuilder = OffloadIndexBlockV2Builder.create();
            this.streamingDataBlockKey = segmentInfo.uuid.toString();
            this.streamingDataIndexKey = OpenDALDataBlockUtils.indexBlockOffloadKey(segmentInfo.uuid);
            WriteOptions writeOptions = buildWriteOptions(operator, null, "data", true);
            this.streamingOutputStream = operator.createOutputStream(streamingDataBlockKey, writeOptions);

            scheduler.chooseThread(segmentInfo).execute(() -> streamingOffloadLoop(1, 0));
            scheduler.schedule(this::closeSegment, maxSegmentCloseTime.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }

        return CompletableFuture.completedFuture(new OffloadHandle() {
            @Override
            public Position lastOffered() {
                return lastOfferedPosition;
            }

            @Override
            public CompletableFuture<Position> lastOfferedAsync() {
                return CompletableFuture.completedFuture(lastOffered());
            }

            @Override
            public OfferEntryResult offerEntry(Entry entry) {
                return OpenDALManagedLedgerOffloader.this.offerEntry(entry);
            }

            @Override
            public CompletableFuture<OfferEntryResult> offerEntryAsync(Entry entry) {
                return CompletableFuture.completedFuture(offerEntry(entry));
            }

            @Override
            public CompletableFuture<OffloadResult> getOffloadResultAsync() {
                return offloadResult;
            }

            @Override
            public boolean close() {
                return closeSegment();
            }
        });
    }

    private void streamingOffloadLoop(int partId, long dataObjectLength) {
        if (segmentInfo.isClosed() && offloadBuffer.isEmpty()) {
            buildIndexAndCompleteResult(dataObjectLength);
        } else if ((segmentInfo.isClosed() && !offloadBuffer.isEmpty())
                || bufferLength.get() >= streamingBlockSize) {
            List<Entry> entries = new LinkedList<>();
            int blockEntrySize = 0;
            final Entry firstEntry = offloadBuffer.poll();
            entries.add(firstEntry);
            bufferLength.addAndGet(-firstEntry.getLength());
            blockEntrySize += firstEntry.getLength();
            long blockLedgerId = firstEntry.getLedgerId();
            long blockEntryId = firstEntry.getEntryId();

            while (!offloadBuffer.isEmpty() && offloadBuffer.peek().getLedgerId() == blockLedgerId
                    && blockEntrySize <= streamingBlockSize) {
                final Entry entryInBlock = offloadBuffer.poll();
                final int entrySize = entryInBlock.getLength();
                bufferLength.addAndGet(-entrySize);
                blockEntrySize += entrySize;
                entries.add(entryInBlock);
            }
            final int blockSize = BufferedOffloadStream
                    .calculateBlockSize(streamingBlockSize, entries.size(), blockEntrySize);
            if (buildBlockAndUpload(blockSize, entries, blockLedgerId, blockEntryId, partId)) {
                streamingOffloadLoop(partId + 1, dataObjectLength + blockSize);
            }
        } else {
            scheduler.chooseThread(segmentInfo)
                    .schedule(() -> streamingOffloadLoop(partId, dataObjectLength), 100, TimeUnit.MILLISECONDS);
        }
    }

    private boolean buildBlockAndUpload(int blockSize, List<Entry> entries, long blockLedgerId,
                                        long beginEntryId, int partId) {
        try (BufferedOffloadStream payloadStream = new BufferedOffloadStream(
                blockSize, entries, blockLedgerId, beginEntryId)) {
            payloadStream.transferTo(streamingOutputStream);
            streamingIndexBuilder.withDataBlockHeaderLength(StreamingDataBlockHeaderImpl.getDataStartOffset());
            streamingIndexBuilder.addBlock(blockLedgerId, beginEntryId, partId, blockSize);
            final LedgerInfo ledgerInfo = ml.getLedgerInfo(blockLedgerId).get();
            final LedgerInfo ledgerInfoCopy = new LedgerInfo();
            if (ledgerInfo != null) {
                ledgerInfoCopy.copyFrom(ledgerInfo);
            }
            if (!ledgerInfoCopy.hasEntries() || ledgerInfoCopy.getEntries() == 0) {
                ledgerInfoCopy.setEntries(payloadStream.getEndEntryId() + 1);
            }
            streamingIndexBuilder.addLedgerMeta(blockLedgerId, ledgerInfoCopy);
            return true;
        } catch (Throwable e) {
            try {
                streamingOutputStream.abort();
            } catch (Throwable abortErr) {
                log.error().exception(abortErr).log("Failed to abort streaming OpenDAL upload");
            }
            offloadResult.completeExceptionally(e);
            return false;
        }
    }

    private void buildIndexAndCompleteResult(long dataObjectLength) {
        Operator operator = getOperator(null);
        try {
            streamingOutputStream.close();
            verifyUploadedDataObject(operator, streamingDataBlockKey, dataObjectLength);
            streamingIndexBuilder.withDataObjectLength(dataObjectLength);
            streamingIndexBuilder.withDataBlockHeaderLength(StreamingDataBlockHeaderImpl.getDataStartOffset());
            try (OffloadIndexBlockV2 index = streamingIndexBuilder.buildV2();
                 IndexInputStream indexStream = index.toStream()) {
                byte[] indexBytes = indexStream.readAllBytes();
                WriteOptions indexWriteOptions = buildWriteOptions(operator, null, "index", false);
                operator.write(streamingDataIndexKey, indexBytes, indexWriteOptions);
                offloadResult.complete(segmentInfo.result());
            }
        } catch (Throwable e) {
            offloadResult.completeExceptionally(e);
        }
    }

    private synchronized OfferEntryResult offerEntry(Entry entry) {
        if (segmentInfo.isClosed()) {
            return OfferEntryResult.FAIL_SEGMENT_CLOSED;
        } else if (maxBufferLength <= bufferLength.get()) {
            return OfferEntryResult.FAIL_BUFFER_FULL;
        } else {
            final EntryImpl entryImpl = EntryImpl
                    .create(entry.getLedgerId(), entry.getEntryId(), entry.getDataBuffer());
            offloadBuffer.add(entryImpl);
            bufferLength.getAndAdd(entryImpl.getLength());
            segmentLength.getAndAdd(entryImpl.getLength());
            lastOfferedPosition = entryImpl.getPosition();
            if (segmentLength.get() >= maxSegmentLength
                    && System.currentTimeMillis() - segmentBeginTimeMillis >= minSegmentCloseTimeMillis) {
                closeSegment();
            }
            return OfferEntryResult.SUCCESS;
        }
    }

    private synchronized boolean closeSegment() {
        final boolean result = !segmentInfo.isClosed();
        this.segmentInfo.closeSegment(lastOfferedPosition.getLedgerId(), lastOfferedPosition.getEntryId());
        return result;
    }

    @Override
    public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uid,
                                                       Map<String, String> offloadDriverMetadata) {
        CompletableFuture<ReadHandle> promise = new CompletableFuture<>();
        String key = OpenDALDataBlockUtils.dataBlockOffloadKey(ledgerId, uid);
        String indexKey = OpenDALDataBlockUtils.indexBlockOffloadKey(ledgerId, uid);
        String managedLedgerName = offloadDriverMetadata != null
                ? offloadDriverMetadata.get(MANAGED_LEDGER_NAME) : null;
        readExecutor.chooseThread(ledgerId).execute(() -> {
            try {
                Operator operator = getOperator(offloadDriverMetadata);
                promise.complete(OpenDALBackedReadHandleImpl.open(
                        readExecutor.chooseThread(ledgerId),
                        operator, key, indexKey, true,
                        ledgerId, config.getReadBufferSizeInBytes(),
                        this.offloaderStats, managedLedgerName, this.entryOffsetsCache));
            } catch (Throwable t) {
                log.error().exception(t).log("Failed readOffloaded");
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    @Override
    public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, OffloadContext ledgerContext,
                                                       Map<String, String> offloadDriverMetadata) {
        CompletableFuture<ReadHandle> promise = new CompletableFuture<>();
        List<String> keys = new LinkedList<>();
        List<String> indexKeys = new LinkedList<>();
        for (int i = 0; i < ledgerContext.getOffloadSegmentsCount(); i++) {
            OffloadSegment seg = ledgerContext.getOffloadSegmentAt(i);
            final UUID uuid = new UUID(seg.getUidMsb(), seg.getUidLsb());
            keys.add(uuid.toString());
            indexKeys.add(OpenDALDataBlockUtils.indexBlockOffloadKey(uuid));
        }
        String managedLedgerName = offloadDriverMetadata != null
                ? offloadDriverMetadata.get(MANAGED_LEDGER_NAME) : null;
        readExecutor.chooseThread(ledgerId).execute(() -> {
            try {
                Operator operator = getOperator(offloadDriverMetadata);
                promise.complete(OpenDALBackedReadHandleImplV2.open(
                        readExecutor.chooseThread(ledgerId),
                        operator, keys, indexKeys, true,
                        ledgerId, config.getReadBufferSizeInBytes(),
                        this.offloaderStats, managedLedgerName));
            } catch (Throwable t) {
                log.error().exception(t).log("Failed readOffloaded v2");
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    @Override
    public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uid,
                                                   Map<String, String> offloadDriverMetadata) {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.chooseThread(ledgerId).execute(() -> {
            try {
                Operator operator = getOperator(offloadDriverMetadata);
                operator.delete(OpenDALDataBlockUtils.dataBlockOffloadKey(ledgerId, uid));
                operator.delete(OpenDALDataBlockUtils.indexBlockOffloadKey(ledgerId, uid));
                promise.complete(null);
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to delete offloaded objects");
                promise.completeExceptionally(t);
            }
        });
        return promise.whenComplete((__, t) -> {
            if (this.ml != null) {
                this.offloaderStats.recordDeleteOffloadOps(
                        TopicName.fromPersistenceNamingEncoding(this.ml.getName()), t == null);
            }
        });
    }

    @Override
    public CompletableFuture<Void> deleteOffloaded(UUID uid, Map<String, String> offloadDriverMetadata) {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.execute(() -> {
            try {
                Operator operator = getOperator(offloadDriverMetadata);
                operator.delete(uid.toString());
                operator.delete(OpenDALDataBlockUtils.indexBlockOffloadKey(uid));
                promise.complete(null);
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to delete streaming offloaded objects");
                promise.completeExceptionally(t);
            }
        });
        return promise.whenComplete((__, t) -> {
            if (this.ml != null) {
                this.offloaderStats.recordDeleteOffloadOps(
                        TopicName.fromPersistenceNamingEncoding(this.ml.getName()), t == null);
            }
        });
    }

    @Override
    public OffloadPolicies getOffloadPolicies() {
        return this.policies;
    }

    @Override
    public void close() {
        for (Operator op : operators.values()) {
            if (op != null) {
                op.close();
            }
        }
        operators.clear();
    }

    @Override
    public void scanLedgers(OffloadedLedgerMetadataConsumer consumer,
                            Map<String, String> offloadDriverMetadata) throws ManagedLedgerException {
        Operator operator = getOperator(offloadDriverMetadata);
        String bucketName = config.getBucket() != null ? config.getBucket() : config.getRoot();
        // Fully qualified to avoid simple-name collision with org.apache.bookkeeper.mledger.Entry.
        List<org.apache.opendal.Entry> entries = operator.list("", ListOptions.builder().recursive(true).build());
        for (org.apache.opendal.Entry entry : entries) {
            Metadata md = entry.metadata;
            if (md == null || !md.isFile()) {
                continue;
            }
            String name = entry.path;
            Long ledgerId = OpenDALDataBlockUtils.parseLedgerId(name);
            String contextUuid = OpenDALDataBlockUtils.parseContextUuid(name, ledgerId);
            long lastModified = md.lastModified != null ? md.lastModified.toEpochMilli() : 0L;
            Map<String, String> entryUserMeta = md.userMetadata != null ? md.userMetadata : Collections.emptyMap();
            OffloadedLedgerMetadata offloadedLedgerMetadata = OffloadedLedgerMetadata.builder()
                    .name(name)
                    .bucketName(bucketName)
                    .uuid(contextUuid)
                    .ledgerId(ledgerId != null ? ledgerId : -1)
                    .lastModified(lastModified)
                    .size(md.contentLength)
                    .userMetadata(entryUserMeta)
                    .build();
            try {
                if (!consumer.accept(offloadedLedgerMetadata)) {
                    return;
                }
            } catch (Exception err) {
                if (err instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw ManagedLedgerException.getManagedLedgerException(err);
            }
        }
    }
}
