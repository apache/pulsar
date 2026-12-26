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
package org.apache.bookkeeper.mledger.offload.jcloud.impl;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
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
import org.apache.bookkeeper.mledger.offload.jcloud.BlockAwareSegmentInputStream;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlock;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlock.IndexInputStream;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlockBuilder;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlockV2;
import org.apache.bookkeeper.mledger.offload.jcloud.OffloadIndexBlockV2Builder;
import org.apache.bookkeeper.mledger.offload.jcloud.provider.BlobStoreLocation;
import org.apache.bookkeeper.mledger.offload.jcloud.provider.TieredStorageConfiguration;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.mledger.proto.OffloadSegment;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.jclouds.blobstore.BlobStore;
import org.jclouds.blobstore.BlobStoreContext;
import org.jclouds.blobstore.domain.Blob;
import org.jclouds.blobstore.domain.BlobBuilder;
import org.jclouds.blobstore.domain.BlobMetadata;
import org.jclouds.blobstore.domain.MultipartPart;
import org.jclouds.blobstore.domain.MultipartUpload;
import org.jclouds.blobstore.domain.PageSet;
import org.jclouds.blobstore.domain.StorageMetadata;
import org.jclouds.blobstore.domain.StorageType;
import org.jclouds.blobstore.options.ListContainerOptions;
import org.jclouds.blobstore.options.PutOptions;
import org.jclouds.domain.Location;
import org.jclouds.domain.LocationBuilder;
import org.jclouds.domain.LocationScope;
import org.jclouds.io.Payload;
import org.jclouds.io.Payloads;
import org.jclouds.io.payloads.InputStreamPayload;

/**
 * Tiered Storage Offloader that is backed by a JCloud Blob Store.
 * <p>
 * The constructor takes an instance of TieredStorageConfiguration, which
 * contains all of the configuration data necessary to connect to a JCloud
 * Provider service.
 * </p>
 */
@CustomLog
public class BlobStoreManagedLedgerOffloader implements LedgerOffloader {

    private static final String MANAGED_LEDGER_NAME = "ManagedLedgerName";

    private final OrderedScheduler scheduler;
    private final OrderedScheduler readExecutor;
    private final TieredStorageConfiguration config;
    private final OffloadPolicies policies;
    private final Location writeLocation;

    // metadata to be stored as part of the offloaded ledger metadata
    private final Map<String, String> userMetadata;

    private final ConcurrentMap<BlobStoreLocation, BlobStore> blobStores = new ConcurrentHashMap<>();
    private OffloadSegmentInfoImpl segmentInfo;
    private final AtomicLong bufferLength = new AtomicLong(0);
    private final AtomicLong segmentLength = new AtomicLong(0);
    private final long maxBufferLength;
    private final OffsetsCache entryOffsetsCache;
    // Shared by the offloaders of the factory; null without one
    private final OffloadedDataChunkCache dataChunkCache;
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
    private final LedgerOffloaderStats offloaderStats;

    public static BlobStoreManagedLedgerOffloader create(TieredStorageConfiguration config,
                                                         Map<String, String> userMetadata,
                                                         OrderedScheduler scheduler,
                                                         OrderedScheduler readExecutor,
                                                         LedgerOffloaderStats offloaderStats,
                                                         OffsetsCache entryOffsetsCache)
            throws IOException {
        return create(config, userMetadata, scheduler, readExecutor, offloaderStats, entryOffsetsCache, null);
    }

    public static BlobStoreManagedLedgerOffloader create(TieredStorageConfiguration config,
                                                         Map<String, String> userMetadata,
                                                         OrderedScheduler scheduler,
                                                         OrderedScheduler readExecutor,
                                                         LedgerOffloaderStats offloaderStats,
                                                         OffsetsCache entryOffsetsCache,
                                                         OffloadedDataChunkCache dataChunkCache)
            throws IOException {

        return new BlobStoreManagedLedgerOffloader(config, scheduler, readExecutor,
                userMetadata, offloaderStats, entryOffsetsCache, dataChunkCache);
    }

    BlobStoreManagedLedgerOffloader(TieredStorageConfiguration config, OrderedScheduler scheduler,
                                    OrderedScheduler readExecutor,
                                    Map<String, String> userMetadata, LedgerOffloaderStats offloaderStats,
                                    OffsetsCache entryOffsetsCache) {
        this(config, scheduler, readExecutor, userMetadata, offloaderStats, entryOffsetsCache, null);
    }

    BlobStoreManagedLedgerOffloader(TieredStorageConfiguration config, OrderedScheduler scheduler,
                                    OrderedScheduler readExecutor,
                                    Map<String, String> userMetadata, LedgerOffloaderStats offloaderStats,
                                    OffsetsCache entryOffsetsCache, OffloadedDataChunkCache dataChunkCache) {
        this.scheduler = scheduler;
        this.readExecutor = readExecutor;
        this.userMetadata = userMetadata;
        this.config = config;
        Properties properties = new Properties();
        properties.putAll(config.getConfigProperties());
        this.policies = OffloadPoliciesImpl.create(properties);
        this.streamingBlockSize = config.getMinBlockSizeInBytes();
        this.maxSegmentCloseTime = Duration.ofSeconds(config.getMaxSegmentTimeInSecond());
        this.maxSegmentLength = config.getMaxSegmentSizeInBytes();
        this.minSegmentCloseTimeMillis = Duration.ofSeconds(config.getMinSegmentTimeInSecond()).toMillis();
        //ensure buffer can have enough content to fill a block
        this.maxBufferLength = Math.max(config.getWriteBufferSizeInBytes(), config.getMinBlockSizeInBytes());
        this.entryOffsetsCache = entryOffsetsCache;
        this.dataChunkCache = dataChunkCache;
        this.segmentBeginTimeMillis = System.currentTimeMillis();
        if (!Strings.isNullOrEmpty(config.getRegion())) {
            this.writeLocation = new LocationBuilder()
                    .scope(LocationScope.REGION)
                    .id(config.getRegion())
                    .description(config.getRegion())
                    .build();
        } else {
            this.writeLocation = null;
        }

        log.info().attr("driver", config.getProvider().getDriver())
                .attr("host", config.getServiceEndpoint())
                .attr("container", config.getBucket())
                .attr("region", config.getRegion())
                .log("Constructed offload driver");

        this.offloaderStats = offloaderStats;
        log.info("The ledger offloader was created.");
    }

    private BlobStore getBlobStore(BlobStoreLocation blobStoreLocation) {
        return blobStores.computeIfAbsent(blobStoreLocation, location -> {
            log.info().attr("location", location).log("Creating blob store");
            return config.getBlobStore();
        });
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
            Thread thread = Thread.currentThread();
            ClassLoader previousClassLoader = thread.getContextClassLoader();
            thread.setContextClassLoader(BlobStoreManagedLedgerOffloader.class.getClassLoader());
            try {
                BlobStore store = config.forStorageCheck(timeout).getBlobStore();
                try (BlobStoreContext context = store.getContext()) {
                    String bucket = config.getBucket();
                    if (!store.containerExists(bucket)) {
                        throw new IOException("Offload storage bucket does not exist: " + bucket);
                    }
                    String key = "pulsar-offload-check-" + UUID.randomUUID();
                    // A failed upload may still have created the object. Always attempt deletion and preserve
                    // the upload failure if cleanup also fails.
                    try (AutoCloseable cleanup = () -> store.removeBlob(bucket, key)) {
                        store.putBlob(bucket, store.blobBuilder(key).payload(new byte[] {0}).build());
                    }
                }
            } catch (Exception error) {
                throw new CompletionException(error);
            } finally {
                thread.setContextClassLoader(previousClassLoader);
            }
        }, scheduler));
    }

    /**
     * Upload the DataBlocks associated with the given ReadHandle using MultiPartUpload,
     * Creating indexBlocks for each corresponding DataBlock that is uploaded.
     */
    @Override
    public CompletableFuture<Void> offload(ReadHandle readHandle,
                                           UUID uuid,
                                           Map<String, String> extraMetadata) {
        final String managedLedgerName = extraMetadata.get(MANAGED_LEDGER_NAME);
        final String topicName = TopicName.fromPersistenceNamingEncoding(managedLedgerName);
        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.chooseThread(readHandle.getId()).execute(() -> {
            final BlobStore writeBlobStore = getBlobStore(config.getBlobStoreLocation());
            log.info().attr("ledgerId", readHandle.getId()).attr("uuid", uuid)
                    .attr("extraMetadata", extraMetadata)
                    .attr("location", config.getBlobStoreLocation())
                    .log("Starting offload");
            if (!readHandle.isClosed() || readHandle.getLastAddConfirmed() < 0) {
                promise.completeExceptionally(
                        new IllegalArgumentException("An empty or open ledger should never be offloaded"));
                return;
            }
            if (readHandle.getLength() <= 0) {
                log.warn().attr("topic", topicName).attr("ledgerId", readHandle.getId())
                        .attr("entries", readHandle.getLastAddConfirmed() + 1)
                        .log("Ledger has zero length but contains entries, reading the entries to get the length");
            }
            OffloadIndexBlockBuilder indexBuilder = OffloadIndexBlockBuilder.create()
                .withLedgerMetadata(readHandle.getLedgerMetadata())
                .withDataBlockHeaderLength(BlockAwareSegmentInputStreamImpl.getHeaderSize());
            String dataBlockKey = DataBlockUtils.dataBlockOffloadKey(readHandle.getId(), uuid);
            String indexBlockKey = DataBlockUtils.indexBlockOffloadKey(readHandle.getId(), uuid);
            log.info().attr("ledgerId", readHandle.getId()).attr("dataBlockKey", dataBlockKey)
                    .attr("indexBlockKey", indexBlockKey).log("Offloading ledger");

            MultipartUpload mpu = null;
            List<MultipartPart> parts = Lists.newArrayList();

            // init multi part upload for data block.
            try {
                BlobBuilder blobBuilder = writeBlobStore.blobBuilder(dataBlockKey);
                Map<String, String> objectMetadata = new HashMap<>(userMetadata);
                objectMetadata.put("role", "data");
                if (extraMetadata != null) {
                   objectMetadata.putAll(extraMetadata);
                }
                DataBlockUtils.addVersionInfo(blobBuilder, objectMetadata);
                Blob blob = blobBuilder.build();
                log.info().attr("bucket", config.getBucket())
                        .attr("metadata", blob.getMetadata())
                        .log("Initiating multipart upload");
                mpu = writeBlobStore.initiateMultipartUpload(config.getBucket(), blob.getMetadata(), new PutOptions());
            } catch (Throwable t) {
                promise.completeExceptionally(t);
                return;
            }

            long dataObjectLength = 0;
            // start multi part upload for data block.
            try {
                long startEntry = 0;
                int partId = 1;
                long start = System.nanoTime();
                long entryBytesWritten = 0;
                long ledgerLength = readHandle.getLength();
                if (ledgerLength <= 0) {
                    ledgerLength = BlockAwareSegmentInputStreamImpl.readLedgerLength(
                            readHandle, this.offloaderStats, topicName);
                    log.info().attr("topic", topicName).attr("ledgerId", readHandle.getId())
                            .attr("ledgerLength", ledgerLength)
                            .attr("elapsedMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                            .log("Read the entries of the zero-length ledger to get the length");
                }
                while (startEntry <= readHandle.getLastAddConfirmed()) {
                    int blockSize = BlockAwareSegmentInputStreamImpl.calculateBlockSize(
                            config.getMaxBlockSizeInBytes(), readHandle, ledgerLength, startEntry, entryBytesWritten);

                    try (BlockAwareSegmentInputStream blockStream = new BlockAwareSegmentInputStreamImpl(
                            readHandle, startEntry, blockSize, this.offloaderStats, managedLedgerName)) {

                        Payload partPayload = Payloads.newInputStreamPayload(blockStream);
                        partPayload.getContentMetadata().setContentLength((long) blockSize);
                        partPayload.getContentMetadata().setContentType("application/octet-stream");
                        parts.add(writeBlobStore.uploadMultipartPart(mpu, partId, partPayload));
                        log.debug().attr("container", config.getBucket())
                                .attr("blobName", dataBlockKey).attr("partId", partId)
                                .attr("mpuId", mpu.id()).log("Uploaded multipart part");

                        indexBuilder.addBlock(startEntry, partId, blockSize);

                        if (blockStream.getEndEntryId() == -1) {
                            throw new IOException(String.format("The data block of %d bytes that starts at entry %d"
                                    + " of ledger %d holds no entry, and the last entry of the ledger is %d."
                                    + " The ledger length %d is smaller than the entries of the ledger, or the"
                                    + " entry does not fit into a data block of at most %d bytes",
                                    blockSize, startEntry, readHandle.getId(), readHandle.getLastAddConfirmed(),
                                    ledgerLength, config.getMaxBlockSizeInBytes()));
                        }
                        startEntry = blockStream.getEndEntryId() + 1;
                        entryBytesWritten += blockStream.getBlockEntryBytesCount();
                        partId++;
                        this.offloaderStats.recordOffloadBytes(topicName, blockStream.getBlockEntryBytesCount());
                    }

                    dataObjectLength += blockSize;
                }

                String etag = writeBlobStore.completeMultipartUpload(mpu, parts);
                verifyUploadedDataObject(writeBlobStore, dataBlockKey, parts, etag);
                log.info().attr("ledgerId", readHandle.getId()).attr("etag", etag)
                        .log("Upload finished");
                mpu = null;
            } catch (Throwable t) {
                try {
                    if (mpu != null) {
                        writeBlobStore.abortMultipartUpload(mpu);
                    }
                } catch (Throwable throwable) {
                    log.error().attr("bucket", config.getBucket())
                            .attr("key", dataBlockKey).attr("uploadId", mpu.id())
                            .exception(throwable)
                            .log("Failed to abort multipart upload");
                }
                this.offloaderStats.recordWriteToStorageError(topicName);
                this.offloaderStats.recordOffloadError(topicName);
                promise.completeExceptionally(t);
                return;
            }

            // upload index block
            try (OffloadIndexBlock index = indexBuilder.withDataObjectLength(dataObjectLength).build();
                 IndexInputStream indexStream = index.toStream()) {
                // write the index block
                BlobBuilder blobBuilder = writeBlobStore.blobBuilder(indexBlockKey);
                Map<String, String> objectMetadata = new HashMap<>(userMetadata);
                objectMetadata.put("role", "index");
                if (extraMetadata != null) {
                    objectMetadata.putAll(extraMetadata);
                }
                DataBlockUtils.addVersionInfo(blobBuilder, objectMetadata);
                Payload indexPayload = Payloads.newInputStreamPayload(indexStream);
                indexPayload.getContentMetadata().setContentLength(indexStream.getStreamSize());
                indexPayload.getContentMetadata().setContentType("application/octet-stream");

                Blob blob = blobBuilder
                        .payload(indexPayload)
                        .contentLength(indexStream.getStreamSize())
                    .build();
                writeBlobStore.putBlob(config.getBucket(), blob);
                promise.complete(null);
            } catch (Throwable t) {
                try {
                    writeBlobStore.removeBlob(config.getBucket(), dataBlockKey);
                } catch (Throwable throwable) {
                    log.error().attr("bucket", config.getBucket())
                            .attr("key", dataBlockKey).exception(throwable)
                            .log("Failed to delete object");
                }

                this.offloaderStats.recordWriteToStorageError(topicName);
                this.offloaderStats.recordOffloadError(topicName);
                promise.completeExceptionally(t);
                return;
            }
        });
        return promise;
    }

    /**
     * Checks that the blob store holds the data object with the length of the uploaded parts, after it reported
     * the multipart upload as completed. A blob store can report a failed completion as a success. S3 can answer
     * CompleteMultipartUpload with 200 OK and an error document in the body, and jclouds does not parse that
     * body for an error. A data object for which the blob store reports no length passes the check.
     *
     * <p>The check is correct only for a blob store with read-after-write consistency. A blob store without it
     * can report an existing data object as missing, and the offload then fails. The next offload attempt uses
     * a new key, so the blob store can report the data object of that attempt as missing too.
     */
    private void verifyUploadedDataObject(BlobStore blobStore, String dataBlockKey, List<MultipartPart> parts,
                                          String etag) throws IOException {
        BlobMetadata dataObject = blobStore.blobMetadata(config.getBucket(), dataBlockKey);
        if (dataObject == null) {
            throw new IOException(String.format("The blob store reported the multipart upload of data object %s"
                    + " in bucket %s as completed with ETag %s, but the data object does not exist",
                    dataBlockKey, config.getBucket(), etag));
        }
        long partsLength = parts.stream().mapToLong(MultipartPart::partSize).sum();
        Long dataObjectLength = dataObject.getContentMetadata().getContentLength();
        if (dataObjectLength != null && dataObjectLength != partsLength) {
            throw new IOException(String.format("The blob store reported the multipart upload of data object %s"
                    + " in bucket %s as completed with ETag %s, but the data object has %d bytes and the %d"
                    + " uploaded parts have %d bytes",
                    dataBlockKey, config.getBucket(), etag, dataObjectLength, parts.size(), partsLength));
        }
    }

    BlobStore blobStore;
    String streamingDataBlockKey;
    String streamingDataIndexKey;
    MultipartUpload streamingMpu = null;
    List<MultipartPart> streamingParts = Lists.newArrayList();

    @Override
    public CompletableFuture<OffloadHandle> streamingOffload(@NonNull ManagedLedger ml, UUID uuid, long beginLedger,
                                                             long beginEntry,
                                                             Map<String, String> driverMetadata) {
        if (this.ml != null) {
            log.error("streamingOffload should only be called once");
            final CompletableFuture<OffloadHandle> result = new CompletableFuture<>();
            result.completeExceptionally(new RuntimeException("streamingOffload should only be called once"));
        }

        this.ml = ml;
        this.segmentInfo = new OffloadSegmentInfoImpl(uuid, beginLedger, beginEntry, config.getDriver(),
                driverMetadata);
        log.debug().attr("beginLedger", beginLedger).attr("beginEntry", beginEntry)
                .log("Begin offload");
        this.offloadResult = new CompletableFuture<>();
        blobStore = getBlobStore(config.getBlobStoreLocation());
        streamingIndexBuilder = OffloadIndexBlockV2Builder.create();
        streamingDataBlockKey = segmentInfo.uuid.toString();
        streamingDataIndexKey = String.format("%s-index", segmentInfo.uuid);
        BlobBuilder blobBuilder = blobStore.blobBuilder(streamingDataBlockKey);
        DataBlockUtils.addVersionInfo(blobBuilder, userMetadata);
        Blob blob = blobBuilder.build();
        streamingMpu = blobStore
                .initiateMultipartUpload(config.getBucket(), blob.getMetadata(), new PutOptions());

        scheduler.chooseThread(segmentInfo).execute(() -> {
            log.info().attr("segment", segmentInfo).log("Start offloading segment");
            streamingOffloadLoop(1, 0);
        });
        scheduler.schedule(this::closeSegment, maxSegmentCloseTime.toMillis(), TimeUnit.MILLISECONDS);

        return CompletableFuture.completedFuture(new OffloadHandle() {
            @Override
            public Position lastOffered() {
                return BlobStoreManagedLedgerOffloader.this.lastOffered();
            }

            @Override
            public CompletableFuture<Position> lastOfferedAsync() {
                return CompletableFuture.completedFuture(lastOffered());
            }

            @Override
            public OfferEntryResult offerEntry(Entry entry) {
                return BlobStoreManagedLedgerOffloader.this.offerEntry(entry);
            }

            @Override
            public CompletableFuture<OfferEntryResult> offerEntryAsync(Entry entry) {
                return CompletableFuture.completedFuture(offerEntry(entry));
            }

            @Override
            public CompletableFuture<OffloadResult> getOffloadResultAsync() {
                return BlobStoreManagedLedgerOffloader.this.getOffloadResultAsync();
            }

            @Override
            public boolean close() {
                return BlobStoreManagedLedgerOffloader.this.closeSegment();
            }
        });
    }

    private void streamingOffloadLoop(int partId, int dataObjectLength) {
        log.debug().attr("partId", partId).attr("dataObjectLength", dataObjectLength)
                .log("Streaming offload loop");
        if (segmentInfo.isClosed() && offloadBuffer.isEmpty()) {
            buildIndexAndCompleteResult(dataObjectLength);
            offloadResult.complete(segmentInfo.result());
        } else if ((segmentInfo.isClosed() && !offloadBuffer.isEmpty())
                // last time to build and upload block
                || bufferLength.get() >= streamingBlockSize
            // buffer size full, build and upload block
        ) {
            List<Entry> entries = new LinkedList<>();
            int blockEntrySize = 0;
            final Entry firstEntry = offloadBuffer.poll();
            entries.add(firstEntry);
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
            buildBlockAndUpload(blockSize, entries, blockLedgerId, blockEntryId, partId);
            streamingOffloadLoop(partId + 1, dataObjectLength + blockSize);
        } else {
            log.debug().attr("partId", partId).attr("dataObjectLength", dataObjectLength)
                    .log("Not enough data, delaying schedule");
            scheduler.chooseThread(segmentInfo)
                    .schedule(() -> {
                        streamingOffloadLoop(partId, dataObjectLength);
                    }, 100, TimeUnit.MILLISECONDS);
        }
    }

    private void buildBlockAndUpload(int blockSize, List<Entry> entries, long blockLedgerId, long beginEntryId,
                                     int partId) {
        try (final BufferedOffloadStream payloadStream = new BufferedOffloadStream(blockSize, entries,
                blockLedgerId, beginEntryId)) {
            log.debug().attr("ledgerId", blockLedgerId).attr("beginEntryId", beginEntryId)
                    .log("Begin upload payload");
            Payload partPayload = Payloads.newInputStreamPayload(payloadStream);
            partPayload.getContentMetadata().setContentType("application/octet-stream");
            streamingParts.add(blobStore.uploadMultipartPart(streamingMpu, partId, partPayload));
            streamingIndexBuilder.withDataBlockHeaderLength(StreamingDataBlockHeaderImpl.getDataStartOffset());
            streamingIndexBuilder.addBlock(blockLedgerId, beginEntryId, partId, blockSize);
            final LedgerInfo ledgerInfo = ml.getLedgerInfo(blockLedgerId).get();
            final LedgerInfo ledgerInfoCopy = new LedgerInfo();
            if (ledgerInfo != null) {
                ledgerInfoCopy.copyFrom(ledgerInfo);
            }
            if (!ledgerInfoCopy.hasEntries() || ledgerInfoCopy.getEntries() == 0) {
                //ledger unclosed, use last entry id of the block
                ledgerInfoCopy.setEntries(payloadStream.getEndEntryId() + 1);
            }
            streamingIndexBuilder.addLedgerMeta(blockLedgerId, ledgerInfoCopy);
            log.debug().attr("container", config.getBucket())
                    .attr("blobName", streamingDataBlockKey).attr("partId", partId)
                    .attr("mpuId", streamingMpu.id()).log("Uploaded multipart part");
        } catch (Throwable e) {
            blobStore.abortMultipartUpload(streamingMpu);
            offloadResult.completeExceptionally(e);
            return;
        }
    }

    private void buildIndexAndCompleteResult(long dataObjectLength) {
        try {
            final String etag = blobStore.completeMultipartUpload(streamingMpu, streamingParts);
            verifyUploadedDataObject(blobStore, streamingDataBlockKey, streamingParts, etag);
            streamingIndexBuilder.withDataObjectLength(dataObjectLength);
            final OffloadIndexBlockV2 index = streamingIndexBuilder.buildV2();
            final IndexInputStream indexStream = index.toStream();
            final BlobBuilder indexBlobBuilder = blobStore.blobBuilder(streamingDataIndexKey);
            streamingIndexBuilder.withDataBlockHeaderLength(StreamingDataBlockHeaderImpl.getDataStartOffset());

            DataBlockUtils.addVersionInfo(indexBlobBuilder, userMetadata);
            try (final InputStreamPayload indexPayLoad = Payloads.newInputStreamPayload(indexStream)) {
                indexPayLoad.getContentMetadata().setContentLength(indexStream.getStreamSize());
                indexPayLoad.getContentMetadata().setContentType("application/octet-stream");
                final Blob indexBlob = indexBlobBuilder.payload(indexPayLoad)
                        .contentLength(indexStream.getStreamSize())
                        .build();
                blobStore.putBlob(config.getBucket(), indexBlob);

                final OffloadResult result = segmentInfo.result();
                offloadResult.complete(result);
                log.debug().attr("result", result).log("Offload segment completed");
            } catch (Exception e) {
                log.error().exception(e).log("Streaming offload failed");
                offloadResult.completeExceptionally(e);
            }
        } catch (Exception e) {
            log.error().exception(e).log("Streaming offload failed");
            offloadResult.completeExceptionally(e);
        }
    }

    private CompletableFuture<OffloadResult> getOffloadResultAsync() {
        return this.offloadResult;
    }

    private synchronized OfferEntryResult offerEntry(Entry entry) {

        if (segmentInfo.isClosed()) {
            log.debug().attr("segment", segmentInfo).log("Segment already closed");
            return OfferEntryResult.FAIL_SEGMENT_CLOSED;
        } else if (maxBufferLength <= bufferLength.get()) {
            //buffer length can over fill maxBufferLength a bit with the last entry
            //to prevent insufficient content to build a block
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
        log.debug().attr("ledgerId", lastOfferedPosition.getLedgerId())
                .attr("entryId", lastOfferedPosition.getEntryId()).log("Closing segment");
        this.segmentInfo.closeSegment(lastOfferedPosition.getLedgerId(), lastOfferedPosition.getEntryId());
        return result;
    }

    private Position lastOffered() {
        return lastOfferedPosition;
    }

    /**
     * Attempts to create a BlobStoreLocation from the values in the offloadDriverMetadata,
     * however, if no values are available, it defaults to the currently configured
     * provider, region, bucket, etc.
     *
     * @param offloadDriverMetadata
     * @return
     */
    private BlobStoreLocation getBlobStoreLocation(Map<String, String> offloadDriverMetadata) {
        return (!offloadDriverMetadata.isEmpty()) ? new BlobStoreLocation(offloadDriverMetadata) :
            new BlobStoreLocation(getOffloadDriverMetadata());
    }

    @Override
    public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uid,
                                                       Map<String, String> offloadDriverMetadata) {

        BlobStoreLocation bsKey = getBlobStoreLocation(offloadDriverMetadata);
        String readBucket = bsKey.getBucket();

        CompletableFuture<ReadHandle> promise = new CompletableFuture<>();
        String key = DataBlockUtils.dataBlockOffloadKey(ledgerId, uid);
        String indexKey = DataBlockUtils.indexBlockOffloadKey(ledgerId, uid);
        readExecutor.chooseThread(ledgerId).execute(() -> {
            try {
                BlobStore readBlobstore = getBlobStore(config.getBlobStoreLocation());
                promise.complete(BlobStoreBackedReadHandleImpl.open(readExecutor.chooseThread(ledgerId),
                        readBlobstore,
                        readBucket, key, indexKey,
                        DataBlockUtils.VERSION_CHECK,
                        ledgerId, config.getReadBufferSizeInBytes(),
                        this.offloaderStats, offloadDriverMetadata.get(MANAGED_LEDGER_NAME),
                        this.entryOffsetsCache, this.dataChunkCache));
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
        BlobStoreLocation bsKey = getBlobStoreLocation(offloadDriverMetadata);
        String readBucket = bsKey.getBucket();
        CompletableFuture<ReadHandle> promise = new CompletableFuture<>();
        List<String> keys = Lists.newLinkedList();
        List<String> indexKeys = Lists.newLinkedList();
        for (int i = 0; i < ledgerContext.getOffloadSegmentsCount(); i++) {
            OffloadSegment seg = ledgerContext.getOffloadSegmentAt(i);
            final UUID uuid = new UUID(seg.getUidMsb(), seg.getUidLsb());
            final String key = uuid.toString();
            final String indexKey = DataBlockUtils.indexBlockOffloadKey(uuid);
            keys.add(key);
            indexKeys.add(indexKey);
        }

        readExecutor.chooseThread(ledgerId).execute(() -> {
            try {
                BlobStore readBlobstore = getBlobStore(config.getBlobStoreLocation());
                promise.complete(BlobStoreBackedReadHandleImplV2.open(readExecutor.chooseThread(ledgerId),
                        readBlobstore,
                        readBucket, keys, indexKeys,
                        DataBlockUtils.VERSION_CHECK,
                        ledgerId, config.getReadBufferSizeInBytes(),
                        this.offloaderStats, offloadDriverMetadata.get(MANAGED_LEDGER_NAME), this.dataChunkCache));
            } catch (Throwable t) {
                log.error().exception(t).log("Failed readOffloaded");
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    @Override
    public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uid,
                                                   Map<String, String> offloadDriverMetadata) {
        BlobStoreLocation bsKey = getBlobStoreLocation(offloadDriverMetadata);
        String readBucket = bsKey.getBucket(offloadDriverMetadata);

        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.chooseThread(ledgerId).execute(() -> {
            try {
                BlobStore readBlobstore = getBlobStore(config.getBlobStoreLocation());
                readBlobstore.removeBlobs(readBucket,
                    ImmutableList.of(DataBlockUtils.dataBlockOffloadKey(ledgerId, uid),
                                     DataBlockUtils.indexBlockOffloadKey(ledgerId, uid)));
                promise.complete(null);
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to delete blob");
                promise.completeExceptionally(t);
            }
        });

        return promise.whenComplete((__, t) -> {
            if (null != this.ml) {
                this.offloaderStats.recordDeleteOffloadOps(
                  TopicName.fromPersistenceNamingEncoding(this.ml.getName()), t == null);
            }
        });
    }

    @Override
    public CompletableFuture<Void> deleteOffloaded(UUID uid, Map<String, String> offloadDriverMetadata) {
        BlobStoreLocation bsKey = getBlobStoreLocation(offloadDriverMetadata);
        String readBucket = bsKey.getBucket(offloadDriverMetadata);

        CompletableFuture<Void> promise = new CompletableFuture<>();
        scheduler.execute(() -> {
            try {
                BlobStore readBlobstore = getBlobStore(config.getBlobStoreLocation());
                readBlobstore.removeBlobs(readBucket,
                        ImmutableList.of(uid.toString(),
                                DataBlockUtils.indexBlockOffloadKey(uid)));
                promise.complete(null);
            } catch (Throwable t) {
                log.error().exception(t).log("Failed to delete blob");
                promise.completeExceptionally(t);
            }
        });

        return promise.whenComplete((__, t) ->
                this.offloaderStats.recordDeleteOffloadOps(
                  TopicName.fromPersistenceNamingEncoding(this.ml.getName()), t == null));
    }

    @Override
    public OffloadPolicies getOffloadPolicies() {
        return this.policies;
    }

    @Override
    public void close() {
        for (BlobStore readBlobStore : blobStores.values()) {
            if (readBlobStore != null) {
                readBlobStore.getContext().close();
            }
        }
    }

    @Override
    public void scanLedgers(OffloadedLedgerMetadataConsumer consumer, Map<String,
            String> offloadDriverMetadata) throws ManagedLedgerException {
        BlobStoreLocation bsKey = getBlobStoreLocation(offloadDriverMetadata);
        String endpoint = bsKey.getEndpoint();
        String readBucket = bsKey.getBucket();
        log.info().attr("bucket", readBucket).attr("bsKey", bsKey)
                .attr("location", config.getBlobStoreLocation())
                .attr("endpoint", endpoint).log("Scanning bucket");
        BlobStore readBlobstore = getBlobStore(config.getBlobStoreLocation());
        int batchSize = 100;
        String bucketName = config.getBucket();
        String marker = null;
        do {
            marker = scanContainer(consumer, readBlobstore, bucketName, marker, batchSize);
        } while (marker != null);

    }

    private String scanContainer(OffloadedLedgerMetadataConsumer consumer, BlobStore readBlobstore,
                                 String bucketName,
                                 String lastMarker,
                                 int batchSize) throws ManagedLedgerException {
        ListContainerOptions options = new ListContainerOptions()
                .maxResults(batchSize)
                .withDetails();
        if (lastMarker != null) {
            options.afterMarker(lastMarker);
        }
        PageSet<? extends StorageMetadata> pages = readBlobstore.list(bucketName, options);
        for (StorageMetadata md : pages) {
            log.info().attr("metadata", md).log("Found storage metadata");
            String name = md.getName();
            Long size = md.getSize();
            Date lastModified = md.getLastModified();
            StorageType type = md.getType();
            if (type != StorageType.BLOB) {
                continue;
            }
            URI uri = md.getUri();
            Map<String, String> userMetadata = md.getUserMetadata();
            Long ledgerId = DataBlockUtils.parseLedgerId(name);
            String contextUuid = DataBlockUtils.parseContextUuid(name, ledgerId);
            log.info().attr("name", name).attr("size", size)
                    .attr("lastModified", lastModified).attr("type", type)
                    .attr("uri", uri).attr("ledgerId", ledgerId)
                    .log("Blob info");
            OffloadedLedgerMetadata offloadedLedgerMetadata = OffloadedLedgerMetadata.builder()
                    .name(name)
                    .bucketName(bucketName)
                    .uuid(contextUuid)
                    .ledgerId(ledgerId != null ? ledgerId : -1)
                    .lastModified(lastModified != null ? lastModified.getTime() : 0)
                    .size(size != null ? size : -1)
                    .uri(uri != null ? uri.toString() : null)
                    .userMetadata(userMetadata != null ? userMetadata : Collections.emptyMap())
                    .build();
            try {
                boolean canContinue = consumer.accept(offloadedLedgerMetadata);
                if (!canContinue) {
                    log.info("Iteration stopped by the OffloadedLedgerMetadataConsumer");
                    return null;
                }
            } catch (Exception err) {
                log.error().exception(err).log("Error in OffloadedLedgerMetadataConsumer");
                if (err instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw ManagedLedgerException.getManagedLedgerException(err);
            }
        }
        log.info().attr("nextMarker", pages.getNextMarker()).log("Page scan complete");
        return pages.getNextMarker();
    }

}
