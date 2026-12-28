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

import static com.google.common.base.Preconditions.checkArgument;
import io.netty.buffer.ByteBuf;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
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
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockV2;
import org.apache.bookkeeper.mledger.offload.opendal.OffloadIndexBlockV2Builder;
import org.apache.bookkeeper.mledger.offload.opendal.impl.OpenDALBackedInputStreamImpl.ObjectNotFoundException;
import org.apache.opendal.Capability;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.ReadOptions;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.TopicName;

/**
 * {@link ReadHandle} implementation backed by OpenDAL for v2 streaming offloaded ledgers.
 */
@CustomLog
public class OpenDALBackedReadHandleImplV2 implements ReadHandle, OffloadedLedgerHandle {

    private final long ledgerId;
    private final List<OffloadIndexBlockV2> indices;
    private final LedgerMetadata ledgerMetadata;
    private final List<BackedInputStream> inputStreams;
    private final List<DataInputStream> dataStreams;
    private final ExecutorService executor;
    private volatile State state;
    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();

    enum State {
        Opened,
        Closed
    }

    static class GroupedReader {
        public final long ledgerId;
        public final long firstEntry;
        public final long lastEntry;
        final OffloadIndexBlockV2 index;
        final BackedInputStream inputStream;
        final DataInputStream dataStream;

        GroupedReader(long ledgerId, long firstEntry, long lastEntry,
                      OffloadIndexBlockV2 index,
                      BackedInputStream inputStream, DataInputStream dataStream) {
            this.ledgerId = ledgerId;
            this.firstEntry = firstEntry;
            this.lastEntry = lastEntry;
            this.index = index;
            this.inputStream = inputStream;
            this.dataStream = dataStream;
        }
    }

    private OpenDALBackedReadHandleImplV2(long ledgerId, List<OffloadIndexBlockV2> indices,
                                          List<BackedInputStream> inputStreams,
                                          ExecutorService executor) {
        this.ledgerId = ledgerId;
        this.indices = indices;
        this.ledgerMetadata = indices.get(indices.size() - 1).getLedgerMetadata(ledgerId);
        this.inputStreams = inputStreams;
        this.dataStreams = new LinkedList<>();
        for (BackedInputStream inputStream : inputStreams) {
            dataStreams.add(new DataInputStream(inputStream));
        }
        this.executor = executor;
        this.state = State.Opened;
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
                IOException first = null;
                for (OffloadIndexBlockV2 indexBlock : indices) {
                    try {
                        indexBlock.close();
                    } catch (IOException e) {
                        if (first == null) {
                            first = e;
                        } else {
                            first.addSuppressed(e);
                        }
                    }
                }
                for (DataInputStream dataStream : dataStreams) {
                    try {
                        dataStream.close();
                    } catch (IOException e) {
                        if (first == null) {
                            first = e;
                        } else {
                            first.addSuppressed(e);
                        }
                    }
                }
                state = State.Closed;
                if (first != null) {
                    promise.completeExceptionally(first);
                } else {
                    promise.complete(null);
                }
            } catch (Throwable t) {
                state = State.Closed;
                promise.completeExceptionally(t);
            }
        });
        return promise;
    }

    @Override
    public CompletableFuture<LedgerEntries> readAsync(long firstEntry, long lastEntry) {
        CompletableFuture<LedgerEntries> promise = new CompletableFuture<>();
        executor.execute(() -> {
            if (state == State.Closed) {
                promise.completeExceptionally(new ManagedLedgerException.OffloadReadHandleClosedException());
                return;
            }
            if (firstEntry > lastEntry || firstEntry < 0 || lastEntry > getLastAddConfirmed()) {
                promise.completeExceptionally(new BKException.BKIncorrectParameterException());
                return;
            }
            List<LedgerEntry> entries = new ArrayList<>();
            List<GroupedReader> groupedReaders;
            try {
                groupedReaders = getGroupedReader(firstEntry, lastEntry);
            } catch (Exception e) {
                promise.completeExceptionally(e);
                return;
            }
            for (GroupedReader groupedReader : groupedReaders) {
                long entriesToRead = (groupedReader.lastEntry - groupedReader.firstEntry) + 1;
                long nextExpectedId = groupedReader.firstEntry;
                try {
                    while (entriesToRead > 0) {
                        int length = groupedReader.dataStream.readInt();
                        if (length < 0) {
                            groupedReader.inputStream.seek(groupedReader.index
                                    .getIndexEntryForEntry(groupedReader.ledgerId, nextExpectedId)
                                    .getDataOffset());
                            continue;
                        }
                        long entryId = groupedReader.dataStream.readLong();
                        if (entryId == nextExpectedId) {
                            ByteBuf buf = PulsarByteBufAllocator.DEFAULT.buffer(length, length);
                            entries.add(LedgerEntryImpl.create(ledgerId, entryId, length, buf));
                            int toWrite = length;
                            while (toWrite > 0) {
                                toWrite -= buf.writeBytes(groupedReader.dataStream, toWrite);
                            }
                            entriesToRead--;
                            nextExpectedId++;
                        } else if (entryId > nextExpectedId) {
                            groupedReader.inputStream.seek(groupedReader.index
                                    .getIndexEntryForEntry(groupedReader.ledgerId, nextExpectedId)
                                    .getDataOffset());
                        } else if (entryId < nextExpectedId
                                && !groupedReader.index.getIndexEntryForEntry(groupedReader.ledgerId, nextExpectedId)
                                .equals(groupedReader.index.getIndexEntryForEntry(groupedReader.ledgerId, entryId))) {
                            groupedReader.inputStream.seek(groupedReader.index
                                    .getIndexEntryForEntry(groupedReader.ledgerId, nextExpectedId)
                                    .getDataOffset());
                        } else if (entryId > groupedReader.lastEntry) {
                            throw new BKException.BKUnexpectedConditionException();
                        } else {
                            groupedReader.inputStream.skip(length);
                        }
                    }
                } catch (Throwable t) {
                    if (t instanceof ObjectNotFoundException) {
                        promise.completeExceptionally(new BKException.BKNoSuchLedgerExistsException());
                    } else {
                        promise.completeExceptionally(t);
                    }
                    entries.forEach(LedgerEntry::close);
                    return;
                }
            }
            promise.complete(LedgerEntriesImpl.create(entries));
        });
        return promise;
    }

    private List<GroupedReader> getGroupedReader(long firstEntry, long lastEntry) throws Exception {
        List<GroupedReader> groupedReaders = new LinkedList<>();
        for (int i = indices.size() - 1; i >= 0 && firstEntry <= lastEntry; i--) {
            final OffloadIndexBlockV2 index = indices.get(i);
            final long startEntryId = index.getStartEntryId(ledgerId);
            if (startEntryId <= lastEntry) {
                groupedReaders.add(new GroupedReader(ledgerId, Math.max(firstEntry, startEntryId), lastEntry,
                        index, inputStreams.get(i), dataStreams.get(i)));
                lastEntry = startEntryId - 1;
            }
        }
        checkArgument(firstEntry > lastEntry);
        return groupedReaders;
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
                                  Operator operator, List<String> keys, List<String> indexKeys,
                                  boolean validateUserMetadata,
                                  long ledgerId, int readBufferSize, LedgerOffloaderStats offloaderStats,
                                  String managedLedgerName)
            throws IOException, BKException.BKNoSuchLedgerExistsException {
        List<BackedInputStream> inputStreams = new LinkedList<>();
        List<OffloadIndexBlockV2> indices = new LinkedList<>();
        String topicName = managedLedgerName != null
                ? TopicName.fromPersistenceNamingEncoding(managedLedgerName) : null;
        Capability cap = operator.info.capability;
        boolean checkVersion = validateUserMetadata && cap.writeWithUserMetadata;

        for (int i = 0; i < indexKeys.size(); i++) {
            String indexKey = indexKeys.get(i);
            String key = keys.get(i);
            long startTime = System.nanoTime();
            Metadata indexMeta;
            try {
                indexMeta = operator.stat(indexKey);
            } catch (OpenDALException e) {
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    throw new BKException.BKNoSuchLedgerExistsException();
                }
                throw new IOException("Failed to stat index object " + indexKey, e);
            }
            if (checkVersion) {
                OpenDALDataBlockUtils.checkVersion(indexKey, indexMeta);
            }
            byte[] indexBytes;
            try {
                ReadOptions.ReadOptionsBuilder opt = ReadOptions.builder();
                if (cap.readWithIfMatch && indexMeta.etag != null) {
                    opt.ifMatch(indexMeta.etag);
                }
                indexBytes = operator.read(indexKey, opt.build());
            } catch (OpenDALException e) {
                if (e.getCode() == OpenDALException.Code.NotFound) {
                    throw new BKException.BKNoSuchLedgerExistsException();
                }
                throw new IOException("Failed to read index object " + indexKey, e);
            }
            if (offloaderStats != null && topicName != null) {
                offloaderStats.recordReadOffloadIndexLatency(topicName,
                        System.nanoTime() - startTime, TimeUnit.NANOSECONDS);
            }

            OffloadIndexBlockV2Builder indexBuilder = OffloadIndexBlockV2Builder.create();
            OffloadIndexBlockV2 index;
            try (InputStream payloadStream = new ByteArrayInputStream(indexBytes)) {
                index = indexBuilder.fromStream(payloadStream);
            }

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
            inputStreams.add(inputStream);
            indices.add(index);
        }
        return new OpenDALBackedReadHandleImplV2(ledgerId, indices, inputStreams, executor);
    }
}
