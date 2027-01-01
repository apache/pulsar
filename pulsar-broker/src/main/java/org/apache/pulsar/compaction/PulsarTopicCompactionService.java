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
package org.apache.pulsar.compaction;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.pulsar.compaction.CompactedTopicImpl.COMPACT_LEDGER_EMPTY;
import static org.apache.pulsar.compaction.CompactedTopicImpl.NEWER_THAN_COMPACTED;
import static org.apache.pulsar.compaction.CompactedTopicImpl.findStartPoint;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.NonNull;


public class PulsarTopicCompactionService implements TopicCompactionService {

    private final String topic;

    private final CompactedTopicImpl compactedTopic;

    private final Supplier<Compactor> compactorSupplier;

    private final long maxUncompressedSize;

    public PulsarTopicCompactionService(String topic, BookKeeper bookKeeper,
                                        Supplier<Compactor> compactorSupplier) {
        this(topic, bookKeeper, compactorSupplier, Commands.DEFAULT_MAX_MESSAGE_UNCOMPRESSED_SIZE);
    }

    /**
     * @param maxUncompressedSize the largest accepted uncompressed size of a compacted batch payload; a value less
     *                            than or equal to 0 disables the limit
     */
    public PulsarTopicCompactionService(String topic, BookKeeper bookKeeper,
                                        Supplier<Compactor> compactorSupplier, long maxUncompressedSize) {
        this.topic = topic;
        this.compactedTopic = new CompactedTopicImpl(bookKeeper);
        this.compactorSupplier = compactorSupplier;
        this.maxUncompressedSize = maxUncompressedSize;
    }

    @Override
    public CompletableFuture<Void> compact() {
        Compactor compactor;
        try {
            compactor = compactorSupplier.get();
        } catch (Throwable e) {
            return CompletableFuture.failedFuture(e);
        }
        return compactor.compact(topic).thenApply(x -> null);
    }

    @Override
    public CompletableFuture<List<Entry>> readCompactedEntries(@NonNull Position startPosition,
                                                               int numberOfEntriesToRead) {
        Objects.requireNonNull(startPosition);
        checkArgument(numberOfEntriesToRead > 0);

        CompletableFuture<List<Entry>> resultFuture = new CompletableFuture<>();

        Objects.requireNonNull(compactedTopic.getCompactedTopicContextFuture()).thenCompose(
                (context) -> findStartPoint(startPosition, context.ledger.getLastAddConfirmed(),
                        context.cache).thenCompose((startPoint) -> {
                    if (startPoint == COMPACT_LEDGER_EMPTY || startPoint == NEWER_THAN_COMPACTED) {
                        return CompletableFuture.completedFuture(Collections.emptyList());
                    }
                    long endPoint =
                            Math.min(context.ledger.getLastAddConfirmed(), startPoint + (numberOfEntriesToRead - 1));
                    return CompactedTopicImpl.readEntries(context.ledger, startPoint, endPoint);
                })).whenComplete((result, ex) -> {
                    if (ex == null) {
                        resultFuture.complete(result);
                    } else {
                        ex = FutureUtil.unwrapCompletionException(ex);
                        if (ex instanceof NoSuchElementException) {
                            resultFuture.complete(Collections.emptyList());
                        } else {
                            resultFuture.completeExceptionally(ex);
                        }
                    }
                });

        return resultFuture;
    }

    @Override
    public CompletableFuture<Position> getLastCompactedPosition() {
        CompletableFuture<CompactedTopicContext> context;
        Position horizon;
        synchronized (compactedTopic) {
            context = compactedTopic.getCompactedTopicContextFuture();
            horizon = compactedTopic.getCompactionHorizon().orElse(null);
        }
        // A missing compacted ledger is not the same as a topic that has never been compacted.
        // Propagate open failures even if the reader's position is already beyond the horizon:
        // retention may have advanced it past data that now exists only in the compacted ledger.
        return context == null ? CompletableFuture.completedFuture(null) : context.thenApply(ignored -> horizon);
    }

    @Override
    public CompletableFuture<Position> findEntryByPublishTime(long publishTime) {
        return findEntry(entry -> Commands.parseMessageMetadata(entry.getDataBuffer()).getPublishTime() >= publishTime);
    }

    @Override
    public CompletableFuture<Position> findEntryByTimestamp(long timestamp) {
        if (compactedTopic.getCompactedTopicContextFuture() == null) {
            return CompletableFuture.completedFuture(null);
        }
        return findEntry(entry -> entry.getEntryTimestamp() >= timestamp);
    }

    private CompletableFuture<Position> findEntry(Predicate<Entry> predicate) {
        return compactedTopic.findFirstMatchEntry(predicate).thenApply(entry -> {
            if (entry == null) {
                return null;
            }
            try {
                return PositionFactory.create(entry.getLedgerId(), entry.getEntryId());
            } finally {
                entry.release();
            }
        });
    }

    @Override
    public CompletableFuture<MessagePosition> getLastMessagePosition() {
        return compactedTopic.readLastEntryOfCompactedLedger().thenApply(entry -> {
            if (entry == null) {
                return MessagePosition.EARLIEST;
            }
            try {
                final var payload = entry.getDataBuffer();
                final var metadata = Commands.parseMessageMetadata(payload);
                final var batchSize = metadata.getNumMessagesInBatch();
                final var publishTime = metadata.getPublishTime();
                if (batchSize <= 1) {
                    return new MessagePosition(entry.getLedgerId(), entry.getEntryId(), -1, publishTime);
                }
                final int compactedBatchIndexesCount = metadata.getCompactedBatchIndexesCount();
                if (compactedBatchIndexesCount > 0) {
                    final var batchIndex = metadata.getCompactedBatchIndexeAt(compactedBatchIndexesCount - 1);
                    return new MessagePosition(entry.getLedgerId(), entry.getEntryId(), batchIndex, publishTime);
                }
                // Encrypted messages won't be compacted
                if (metadata.getEncryptionKeysCount() > 0) {
                    return new MessagePosition(entry.getLedgerId(), entry.getEntryId(), batchSize - 1, publishTime);
                }
                final ByteBuf uncompressedPayload;
                if (metadata.hasCompression()) {
                    final var codec = CompressionCodecProvider.getCompressionCodec(metadata.getCompression());
                    final var uncompressedSize = metadata.getUncompressedSize();
                    try {
                        uncompressedPayload = codec.decode(payload, uncompressedSize, maxUncompressedSize);
                    } catch (IOException e) {
                        // Compaction keeps a batch that cannot be decompressed as it is, like an encrypted batch
                        return new MessagePosition(entry.getLedgerId(), entry.getEntryId(), batchSize - 1,
                                publishTime);
                    }
                } else {
                    uncompressedPayload = payload.retain();
                }
                try {
                    SingleMessageMetadata singleMessageMetadata = new SingleMessageMetadata();
                    int batchIndex = -1;
                    for (int i = 0; i < batchSize; i++) {
                        final ByteBuf singleMessagePayload;
                        try {
                            singleMessagePayload = Commands.deSerializeSingleMessageInBatch(uncompressedPayload,
                                    singleMessageMetadata, i, batchSize);
                        } catch (IOException e) {
                            // Compaction keeps a batch that cannot be decoded as it is
                            batchIndex = batchIndex >= 0 ? batchIndex : batchSize - 1;
                            break;
                        }
                        singleMessagePayload.release();
                        if (singleMessageMetadata.isCompactedOut()) {
                            continue;
                        }
                        batchIndex = i;
                    }
                    if (batchIndex < 0) {
                        throw new IllegalStateException("No valid message in entry " + entry.getPosition());
                    }
                    return new MessagePosition(entry.getLedgerId(), entry.getEntryId(), batchIndex, publishTime);
                } finally {
                    uncompressedPayload.release();
                }
            } finally {
                entry.release();
            }
        });
    }

    public CompactedTopicImpl getCompactedTopic() {
        return compactedTopic;
    }

    @Override
    public void close() throws IOException {
        compactedTopic.close();
    }
}
