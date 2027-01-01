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

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ComparisonChain;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.util.Errors;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.client.impl.RawMessageImpl;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

/**
 * Note: If you want to guarantee that strong consistency between `compactionHorizon` and `compactedTopicContext`,
 * you need to call getting them method in "synchronized(CompactedTopicImpl){ ... }" lock block.
 */
@CustomLog
public class CompactedTopicImpl implements CompactedTopic {
    static final long NEWER_THAN_COMPACTED = -0xfeed0fbaL;
    static final long COMPACT_LEDGER_EMPTY = -0xfeed0fbbL;
    static final int DEFAULT_MAX_CACHE_SIZE = 100;

    private final BookKeeper bk;

    private volatile Position compactionHorizon = null;
    private volatile CompletableFuture<CompactedTopicContext> compactedTopicContext = null;
    private boolean closed = false;

    public CompactedTopicImpl(BookKeeper bk) {
        this.bk = bk;
    }

    @Override
    public CompletableFuture<CompactedTopicContext> newCompactedLedger(Position p, long compactedLedgerId) {
        synchronized (this) {
            CompletableFuture<CompactedTopicContext> previousContext = compactedTopicContext;
            CompletableFuture<CompactedTopicContext> newCompactedLedger = openCompactedLedger(bk, compactedLedgerId);
            compactedTopicContext = newCompactedLedger;

            compactionHorizon = p;

            closeLedgerHandle(previousContext);
            if (closed) {
                // The topic was closed before this ledger was opened, so nothing else closes the new handle.
                closeLedgerHandle(newCompactedLedger);
            }

            // Keep the failed context and horizon if the referenced ledger is missing. The original
            // entries may already have been trimmed, so treating this as an uncompacted topic could
            // return an incomplete key set and let the next compaction persist that incomplete view.
            newCompactedLedger.whenComplete((context, exception) -> {
                if (exception != null && isNoSuchLedgerExists(exception)) {
                    log.warn()
                            .attr("compactedLedgerId", compactedLedgerId)
                            .attr("compactionHorizon", p)
                            .log("Compacted ledger no longer exists; compacted reads will fail"
                                    + " because the original data may have been removed");
                }
            });

            // delete the ledger from the old context once the new one is open
            return newCompactedLedger.thenCompose(ctx -> {
                if (previousContext != null) {
                    previousContext.thenAccept(previousCtx -> {
                        // Print an error log here, which is not expected.
                        if (previousCtx != null && previousCtx.getLedger() != null
                                && previousCtx.getLedger().getId() == compactedLedgerId) {
                            log.error()
                                    .attr("compactedLedgerId", compactedLedgerId)
                                    .attr("newLedgerId", ctx.getLedger().getId())
                                    .log("[__compaction] Using the same compacted ledger to override the old one,"
                                            + " which is not expected and it may cause a ledger lost error");
                        }
                    });
                    return previousContext;
                } else {
                    return CompletableFuture.completedFuture(null);
                }
            });
        }
    }

    @Override
    public CompletableFuture<Void> deleteCompactedLedger(long compactedLedgerId) {
        return tryDeleteCompactedLedger(bk, compactedLedgerId);
    }

    static CompletableFuture<Long> findStartPoint(Position p,
                                                  long lastEntryId,
                                                  AsyncLoadingCache<Long, MessageIdData> cache) {
        CompletableFuture<Long> promise = new CompletableFuture<>();
        // if lastEntryId is less than zero it means there are no entries in the compact ledger
        if (lastEntryId < 0) {
            promise.complete(COMPACT_LEDGER_EMPTY);
        } else {
            findStartPointLoop(p, 0, lastEntryId, promise, cache);
        }
        return promise;
    }

    @VisibleForTesting
    static void findStartPointLoop(Position p, long start, long end,
                                           CompletableFuture<Long> promise,
                                           AsyncLoadingCache<Long, MessageIdData> cache) {
        long midpoint = start + ((end - start) / 2);

        CompletableFuture<MessageIdData> startEntry = cache.get(start);
        CompletableFuture<MessageIdData> middleEntry = cache.get(midpoint);
        CompletableFuture<MessageIdData> endEntry = cache.get(end);

        CompletableFuture.allOf(startEntry, middleEntry, endEntry).thenRun(
                () -> {
                    if (comparePositionAndMessageId(p, startEntry.join()) <= 0) {
                        promise.complete(start);
                    } else if (comparePositionAndMessageId(p, middleEntry.join()) <= 0) {
                        findStartPointLoop(p, start + 1, midpoint, promise, cache);
                    } else if (comparePositionAndMessageId(p, endEntry.join()) <= 0) {
                        findStartPointLoop(p, midpoint + 1, end, promise, cache);
                    } else {
                        promise.complete(NEWER_THAN_COMPACTED);
                    }
                }).exceptionally((exception) -> {
                        promise.completeExceptionally(exception);
                        return null;
                    });
    }

    static AsyncLoadingCache<Long, MessageIdData> createCache(LedgerHandle lh,
                                                              long maxSize) {
        return Caffeine.newBuilder()
                .maximumSize(maxSize)
                .buildAsync((entryId, executor) -> readOneMessageId(lh, entryId));
    }

    private static CompletableFuture<MessageIdData> readOneMessageId(LedgerHandle lh, long entryId) {
        CompletableFuture<MessageIdData> promise = new CompletableFuture<>();

        lh.asyncReadEntries(entryId, entryId,
                            (rc, _lh, seq, ctx) -> {
                                if (rc != BKException.Code.OK) {
                                    promise.completeExceptionally(BKException.create(rc));
                                } else {
                                    // Need to release buffers for all entries in the sequence
                                    if (seq.hasMoreElements()) {
                                        LedgerEntry entry = seq.nextElement();
                                        try (RawMessage m = RawMessageImpl.deserializeFrom(entry.getEntryBuffer())) {
                                            entry.getEntryBuffer().release();
                                            while (seq.hasMoreElements()) {
                                                seq.nextElement().getEntryBuffer().release();
                                            }
                                            promise.complete(m.getMessageIdData());
                                        }
                                    } else {
                                        promise.completeExceptionally(new NoSuchElementException(
                                                String.format("No such entry %d in ledger %d", entryId, lh.getId())));
                                    }
                                }
                            }, null);
        return promise;
    }

    private static CompletableFuture<CompactedTopicContext> openCompactedLedger(BookKeeper bk, long id) {
        CompletableFuture<LedgerHandle> promise = new CompletableFuture<>();
        bk.asyncOpenLedger(id,
                           Compactor.COMPACTED_TOPIC_LEDGER_DIGEST_TYPE,
                           Compactor.COMPACTED_TOPIC_LEDGER_PASSWORD,
                           (rc, ledger, ctx) -> {
                               if (rc != BKException.Code.OK) {
                                   promise.completeExceptionally(BKException.create(rc));
                               } else {
                                   promise.complete(ledger);
                               }
                           }, null, true);
        return promise.thenApply((ledger) -> new CompactedTopicContext(
                                         ledger, createCache(ledger, DEFAULT_MAX_CACHE_SIZE)));
    }

    /**
     * Close the handle of a compacted ledger, once it is open. An open handle listens for changes of the ledger
     * metadata until it is closed. Closing it only removes that listener, so reads that still use the handle are not
     * affected.
     */
    private static void closeLedgerHandle(@Nullable CompletableFuture<CompactedTopicContext> contextFuture) {
        if (contextFuture == null) {
            return;
        }
        contextFuture.thenAccept(context -> context.ledger.asyncClose((rc, ledger, ctx) -> {
            if (rc != BKException.Code.OK) {
                log.warn()
                        .attr("ledgerId", context.ledger.getId())
                        .attr("error", BKException.create(rc))
                        .log("Error closing the handle of a compacted topic ledger");
            }
        }, null));
    }

    private static boolean isNoSuchLedgerExists(Throwable exception) {
        Throwable cause = FutureUtil.unwrapCompletionException(exception);
        return cause instanceof BKException
                && Errors.isNoSuchLedgerExistsException(((BKException) cause).getCode());
    }

    private static CompletableFuture<Void> tryDeleteCompactedLedger(BookKeeper bk, long id) {
        CompletableFuture<Void> promise = new CompletableFuture<>();
        bk.asyncDeleteLedger(id,
                             (rc, ctx) -> {
                                 if (rc != BKException.Code.OK) {
                                     log.warn()
                                             .attr("ledgerId", id)
                                             .attr("error", BKException.create(rc))
                                             .log("Error deleting compacted topic ledger");
                                 } else {
                                     log.debug("Compacted topic ledger deleted successfully");
                                 }
                                 promise.complete(null); // don't propagate any error
                             }, null);
        return promise;
    }

    static CompletableFuture<List<Entry>> readEntries(LedgerHandle lh, long from, long to) {
        CompletableFuture<Enumeration<LedgerEntry>> promise = new CompletableFuture<>();

        lh.asyncReadEntries(from, to,
                            (rc, _lh, seq, ctx) -> {
                                if (rc != BKException.Code.OK) {
                                    promise.completeExceptionally(BKException.create(rc));
                                } else {
                                    promise.complete(seq);
                                }
                            }, null);
        return promise.thenApply(
                (seq) -> {
                    List<Entry> entries = new ArrayList<Entry>();
                    while (seq.hasMoreElements()) {
                        ByteBuf buf = seq.nextElement().getEntryBuffer();
                        try (RawMessage m = RawMessageImpl.deserializeFrom(buf)) {
                            entries.add(EntryImpl.create(m.getMessageIdData().getLedgerId(),
                                                         m.getMessageIdData().getEntryId(),
                                                         m.getHeadersAndPayload()));
                        } finally {
                            buf.release();
                        }
                    }
                    return entries;
                });
    }

    /**
     * Getter for CompactedTopicContext.
     * @return CompactedTopicContext
     */
    public Optional<CompactedTopicContext> getCompactedTopicContext() throws ExecutionException, InterruptedException,
            TimeoutException {
        CompletableFuture<CompactedTopicContext> context = compactedTopicContext;
        return context == null ? Optional.empty() : Optional.of(context.get(30, TimeUnit.SECONDS));
    }

    @Override
    public CompletableFuture<Entry> readLastEntryOfCompactedLedger() {
        // Capture the context once so an explicit reset cannot race the null check and composition.
        CompletableFuture<CompactedTopicContext> context = compactedTopicContext;
        if (compactionHorizon == null || context == null) {
            return CompletableFuture.completedFuture(null);
        }
        return context.thenCompose(ctx -> {
            if (ctx.ledger.getLastAddConfirmed() == -1) {
                return CompletableFuture.completedFuture(null);
            }
            return readEntries(
                    ctx.ledger, ctx.ledger.getLastAddConfirmed(), ctx.ledger.getLastAddConfirmed())
                    .thenCompose(entries -> entries.size() > 0
                            ? CompletableFuture.completedFuture(entries.get(0))
                            : CompletableFuture.completedFuture(null));
        });
    }

    CompletableFuture<Entry> findFirstMatchEntry(final Predicate<Entry> predicate) {
        var compactedTopicContextFuture = this.getCompactedTopicContextFuture();

        if (compactedTopicContextFuture == null) {
            return CompletableFuture.failedFuture(new IllegalStateException(
                    "CompactedTopicContext is not initialized"));
        }
        return compactedTopicContextFuture.thenCompose(compactedTopicContext -> {
            LedgerHandle lh = compactedTopicContext.getLedger();
            CompletableFuture<Long> promise = new CompletableFuture<>();
            findFirstMatchIndexLoop(predicate, 0L, lh.getLastAddConfirmed(), promise, null, lh);
            return promise.thenCompose(index -> {
                if (index == null) {
                    return CompletableFuture.completedFuture(null);
                }
                return readEntries(lh, index, index).thenApply(entries -> {
                    if (entries.size() != 1) {
                        for (final var entry : entries) {
                            entry.release();
                        }
                        throw new IllegalStateException("Read " + entries.size() + " entries from the compacted ledger "
                                + lh + " entry " + index);
                    }
                    return entries.get(0);
                });
            });
        });
    }
    private static void findFirstMatchIndexLoop(final Predicate<Entry> predicate,
                                                final long start, final long end,
                                                final CompletableFuture<Long> promise,
                                                final Long lastMatchIndex,
                                                final LedgerHandle lh) {
        if (start > end) {
            promise.complete(lastMatchIndex);
            return;
        }

        long mid = (start + end) / 2;
        readEntries(lh, mid, mid).thenAccept(entries -> {
            Entry entry = entries.get(0);
            final boolean isMatch;
            try {
                isMatch = predicate.test(entry);
            } finally {
                entry.release();
            }

            if (isMatch) {
                findFirstMatchIndexLoop(predicate, start, mid - 1, promise, mid, lh);
            } else {
                findFirstMatchIndexLoop(predicate, mid + 1, end, promise, lastMatchIndex, lh);
            }
        }).exceptionally(ex -> {
            promise.completeExceptionally(ex);
            return null;
        });
    }

    private static int comparePositionAndMessageId(Position p, MessageIdData m) {
        return ComparisonChain.start()
            .compare(p.getLedgerId(), m.getLedgerId())
            .compare(p.getEntryId(), m.getEntryId()).result();
    }

    public Optional<Position> getCompactionHorizon() {
        return Optional.ofNullable(this.compactionHorizon);
    }

    public synchronized void reset() {
        closeLedgerHandle(this.compactedTopicContext);
        this.compactionHorizon = null;
        this.compactedTopicContext = null;
    }

    /**
     * Close the handle of the current compacted ledger, and of any compacted ledger that is opened later. The context
     * is kept, so that reads in progress can complete.
     */
    synchronized void close() {
        closed = true;
        closeLedgerHandle(compactedTopicContext);
    }

    @Nullable
    public CompletableFuture<CompactedTopicContext> getCompactedTopicContextFuture() {
        return compactedTopicContext;
    }
}
