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
package org.apache.pulsar.metadata.bookkeeper;

import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.IOException;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerMetadataSerDe;
import org.apache.bookkeeper.proto.BookkeeperInternalCallbacks;
import org.apache.bookkeeper.util.StringUtils;
import org.apache.bookkeeper.versioning.LongVersion;
import org.apache.bookkeeper.versioning.Version;
import org.apache.bookkeeper.versioning.Versioned;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.DualMetadataCache;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.zookeeper.AsyncCallback;

@CustomLog
public class PulsarLedgerManager implements LedgerManager {

    private final String ledgerRootPath;
    private final MetadataStore store;
    private final Runnable cancelListener;
    private final MetadataCache<LedgerMetadata> cache;
    private final LedgerMetadataSerDe serde;

    private final LegacyHierarchicalLedgerManager legacyLedgerManager;
    private final LongHierarchicalLedgerManager longLedgerManager;

    private final ScheduledExecutorService scheduler = Executors
            .newSingleThreadScheduledExecutor(new DefaultThreadFactory("pulsar-bk-ledger-manager-scheduler"));

    // ledger metadata listeners
    protected final ConcurrentMap<Long, Set<BookkeeperInternalCallbacks.LedgerMetadataListener>> listeners =
            new ConcurrentHashMap<>();

    // The metadata that the caller of readLedgerMetadata() may delete a ledger for, or null if it never does
    private final Predicate<LedgerMetadata> checkIsCurrentIf;

    PulsarLedgerManager(MetadataStore store, String ledgersRootPath) {
        this(store, ledgersRootPath, null);
    }

    PulsarLedgerManager(MetadataStore store, String ledgersRootPath, Predicate<LedgerMetadata> checkIsCurrentIf) {
        this.checkIsCurrentIf = checkIsCurrentIf;
        this.ledgerRootPath = ledgersRootPath;
        this.store = store;
        this.legacyLedgerManager = new LegacyHierarchicalLedgerManager(store, scheduler, ledgerRootPath);
        this.longLedgerManager = new LongHierarchicalLedgerManager(store, scheduler, ledgerRootPath);
        this.serde = new LedgerMetadataSerDe();
        this.cache = store.getMetadataCache(new MetadataSerde<LedgerMetadata>() {
            @Override
            public byte[] serialize(String path, LedgerMetadata value) throws IOException {
                return serde.serialize(value);
            }

            @Override
            public LedgerMetadata deserialize(String path, byte[] content, Stat stat) throws IOException {
                return serde.parseConfig(content, getLedgerId(path), Optional.of(stat.getCreationTimestamp()));
            }
        });

        cancelListener = store.registerCancellableListener(this::handleDataNotification);
    }

    private static Throwable mapToBkException(Throwable ex) {
        ex = FutureUtil.unwrapCompletionException(ex);

        if (ex instanceof MetadataStoreException.NotFoundException) {
            BKException bke = BKException.create(BKException.Code.NoSuchLedgerExistsOnMetadataServerException);
            bke.initCause(ex);
            return bke;
        } else if (ex instanceof MetadataStoreException.AlreadyExistsException) {
            BKException bke = BKException.create(BKException.Code.LedgerExistException);
            bke.initCause(ex);
            return bke;
        } else if (ex instanceof MetadataStoreException.BadVersionException) {
            BKException bke = BKException.create(BKException.Code.MetadataVersionException);
            bke.initCause(ex);
            return bke;
        } else if (ex instanceof MetadataStoreException.AlreadyClosedException) {
            BKException bke = BKException.create(BKException.Code.LedgerClosedException);
            bke.initCause(ex);
            return bke;
        }

        return ex;
    }

    @Override
    public CompletableFuture<Versioned<LedgerMetadata>> createLedgerMetadata(long ledgerId,
                                                                             LedgerMetadata inputMetadata) {
        return FutureUtil.supplySafely(() -> {
            final LedgerMetadata metadata;
            final boolean supportsCToken =
                    inputMetadata.getMetadataFormatVersion() > LedgerMetadataSerDe.METADATA_FORMAT_VERSION_2;
            if (supportsCToken) {
                // Generate once per logical create. Backend retries must use the same serialized token.
                metadata = LedgerMetadataBuilder.from(inputMetadata).withId(ledgerId)
                        .withCToken(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE)).build();
            } else {
                metadata = inputMetadata;
            }

            final byte[] data;
            try {
                data = serde.serialize(metadata);
            } catch (IOException ioe) {
                return FutureUtil.failedFuture(new BKException.BKMetadataSerializationException(ioe));
            }

            String path = getLedgerPath(ledgerId);
            return FutureUtil.supplySafely(() -> store.put(path, data, Optional.of(-1L)))
                    .thenApply(stat -> new Versioned<>(metadata, new LongVersion(stat.getVersion())))
                    .exceptionallyCompose(ex -> {
                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                        if (cause instanceof MetadataStoreException.BadVersionException
                                || cause instanceof MetadataStoreException.AlreadyExistsException) {
                            if (supportsCToken) {
                                log.debug().attr("ledgerId", ledgerId).exceptionMessage(cause)
                                        .log("Ledger metadata exists, checking creator token");
                                return recoverLedgerCreation(ledgerId, path, metadata.getCToken(), cause);
                            }
                            // v1/v2 must preserve the collision contract introduced by #26669.
                            log.debug().attr("ledgerId", ledgerId).exceptionMessage(cause)
                                    .log("Ledger metadata already exists");
                            BKException bke = new BKException.BKLedgerExistException();
                            bke.initCause(cause);
                            return FutureUtil.failedFuture(bke);
                        }
                        log.error().attr("ledgerId", ledgerId).exceptionMessage(cause)
                                .log("Failed to create ledger");
                        return FutureUtil.failedFuture(mapToBkException(cause));
                    });
        });
    }

    private CompletableFuture<Versioned<LedgerMetadata>> recoverLedgerCreation(long ledgerId, String path,
                                                                              long cToken, Throwable conflict) {
        // A cached value (including absence) cannot establish ownership after an ambiguous create.
        return FutureUtil.supplySafely(() -> store.sync(path))
                .thenCompose(ignored -> store.get(path))
                .exceptionallyCompose(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    // A read-back error cannot establish a collision and trigger allocation of another ID.
                    return FutureUtil.failedFuture(cause instanceof MetadataStoreException.AlreadyExistsException
                            ? new BKException.ZKException(cause) : mapToBkException(cause));
                })
                .thenCompose(optResult -> {
                    if (optResult.isEmpty()) {
                        return FutureUtil.<Versioned<LedgerMetadata>>failedFuture(
                                new BKException.BKNoSuchLedgerExistsOnMetadataServerException());
                    }
                    var result = optResult.get();
                    final LedgerMetadata persisted;
                    try {
                        persisted = serde.parseConfig(result.getValue(), ledgerId,
                                Optional.of(result.getStat().getCreationTimestamp()));
                    } catch (IOException ioe) {
                        return FutureUtil.failedFuture(new BKException.BKMetadataSerializationException(ioe));
                    }
                    if (persisted.getCToken() != cToken) {
                        BKException bke = new BKException.BKLedgerExistException();
                        bke.initCause(conflict);
                        return FutureUtil.failedFuture(bke);
                    }
                    cache.invalidate(path);
                    return CompletableFuture.completedFuture(
                            new Versioned<>(persisted, new LongVersion(result.getStat().getVersion())));
                });
    }

    @Override
    public CompletableFuture<Void> removeLedgerMetadata(long ledgerId, Version version) {
        Optional<Long> existingVersion = Optional.empty();
        if (Version.NEW == version) {
            log.error().attr("ledgerId", ledgerId)
                    .log("Request to delete ledger metadata with version set to the initial one");
            return FutureUtil.failedFuture(new BKException.BKMetadataVersionException());
        } else if (Version.ANY != version) {
            if (!(version instanceof LongVersion)) {
                log.info().attr("ledgerId", ledgerId).log("Not an instance of ZKVersion");
                return FutureUtil.failedFuture(new BKException.BKMetadataVersionException());
            } else {
                existingVersion = Optional.of(((LongVersion) version).getLongVersion());
            }
        }

        CompletableFuture<Void> promise = new CompletableFuture<>();
        store.delete(getLedgerPath(ledgerId), existingVersion)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error().attr("ledgerId", ledgerId).exceptionMessage(ex)
                                .log("Failed to remove ledger metadata");
                        promise.completeExceptionally(mapToBkException(ex));
                        return;
                    }

                    promise.complete(result);
                    // remove listener on ledgerId
                    Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet = listeners.remove(ledgerId);
                    if (null != listenerSet) {
                        log.debug().attr("ledgerId", ledgerId)
                                .log("Remove registered ledger metadata listeners on ledger after ledger is deleted");
                    } else {
                        log.debug().attr("ledgerId", ledgerId)
                                .log("No ledger metadata listeners to remove from ledger when it's being deleted");
                    }
                });

        return promise;
    }

    @Override
    public CompletableFuture<Versioned<LedgerMetadata>> readLedgerMetadata(long ledgerId) {
        if (checkIsCurrentIf == null || !(store instanceof DualMetadataStore dualStore)) {
            return readLedgerMetadataUnchecked(ledgerId);
        }
        // The cache switches to the target store after the phase has changed
        boolean fromTargetStore = cache instanceof DualMetadataCache<?> dualCache && dualCache.isOnTargetStore();
        CompletableFuture<Versioned<LedgerMetadata>> result = new CompletableFuture<>();
        readLedgerMetadataUnchecked(ledgerId).handle((metadata, error) -> {
            if (error == null && !checkIsCurrentIf.test(metadata.getValue())) {
                result.complete(metadata);
                return CompletableFuture.<Void>completedFuture(null);
            }
            // A ledger that was created in the target store doesn't exist in the source store.
            // The caller may wait for the store in its callback, so that mustn't run on a thread of the store.
            return dualStore.checkAnswerIsCurrent(fromTargetStore).thenAcceptAsync(ignored -> {
                if (error != null) {
                    result.completeExceptionally(error);
                } else {
                    result.complete(metadata);
                }
            }, scheduler);
        }).thenCompose(checked -> checked).exceptionallyAsync(e -> {
            // This must not say that the ledger doesn't exist: a bookie can delete it then
            Throwable reason = FutureUtil.unwrapCompletionException(e);
            log.debug().attr("ledgerId", ledgerId).exceptionMessage(reason)
                    .log("The metadata of a ledger can be outdated");
            result.completeExceptionally(new BKException.ZKException(reason));
            return null;
        });
        return result;
    }

    private CompletableFuture<Versioned<LedgerMetadata>> readLedgerMetadataUnchecked(long ledgerId) {
        CompletableFuture<Versioned<LedgerMetadata>> promise = new CompletableFuture<>();
        String ledgerPath = getLedgerPath(ledgerId);
        cache.getWithStats(ledgerPath)
                .thenAccept(optRes -> {
                    if (!optRes.isPresent()) {
                        log.debug().attr("ledgerId", ledgerId).attr("path", ledgerPath)
                                .log("No such ledger");
                        promise.completeExceptionally(new BKException.BKNoSuchLedgerExistsOnMetadataServerException());
                        return;
                    }

                    Stat stat = optRes.get().getStat();
                    LongVersion version = new LongVersion(stat.getVersion());
                    LedgerMetadata metadata = optRes.get().getValue();
                    promise.complete(new Versioned<>(metadata, version));
                }).exceptionally(ex -> {
                    log.error().attr("ledgerId", ledgerId).exceptionMessage(ex)
                            .log("Could not read metadata for ledger");
                    promise.completeExceptionally(
                            new BKException.ZKException(FutureUtil.unwrapCompletionException(ex)));
                    return null;
                });
        return promise;
    }

    @Override
    public CompletableFuture<Versioned<LedgerMetadata>> writeLedgerMetadata(long ledgerId, LedgerMetadata metadata,
                                                                            Version currentVersion) {

        if (!(currentVersion instanceof LongVersion)) {
            return FutureUtil.failedFuture(new BKException.BKMetadataVersionException());
        }
        final LongVersion zv = (LongVersion) currentVersion;

        final byte[] data;
        try {
            data = serde.serialize(metadata);
        } catch (IOException ioe) {
            return FutureUtil.failedFuture(new BKException.BKMetadataSerializationException(ioe));
        }

        CompletableFuture<Versioned<LedgerMetadata>> promise = new CompletableFuture<>();

        store.put(getLedgerPath(ledgerId),
                        data, Optional.of(zv.getLongVersion()))
                .thenAccept(stat -> {
                    promise.complete(new Versioned<>(metadata, new LongVersion(stat.getVersion())));
                }).exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof MetadataStoreException.BadVersionException) {
                        // Invalidate before completing the promise: its callbacks can immediately retry the read.
                        cache.invalidate(getLedgerPath(ledgerId));
                        promise.completeExceptionally(new BKException.BKMetadataVersionException());
                    } else {
                        log.warn().attr("ledgerId", ledgerId).exceptionMessage(cause)
                                .log("Conditional update ledger metadata failed");
                        promise.completeExceptionally(new BKException.ZKException(cause));
                    }
                    return null;
                });
        return promise;
    }

    @Override
    public void registerLedgerMetadataListener(long ledgerId,
                                               BookkeeperInternalCallbacks.LedgerMetadataListener listener) {
        if (listener == null) {
            return;
        }

        log.debug().attr("listener", listener)
                .attr("ledgerId", ledgerId)
                .log("Registered ledger metadata listener");
        while (true) {
            Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet =
                    listeners.computeIfAbsent(ledgerId, k -> new HashSet<>());
            synchronized (listenerSet) {
                // The last listener may have been unregistered while we waited for the set's monitor.
                // Retry with the current set instead of adding a listener to a detached set.
                if (listeners.get(ledgerId) != listenerSet) {
                    continue;
                }
                listenerSet.add(listener);
                break;
            }
        }
        new ReadLedgerMetadataTask(ledgerId).run();
    }

    @Override
    public void unregisterLedgerMetadataListener(long ledgerId,
                                                 BookkeeperInternalCallbacks.LedgerMetadataListener listener) {
        Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet = listeners.get(ledgerId);
        if (listenerSet == null) {
            return;
        }
        synchronized (listenerSet) {
            if (listenerSet.remove(listener)) {
                log.debug().attr("listener", listener).attr("ledgerId", ledgerId)
                        .log("Unregistered ledger metadata listener");
            }
            if (listenerSet.isEmpty()) {
                removeListenerSetIfCurrent(ledgerId, listenerSet);
            }
        }
    }

    private void removeListenerSetIfCurrent(long ledgerId,
            Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet) {
        // Map.remove(key, value) uses equals: an old empty set must not remove a different, newly created empty set.
        listeners.computeIfPresent(ledgerId, (id, currentSet) -> currentSet == listenerSet ? null : currentSet);
    }

    private static final Pattern ledgerPathRegex = Pattern.compile(".*/L[0-9]+$");

    private void handleDataNotification(Notification n) {
        if (!n.getPath().startsWith(ledgerRootPath)
                || !ledgerPathRegex.matcher(n.getPath()).matches()) {
            return;
        }

        final long ledgerId;
        try {
            ledgerId = getLedgerId(n.getPath());
        } catch (IOException ioe) {
            log.warn().attr("path", n.getPath()).exception(ioe).log("Received invalid ledger path");
            return;
        }

        switch (n.getType()) {
            case Modified:
                new ReadLedgerMetadataTask(ledgerId).run();
                break;

            case Deleted:
                Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet = listeners.get(ledgerId);
                if (listenerSet != null) {
                    synchronized (listenerSet) {
                        log.debug().attr("ledgerId", ledgerId).attr("listeners", listenerSet)
                                .log("Removed ledger metadata listeners on ledger");
                        for (BookkeeperInternalCallbacks.LedgerMetadataListener l : listenerSet) {
                            l.onChanged(ledgerId, null);
                        }
                        removeListenerSetIfCurrent(ledgerId, listenerSet);
                    }
                } else {
                    log.debug().attr("ledgerId", ledgerId)
                            .log("No ledger metadata listeners to remove from ledger after it's deleted");
                }
                break;

            case Created:
            case ChildrenChanged:
            default:
                log.debug().attr("event", n.getType()).attr("path", n.getPath()).log("Received event");
                break;
        }
    }

    @Override
    public void asyncProcessLedgers(BookkeeperInternalCallbacks.Processor<Long> processor,
                                    AsyncCallback.VoidCallback finalCb, Object context, int successRc, int failureRc) {
        // Process the old 31-bit id ledgers first.
        legacyLedgerManager.asyncProcessLedgers(processor, (rc, path, ctx) -> {
            if (rc == failureRc) {
                // If it fails, return the failure code to the callback
                finalCb.processResult(rc, path, ctx);
            } else {
                // If it succeeds, proceed with our own recursive ledger processing for the 63-bit id ledgers
                longLedgerManager.asyncProcessLedgers(processor, finalCb, context, successRc, failureRc);
            }
        }, context, successRc, failureRc);
    }

    @Override
    public LedgerRangeIterator getLedgerRanges(long ledgerId) {
        LedgerRangeIterator iteratorA = new LegacyHierarchicalLedgerRangeIterator(store, ledgerRootPath);
        LedgerRangeIterator iteratorB = new LongHierarchicalLedgerRangeIterator(store, ledgerRootPath);
        LedgerRangeIterator iterator = new CombinedLedgerRangeIterator(iteratorA, iteratorB);
        // A bookie deletes the ledgers that aren't in this list
        return store instanceof DualMetadataStore dualStore
                ? new CurrentLedgerRangeIterator(iterator, dualStore) : iterator;
    }

    @Override
    public void close() throws IOException {
        cancelListener.run();
        scheduler.shutdownNow();
        try {
            scheduler.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IOException(ie);
        }
    }

    public String getLedgerPath(long ledgerId) {
        return this.ledgerRootPath + StringUtils.getHybridHierarchicalLedgerPath(ledgerId);
    }

    private long getLedgerId(String ledgerPath) throws IOException {
        if (!ledgerPath.startsWith(ledgerRootPath)) {
            throw new IOException("it is not a valid hashed path name : " + ledgerPath);
        }
        String hierarchicalPath = ledgerPath.substring(ledgerRootPath.length() + 1);
        return StringUtils.stringToLongHierarchicalLedgerId(hierarchicalPath);
    }


    /**
     * ReadLedgerMetadataTask class.
     */
    private class ReadLedgerMetadataTask implements Runnable {

        final long ledgerId;

        ReadLedgerMetadataTask(long ledgerId) {
            this.ledgerId = ledgerId;
        }

        @Override
        public void run() {
            if (null != listeners.get(ledgerId)) {
                log.debug().attr("ledgerId", ledgerId).log("Re-read ledger metadata");
                readLedgerMetadata(ledgerId)
                        .whenComplete((metadata, exception) -> handleMetadata(metadata, exception));
            } else {
                log.debug().attr("ledgerId", ledgerId).log("Ledger metadata listener for ledger is already removed");
            }
        }

        private void handleMetadata(Versioned<LedgerMetadata> result, Throwable exception) {
            if (exception == null) {
                final Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet = listeners.get(ledgerId);
                if (null != listenerSet) {
                    log.debug().attr("ledgerId", ledgerId).attr("metadata", result)
                            .log("Ledger metadata is changed");
                    scheduler.execute(() -> {
                        synchronized (listenerSet) {
                            for (BookkeeperInternalCallbacks.LedgerMetadataListener listener : listenerSet) {
                                listener.onChanged(ledgerId, result);
                            }
                        }
                    });
                }
            } else if (BKException.getExceptionCode(exception)
                    == BKException.Code.NoSuchLedgerExistsOnMetadataServerException) {
                // the ledger is removed, do nothing
                Set<BookkeeperInternalCallbacks.LedgerMetadataListener> listenerSet = listeners.remove(ledgerId);
                if (null != listenerSet) {
                    log.debug().attr("ledgerId", ledgerId).attr("listenerCount", listenerSet.size())
                            .log("Removed ledger metadata listener set on ledger as its ledger is deleted");
                    // notify `null` as indicator that a ledger is deleted
                    // make this behavior consistent with `NodeDeleted` watched event.
                    synchronized (listenerSet) {
                        for (BookkeeperInternalCallbacks.LedgerMetadataListener listener : listenerSet) {
                            listener.onChanged(ledgerId, null);
                        }
                    }
                }
            } else {
                log.warn().attr("ledgerId", ledgerId).attr("errorCode", BKException.getExceptionCode(exception))
                        .log("Failed on read ledger metadata of ledger");
                scheduler.schedule(this, 10, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * whether the child of ledgersRootPath is a top level parent znode for
     * ledgers (in HierarchicalLedgerManager) or znode of a ledger (in
     * FlatLedgerManager).
     */
    public boolean isLedgerParentNode(String path) {
        return path.matches(StringUtils.HIERARCHICAL_LEDGER_PARENT_NODE_REGEX);
    }
}
