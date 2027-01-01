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
package org.apache.pulsar.metadata.impl;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.type.TypeFactory;
import com.github.benmanes.caffeine.cache.AsyncCacheLoader;
import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.RemovalListener;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBufUtil;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.api.OpenTelemetry;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.stats.CacheMetricsCollector;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.PulsarExecutors;
import org.apache.pulsar.metadata.api.DummyMetadataNodeSizeStats;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataCacheConfig;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataNodeSizeStats;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.OptionsHelper;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.cache.impl.MetadataCacheImpl;
import org.apache.pulsar.metadata.impl.stats.MetadataStoreStats;

@CustomLog
public abstract class AbstractMetadataStore implements MetadataStoreExtended, Consumer<Notification> {
    private static final long CACHE_REFRESH_TIME_MILLIS = TimeUnit.MINUTES.toMillis(5);

    private final CopyOnWriteArrayList<Consumer<Notification>> listeners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<SessionEvent>> sessionListeners = new CopyOnWriteArrayList<>();
    // Unregisters this store from its own notifications, which it uses to invalidate its caches
    private final Runnable cancelCacheInvalidationListener;
    protected final String metadataStoreName;
    private final OrderedExecutor serDesExecutor;
    @Getter
    private final ExecutorService eventExecutor;
    private final ScheduledExecutorService schedulerExecutor;
    private final AsyncLoadingCache<String, List<String>> childrenCache;
    private final AsyncLoadingCache<String, Boolean> existsCache;
    private final CopyOnWriteArrayList<MetadataCacheImpl<?>> metadataCaches = new CopyOnWriteArrayList<>();
    private final MetadataStoreStats metadataStoreStats;

    // We don't strictly need to use 'volatile' here because we don't need the precise consistent semantic. Instead,
    // we want to avoid the overhead of 'volatile'.
    @Getter
    private boolean isConnected = true;

    protected final AtomicBoolean isClosed = new AtomicBoolean(false);

    /**
     * Backend hook for {@link #exists}. Implementations consume {@link Option} entries from {@code opts}
     * via {@link OptionsHelper} (e.g. {@link OptionsHelper#partitionKey} for routing on sharded backends).
     */
    protected abstract CompletableFuture<Boolean> existsFromStore(String path, Set<Option> opts);

    /**
     * Backend hook for {@link MetadataStore#getChildrenFromStore(String, Set)}. Implementations consume
     * {@link Option} entries from {@code opts} via {@link OptionsHelper}.
     */
    @Override
    public abstract CompletableFuture<List<String>> getChildrenFromStore(String path, Set<Option> opts);

    @Override
    public CompletableFuture<List<String>> getChildrenFromStore(String path) {
        return getChildrenFromStore(path, Set.of());
    }

    protected MetadataNodeSizeStats nodeSizeStats;

    protected AbstractMetadataStore(
            String metadataStoreName, OpenTelemetry openTelemetry, MetadataNodeSizeStats nodeSizeStats,
            int numSerDesThreads) {
        this.nodeSizeStats = nodeSizeStats == null ? new DummyMetadataNodeSizeStats()
                : nodeSizeStats;
        final var namePrefix = StringUtils.isNotBlank(metadataStoreName) ? metadataStoreName
                : getClass().getSimpleName();
        this.eventExecutor = PulsarExecutors.newSingleThreadExecutor(
                new DefaultThreadFactory(namePrefix + "-event"), false);
        this.schedulerExecutor = Executors.newSingleThreadScheduledExecutor(
                new DefaultThreadFactory(namePrefix + "-scheduler"));
        this.serDesExecutor = OrderedExecutor.newBuilder()
                .numThreads(numSerDesThreads)
                .name(namePrefix + "-worker")
                .build();
        cancelCacheInvalidationListener = registerCancellableListener(this);

        long childrenCacheMaxSizeBytes = getChildrenCacheMaxSizeBytes();

        Caffeine<Object, Object> childrenCacheBuilder = Caffeine.newBuilder()
                .recordStats()
                .refreshAfterWrite(CACHE_REFRESH_TIME_MILLIS, TimeUnit.MILLISECONDS)
                .expireAfterWrite(CACHE_REFRESH_TIME_MILLIS * 2, TimeUnit.MILLISECONDS);
        if (childrenCacheMaxSizeBytes > 0) {
            childrenCacheBuilder.maximumWeight(childrenCacheMaxSizeBytes)
                    .weigher((String key, List<String> children) -> {
                        // calculate the total byte size of the key and entries in the children list
                        // to get some estimation of the required heap memory required for the entry.
                        // add 16 bytes overhead for Java object header and 16 bytes for java.lang.String fields.
                        int totalSize = ByteBufUtil.utf8Bytes(key) + 32;
                        for (String child : children) {
                            totalSize += ByteBufUtil.utf8Bytes(child) + 32;
                        }
                        return totalSize;
                    });
        }
        this.childrenCache = childrenCacheBuilder
                .evictionListener(new RemovalListener<String, List<String>>() {
                    @Override
                    public void onRemoval(String key, List<String> value, RemovalCause cause) {
                        if (cause == RemovalCause.SIZE) {
                            log.warn()
                                    .attr("store", metadataStoreName)
                                    .attr("path", key)
                                    .log("Evicting path from children cache because the size of the cache"
                                            + " is too large. Consider increasing the maximum heap size.");
                        }
                    }
                })
                .buildAsync(new AsyncCacheLoader<String, List<String>>() {
                    @Override
                    public CompletableFuture<List<String>> asyncLoad(String key, Executor executor) {
                        return getChildrenFromStore(key);
                    }

                    @Override
                    public CompletableFuture<List<String>> asyncReload(String key, List<String> oldValue,
                            Executor executor) {
                        if (isConnected) {
                            return getChildrenFromStore(key);
                        } else {
                            // Do not refresh if we're not connected
                            return CompletableFuture.completedFuture(oldValue);
                        }
                    }
                });
        CacheMetricsCollector.CAFFEINE.addCache(metadataStoreName + "-children", childrenCache);

        this.existsCache = Caffeine.newBuilder()
                .recordStats()
                .refreshAfterWrite(CACHE_REFRESH_TIME_MILLIS, TimeUnit.MILLISECONDS)
                .expireAfterWrite(CACHE_REFRESH_TIME_MILLIS * 2, TimeUnit.MILLISECONDS)
                .buildAsync(new AsyncCacheLoader<String, Boolean>() {
                    @Override
                    public CompletableFuture<Boolean> asyncLoad(String key, Executor executor) {
                        return existsFromStore(key, Set.of());
                    }

                    @Override
                    public CompletableFuture<Boolean> asyncReload(String key, Boolean oldValue,
                            Executor executor) {
                        if (isConnected) {
                            return existsFromStore(key, Set.of());
                        } else {
                            // Do not refresh if we're not connected
                            return CompletableFuture.completedFuture(oldValue);
                        }
                    }
                });
        CacheMetricsCollector.CAFFEINE.addCache(metadataStoreName + "-exists", existsCache);

        this.metadataStoreName = metadataStoreName;
        this.metadataStoreStats = new MetadataStoreStats(metadataStoreName, openTelemetry);
    }

    /**
     * Return the maximum size of the children cache in bytes.
     * @return maximum size of the children cache in bytes.
     */
    protected long getChildrenCacheMaxSizeBytes() {
        long heapMaxSizeBytes = Runtime.getRuntime().maxMemory();
        // default 20% of max heap size, this should be sufficient to prevent OOME in the use case
        // when a lot of namespaces with lots of topics are listed in the metadata store.
        long defaultSizeBytes = heapMaxSizeBytes / 5;
        // min size 20MB
        int minSizeBytes = 1024 * 1024 * 20;
        return Math.max(defaultSizeBytes, minSizeBytes);
    }

    @Override
    public CompletableFuture<Void> handleMetadataEvent(MetadataEvent event) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        get(event.getPath()).thenAccept(res -> {
            Set<CreateOption> options = event.getOptions() != null ? event.getOptions()
                    : Collections.emptySet();
            if (res.isPresent()) {
                GetResult existingValue = res.get();
                if (shouldIgnoreEvent(event, existingValue)) {
                    result.complete(null);
                    return;
                }
            }
            // else update the event
            boolean isDelete = event.getType() == NotificationType.Deleted;
            CompletableFuture<?> updateResult = isDelete
                    ? deleteInternal(event.getPath(), Optional.empty(), Set.of())
                    : putInternal(event.getPath(), event.getValue(),
                    Optional.ofNullable(event.getExpectedVersion()), fromLegacyCreateOptions(options));
            updateResult.thenApply(stat -> {
                log.debug().attr("path", event.getPath()).log("successfully updated");
                return result.complete(null);
            }).exceptionally(ex -> {
                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                // The publishing cluster can receive its own event after the local delete has completed.
                if (isDelete && cause instanceof MetadataStoreException.NotFoundException) {
                    return result.complete(null);
                }
                log.warn().attr("path", event.getPath()).exception(ex).log("Failed to update metadata");
                if (cause instanceof MetadataStoreException.BadVersionException) {
                    result.complete(null);
                } else {
                    result.completeExceptionally(ex);
                }
                return false;
            });
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            log.warn().attr("path", event.getPath()).exception(cause).log("Failed to handle metadata event");
            result.completeExceptionally(cause);
            return null;
        });
        return result;
    }

    /**
     *  @deprecated Use {@link #registerSyncListener(Optional)} instead.
     */
    @Deprecated
    protected void registerSyncLister(Optional<MetadataEventSynchronizer> synchronizer) {
        this.registerSyncListener(synchronizer);
    }

    protected void registerSyncListener(Optional<MetadataEventSynchronizer> synchronizer) {
        synchronizer.ifPresent(s -> s.registerSyncListener(this::handleMetadataEvent));
    }

    @VisibleForTesting
    protected boolean shouldIgnoreEvent(MetadataEvent event, GetResult existingValue) {
        long existingVersion = existingValue.getStat() != null ? existingValue.getStat().getVersion() : -1;
        long existingTimestamp = existingValue.getStat() != null ? existingValue.getStat().getModificationTimestamp()
                : -1;
        String sourceClusterName = event.getSourceCluster();
        Set<CreateOption> options = event.getOptions() != null ? event.getOptions()
                : Collections.emptySet();
        String currentClusterName = getMetadataEventSynchronizer().get().getClusterName();
        // ignore event from the unknown cluster
        if (sourceClusterName == null || currentClusterName == null) {
            return true;
        }
        // ignore event if metadata is ephemeral or
        // sequential
        if (options.contains(CreateOption.Ephemeral) || options.contains(CreateOption.Sequential)) {
            return true;
        }
        // ignore the event if event occurred before the
        // existing update
        if (event.getLastUpdatedTimestamp() < existingTimestamp) {
            return true;
        }
        if (currentClusterName.equals(sourceClusterName)) {
            // if expected version doesn't exist then ignore the
            // event
            if ((event.getExpectedVersion() != null && event.getExpectedVersion() > 0)
                    && event.getExpectedVersion() != existingVersion) {
                return true;
            }

        } else if ((event.getLastUpdatedTimestamp() == existingTimestamp
                && sourceClusterName.compareTo(currentClusterName) < 0)) {
            // ignore: if event is older than existing store
            // metadata
            // or if timestamp is same for both the event then
            // larger cluster-name according to lexical sorting
            // should win for the update.
            return true;
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> MetadataCache<T> getMetadataCache(Class<T> clazz, MetadataCacheConfig<?> cacheConfig) {
        JavaType typeRef = TypeFactory.defaultInstance().constructSimpleType(clazz, null);
        String cacheName = StringUtils.isNotBlank(metadataStoreName) ? metadataStoreName : getClass().getSimpleName();
        MetadataCacheImpl<T> metadataCache =
                new MetadataCacheImpl<T>(cacheName, this, typeRef, (MetadataCacheConfig<T>) cacheConfig,
                        this.serDesExecutor, this.schedulerExecutor);
        return trackMetadataCache(metadataCache);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> MetadataCache<T> getMetadataCache(TypeReference<T> typeRef, MetadataCacheConfig<?> cacheConfig) {
        String cacheName = StringUtils.isNotBlank(metadataStoreName) ? metadataStoreName : getClass().getSimpleName();
        MetadataCacheImpl<T> metadataCache =
                new MetadataCacheImpl<T>(cacheName, this, typeRef, (MetadataCacheConfig<T>) cacheConfig,
                        this.serDesExecutor, this.schedulerExecutor);
        return trackMetadataCache(metadataCache);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> MetadataCache<T> getMetadataCache(String cacheName, MetadataSerde<T> serde,
                                                 MetadataCacheConfig<?> cacheConfig) {
        MetadataCacheImpl<T> metadataCache =
                new MetadataCacheImpl<>(cacheName, this, serde, (MetadataCacheConfig<T>) cacheConfig,
                        this.serDesExecutor, this.schedulerExecutor);
        return trackMetadataCache(metadataCache);
    }

    private <T> MetadataCache<T> trackMetadataCache(MetadataCacheImpl<T> metadataCache) {
        metadataCaches.add(metadataCache);
        boolean alreadyClosed = isClosed();
        if (alreadyClosed) {
            metadataCache.unregisterMetrics();
        }
        return metadataCache;
    }

    /** Remove a cache that has been closed without closing the shared metadata store. */
    public void unregisterMetadataCache(MetadataCacheImpl<?> cache) {
        metadataCaches.remove(cache);
    }

    @Override
    public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> opts) {
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        long start = System.currentTimeMillis();
        if (!isValidPath(path)) {
            metadataStoreStats.recordGetOpsFailed(System.currentTimeMillis() - start);
            return FutureUtil
                    .failedFuture(new MetadataStoreException.InvalidPathException(path));
        }
        return storeGet(path, opts)
                .whenComplete((v, t) -> {
                    if (t != null) {
                        metadataStoreStats.recordGetOpsFailed(System.currentTimeMillis() - start);
                    } else {
                        v.ifPresent(getResult -> nodeSizeStats.recordGetRes(path, getResult));
                        metadataStoreStats.recordGetOpsSucceeded(System.currentTimeMillis() - start);
                    }
                });
    }

    /**
     * Backend hook for {@link #get}. Implementations consume {@link Option} entries from {@code opts}
     * via {@link OptionsHelper}.
     */
    protected abstract CompletableFuture<Optional<GetResult>> storeGet(String path, Set<Option> opts);

    @Override
    public final CompletableFuture<List<String>> getChildren(String path, Set<Option> opts) {
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        if (!isValidPath(path)) {
            return FutureUtil.failedFuture(new MetadataStoreException.InvalidPathException(path));
        }
        CompletableFuture<List<String>> listFuture = childrenCache.get(path);
        listFuture.thenAccept((list) -> {
            nodeSizeStats.recordGetChildrenRes(path, list);
        });
        return listFuture;
    }

    @Override
    public final CompletableFuture<Boolean> exists(String path, Set<Option> opts) {
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        if (!isValidPath(path)) {
            return FutureUtil.failedFuture(new MetadataStoreException.InvalidPathException(path));
        }
        return existsCache.get(path);
    }

    @Override
    public Runnable registerCancellableListener(Consumer<Notification> listener) {
        // If the metadata store is closed, do nothing here.
        if (isClosed()) {
            return () -> { };
        }
        return addCancellable(listeners, listener);
    }

    /**
     * Add a listener and return a callback that removes one registration of it. The callback removes it once even if
     * it's run more than once, so that it doesn't also remove another registration of the same listener instance.
     */
    private static <T> Runnable addCancellable(CopyOnWriteArrayList<T> listenerList, T listener) {
        listenerList.add(listener);
        AtomicBoolean cancelled = new AtomicBoolean();
        return () -> {
            if (cancelled.compareAndSet(false, true)) {
                listenerList.remove(listener);
            }
        };
    }

    protected CompletableFuture<Void> receivedNotification(Notification notification) {
        try {
            return CompletableFuture.supplyAsync(() -> {
                listeners.forEach(listener -> {
                    try {
                        listener.accept(notification);
                    } catch (Throwable t) {
                        log.error().exception(t).log("Failed to process metadata store notification");
                    }
                });

                return null;
            }, eventExecutor);
        } catch (RejectedExecutionException e) {
            return FutureUtil.failedFuture(e);
        }
    }

    @Override
    public void accept(Notification n) {
        String path = n.getPath();
        NotificationType type = n.getType();

        if (type == NotificationType.Created || type == NotificationType.Deleted) {
            existsCache.synchronous().invalidate(path);
            childrenCache.synchronous().invalidate(path);
            String parent = parent(path);
            if (parent != null) {
                childrenCache.synchronous().invalidate(parent);
            }
        }

        if (type == NotificationType.ChildrenChanged) {
            childrenCache.synchronous().invalidate(path);
        }

        if (type == NotificationType.Created || type == NotificationType.Deleted || type == NotificationType.Modified) {
            metadataCaches.forEach(c -> c.accept(n));
        }
    }

    /**
     * Backend hook for {@link #delete}. Implementations consume {@link Option} entries from {@code opts}
     * via {@link OptionsHelper}.
     */
    protected abstract CompletableFuture<Void> storeDelete(String path, Optional<Long> expectedVersion,
                                                            Set<Option> opts);

    @Override
    public final CompletableFuture<Void> delete(String path, Optional<Long> expectedVersion, Set<Option> opts) {
        log.debug().attr("path", path).attr("expectedVersion", expectedVersion).log("Deleting path");
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        long start = System.currentTimeMillis();
        if (!isValidPath(path)) {
            metadataStoreStats.recordDelOpsFailed(System.currentTimeMillis() - start);
            return FutureUtil.failedFuture(new MetadataStoreException.InvalidPathException(path));
        }
        if (isPublishedToSynchronizer(path)) {
            MetadataEvent event = new MetadataEvent(path, null, new HashSet<>(),
                    expectedVersion.orElse(null), Instant.now().toEpochMilli(),
                    getMetadataEventSynchronizer().get().getClusterName(), NotificationType.Deleted);
            return getMetadataEventSynchronizer().get().notify(event)
                    .thenCompose(__ -> deleteInternal(path, expectedVersion, opts))
                    .whenComplete((v, t) -> {
                        if (null != t) {
                            metadataStoreStats.recordDelOpsFailed(System.currentTimeMillis() - start);
                        } else {
                            metadataStoreStats.recordDelOpsSucceeded(System.currentTimeMillis() - start);
                        }
                    });
        } else {
            return deleteInternal(path, expectedVersion, opts)
                    .whenComplete((v, t) -> {
                        if (null != t) {
                            metadataStoreStats.recordDelOpsFailed(System.currentTimeMillis() - start);
                        } else {
                            metadataStoreStats.recordDelOpsSucceeded(System.currentTimeMillis() - start);
                        }
                    });
        }
    }

    /**
     * The state of a metadata store migration and its participants only concern this store. Another cluster must not
     * get them. Participants also register before the synchronizer can publish anything.
     */
    private boolean isPublishedToSynchronizer(String path) {
        return getMetadataEventSynchronizer().isPresent()
                && !path.equals(MigrationState.COORDINATOR_PATH)
                && !path.startsWith(MigrationState.COORDINATOR_PATH + "/");
    }

    private CompletableFuture<Void> deleteInternal(String path, Optional<Long> expectedVersion, Set<Option> opts) {
        // Ensure caches are invalidated before the operation is confirmed
        return storeDelete(path, expectedVersion, opts).thenRun(() -> {
            existsCache.synchronous().invalidate(path);
            childrenCache.synchronous().invalidate(path);
            String parent = parent(path);
            if (parent != null) {
                childrenCache.synchronous().invalidate(parent);
            }

            metadataCaches.forEach(c -> c.invalidate(path));
            log.debug().attr("path", path).attr("expectedVersion", expectedVersion).log("Deleted path");
        });
    }

    @Override
    public CompletableFuture<Void> deleteRecursive(String path, Set<Option> opts) {
        log.info().attr("path", path).log("Deleting recursively path");
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        return getChildren(path, opts)
                .thenCompose(children -> FutureUtil.waitForAll(
                        children.stream()
                                .map(child -> deleteRecursive(path + "/" + child, opts))
                                .collect(Collectors.toList())))
                .thenCompose(__ -> {
                    log.info().attr("path", path).log("After deleting all children, now deleting path");
                    return deleteIfExists(path, Optional.empty(), opts);
                });
    }

    /**
     * Backend hook for writing a value. Implementations consume {@link Option} entries from {@code opts}
     * via {@link OptionsHelper} (e.g. {@link OptionsHelper#isEphemeral}, {@link OptionsHelper#isSequential},
     * {@link OptionsHelper#secondaryIndexes}, {@link OptionsHelper#partitionKey}).
     */
    protected abstract CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> optExpectedVersion,
                                                        Set<Option> opts);

    @Override
    public CompletableFuture<Void> scanByIndex(
            String scanPathPrefix, String indexName,
            String fromKeyInclusive, String toKeyInclusive,
            Predicate<GetResult> fallbackFilter,
            ScanConsumer consumer, Set<Option> opts) {
        if (isClosed()) {
            CompletableFuture<Void> failed = alreadyClosedFailedFuture();
            failed.whenComplete((__, ex) -> {
                if (ex != null) {
                    consumer.onError(ex);
                }
            });
            return failed;
        }
        if (scanPathPrefix == null || indexName == null || consumer == null) {
            MetadataStoreException ex = new MetadataStoreException(
                    "scanPathPrefix, indexName, and consumer must be non-null");
            consumer.onError(ex);
            return FutureUtil.failedFuture(ex);
        }
        return storeScanByIndex(scanPathPrefix, indexName, fromKeyInclusive, toKeyInclusive,
                fallbackFilter, consumer, opts);
    }

    @Override
    public CompletableFuture<Void> scanChildren(String parentPath, ScanConsumer consumer, Set<Option> opts) {
        if (isClosed()) {
            CompletableFuture<Void> failed = alreadyClosedFailedFuture();
            failed.whenComplete((__, ex) -> {
                if (ex != null) {
                    consumer.onError(ex);
                }
            });
            return failed;
        }
        if (parentPath == null) {
            MetadataStoreException ex = new MetadataStoreException("parentPath must be non-null");
            consumer.onError(ex);
            return FutureUtil.failedFuture(ex);
        }
        return storeScanChildren(parentPath, consumer, opts);
    }

    /**
     * Backend hook for {@link #scanChildren}. The default implementation lists the parent's
     * children with {@link #getChildrenFromStore} and fetches each value sequentially with
     * {@link #storeGet}. Backends with a native range-scan primitive (Oxia, RocksDB,
     * in-memory NavigableMap) override this method for a single store-side scan.
     */
    protected CompletableFuture<Void> storeScanChildren(String parentPath, ScanConsumer consumer, Set<Option> opts) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        getChildrenFromStore(parentPath, opts).thenCompose(children -> {
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (String child : children) {
                if (isSequenceCounterChild(child)) {
                    // Sidecar bookkeeping for SequenceKeysDeltas — not a user record.
                    continue;
                }
                String childPath = parentPath.equals("/") ? "/" + child : parentPath + "/" + child;
                chain = chain.thenCompose(__ -> storeGet(childPath, opts))
                        .thenAccept(opt -> opt.ifPresent(consumer::onNext));
            }
            return chain;
        }).whenComplete((v, ex) -> {
            if (ex != null) {
                Throwable cause = ex instanceof CompletionException && ex.getCause() != null
                        ? ex.getCause() : ex;
                consumer.onError(cause);
                result.completeExceptionally(cause);
            } else {
                consumer.onCompleted();
                result.complete(null);
            }
        });
        return result;
    }

    /**
     * Backend hook for {@link #scanByIndex}. Default fallback: list children under
     * {@code scanPathPrefix}, fetch each, and stream those passing {@code fallbackFilter} to
     * {@code consumer}. Backends with a native indexed range-scan primitive (Oxia) override this
     * to issue one store-side scan against the index.
     *
     * <p>The default impl ignores {@code indexName}, {@code fromKeyInclusive}, and
     * {@code toKeyInclusive} — the caller's {@code fallbackFilter} is the only criterion.
     * Callers that want range bounds enforced on non-native backends should encode the bounds in
     * {@code fallbackFilter}.
     */
    protected CompletableFuture<Void> storeScanByIndex(
            String scanPathPrefix, String indexName,
            String fromKeyInclusive, String toKeyInclusive,
            Predicate<GetResult> fallbackFilter,
            ScanConsumer consumer, Set<Option> opts) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        getChildrenFromStore(scanPathPrefix, opts).thenCompose(children -> {
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (String child : children) {
                if (isSequenceCounterChild(child)) {
                    // Sidecar bookkeeping for SequenceKeysDeltas — not a user record.
                    continue;
                }
                String childPath = scanPathPrefix.equals("/") ? "/" + child : scanPathPrefix + "/" + child;
                chain = chain.thenCompose(__ -> storeGet(childPath, opts))
                        .thenAccept(opt -> opt.filter(fallbackFilter).ifPresent(consumer::onNext));
            }
            return chain;
        }).whenComplete((v, ex) -> {
            if (ex != null) {
                Throwable cause = ex instanceof CompletionException && ex.getCause() != null
                        ? ex.getCause() : ex;
                consumer.onError(cause);
                result.completeExceptionally(cause);
            } else {
                consumer.onCompleted();
                result.complete(null);
            }
        });
        return result;
    }

    @Override
    public final CompletableFuture<Stat> put(String path, byte[] data, Optional<Long> optExpectedVersion,
            Set<Option> opts) {
        if (isClosed()) {
            return alreadyClosedFailedFuture();
        }
        long start = System.currentTimeMillis();
        if (!isValidPath(path)) {
            metadataStoreStats.recordPutOpsFailed(System.currentTimeMillis() - start);
            return FutureUtil.failedFuture(new MetadataStoreException.InvalidPathException(path));
        }
        // Sequence-key compatibility layer: when the backend doesn't have native sequence-keys
        // (everything except Oxia today), synthesize the actual key with a CAS-incremented
        // counter document, then recurse into the regular put path with the synthesized key.
        List<Long> deltas = OptionsHelper.sequenceKeysDeltas(opts);
        if (deltas != null && !supportsNativeSequenceKeys()) {
            return putWithSequenceKeysCompat(path, data, optExpectedVersion, opts, deltas);
        }
        if (isPublishedToSynchronizer(path)) {
            Long version = optExpectedVersion.isPresent() && optExpectedVersion.get() < 0 ? null
                    : optExpectedVersion.orElse(null);
            MetadataEvent event = new MetadataEvent(path, data, toLegacyCreateOptions(opts), version,
                    Instant.now().toEpochMilli(), getMetadataEventSynchronizer().get().getClusterName(),
                    NotificationType.Modified);
            return getMetadataEventSynchronizer().get().notify(event)
                    .thenCompose(__ -> putInternal(path, data, optExpectedVersion, opts))
                    .whenComplete((v, t) -> {
                        if (t != null) {
                            metadataStoreStats.recordPutOpsFailed(System.currentTimeMillis() - start);
                        } else {
                            int len = data == null ? 0 : data.length;
                            metadataStoreStats.recordPutOpsSucceeded(System.currentTimeMillis() - start, len);
                        }
                    });
        } else {
            return putInternal(path, data, optExpectedVersion, opts)
                    .whenComplete((v, t) -> {
                        if (t != null) {
                            metadataStoreStats.recordPutOpsFailed(System.currentTimeMillis() - start);
                        } else {
                            int len = data == null ? 0 : data.length;
                            metadataStoreStats.recordPutOpsSucceeded(System.currentTimeMillis() - start, len);
                        }
                    });
        }

    }

    /**
     * Whether this store has a native multi-dimensional atomic sequence-keys implementation
     * (Oxia). Backends that return {@code true} are expected to interpret
     * {@link Option.SequenceKeysDeltas} themselves in {@code storePut} and surface the
     * server-assigned key in the returned {@link Stat}. Backends that return {@code false} fall
     * back to the synthesized counter+CAS path in this class.
     */
    protected boolean supportsNativeSequenceKeys() {
        return false;
    }

    private CompletableFuture<Stat> putWithSequenceKeysCompat(
            String prefix, byte[] data, Optional<Long> version, Set<Option> opts, List<Long> deltas) {
        if (version.isPresent() && version.get() != -1L) {
            return FutureUtil.failedFuture(new MetadataStoreException(
                    "Can't have expectedVersion and SequenceKeysDeltas at the same time"));
        }
        return atomicIncrementSequenceCounter(prefix, deltas).thenCompose(seqs -> {
            String synthesized = formatSequenceKey(prefix, seqs);
            Set<Option> remainingOpts = stripSequenceKeysDeltas(opts);
            // Recurse into the regular put path with the synthesized key. expectedVersion = -1
            // guarantees we only succeed on a fresh insert — defensive against stale counters.
            return put(synthesized, data, Optional.of(-1L), remainingOpts);
        });
    }

    private CompletableFuture<long[]> atomicIncrementSequenceCounter(String prefix, List<Long> deltas) {
        String counterPath = sequenceCounterPath(prefix);
        return get(counterPath, Set.of()).thenCompose(currentOpt -> {
            long[] currentSeqs = currentOpt.isPresent()
                    ? decodeSequenceCounter(currentOpt.get().getValue())
                    : new long[0];
            long[] newSeqs = new long[deltas.size()];
            for (int i = 0; i < deltas.size(); i++) {
                long current = i < currentSeqs.length ? currentSeqs[i] : 0L;
                newSeqs[i] = current + deltas.get(i);
            }
            Optional<Long> expectedVersion = currentOpt.isPresent()
                    ? Optional.of(currentOpt.get().getStat().getVersion())
                    : Optional.of(-1L);
            byte[] encoded = encodeSequenceCounter(newSeqs);
            return put(counterPath, encoded, expectedVersion, Set.of())
                    .thenApply(s -> newSeqs)
                    .exceptionallyCompose(ex -> {
                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                        if (cause instanceof MetadataStoreException.BadVersionException) {
                            // Concurrent writer beat us — read the new counter value and retry.
                            return atomicIncrementSequenceCounter(prefix, deltas);
                        }
                        return FutureUtil.failedFuture(cause);
                    });
        });
    }

    /** Counter-document path for a sequence prefix. Sibling of the prefix at the parent level. */
    static String sequenceCounterPath(String prefix) {
        return prefix + SEQUENCE_COUNTER_SUFFIX;
    }

    /**
     * @return {@code true} when {@code childName} is a synthesized sequence-counter sidecar — i.e.
     *     bookkeeping written by {@link #atomicIncrementSequenceCounter}, not a user record. Scan
     *     primitives use this to filter counters out of their output on non-native backends.
     *
     * <p>The match is a literal-suffix check. A user record whose final path segment happens to
     *     end with {@value #SEQUENCE_COUNTER_SUFFIX} would also be filtered. We accept that as
     *     acceptable: callers don't get to pick paths ending in the {@code __seq_counter__} marker
     *     accidentally (the suffix is 16 characters of internal-only marker), and a strict check
     *     would require either tracking active prefixes or reserving a delimiter that the path
     *     backends forbid. The cost of a false positive is silently dropping that record from
     *     {@code scanChildren}/{@code scanByIndex}; no data loss.
     */
    static boolean isSequenceCounterChild(String childName) {
        return childName != null && childName.endsWith(SEQUENCE_COUNTER_SUFFIX);
    }

    private static final String SEQUENCE_COUNTER_SUFFIX = "__seq_counter__";

    /** Format a synthesized sequence key matching Oxia's native format: {@code prefix-{seq:%020d}-...}. */
    static String formatSequenceKey(String prefix, long[] seqs) {
        StringBuilder sb = new StringBuilder(prefix);
        for (long s : seqs) {
            sb.append('-').append(String.format("%020d", s));
        }
        return sb.toString();
    }

    private static byte[] encodeSequenceCounter(long[] seqs) {
        ByteBuffer buf = ByteBuffer.allocate(seqs.length * Long.BYTES);
        for (long s : seqs) {
            buf.putLong(s);
        }
        return buf.array();
    }

    private static long[] decodeSequenceCounter(byte[] bytes) {
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        long[] seqs = new long[bytes.length / Long.BYTES];
        for (int i = 0; i < seqs.length; i++) {
            seqs[i] = buf.getLong();
        }
        return seqs;
    }

    private static Set<Option> stripSequenceKeysDeltas(Set<Option> opts) {
        if (opts == null || opts.isEmpty()) {
            return Set.of();
        }
        Set<Option> result = new HashSet<>();
        for (Option o : opts) {
            if (!(o instanceof Option.SequenceKeysDeltas)) {
                result.add(o);
            }
        }
        return result;
    }

    @Override
    public AutoCloseable subscribeSequence(String prefix, Consumer<String> listener, Set<Option> opts) {
        SequenceWatcher watcher = new SequenceWatcher(prefix, listener);
        listeners.add(watcher);
        return () -> listeners.remove(watcher);
    }

    /**
     * Listener-based subscription bridge: filter notifications matching a sequence prefix and
     * deliver only paths that strictly increase the latest seen sequence. Multiple updates may
     * collapse — only the highest path observed so far is delivered, matching Oxia's contract.
     */
    private static final class SequenceWatcher implements Consumer<Notification> {
        private final String prefixDash;
        private final Consumer<String> listener;
        private final AtomicReference<String> latest = new AtomicReference<>();

        SequenceWatcher(String prefix, Consumer<String> listener) {
            this.prefixDash = prefix + "-";
            this.listener = listener;
        }

        @Override
        public void accept(Notification n) {
            if (n.getType() != NotificationType.Created) {
                return;
            }
            String path = n.getPath();
            if (!path.startsWith(prefixDash)) {
                return;
            }
            while (true) {
                String previous = latest.get();
                if (previous != null && path.compareTo(previous) <= 0) {
                    return;
                }
                if (latest.compareAndSet(previous, path)) {
                    try {
                        listener.accept(path);
                    } catch (Throwable t) {
                        log.warn().attr("path", path).exception(t).log("Sequence subscription listener failed");
                    }
                    return;
                }
            }
        }
    }

    /**
     * Translate {@link Option.Ephemeral}/{@link Option.Sequential} entries from {@code opts} into the
     * legacy {@link CreateOption} set carried by {@link MetadataEvent} for sync replication. Other
     * {@link Option} kinds (e.g. {@link Option.SecondaryIndex}, {@link Option.PartitionKey}) are not
     * propagated through the legacy event payload.
     */
    private static HashSet<CreateOption> toLegacyCreateOptions(Set<Option> opts) {
        HashSet<CreateOption> result = new HashSet<>();
        if (OptionsHelper.isEphemeral(opts)) {
            result.add(CreateOption.Ephemeral);
        }
        if (OptionsHelper.isSequential(opts)) {
            result.add(CreateOption.Sequential);
        }
        return result;
    }

    /**
     * Translate a legacy {@link CreateOption} set (carried by replicated {@link MetadataEvent} payloads)
     * into the canonical {@code Set<Option>} form consumed by the {@code storePut} hook.
     */
    private static Set<Option> fromLegacyCreateOptions(Set<CreateOption> options) {
        if (options == null || options.isEmpty()) {
            return Set.of();
        }
        HashSet<Option> result = new HashSet<>();
        if (options.contains(CreateOption.Ephemeral)) {
            result.add(Option.Ephemeral.INSTANCE);
        }
        if (options.contains(CreateOption.Sequential)) {
            result.add(Option.Sequential.INSTANCE);
        }
        return result;
    }

    public final CompletableFuture<Stat> putInternal(String path, byte[] data, Optional<Long> optExpectedVersion,
            Set<Option> opts) {
        // Ensure caches are invalidated before the operation is confirmed
        return storePut(path, data, optExpectedVersion, opts == null ? Set.of() : opts)
                .thenApply(stat -> {
                    NotificationType type = stat.isFirstVersion() ? NotificationType.Created
                            : NotificationType.Modified;
                    if (type == NotificationType.Created) {
                        nodeSizeStats.recordPut(path, data);
                        existsCache.synchronous().invalidate(path);
                        String parent = parent(path);
                        if (parent != null) {
                            childrenCache.synchronous().invalidate(parent);
                        }
                    }

                    metadataCaches.forEach(c -> c.refresh(path));
                    return stat;
                });
    }

    @Override
    public Runnable registerCancellableSessionListener(Consumer<SessionEvent> listener) {
        return addCancellable(sessionListeners, listener);
    }

    protected void receivedSessionEvent(SessionEvent event) {
        isConnected = event.isConnected();

        // Clear cache after session expired.
        if (event == SessionEvent.SessionReestablished || event == SessionEvent.Reconnected) {
            for (MetadataCacheImpl<?> metadataCache : metadataCaches) {
                metadataCache.invalidateAll();
            }
            invalidateAll();
        }

        // Notice listeners.
        try {
            eventExecutor.execute(() -> {
                sessionListeners.forEach(l -> {
                    try {
                        l.accept(event);
                    } catch (Throwable t) {
                        log.warn().attr("event", event).exception(t).log("Error in processing session event");
                    }
                });
            });
        } catch (RejectedExecutionException e) {
            log.warn().attr("event", event).exception(e).log("Error in processing session event");
        }
    }

    protected boolean isClosed() {
        return isClosed.get();
    }

    protected static <T> CompletableFuture<T> alreadyClosedFailedFuture() {
        return FutureUtil.failedFuture(
                new MetadataStoreException.AlreadyClosedException());
    }

    @Override
    public void close() throws Exception {
        cancelCacheInvalidationListener.run();
        MoreExecutors.shutdownAndAwaitTermination(serDesExecutor, 10, TimeUnit.SECONDS);
        MoreExecutors.shutdownAndAwaitTermination(schedulerExecutor, 10, TimeUnit.SECONDS);
        MoreExecutors.shutdownAndAwaitTermination(eventExecutor, 10, TimeUnit.SECONDS);
        unregisterCacheMetrics();
        this.metadataStoreStats.close();
    }

    private void unregisterCacheMetrics() {
        CacheMetricsCollector.removeCache(metadataStoreName + "-children", childrenCache);
        CacheMetricsCollector.removeCache(metadataStoreName + "-exists", existsCache);
        metadataCaches.forEach(MetadataCacheImpl::unregisterMetrics);
    }

    @VisibleForTesting
    int getMetadataCacheCount() {
        return metadataCaches.size();
    }

    @VisibleForTesting
    public int getListenerCount() {
        return listeners.size();
    }

    @VisibleForTesting
    public int getSessionListenerCount() {
        return sessionListeners.size();
    }

    @VisibleForTesting
    public void invalidateAll() {
        childrenCache.synchronous().invalidateAll();
        existsCache.synchronous().invalidateAll();
    }

    public void invalidateCaches(String...paths) {
        LoadingCache<String, List<String>> loadingCache = childrenCache.synchronous();
        for (String path : paths) {
            loadingCache.invalidate(path);
        }
    }

    protected final <T> void processEvent(Consumer<T> eventProcessor, T event) {
        try {
            eventExecutor.execute(() -> eventProcessor.accept(event));
        } catch (RejectedExecutionException e) {
            log.warn().attr("event", event).log("Rejected processing event");
        }
    }

    protected final void scheduleDelayedTask(long delay, TimeUnit unit, Runnable task) {
        schedulerExecutor.schedule(task, delay, unit);
    }

    protected final void safeExecuteCallback(Runnable task, Consumer<Throwable> exceptionHandler) {
        try {
            eventExecutor.execute(task);
        } catch (Throwable t) {
            exceptionHandler.accept(t);
        }
    }

    protected final void safeExecuteCallback(Runnable task, CompletableFuture<?> future) {
        safeExecuteCallback(task, future::completeExceptionally);
    }

    protected static String parent(String path) {
        int idx = path.lastIndexOf('/');
        if (idx <= 0) {
            // No parent
            return null;
        }

        return path.substring(0, idx);
    }

    /**
     * valid path in metadata store should be
     * 1. not blank
     * 2. starts with '/'
     * 3. not ends with '/', except root path "/"
     */
   static boolean isValidPath(String path) {
        return "/".equals(path)
                || StringUtils.isNotBlank(path)
                && path.startsWith("/")
                && !path.endsWith("/");
    }

    protected void notifyParentChildrenChanged(String path) {
        String parent = parent(path);
        while (parent != null) {
            receivedNotification(new Notification(NotificationType.ChildrenChanged, parent));
            parent = parent(parent);
        }
    }
}
