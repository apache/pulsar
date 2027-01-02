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
package org.apache.bookkeeper.mledger.impl;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.MetadataCompressionConfig;
import org.apache.bookkeeper.mledger.proto.CompressionType;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfoMetadata;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfoMetadata;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option.VerifyPublication;
import org.apache.pulsar.metadata.api.Stat;

@CustomLog
public class MetaStoreImpl implements MetaStore, Consumer<Notification> {

    private static final String BASE_NODE = "/managed-ledgers";
    private static final String PREFIX = BASE_NODE + "/";

    private final MetadataStore store;
    private final OrderedExecutor executor;
    private final Runnable cancelListener;
    // Guarded by queuedCursorCallbacks. The factory calls close() before shutdownNow() on the ordered executor.
    private final Set<Runnable> queuedCursorCallbacks = new HashSet<>();
    private volatile boolean closed;

    private static final int MAGIC_MANAGED_INFO_METADATA = 0x4778; // 0100 0111 0111 1000
    private final MetadataCompressionConfig ledgerInfoCompressionConfig;
    private final MetadataCompressionConfig cursorInfoCompressionConfig;

    private final Map<String, Set<UpdateCallback<ManagedLedgerInfo>>> managedLedgerInfoUpdateCallbackMap;

    // Reusable LightProto objects for compression metadata serialization/deserialization.
    // These are used from MetaStore callbacks which are dispatched on the ordered executor,
    // so each thread gets its own instance via ThreadLocal.
    private static final ThreadLocal<ManagedLedgerInfoMetadata> tlMlInfoMetadata =
            ThreadLocal.withInitial(ManagedLedgerInfoMetadata::new);
    private static final ThreadLocal<ManagedCursorInfoMetadata> tlCursorInfoMetadata =
            ThreadLocal.withInitial(ManagedCursorInfoMetadata::new);

    public MetaStoreImpl(MetadataStore store, OrderedExecutor executor) {
        this.store = store;
        this.executor = executor;
        this.ledgerInfoCompressionConfig = MetadataCompressionConfig.noCompression;
        this.cursorInfoCompressionConfig = MetadataCompressionConfig.noCompression;
        managedLedgerInfoUpdateCallbackMap = new ConcurrentHashMap<>();
        cancelListener = store != null ? store.registerCancellableListener(this) : () -> { };
    }

    public MetaStoreImpl(MetadataStore store, OrderedExecutor executor,
                         MetadataCompressionConfig ledgerInfoCompressionConfig,
                         MetadataCompressionConfig cursorInfoCompressionConfig) {
        this.store = store;
        this.executor = executor;
        this.ledgerInfoCompressionConfig = ledgerInfoCompressionConfig;
        this.cursorInfoCompressionConfig = cursorInfoCompressionConfig;
        managedLedgerInfoUpdateCallbackMap = new ConcurrentHashMap<>();
        cancelListener = store != null ? store.registerCancellableListener(this) : () -> { };
    }

    @Override
    public void close() {
        cancelListener.run();
        List<Runnable> pending;
        synchronized (queuedCursorCallbacks) {
            closed = true;
            pending = new ArrayList<>(queuedCursorCallbacks);
            queuedCursorCallbacks.clear();
        }
        pending.forEach(CompletableFuture::runAsync);
    }

    @Override
    public void getManagedLedgerInfo(String ledgerName, boolean createIfMissing, Map<String, String> properties,
            MetaStoreCallback<ManagedLedgerInfo> callback) {
        // Try to get the content or create an empty node
        String path = PREFIX + ledgerName;
        store.get(path)
                .thenAcceptAsync(optResult -> {
                    if (optResult.isPresent()) {
                        ManagedLedgerInfo info;
                        try {
                            info = parseManagedLedgerInfo(optResult.get().getValue());
                            info = updateMLInfoTimestamp(info);
                            callback.operationComplete(info, optResult.get().getStat());
                        } catch (Exception e) {
                            callback.operationFailed(getException(e));
                        }
                    } else {
                        // Z-node doesn't exist
                        if (createIfMissing) {
                            log.info().attr("path", path).log("Creating managed ledger path");

                            store.put(path, new byte[0], Optional.of(-1L))
                                    .thenAccept(stat -> {
                                        ManagedLedgerInfo ledgerBuilder = new ManagedLedgerInfo();
                                        if (properties != null) {
                                            properties.forEach((k, v) -> {
                                                ledgerBuilder.addProperty()
                                                        .setKey(k)
                                                        .setValue(v);
                                            });
                                        }
                                        callback.operationComplete(ledgerBuilder, stat);
                                    }).exceptionally(ex -> {
                                        if (FutureUtil.unwrapCompletionException(ex)
                                                instanceof MetadataStoreException.BadVersionException) {
                                            // The z-node was created concurrently after the read above returned
                                            // "not found". This happens for example when the broker creates the
                                            // partitions of a topic while the same topic is being loaded. Read the
                                            // z-node back instead of failing the managed ledger initialization.
                                            log.info().attr("path", path)
                                                    .log("Managed ledger path was concurrently created, reading it "
                                                            + "back");
                                            getManagedLedgerInfo(ledgerName, false, null, callback);
                                            return null;
                                        }
                                        callback.operationFailed(getException(ex));
                                        return null;
                                    });
                        } else {
                            // Tried to open a managed ledger but it doesn't exist and we shouldn't creating it at this
                            // point
                            callback.operationFailed(new MetadataNotFoundException("Managed ledger not found"));
                        }
                    }
                }, executor.chooseThread(ledgerName))
                .exceptionally(ex -> {
                    executeOrderedOrAsync(ledgerName, () -> callback.operationFailed(getException(ex)));
                    return null;
                });
    }

    /**
     * Run the task on the ordered executor thread of the ledger. If the executor was already shut down and rejects
     * the task, run it on the common pool instead, so that the callback it carries is never dropped.
     */
    private void executeOrderedOrAsync(String ledgerName, Runnable task) {
        try {
            executor.executeOrdered(ledgerName, task);
        } catch (RejectedExecutionException e) {
            // The executor may have been shut down, use the common pool to run the callback.
            CompletableFuture.runAsync(task);
        }
    }

    public CompletableFuture<Map<String, String>> getManagedLedgerPropertiesAsync(String name) {
        CompletableFuture<Map<String, String>> result = new CompletableFuture<>();
        getManagedLedgerInfo(name, false, new MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                HashMap<String, String> propertiesMap = new HashMap<>(mlInfo.getPropertiesCount());
                if (mlInfo.getPropertiesCount() > 0) {
                    for (int i = 0; i < mlInfo.getPropertiesCount(); i++) {
                        propertiesMap.put(mlInfo.getPropertyAt(i).getKey(),
                                mlInfo.getPropertyAt(i).getValue());
                    }
                }
                result.complete(propertiesMap);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                if (e instanceof MetadataNotFoundException) {
                    result.complete(new HashMap<>());
                } else {
                    result.completeExceptionally(e);
                }
            }
        });
        return result;
    }

    @Override
    public void asyncUpdateLedgerIds(String ledgerName, ManagedLedgerInfo mlInfo, Stat stat,
            MetaStoreCallback<Void> callback) {
        log.debug().attr("ledgerName", ledgerName)
                .attr("version", stat)
                .attr("content", mlInfo)
                .log("Updating metadata");

        String path = PREFIX + ledgerName;
        store.put(path, compressLedgerInfo(mlInfo), Optional.of(stat.getVersion()))
                .thenAcceptAsync(newVersion -> callback.operationComplete(null, newVersion),
                        executor.chooseThread(ledgerName))
                .exceptionally(ex -> {
                    executeOrderedOrAsync(ledgerName, () -> callback.operationFailed(getException(ex)));
                    return null;
                });
    }

    @Override
    public void getCursors(String ledgerName, MetaStoreCallback<List<String>> callback) {
        log.debug().attr("ledgerName", ledgerName).log("Get cursors list");

        String path = PREFIX + ledgerName;
        store.getChildren(path)
                .thenAcceptAsync(cursors -> callback.operationComplete(cursors, null), executor
                        .chooseThread(ledgerName))
                .exceptionally(ex -> {
                    executeOrderedOrAsync(ledgerName, () -> callback.operationFailed(getException(ex)));
                    return null;
                });
    }

    @Override
    public void asyncGetCursorInfo(String ledgerName, String cursorName,
            MetaStoreCallback<ManagedCursorInfo> callback) {
        String path = PREFIX + ledgerName + "/" + cursorName;
        log.debug().attr("path", path).log("Reading cursor info");

        store.get(path).whenComplete((optRes, error) -> dispatchCursorInfo(ledgerName, callback, error, () -> {
            if (optRes.isEmpty()) {
                callback.operationFailed(new MetadataNotFoundException("Cursor metadata not found"));
            } else {
                ManagedCursorInfo info;
                try {
                    info = parseManagedCursorInfo(optRes.get().getValue());
                } catch (Exception e) {
                    callback.operationFailed(getException(e));
                    return;
                }
                callback.operationComplete(info, optRes.get().getStat());
            }
        }));
    }

    @Override
    public void asyncUpdateCursorInfo(String ledgerName, String cursorName, ManagedCursorInfo info, Stat stat,
            MetaStoreCallback<Void> callback) {
        log.debug().attr("ledgerName", ledgerName)
                .attr("cursorName", cursorName)
                .attr("cursorsLedgerId", info.getCursorsLedgerId())
                .attr("markDeleteLedgerId", info.getMarkDeleteLedgerId())
                .attr("markDeleteEntryId", info.getMarkDeleteEntryId())
                .attr("lastActive", info.getLastActive())
                .log("Updating cursor info");

        String path = PREFIX + ledgerName + "/" + cursorName;
        // The metadata store retries with the original bytes. Callers retrying this write after an error must
        // likewise reuse its publication ID, payload and expected version. If the first attempt committed,
        // the version check prevents a second update, and matching bytes at the expected next version confirm success.
        if (info.getPublication().isEmpty()) {
            info.setPublication(UUID.randomUUID().toString());
        }

        long expectedVersion;

        if (stat != null) {
            expectedVersion = stat.getVersion();
            log.debug().attr("ledgerName", ledgerName)
                    .attr("cursorName", cursorName)
                    .attr("info", info)
                    .log("Creating consumer on meta-data store");
        } else {
            expectedVersion = -1;
            log.debug().attr("ledgerName", ledgerName)
                    .attr("cursorName", cursorName)
                    .attr("info", info)
                    .log("Updating consumer on meta-data store");
        }
        FutureUtil.supplySafely(() -> {
            byte[] data = compressCursorInfo(info);
            checkCursorWriteAllowed();
            return store.put(path, data, Optional.of(expectedVersion), Set.of(VerifyPublication.INSTANCE));
        }).whenComplete((version, error) -> dispatchCursorInfo(ledgerName, callback, error,
                () -> callback.operationComplete(null, version)));
    }

    // A timed-out factory shutdown can leave callbacks waiting on an earlier PUT or ledger write.
    // The shared store may already contain a replacement cursor with the same name and version.
    private void checkCursorWriteAllowed() {
        if (closed) {
            throw new RejectedExecutionException("Cursor metadata store closed");
        }
    }

    private void dispatchCursorInfo(String ledgerName, MetaStoreCallback<?> callback, Throwable error,
                                    Runnable success) {
        Runnable result = error == null ? success : () -> callback.operationFailed(getException(error));
        if (!submitCursorCallback(ledgerName, result)) {
            // A late response must not start a new write on a cursor whose factory has already shut down.
            CompletableFuture.runAsync(() -> callback.operationFailed(getException(error != null ? error
                    : new RejectedExecutionException("Cursor metadata executor closed"))));
        }
    }

    // A cursor metadata result can be accepted by the executor and still be discarded by shutdownNow().
    // Either the worker or close() claims the callback by removing it from the set.
    private boolean submitCursorCallback(String ledgerName, Runnable callback) {
        synchronized (queuedCursorCallbacks) {
            if (closed) {
                return false;
            }
            queuedCursorCallbacks.add(callback);
        }
        try {
            executor.executeOrdered(ledgerName, () -> {
                synchronized (queuedCursorCallbacks) {
                    if (!queuedCursorCallbacks.remove(callback)) {
                        return;
                    }
                }
                callback.run();
            });
            return true;
        } catch (RejectedExecutionException rejected) {
            synchronized (queuedCursorCallbacks) {
                // If close() already claimed the result, the caller must not invoke the fallback.
                return !queuedCursorCallbacks.remove(callback);
            }
        }
    }

    private void dispatchCursorRemoval(String ledgerName, Runnable callback) {
        if (!submitCursorCallback(ledgerName, callback)) {
            CompletableFuture.runAsync(callback);
        }
    }

    @Override
    public void asyncRemoveCursor(String ledgerName, String cursorName, MetaStoreCallback<Void> callback) {
        String path = PREFIX + ledgerName + "/" + cursorName;
        log.info().attr("ledgerName", ledgerName).attr("cursorName", cursorName).log("Remove cursor");

        // A rejected callback dispatch must not turn a successful deletion into a failed one.
        FutureUtil.supplySafely(() -> {
            checkCursorWriteAllowed();
            return store.delete(path, Optional.empty())
                    .exceptionallyCompose(ex -> checkCursorRemoved(path, ex));
        }).whenComplete((ignored, error) ->
                dispatchCursorRemoval(ledgerName, () -> {
                    if (error == null) {
                        log.debug().attr("ledgerName", ledgerName).attr("cursorName", cursorName)
                                .log("Cursor delete done");
                    } else if (FutureUtil.unwrapCompletionException(error)
                            instanceof MetadataStoreException.NotFoundException) {
                        log.info().attr("ledgerName", ledgerName).attr("cursorName", cursorName)
                                .log("Cursor delete done because it did not exist");
                    } else {
                        callback.operationFailed(getException(error));
                        return;
                    }
                    callback.operationComplete(null, null);
                }));
    }

    /**
     * A failed response does not prove that the store did not remove the cursor, so read it back. The sync is needed
     * because a client that lost its connection may read from a ZooKeeper server that lags behind.
     *
     * @return a future that completes if the cursor is gone, and fails with {@code removalFailure} if it still exists
     *         or cannot be read
     */
    private CompletableFuture<Void> checkCursorRemoved(String path, Throwable removalFailure) {
        if (FutureUtil.unwrapCompletionException(removalFailure) instanceof MetadataStoreException.NotFoundException) {
            return CompletableFuture.failedFuture(removalFailure);
        }
        return store.sync(path).thenCompose(__ -> store.get(path)).handle((cursor, readFailure) -> {
            if (readFailure != null || cursor.isPresent()) {
                throw FutureUtil.wrapToCompletionException(removalFailure);
            }
            log.info().attr("path", path).exceptionMessage(removalFailure)
                    .log("Cursor is gone although its removal reported a failure");
            return null;
        });
    }

    @Override
    public void removeManagedLedger(String ledgerName, MetaStoreCallback<Void> callback) {
        removeManagedLedgerWithExpectedVersion(ledgerName, Optional.empty(), callback);
    }

    @Override
    public void removeManagedLedger(String ledgerName, Stat stat, MetaStoreCallback<Void> callback) {
        removeManagedLedgerWithExpectedVersion(ledgerName,
                stat != null ? Optional.of(stat.getVersion()) : Optional.empty(), callback);
    }

    @Override
    public void removeManagedLedger(String ledgerName, long expectedVersion, MetaStoreCallback<Void> callback) {
        removeManagedLedgerWithExpectedVersion(ledgerName, Optional.of(expectedVersion), callback);
    }

    private void removeManagedLedgerWithExpectedVersion(String ledgerName, Optional<Long> expectedVersion,
                                                       MetaStoreCallback<Void> callback) {
        log.info().attr("ledgerName", ledgerName).log("Remove ManagedLedger");

        String path = PREFIX + ledgerName;
        store.delete(path, expectedVersion)
                .thenAcceptAsync(v -> {
                    log.debug().attr("ledgerName", ledgerName).log("Managed ledger delete done");
                    callback.operationComplete(null, null);
                }, executor.chooseThread(ledgerName))
                .exceptionally(ex -> {
                    executeOrderedOrAsync(ledgerName, () -> callback.operationFailed(getException(ex)));
                    return null;
                });
    }

    @Override
    public Iterable<String> getManagedLedgers() throws MetaStoreException {
        try {
            return store.getChildren(BASE_NODE).join();
        } catch (CompletionException e) {
            throw getException(e);
        }
    }

    @Override
    public CompletableFuture<Boolean> asyncExists(String path) {
        return store.exists(PREFIX + path);
    }

    @Override
    public void watchManagedLedgerInfo(String ledgerName, UpdateCallback<ManagedLedgerInfo> callback) {
        managedLedgerInfoUpdateCallbackMap.compute(PREFIX + ledgerName, (path, currentCallbacks) -> {
            Set<UpdateCallback<ManagedLedgerInfo>> callbacks =
                    currentCallbacks != null ? currentCallbacks : ConcurrentHashMap.newKeySet();
            callbacks.add(callback);
            return callbacks;
        });
    }

    @Override
    public void unwatchManagedLedgerInfo(String ledgerName, UpdateCallback<ManagedLedgerInfo> callback) {
        managedLedgerInfoUpdateCallbackMap.computeIfPresent(PREFIX + ledgerName, (path, callbacks) -> {
            callbacks.remove(callback);
            return callbacks.isEmpty() ? null : callbacks;
        });
    }

    @Override
    public void accept(Notification notification) {
        if (!notification.getPath().startsWith(PREFIX) || notification.getType() != NotificationType.Modified) {
            return;
        }
        Set<UpdateCallback<ManagedLedgerInfo>> callbacks =
                managedLedgerInfoUpdateCallbackMap.get(notification.getPath());
        if (callbacks == null) {
            return;
        }
        // Copied before the read, so that a callback added in the meantime isn't notified: its managed ledger is just
        // being opened and reads the info itself
        List<UpdateCallback<ManagedLedgerInfo>> callbacksToNotify = List.copyOf(callbacks);
        String ledgerName = notification.getPath().substring(PREFIX.length());
        store.get(notification.getPath()).thenAcceptAsync(optResult -> {
            if (optResult.isPresent()) {
                for (UpdateCallback<ManagedLedgerInfo> callback : callbacksToNotify) {
                    // Parse the info for each callback: it is mutable, and the managed ledgers keep parts of it
                    ManagedLedgerInfo info;
                    try {
                        info = parseManagedLedgerInfo(optResult.get().getValue());
                        info = updateMLInfoTimestamp(info);
                        callback.onUpdate(info, optResult.get().getStat());
                    } catch (Exception e) {
                        log.error().attr("ledgerName", ledgerName).exception(e)
                                .log("Error when parseManagedLedgerInfo");
                    }
                }
            }
        }, executor.chooseThread(ledgerName)).exceptionally(ex -> {
            log.error().attr("ledgerName", ledgerName).exception(ex).log("Error when read ManagedLedgerInfo");
            return null;
        });
    }

    //
    // update timestamp if missing or 0
    // 3 cases - timestamp does not exist for ledgers serialized before
    // - timestamp is 0 for a ledger in recovery
    // - ledger has timestamp which is the normal case now

    private static ManagedLedgerInfo updateMLInfoTimestamp(ManagedLedgerInfo info) {
        List<ManagedLedgerInfo.LedgerInfo> infoList = new ArrayList<>(info.getLedgerInfosCount());
        long currentTime = System.currentTimeMillis();

        for (int i = 0; i < info.getLedgerInfosCount(); i++) {
            ManagedLedgerInfo.LedgerInfo ledgerInfo = info.getLedgerInfoAt(i);
            if (!ledgerInfo.hasTimestamp() || ledgerInfo.getTimestamp() == 0) {
                ManagedLedgerInfo.LedgerInfo updatedInfo = new ManagedLedgerInfo.LedgerInfo();
                updatedInfo.copyFrom(ledgerInfo);
                updatedInfo.setTimestamp(currentTime);
                infoList.add(updatedInfo);
            } else {
                infoList.add(ledgerInfo);
            }
        }
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        mlInfo.addAllLedgerInfos(infoList);
        if (info.hasTerminatedPosition()) {
            mlInfo.setTerminatedPosition().copyFrom(info.getTerminatedPosition());
        }
        for (int i = 0; i < info.getPropertiesCount(); i++) {
            mlInfo.addProperty().copyFrom(info.getPropertyAt(i));
        }
        if (info.hasPublication()) {
            mlInfo.setPublication(info.getPublication());
        }
        return mlInfo;
    }

    private static MetaStoreException getException(Throwable t) {
        Throwable actEx = FutureUtil.unwrapCompletionException(t);
        if (actEx instanceof MetadataStoreException.BadVersionException badVersionException) {
            return new ManagedLedgerException.BadVersionException(badVersionException);
        } else if (actEx instanceof MetaStoreException metaStoreException){
            return metaStoreException;
        } else {
            return new MetaStoreException(actEx);
        }
    }

    public byte[] compressLedgerInfo(ManagedLedgerInfo managedLedgerInfo) {
        CompressionType compressionType = ledgerInfoCompressionConfig.getCompressionType();
        if (compressionType.equals(CompressionType.NONE)) {
            return managedLedgerInfo.toByteArray();
        }

        int uncompressedSize = managedLedgerInfo.getSerializedSize();
        if (uncompressedSize > ledgerInfoCompressionConfig.getCompressSizeThresholdInBytes()) {
            ManagedLedgerInfoMetadata mlInfoMetadata = tlMlInfoMetadata.get();
            mlInfoMetadata.clear();
            mlInfoMetadata.setCompressionType(compressionType)
                    .setUncompressedSize(uncompressedSize);
            return compressManagedInfo(managedLedgerInfo.toByteArray(), mlInfoMetadata.toByteArray(),
                    mlInfoMetadata.getSerializedSize(), compressionType);
        }

        return managedLedgerInfo.toByteArray();
    }

    public byte[] compressCursorInfo(ManagedCursorInfo managedCursorInfo) {
        CompressionType compressionType = cursorInfoCompressionConfig.getCompressionType();
        if (compressionType.equals(CompressionType.NONE)) {
            return managedCursorInfo.toByteArray();
        }

        int uncompressedSize = managedCursorInfo.getSerializedSize();
        if (uncompressedSize > cursorInfoCompressionConfig.getCompressSizeThresholdInBytes()) {
            ManagedCursorInfoMetadata metadata = tlCursorInfoMetadata.get();
            metadata.clear();
            metadata.setCompressionType(compressionType)
                    .setUncompressedSize(uncompressedSize);
            return compressManagedInfo(managedCursorInfo.toByteArray(), metadata.toByteArray(),
                    metadata.getSerializedSize(), compressionType);
        }

        return managedCursorInfo.toByteArray();
    }

    public ManagedLedgerInfo parseManagedLedgerInfo(byte[] data) throws Exception {
        ByteBuf byteBuf = Unpooled.wrappedBuffer(data);

        byte[] metadataBytes = extractCompressMetadataBytes(byteBuf);
        if (metadataBytes != null) {
            try {
                ManagedLedgerInfoMetadata metadata = tlMlInfoMetadata.get();
                metadata.clear();
                metadata.parseFrom(metadataBytes);
                ByteBuf uncompressed = getCompressionCodec(metadata.getCompressionType())
                        .decode(byteBuf, metadata.getUncompressedSize());
                try {
                    ManagedLedgerInfo info = new ManagedLedgerInfo();
                    info.parseFrom(uncompressed, uncompressed.readableBytes());
                    info.materialize();
                    return info;
                } finally {
                    uncompressed.release();
                }
            } catch (Exception e) {
                log.error().exception(e).log("Failed to parse managedLedgerInfo metadata,"
                        + " fall back to parse managedLedgerInfo directly");
                ManagedLedgerInfo info = new ManagedLedgerInfo();
                info.parseFrom(data);
                return info;
            } finally {
                byteBuf.release();
            }
        } else {
            ManagedLedgerInfo info = new ManagedLedgerInfo();
            info.parseFrom(data);
            return info;
        }
    }

    public ManagedCursorInfo parseManagedCursorInfo(byte[] data) throws Exception {
        ByteBuf byteBuf = Unpooled.wrappedBuffer(data);

        byte[] metadataBytes = extractCompressMetadataBytes(byteBuf);
        if (metadataBytes != null) {
            try {
                ManagedCursorInfoMetadata metadata = tlCursorInfoMetadata.get();
                metadata.clear();
                metadata.parseFrom(metadataBytes);
                ByteBuf uncompressed = getCompressionCodec(metadata.getCompressionType())
                        .decode(byteBuf, metadata.getUncompressedSize());
                try {
                    ManagedCursorInfo info = new ManagedCursorInfo();
                    info.parseFrom(uncompressed, uncompressed.readableBytes());
                    info.materialize();
                    return info;
                } finally {
                    uncompressed.release();
                }
            } catch (Exception e) {
                log.error().exception(e).log("Failed to parse ManagedCursorInfo metadata,"
                        + " fall back to parse ManagedCursorInfo directly");
                ManagedCursorInfo info = new ManagedCursorInfo();
                info.parseFrom(data);
                return info;
            } finally {
                byteBuf.release();
            }
        } else {
            ManagedCursorInfo info = new ManagedCursorInfo();
            info.parseFrom(data);
            return info;
        }
    }

    /**
     * Compress Managed Info data such as LedgerInfo, CursorInfo.
     *
     * compression data structure
     * [MAGIC_NUMBER](2) + [METADATA_SIZE](4) + [METADATA_PAYLOAD] + [MANAGED_LEDGER_INFO_PAYLOAD]
     */
    private byte[] compressManagedInfo(byte[] info, byte[] metadata, int metadataSerializedSize,
                                       CompressionType compressionType) {
        if (compressionType == null || compressionType.equals(CompressionType.NONE)) {
            return info;
        }

        CompositeByteBuf compositeByteBuf = PulsarByteBufAllocator.DEFAULT.compositeBuffer();
        try {
            ByteBuf metadataByteBuf = PulsarByteBufAllocator.DEFAULT.buffer(metadataSerializedSize + 6,
                    metadataSerializedSize + 6);
            metadataByteBuf.writeShort(MAGIC_MANAGED_INFO_METADATA);
            metadataByteBuf.writeInt(metadataSerializedSize);
            metadataByteBuf.writeBytes(metadata);
            ByteBuf encodeByteBuf = getCompressionCodec(compressionType)
                    .encode(Unpooled.wrappedBuffer(info));
            compositeByteBuf.addComponent(true, metadataByteBuf);
            compositeByteBuf.addComponent(true, encodeByteBuf);
            byte[] dataBytes = new byte[compositeByteBuf.readableBytes()];
            compositeByteBuf.readBytes(dataBytes);
            return dataBytes;
        } finally {
            compositeByteBuf.release();
        }
    }

    private byte[] extractCompressMetadataBytes(ByteBuf data) {
        if (data.readableBytes() > 0 && data.readShort() == MAGIC_MANAGED_INFO_METADATA) {
            int metadataSize = data.readInt();
            byte[] metadataBytes = new byte[metadataSize];
            data.readBytes(metadataBytes);
            return metadataBytes;
        }
        return null;
    }

    private CompressionCodec getCompressionCodec(CompressionType compressionType) {
        return CompressionCodecProvider.getCompressionCodec(
                org.apache.pulsar.common.api.proto.CompressionType.valueOf(compressionType.name()));
    }

}
