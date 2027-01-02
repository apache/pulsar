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

import com.google.common.annotations.VisibleForTesting;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.bookkeeper.zookeeper.BoundExponentialBackoffRetryPolicy;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyExistsException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.MetadataStoreLifecycle;
import org.apache.pulsar.metadata.api.MetadataStoreProvider;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.OptionsHelper;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.batching.AbstractBatchedMetadataStore;
import org.apache.pulsar.metadata.impl.batching.MetadataOp;
import org.apache.pulsar.metadata.impl.batching.OpDelete;
import org.apache.pulsar.metadata.impl.batching.OpGet;
import org.apache.pulsar.metadata.impl.batching.OpGetChildren;
import org.apache.pulsar.metadata.impl.batching.OpPut;
import org.apache.pulsar.metadata.impl.batching.ZKMetadataStoreBatchStrategy;
import org.apache.zookeeper.AddWatchMode;
import org.apache.zookeeper.AsyncCallback;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.OpResult;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;

@CustomLog
public class ZKMetadataStore extends AbstractBatchedMetadataStore
        implements MetadataStoreExtended, MetadataStoreLifecycle {
    public static final String ZK_SCHEME = "zk";
    public static final String ZK_SCHEME_IDENTIFIER = "zk:";
    // ephemeralOwner value for persistent nodes
    private static final long NOT_EPHEMERAL = 0L;
    // Only PulsarZooKeeperClient, which is always used outside tests, provides the last zxid that it has seen
    private static final long UNKNOWN_ZXID = -1L;

    private final Set<CompletableFuture<Optional<GetResult>>> publicationReads = ConcurrentHashMap.newKeySet();
    private final String zkConnectString;
    private final MetadataStoreConfig metadataStoreConfig;
    private final boolean isZkManaged;
    private final ZooKeeper zkc;
    private final ZKSessionWatcher sessionWatcher;
    private final Watcher eventWatcher = this::handleWatchEvent;

    public ZKMetadataStore(String metadataURL, MetadataStoreConfig metadataStoreConfig, boolean enableSessionWatcher)
            throws MetadataStoreException {
        super(metadataStoreConfig);

        ZooKeeper newZooKeeper = null;
        ZKSessionWatcher newSessionWatcher = null;
        try {
            if (metadataURL.startsWith(ZK_SCHEME_IDENTIFIER)) {
                this.zkConnectString = metadataURL.substring(ZK_SCHEME_IDENTIFIER.length());
            } else {
                this.zkConnectString = metadataURL;
            }
            this.metadataStoreConfig = metadataStoreConfig;

            isZkManaged = true;
            newZooKeeper = PulsarZooKeeperClient.newBuilder().connectString(zkConnectString)
                    .connectRetryPolicy(new BoundExponentialBackoffRetryPolicy(100, 60_000, Integer.MAX_VALUE))
                    .allowReadOnlyMode(metadataStoreConfig.isAllowReadOnlyOperations())
                    .sessionTimeoutMs(metadataStoreConfig.getSessionTimeoutMillis())
                    .watchers(Collections.singleton(this::processSessionWatcher))
                    .configPath(metadataStoreConfig.getConfigFilePath())
                    .build();
            zkc = newZooKeeper;
            if (enableSessionWatcher) {
                newSessionWatcher = new ZKSessionWatcher(zkc, this::receivedSessionEvent);
            }
            sessionWatcher = newSessionWatcher;
            zkc.addWatch("/", eventWatcher, AddWatchMode.PERSISTENT_RECURSIVE);
            initBatchStrategy();
        } catch (Throwable t) {
            // The caller doesn't get a store that it could close
            for (AutoCloseable resource : Arrays.asList(newZooKeeper, newSessionWatcher, super::close)) {
                try {
                    if (resource != null) {
                        resource.close();
                    }
                } catch (Exception e) {
                    t.addSuppressed(e);
                }
            }
            throw new MetadataStoreException(t);
        }
    }

    @VisibleForTesting
    void processSessionWatcher(WatchedEvent event) {
        if (sessionWatcher != null) {
            ZKSessionWatcher.SessionEventSnapshot stateSnapshot;
            if (event instanceof PulsarZooKeeperClient.HandleStateWatchedEvent handleStateEvent) {
                stateSnapshot = new ZKSessionWatcher.SessionEventSnapshot(event,
                        handleStateEvent.getHandleGeneration(), handleStateEvent.getSessionId(),
                        handleStateEvent.getClientState());
            } else {
                long handleGeneration = zkc instanceof PulsarZooKeeperClient
                        ? ((PulsarZooKeeperClient) zkc).getCurrentHandleGeneration()
                        : ZKSessionWatcher.UNKNOWN_HANDLE_GENERATION;
                stateSnapshot = new ZKSessionWatcher.SessionEventSnapshot(
                        event, handleGeneration, zkc.getSessionId(), zkc.getState());
            }
            processEvent(sessionWatcher::process, stateSnapshot);
        }
    }

    @VisibleForTesting
    public ZKMetadataStore(ZooKeeper zkc) {
        this(zkc, MetadataStoreConfig.builder().build());
    }

    @VisibleForTesting
    public ZKMetadataStore(ZooKeeper zkc, MetadataStoreConfig config) {
        this(zkc, config, false);
    }

    @VisibleForTesting
    public ZKMetadataStore(ZooKeeper zkc, MetadataStoreConfig config, boolean isZkManaged) {
        this(zkc, config, isZkManaged, true);
    }

    @VisibleForTesting
    ZKMetadataStore(ZooKeeper zkc, boolean startSessionWatcherScheduler) {
        this(zkc, MetadataStoreConfig.builder().build(), false, startSessionWatcherScheduler);
    }

    @SneakyThrows
    private ZKMetadataStore(ZooKeeper zkc, MetadataStoreConfig config, boolean isZkManaged,
                            boolean startSessionWatcherScheduler) {
        super(config);
        this.zkConnectString = null;
        this.metadataStoreConfig = null;
        this.isZkManaged = isZkManaged;
        this.zkc = zkc;
        this.sessionWatcher = new ZKSessionWatcher(
                zkc, this::receivedSessionEvent, startSessionWatcherScheduler);
        zkc.addWatch("/", eventWatcher, AddWatchMode.PERSISTENT_RECURSIVE);
        initBatchStrategy();
    }

    private void initBatchStrategy() {
        ZKMetadataStoreBatchStrategy batchStrategy =
                new ZKMetadataStoreBatchStrategy(nodeSizeStats, maxOperations, maxSize, zkc);
        this.maxSize = batchStrategy.maxSize();
        super.metadataStoreBatchStrategy = batchStrategy;
    }

    @Override
    protected void receivedSessionEvent(SessionEvent event) {
        if (event == SessionEvent.SessionReestablished) {
            // Recreate the persistent watch on the new session
            zkc.addWatch("/", eventWatcher, AddWatchMode.PERSISTENT_RECURSIVE,
                    (rc, path, ctx) -> {
                        if (rc == Code.OK.intValue()) {
                            super.receivedSessionEvent(event);
                        } else {
                            log.error().attr("code", Code.get(rc))
                                    .log("Failed to recreate persistent watch on ZooKeeper");
                            // Only another session may reestablish the session on the re-connectable client, which
                            // replaces it below
                            if (sessionWatcher != null) {
                                if (zkc instanceof PulsarZooKeeperClient) {
                                    sessionWatcher.setSessionReplaced();
                                } else {
                                    sessionWatcher.setSessionInvalid();
                                }
                            }
                            // On the re-connectable client, mark the session as expired to trigger a new reconnect,
                            // and we will have the chance to set the watch again on the new session.
                            if (zkc instanceof PulsarZooKeeperClient) {
                                ((PulsarZooKeeperClient) zkc).process(
                                        new WatchedEvent(Watcher.Event.EventType.None,
                                                Watcher.Event.KeeperState.Expired,
                                                null));
                             }
                        }
                    }, null);
        } else {
            super.receivedSessionEvent(event);
        }
    }

    @Override
    public CompletableFuture<Void> sync(String path) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        zkc.sync(path, new AsyncCallback.VoidCallback() {
            @Override
            public void processResult(int rc, String s, Object o) {
                Code code = Code.get(rc);
                if (code == Code.OK) {
                    result.complete(null);
                } else {
                    MetadataStoreException e = getException(code, path);
                    result.completeExceptionally(e);
                }
            }
        }, null);
        return result;
    }

    @Override
    protected void batchOperation(List<MetadataOp> ops) {
        batchOperation(ops, false);
    }

    private void batchOperation(List<MetadataOp> ops, boolean splitFromRejectedBatch) {
        long lastZxid = zkc instanceof PulsarZooKeeperClient client ? client.getLastZxid() : UNKNOWN_ZXID;
        try {
            zkc.multi(ops.stream().map(this::convertOp).collect(Collectors.toList()), (rc, path, ctx, results) -> {
                if (results == null) {
                    Code code = Code.get(rc);
                    if (code == Code.CONNECTIONLOSS) {
                        // There is the chance that we caused a connection reset by sending or requesting a batch
                        // that passed the max ZK limit.

                        // Build the log warning message
                        // summarize the operations by type
                        final int logThresholdPut = maxSize >> 4;
                        final int logThresholdGet = maxSize >> 4;
                        String countsByType = ops.stream().collect(
                                        Collectors.groupingBy(MetadataOp::getType, Collectors.summingInt(op -> 1)))
                                .entrySet().stream().map(e -> e.getValue() + " " + e.getKey().name())
                                .collect(Collectors.joining(", "));
                        boolean shouldLimitLogLen = ops.size() > 16;
                        List<Triple<String, String, Integer>> opsForLog = ops.stream()
                                .filter(item -> {
                                    if (!shouldLimitLogLen) {
                                        return true;
                                    }
                                    return switch (item.getType()) {
                                        case PUT -> item.asPut().getData().length > logThresholdPut;
                                        case GET -> nodeSizeStats
                                                .getMaxSizeOfSameResourceType(item.getPath()) > logThresholdGet;
                                        case GET_CHILDREN -> nodeSizeStats
                                                .getMaxChildrenCountOfSameResourceType(item.getPath()) > 512;
                                        default -> false;
                                    };
                                })
                                .map(op -> Triple.of(op.getPath(), op.getType().toString(), op.size()))
                                .collect(Collectors.toList());
                        Long totalSize = ops.stream().collect(Collectors.summingLong(MetadataOp::size));
                        log.warn()
                                .attr("countsByType", countsByType)
                                .attr("totalSize", totalSize)
                                .attr("largeOps", opsForLog)
                                .log("Connection loss while executing batch operation."
                                        + " Retrying individual operations one-by-one.");

                        // Retry with the individual operations
                        scheduleDelayedTask(100, TimeUnit.MILLISECONDS,
                            () -> ops.forEach(o -> retryAfterConnectionLoss(o, lastZxid)));
                    } else if (code == Code.BADARGUMENTS && ops.size() > 1 && ops.stream().allMatch(
                            op -> op.getType() == MetadataOp.Type.GET
                                    || op.getType() == MetadataOp.Type.GET_CHILDREN)) {
                        retryRejectedReadBatch(ops, splitFromRejectedBatch);
                    } else {
                        MetadataStoreException e = getException(code, path);
                        ops.forEach(o -> o.getFuture().completeExceptionally(e));
                    }
                    return;
                }

                // Trigger all the futures in the batch
                safeExecuteCallbacks(() -> {
                    for (int i = 0; i < ops.size(); i++) {
                        OpResult opr = results.get(i);
                        MetadataOp op = ops.get(i);
                            switch (op.getType()) {
                                case PUT:
                                    handlePutResult(op.asPut(), opr);
                                    break;
                                case DELETE:
                                    handleDeleteResult(op.asDelete(), opr);
                                    break;
                                case GET:
                                    handleGetResult(op.asGet(), opr);
                                    break;
                                case GET_CHILDREN:
                                    handleGetChildrenResult(op.asGetChildren(), opr);
                                    break;
                                default:
                                    op.getFuture().completeExceptionally(new MetadataStoreException(
                                            "Operation type not supported in multi: " + op.getType()));
                            }
                        }
                }, ops);
            }, null);
        } catch (Throwable t) {
            ops.forEach(o -> o.getFuture().completeExceptionally(new MetadataStoreException(t)));
        }
    }

    private void retryAfterConnectionLoss(MetadataOp op, long lastZxid) {
        if (op.getType() == MetadataOp.Type.DELETE && op.asDelete().getOptExpectedVersion().isPresent()
                && lastZxid != UNKNOWN_ZXID) {
            retryDeleteOfSameNode(op.asDelete(), lastZxid);
        } else {
            batchOperation(Collections.singletonList(op));
        }
    }

    /**
     * Sends a delete with an expected version again after its reply was lost, but only if the node is still the one
     * that the delete was sent for. ZooKeeper may have applied the delete already, and another session may have created
     * the node again since then. The version doesn't tell the two nodes apart, because it starts at 0 for every new
     * node.
     *
     * @param lastZxid the last zxid that the client had seen when it sent the delete. The caller knew the version of
     *                 the node by then, so a node that was created later is a different one.
     */
    private void retryDeleteOfSameNode(OpDelete op, long lastZxid) {
        String path = op.getPath();
        // The check is a write for ZooKeeper, so the first delete is either applied before it or never. A read doesn't
        // ensure this, not even after a sync, which the leader doesn't order after the writes that it is committing.
        Op check = Op.check(path, op.getOptExpectedVersion().orElse(-1L).intValue());
        try {
            zkc.multi(List.of(check), (rc, path1, ctx, results) -> {
                if (rc != Code.OK.intValue()) {
                    handleFailedDeleteRetry(op, lastZxid, Code.get(rc));
                    return;
                }
                zkc.exists(path, false, (rc2, path2, ctx2, stat) -> {
                    if (rc2 != Code.OK.intValue()) {
                        handleFailedDeleteRetry(op, lastZxid, Code.get(rc2));
                    } else if (stat.getCzxid() > lastZxid) {
                        log.info().attr("path", path)
                                .log("Not retrying the delete of a node that was created again in the meantime");
                        handleFailedDeleteRetry(op, lastZxid, Code.NONODE);
                    } else {
                        batchOperation(Collections.singletonList(op));
                    }
                }, null);
            }, null);
        } catch (Throwable t) {
            op.getFuture().completeExceptionally(new MetadataStoreException(t));
        }
    }

    private void handleFailedDeleteRetry(OpDelete op, long lastZxid, Code code) {
        safeExecuteCallback(() -> {
            if (code != Code.CONNECTIONLOSS) {
                op.getFuture().completeExceptionally(getException(code, op.getPath()));
                return;
            }
            try {
                scheduleDelayedTask(100, TimeUnit.MILLISECONDS, () -> retryDeleteOfSameNode(op, lastZxid));
            } catch (RejectedExecutionException closed) {
                op.getFuture().completeExceptionally(new MetadataStoreException.AlreadyClosedException(closed));
            }
        }, op.getFuture());
    }

    /**
     * Retries a read batch that the server rejected for exceeding its multiRead.maxOps or
     * multiRead.maxResponseBytes limit, which ZooKeeper reports as BADARGUMENTS for the whole batch. Batches are
     * formed from estimated response sizes, so a batch can exceed the limits even though each of its reads is valid.
     * Halving the batch ends in single reads, and a rejected single read fails its future instead of being retried,
     * so a batch of n reads results in at most 2n - 1 requests. Only the rejection of the original batch is logged as
     * a warning, because splitting a batch can result in up to n - 1 rejections.
     */
    private void retryRejectedReadBatch(List<MetadataOp> ops, boolean splitFromRejectedBatch) {
        if (splitFromRejectedBatch) {
            log.trace().attr("operations", ops.size())
                    .log("ZooKeeper rejected a part of a split read batch. Retrying it as two smaller batches.");
        } else {
            log.warn().attr("operations", ops.size())
                    .log("ZooKeeper rejected a read batch for exceeding its multiRead.maxOps or"
                            + " multiRead.maxResponseBytes limit. Retrying it as smaller batches.");
        }
        int middle = ops.size() / 2;
        safeExecuteCallbacks(() -> {
            batchOperation(ops.subList(0, middle), true);
            batchOperation(ops.subList(middle, ops.size()), true);
        }, ops);
    }

    private void handlePutResult(OpPut op, OpResult opr) {
        if (opr instanceof OpResult.ErrorResult) {
            OpResult.ErrorResult er = (OpResult.ErrorResult) opr;
            Code code = Code.get(er.getErr());
            if (code == Code.NONODE) {
                // Receiving no-node for a put operation, means that parent node are not
                // existing: let's make sure to create them
                internalStorePut(op);
            } else if (code == Code.NODEEXISTS) {
                // We're emulating a request to create node, so the version is invalid
                op.getFuture().completeExceptionally(getException(Code.BADVERSION, op.getPath()));
            } else if (code == Code.RUNTIMEINCONSISTENCY || code == Code.OK) {
                // This error will happen when other items in the batch did already fail. In this case, we're
                // retrying the operation individually
                internalStorePut(op);
            } else {
                op.getFuture().completeExceptionally(getException(code, op.getPath()));
            }
        } else if (opr instanceof OpResult.CreateResult) {
            OpResult.CreateResult cr = (OpResult.CreateResult) opr;
            // Unlike that of create(), the path of a node that multi() has created still starts with the path of the
            // connect string. It ends with the requested path, followed by the number of a sequential node.
            String path = cr.getPath().substring(cr.getPath().lastIndexOf(op.getPath()));
            op.getFuture().complete(new Stat(path, 0, 0, 0, op.isEphemeral(), true));
        } else {
            OpResult.SetDataResult sdr = (OpResult.SetDataResult) opr;
            op.getFuture().complete(getStat(op.getPath(), sdr.getStat()));
        }
    }

    private void handleGetResult(OpGet op, OpResult opr) {
        if (opr instanceof OpResult.ErrorResult) {
            OpResult.ErrorResult er = (OpResult.ErrorResult) opr;
            Code code = Code.get(er.getErr());
            if (code == Code.NONODE) {
                // For get operations, we return an empty optional
                op.getFuture().complete(Optional.empty());
            } else {
                op.getFuture().completeExceptionally(getException(code, op.getPath()));
            }
        } else {
            OpResult.GetDataResult gdr = (OpResult.GetDataResult) opr;
            op.setNextSequenceNumber(
                    nextSequenceNumber(gdr.getStat().getCversion(), gdr.getStat().getNumChildren()));
            op.getFuture().complete(Optional.of(new GetResult(gdr.getData(), getStat(op.getPath(), gdr.getStat()))));
        }
    }

    /**
     * The number that ZooKeeper gives to the next sequential child of a node: the count of the children that have been
     * created under it. {@code Stat.getCversion()} is twice that count minus the number of children. The int
     * arithmetic overflows and recovers, so the result is right up to {@link Integer#MAX_VALUE}.
     */
    static int nextSequenceNumber(int cversion, int numChildren) {
        return (cversion + numChildren) >>> 1;
    }

    /** A node, with the number of its next sequential child. */
    public record SequencedNode(GetResult node, int nextSequenceNumber) {
    }

    /**
     * Read a node along with the number of its next sequential child, which a migration to another store has to carry
     * over. It's read in the same way as with {@link #get(String)}.
     */
    public CompletableFuture<Optional<SequencedNode>> getSequencedNode(String path) {
        OpGet op = new OpGet(path, Set.of());
        return enqueueGet(op).thenApply(result -> result.map(node -> {
            // the sizes of the records that have been read limit the size of the next read batches
            nodeSizeStats.recordGetRes(path, node);
            return new SequencedNode(node, op.getNextSequenceNumber());
        }));
    }

    private void handleGetChildrenResult(OpGetChildren op, OpResult opr) {
        if (opr instanceof OpResult.ErrorResult) {
            OpResult.ErrorResult er = (OpResult.ErrorResult) opr;
            Code code = Code.get(er.getErr());
            if (code == Code.NONODE) {
                op.asGetChildren().getFuture().complete(Collections.emptyList());
            } else {
                op.getFuture().completeExceptionally(getException(code, op.getPath()));
            }
        } else {
            OpResult.GetChildrenResult gdr = (OpResult.GetChildrenResult) opr;
            Collections.sort(gdr.getChildren());
            op.getFuture().complete(gdr.getChildren());
        }
    }

    private void handleDeleteResult(OpDelete op, OpResult opr) {
        if (opr instanceof OpResult.ErrorResult) {
            OpResult.ErrorResult er = (OpResult.ErrorResult) opr;
            Code code = Code.get(er.getErr());
            if (code == Code.RUNTIMEINCONSISTENCY || code == Code.OK) {
                // This error will happen when other items in the batch did already fail. In this case, we're
                // retrying the operation individually
                internalStoreDelete(op);
            } else {
                op.getFuture().completeExceptionally(getException(code, op.getPath()));
            }
        } else {
            op.getFuture().complete(null);
        }
    }

    private Op convertOp(MetadataOp op) {
        switch (op.getType()) {
            case GET: {
                return Op.getData(op.asGet().getPath());
            }
            case PUT: {
                OpPut p = op.asPut();
                CreateMode createMode = getCreateMode(p.getOptions());
                if (p.getOptExpectedVersion().isPresent() && p.getOptExpectedVersion().get() == -1L) {
                    // We are assuming a create operation
                    return Op.create(p.getPath(), p.getData(), ZooDefs.Ids.OPEN_ACL_UNSAFE, createMode);
                } else {
                    // Assuming a set-data
                    return Op.setData(p.getPath(), p.getData(), p.getOptExpectedVersion().orElse(-1L).intValue());
                }
            }
            case DELETE: {
                OpDelete d = op.asDelete();
                return Op.delete(d.getPath(), d.getOptExpectedVersion().orElse(-1L).intValue());
            }
            case GET_CHILDREN: {
                return Op.getChildren(op.asGetChildren().getPath());
            }

            default:
                return null;
        }
    }

    @Override
    public CompletableFuture<Boolean> existsFromStore(String path, Set<Option> opts) {
        CompletableFuture<Boolean> future = new CompletableFuture<>();

        try {
            zkc.exists(path, null, (rc, path1, ctx, stat) -> {
                safeExecuteCallback(() -> {
                    Code code = Code.get(rc);
                    if (code == Code.OK) {
                        future.complete(true);
                    } else if (code == Code.NONODE) {
                        future.complete(false);
                    } else {
                        future.completeExceptionally(getException(code, path));
                    }
                }, future);
            }, future);
        } catch (Throwable t) {
            future.completeExceptionally(new MetadataStoreException(t));

        }

        return future;
    }

    private void internalStoreDelete(OpDelete op) {
        int expectedVersion = op.getOptExpectedVersion().orElse(-1L).intValue();

        CompletableFuture<Void> future = op.getFuture();

        try {
            zkc.delete(op.getPath(), expectedVersion, (rc, path1, ctx) -> {
                safeExecuteCallback(() -> {
                    Code code = Code.get(rc);
                    if (code == Code.OK) {
                        future.complete(null);
                    } else {
                        future.completeExceptionally(getException(code, op.getPath()));
                    }
                }, future);
            }, null);
        } catch (Throwable t) {
            future.completeExceptionally(new MetadataStoreException(t));
        }
    }

    @Override
    protected CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> expectedVersion,
                                               Set<Option> opts) {
        var written = super.storePut(path, data, expectedVersion, opts);
        // The publication ID identifies the write at expectedVersion + 1 (version 0 for a create).
        // Ephemeral nodes require checking session ownership, and sequential creates use a server-assigned path.
        if (!opts.contains(Option.VerifyPublication.INSTANCE) || expectedVersion.isEmpty()
                || OptionsHelper.isEphemeral(opts) || OptionsHelper.isSequential(opts)) {
            return written;
        }
        return written.exceptionallyCompose(error -> {
            // A write retried individually after a failed multi can lose its reply directly.
            if (!(error instanceof BadVersionException) && !(error.getCause() instanceof KeeperException ke
                    && isUncertainResult(ke.code()))) {
                return CompletableFuture.failedFuture(error);
            }
            long nextVersion = expectedVersion.get() + 1;
            return readPublication(path).thenApply(value -> {
                GetResult stored = value.orElse(null);
                if (stored != null && !stored.getStat().isEphemeral() && stored.getStat().getVersion() == nextVersion) {
                    if (Arrays.equals(data, stored.getValue())) {
                        return stored.getStat();
                    }
                    log.warn().attr("path", path).attr("version", nextVersion)
                            .log("Stored bytes differ from the attempted publication at the expected next version");
                }
                throw new CompletionException(error);
            });
        });
    }

    private static boolean isUncertainResult(Code code) {
        return PulsarZooKeeperClient.ZooWorker.isRecoverableException(code.intValue()) || code == Code.REQUESTTIMEOUT;
    }

    private CompletableFuture<Optional<GetResult>> readPublication(String path) {
        var result = new CompletableFuture<Optional<GetResult>>();
        publicationReads.add(result);
        result.whenComplete((__, error) -> publicationReads.remove(result));
        readPublication(path, result, Backoff.create());
        return result;
    }

    private void readPublication(String path, CompletableFuture<Optional<GetResult>> result, Backoff backoff) {
        if (isClosed()) {
            result.completeExceptionally(new MetadataStoreException.AlreadyClosedException());
            return;
        }
        // A single-node getData can read a valid znode even when its size exceeds the server's multiRead limit.
        try {
            zkc.getData(path, false, (rc, __, ctx, bytes, stat) -> safeExecuteCallback(() -> {
                if (result.isDone()) {
                    return;
                }
                Code code = Code.get(rc);
                if (code == Code.OK) {
                    result.complete(Optional.of(new GetResult(bytes, getStat(path, stat))));
                } else if (code == Code.NONODE) {
                    result.complete(Optional.empty());
                } else if (isUncertainResult(code) || code == Code.THROTTLEDOP) {
                    // Keep the original publication pending so subsequent openCursor calls can join the same create.
                    // Only the read is retried, even when the write itself lost its response.
                    try {
                        scheduleDelayedTask(backoff.next().toMillis(), TimeUnit.MILLISECONDS,
                                () -> readPublication(path, result, backoff));
                    } catch (RejectedExecutionException closed) {
                        result.completeExceptionally(new MetadataStoreException.AlreadyClosedException(closed));
                    }
                } else {
                    result.completeExceptionally(getException(code, path));
                }
            }, result), null);
        } catch (RuntimeException e) {
            result.completeExceptionally(new MetadataStoreException(e));
        }
    }

    private void internalStorePut(OpPut opPut) {
        boolean hasVersion = opPut.getOptExpectedVersion().isPresent();
        int expectedVersion = opPut.getOptExpectedVersion().orElse(-1L).intValue();

        CompletableFuture<Stat> future = opPut.getFuture();

        try {
            if (hasVersion && expectedVersion == -1) {
                CreateMode createMode = getCreateMode(opPut.getOptions());
                asyncCreateFullPathOptimistic(zkc, opPut.getPath(), opPut.getData(), createMode,
                        (rc, path1, ctx, name) -> {
                            safeExecuteCallback(() -> {
                                Code code = Code.get(rc);
                                if (code == Code.OK) {
                                    future.complete(new Stat(name, 0, 0, 0, createMode.isEphemeral(), true));
                                } else if (code == Code.NODEEXISTS) {
                                    // We're emulating a request to create node, so the version is invalid
                                    future.completeExceptionally(getException(Code.BADVERSION, opPut.getPath()));
                                } else {
                                    future.completeExceptionally(getException(code, opPut.getPath()));
                                }
                            }, future);
                        });
            } else {
                zkc.setData(opPut.getPath(), opPut.getData(), expectedVersion, (rc, path1, ctx, stat) -> {
                    safeExecuteCallback(() -> {
                        Code code = Code.get(rc);
                        if (code == Code.OK) {
                            future.complete(getStat(path1, stat));
                        } else if (code == Code.NONODE) {
                            if (hasVersion) {
                                // We're emulating here a request to update or create the znode, depending on
                                // the version
                                future.completeExceptionally(getException(Code.BADVERSION, opPut.getPath()));
                            } else {
                                // The z-node does not exist, let's create it first
                                put(opPut.getPath(), opPut.getData(), Optional.of(-1L), opPut.getOptions())
                                        .thenAccept(s -> future.complete(s))
                                        .exceptionally(ex -> {
                                            if (ex.getCause() instanceof BadVersionException) {
                                                // The z-node exist now, let's overwrite it
                                                internalStorePut(opPut);
                                            } else {
                                                future.completeExceptionally(
                                                        MetadataStoreException.wrap(ex.getCause()));
                                            }
                                            return null;
                                        });
                            }
                        } else {
                            future.completeExceptionally(getException(code, opPut.getPath()));
                        }
                    }, future);
                }, null);
            }
        } catch (Throwable t) {
            future.completeExceptionally(new MetadataStoreException(t));
        }
    }

    @Override
    public void close() throws Exception {
        if (isClosed.compareAndSet(false, true)) {
            var closed = new MetadataStoreException.AlreadyClosedException();
            publicationReads.forEach(read -> read.completeExceptionally(closed));
            if (isZkManaged) {
                zkc.close();
            }
            if (sessionWatcher != null) {
                sessionWatcher.close();
            }
            super.close();
        }
    }

    private Stat getStat(String path, org.apache.zookeeper.data.Stat zkStat) {
        return new Stat(path, zkStat.getVersion(), zkStat.getCtime(), zkStat.getMtime(),
                zkStat.getEphemeralOwner() != NOT_EPHEMERAL,
                zkStat.getEphemeralOwner() == zkc.getSessionId());
    }

    private static MetadataStoreException getException(Code code, String path) {
        KeeperException ex = KeeperException.create(code, path);

        switch (code) {
        case BADVERSION:
            return new BadVersionException(ex);
        case NONODE:
            return new NotFoundException(ex);
        case NODEEXISTS:
            return new AlreadyExistsException(ex);
        default:
            return new MetadataStoreException(ex);
        }
    }

    private void handleWatchEvent(WatchedEvent event) {
        log.debug().attr("event", event).log("Received ZK watch");
        String path = event.getPath();
        if (path == null) {
            // Ignore Session events
            return;
        }

        String parent = parent(path);
        Notification childrenChangedNotification = null;

        NotificationType type;
        switch (event.getType()) {
        case NodeCreated:
            type = NotificationType.Created;
            if (parent != null) {
                childrenChangedNotification = new Notification(NotificationType.ChildrenChanged, parent);
            }
            break;

        case NodeDataChanged:
            type = NotificationType.Modified;
            break;

        case NodeChildrenChanged:
            type = NotificationType.ChildrenChanged;
            break;

        case NodeDeleted:
            type = NotificationType.Deleted;
            if (parent != null) {
                childrenChangedNotification = new Notification(NotificationType.ChildrenChanged, parent);
            }
            break;

        default:
            return;
        }

        receivedNotification(new Notification(type, event.getPath()));
        if (childrenChangedNotification != null) {
            receivedNotification(childrenChangedNotification);
        }
    }

    private static CreateMode getCreateMode(Set<Option> opts) {
        boolean ephemeral = OptionsHelper.isEphemeral(opts);
        boolean sequential = OptionsHelper.isSequential(opts);
        if (ephemeral) {
            return sequential ? CreateMode.EPHEMERAL_SEQUENTIAL : CreateMode.EPHEMERAL;
        }
        return sequential ? CreateMode.PERSISTENT_SEQUENTIAL : CreateMode.PERSISTENT;
    }

    public long getZkSessionId() {
        return zkc.getSessionId();
    }

    public ZooKeeper getZkClient() {
        return zkc;
    }

    @Override
    public CompletableFuture<Void> initializeCluster() {
        if (this.zkConnectString == null) {
            return FutureUtil.failedFuture(new MetadataStoreException("metadataURL is not set"));
        }
        if (this.metadataStoreConfig == null) {
            return FutureUtil.failedFuture(new MetadataStoreException("metadataStoreConfig is not set"));
        }
        int chrootIndex = zkConnectString.indexOf("/");
        if (chrootIndex > 0) {
            String chrootPath = zkConnectString.substring(chrootIndex);
            String zkConnectForChrootCreation = zkConnectString.substring(0, chrootIndex);
            try (ZooKeeper chrootZk = PulsarZooKeeperClient.newBuilder()
                    .connectString(zkConnectForChrootCreation)
                    .sessionTimeoutMs(metadataStoreConfig.getSessionTimeoutMillis())
                    .connectRetryPolicy(
                            new BoundExponentialBackoffRetryPolicy(metadataStoreConfig.getSessionTimeoutMillis(),
                                    metadataStoreConfig.getSessionTimeoutMillis(), 0))
                    .configPath(metadataStoreConfig.getConfigFilePath())
                    .build()) {
                if (chrootZk.exists(chrootPath, false) == null) {
                    createFullPathOptimistic(chrootZk, chrootPath, new byte[0], CreateMode.PERSISTENT);
                    log.info().attr("chrootPath", chrootPath).log("Created zookeeper chroot path successfully");
                }
            } catch (Exception e) {
                return FutureUtil.failedFuture(e);
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    private static void asyncCreateFullPathOptimistic(final ZooKeeper zk, final String originalPath, final byte[] data,
                                                      final CreateMode createMode,
                                                      final AsyncCallback.StringCallback callback) {
        zk.create(originalPath, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, createMode, (rc, path, ctx, name) -> {
            if (rc != Code.NONODE.intValue()) {
                callback.processResult(rc, path, ctx, name);
            } else {
                String parent = parent(originalPath);
                if (parent == null) {
                    parent = "/";
                }
                // Create parent nodes as "CONTAINER" so that ZK will automatically delete them when they're empty
                asyncCreateFullPathOptimistic(zk, parent, new byte[0], CreateMode.CONTAINER,
                        (rc1, path1, ctx1, name1) -> {
                            if (rc1 != Code.OK.intValue() && rc1 != Code.NODEEXISTS.intValue()) {
                                callback.processResult(rc1, path1, ctx1, name1);
                            } else {
                                asyncCreateFullPathOptimistic(zk, originalPath, data,
                                        createMode, callback);
                            }
                        });
            }
        }, null);
    }

    private static void createFullPathOptimistic(ZooKeeper zkc, String path, byte[] data, CreateMode createMode)
            throws KeeperException, InterruptedException {
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicInteger rc = new AtomicInteger(Code.OK.intValue());
        asyncCreateFullPathOptimistic(zkc, path, data, createMode, (rc2, path1, ctx, name) -> {
            rc.set(rc2);
            latch.countDown();
        });
        latch.await();
        if (rc.get() != Code.OK.intValue()) {
            throw KeeperException.create(Code.get(rc.get()));
        }
    }
}

class ZkMetadataStoreProvider implements MetadataStoreProvider {

    @Override
    public String urlScheme() {
        return ZKMetadataStore.ZK_SCHEME;
    }

    @Override
    public MetadataStore create(String metadataURL, MetadataStoreConfig metadataStoreConfig,
                                boolean enableSessionWatcher) throws MetadataStoreException {
        if (metadataURL.startsWith(ZKMetadataStore.ZK_SCHEME_IDENTIFIER)) {
            metadataURL = metadataURL.substring(ZKMetadataStore.ZK_SCHEME_IDENTIFIER.length());
        }

        // Create the ZK metadata store
        // Always enable the session watcher, also when the caller doesn't need the session events: the store uses them
        // itself, to install its watch again after an expired session and to clear its caches after a reconnection.
        ZKMetadataStore zkStore = new ZKMetadataStore(metadataURL, metadataStoreConfig, true);

        // Wrap with DualMetadataStore to enable migration capability
        return new DualMetadataStore(zkStore, metadataStoreConfig);
    }
}
