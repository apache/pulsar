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
package org.apache.pulsar.metadata.impl.oxia;

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.OpenTelemetry;
import io.oxia.client.OxiaClientBuilderImpl;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.Notification;
import io.oxia.client.api.OxiaClientBuilder;
import io.oxia.client.api.PutResult;
import io.oxia.client.api.RangeScanConsumer;
import io.oxia.client.api.Version;
import io.oxia.client.api.exceptions.AlreadyClosedException;
import io.oxia.client.api.exceptions.KeyAlreadyExistsException;
import io.oxia.client.api.exceptions.UnexpectedVersionIdException;
import io.oxia.client.api.options.DeleteOption;
import io.oxia.client.api.options.GetOption;
import io.oxia.client.api.options.GetSequenceUpdatesOption;
import io.oxia.client.api.options.ListOption;
import io.oxia.client.api.options.PutOption;
import io.oxia.client.api.options.RangeScanOption;
import java.io.Closeable;
import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Predicate;
import lombok.CustomLog;
import lombok.NonNull;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.OptionsHelper;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.AbstractMetadataStore;

@CustomLog
public class OxiaMetadataStore extends AbstractMetadataStore {

    private final AsyncOxiaClient client;
    // The request timeout of the client, which also bounds the index scans (see IndexScan)
    private final Duration requestTimeout;

    private final String identity;
    private Optional<MetadataEventSynchronizer> synchronizer;

    /**
     * Delivers the session events through the session canary, or null when the caller did not
     * request the session watcher.
     *
     * @see OxiaSessionWatcher
     */
    private final OxiaSessionWatcher sessionWatcher;

    public OxiaMetadataStore(AsyncOxiaClient oxia, String identity) {
        this(oxia, identity, null);
    }

    @VisibleForTesting
    OxiaMetadataStore(AsyncOxiaClient oxia, String identity, MetadataEventSynchronizer synchronizer) {
        this(oxia, identity, synchronizer, OxiaClientBuilderImpl.DefaultRequestTimeout);
    }

    @VisibleForTesting
    OxiaMetadataStore(AsyncOxiaClient oxia, String identity, MetadataEventSynchronizer synchronizer,
                      Duration requestTimeout) {
        this(oxia, identity, synchronizer, requestTimeout, false,
                OxiaSessionWatcher.DEFAULT_SESSION_TIMEOUT_MILLIS);
    }

    OxiaMetadataStore(AsyncOxiaClient oxia, String identity, boolean enableSessionWatcher) {
        this(oxia, identity, enableSessionWatcher, OxiaSessionWatcher.DEFAULT_SESSION_TIMEOUT_MILLIS);
    }

    OxiaMetadataStore(
            AsyncOxiaClient oxia, String identity, boolean enableSessionWatcher, long sessionTimeoutMillis) {
        this(oxia, identity, null, OxiaClientBuilderImpl.DefaultRequestTimeout, enableSessionWatcher,
                sessionTimeoutMillis);
    }

    private OxiaMetadataStore(AsyncOxiaClient oxia, String identity, MetadataEventSynchronizer synchronizer,
                              Duration requestTimeout, boolean enableSessionWatcher,
                              long sessionTimeoutMillis) {
        super("oxia-metadata", OpenTelemetry.noop(), null, 1);
        this.client = oxia;
        this.requestTimeout = requestTimeout;
        this.identity = identity;
        this.synchronizer = Optional.ofNullable(synchronizer);
        this.sessionWatcher = enableSessionWatcher
                ? new OxiaSessionWatcher(oxia, this::receivedSessionEvent, sessionTimeoutMillis)
                : null;
        init();
    }

    public OxiaMetadataStore(
            @NonNull String serviceAddress,
            @NonNull String namespace,
            MetadataStoreConfig metadataStoreConfig,
            boolean enableSessionWatcher)
            throws Exception {
        super("oxia-metadata", Objects.requireNonNull(metadataStoreConfig).getOpenTelemetry(),
                metadataStoreConfig.getNodeSizeStats(), metadataStoreConfig.getNumSerDesThreads());

        synchronizer = Optional.ofNullable(metadataStoreConfig.getSynchronizer());
        identity = UUID.randomUUID().toString();
        OxiaClientBuilder oxiaClientBuilder = OxiaClientBuilder
                .create(serviceAddress)
                .clientIdentifier(identity)
                .namespace(namespace)
                .maxRequestsPerBatch(metadataStoreConfig.getBatchingMaxOperations());
        if (StringUtils.isNotBlank(metadataStoreConfig.getConfigFilePath())) {
            // Load the config file before setting the session timeout explicitly: the file may
            // carry a session timeout of its own, and the pulsar metadata store configuration
            // must win, so that the client and the session watcher agree on the session timeout.
            oxiaClientBuilder.loadConfig(metadataStoreConfig.getConfigFilePath());
        }
        oxiaClientBuilder.sessionTimeout(Duration.ofMillis(metadataStoreConfig.getSessionTimeoutMillis()));
        client = oxiaClientBuilder.asyncClient().get();
        // The one the client was built with, which the config file can set
        requestTimeout = ((OxiaClientBuilderImpl) oxiaClientBuilder).getClientConfig().requestTimeout();
        this.sessionWatcher = enableSessionWatcher
                ? new OxiaSessionWatcher(client, this::receivedSessionEvent,
                        metadataStoreConfig.getSessionTimeoutMillis())
                : null;
        init();
    }

    private void init() {
        updateMetadataEventSynchronizer(synchronizer.orElse(null));

        client.notifications(this::notificationCallback);
        if (sessionWatcher != null) {
            sessionWatcher.start();
        }
    }

    private void notificationCallback(Notification notification) {
        if (OxiaSessionWatcher.isCanaryKey(notification)) {
            // The reserved canary namespace is internal to the session watcher and is never
            // forwarded as an ordinary metadata store notification, not even when this store
            // instance did not enable the session watcher: the canaries of other instances in
            // the same namespace carry no state of this store.
            if (sessionWatcher != null) {
                sessionWatcher.handleNotification(notification);
            }
            return;
        }
        if (notification instanceof Notification.KeyCreated keyCreated) {
            receivedNotification(
                    new org.apache.pulsar.metadata.api.Notification(
                            NotificationType.Created, keyCreated.key()));
            notifyParentChildrenChanged(keyCreated.key());

        } else if (notification instanceof Notification.KeyModified keyModified) {
            receivedNotification(
                    new org.apache.pulsar.metadata.api.Notification(
                            NotificationType.Modified, keyModified.key()));
        } else if (notification instanceof Notification.KeyDeleted keyDeleted) {
            receivedNotification(
                    new org.apache.pulsar.metadata.api.Notification(
                            NotificationType.Deleted, keyDeleted.key()));
            notifyParentChildrenChanged(keyDeleted.key());
        } else {
            log.warn().attr("notification", notification).log("Unknown notification type");
        }
    }

    Optional<GetResult> convertGetResult(
            String path, io.oxia.client.api.GetResult result) {
        if (result == null) {
            return Optional.empty();
        }
        return Optional.of(result)
                .map(
                        oxiaResult ->
                                new GetResult(oxiaResult.value(), convertStat(path, oxiaResult.version())));
    }

    Stat convertStat(String path, Version version) {
        return new Stat(
                path,
                version.versionId(),
                version.createdTimestamp(),
                version.modifiedTimestamp(),
                version.sessionId().isPresent(),
                version.clientIdentifier().stream().anyMatch(identity::equals),
                version.modificationsCount() == 0);
    }

    @Override
    public CompletableFuture<List<String>> getChildrenFromStore(String path, Set<Option> opts) {
        var pathWithSlash = path.endsWith("/") ? path : path + "/";

        return client
                .list(pathWithSlash, pathWithSlash + "/", listOptions(opts))
                .thenApply(
                        children ->
                                children.stream().map(child -> child.substring(pathWithSlash.length())).toList())
                .exceptionallyCompose(this::convertException);
    }

    @Override
    protected CompletableFuture<Boolean> existsFromStore(String path, Set<Option> opts) {
        return client.get(path, getOptions(opts)).thenApply(Objects::nonNull)
                .exceptionallyCompose(this::convertException);
    }

    @Override
    protected CompletableFuture<Optional<GetResult>> storeGet(String path, Set<Option> opts) {
        return client.get(path, getOptions(opts)).thenApply(res -> convertGetResult(path, res))
                .exceptionallyCompose(this::convertException);
    }

    @Override
    protected CompletableFuture<Void> storeDelete(String path, Optional<Long> expectedVersion, Set<Option> opts) {
        return getChildrenFromStore(path, opts)
                .thenCompose(
                        children -> {
                            if (!children.isEmpty()) {
                                return CompletableFuture.failedFuture(
                                        new MetadataStoreException.NotEmptyException(path));
                            } else {
                                Set<DeleteOption> delOption = deleteOptions(opts, expectedVersion);
                                CompletableFuture<Boolean> result = client.delete(path, delOption);
                                return result
                                        .thenCompose(
                                                exists -> {
                                                    if (!exists) {
                                                        return CompletableFuture.failedFuture(
                                                                new MetadataStoreException.NotFoundException(
                                                                        "Key '" + path + "' does not exist"));
                                                    }
                                                    return CompletableFuture.completedFuture((Void) null);
                                                })
                                        .exceptionallyCompose(this::convertException);
                            }
                        });
    }

    @Override
    protected CompletableFuture<Stat> storePut(
            String path, byte[] data, Optional<Long> optExpectedVersion, Set<Option> opts) {
        return doStorePut(path, data, optExpectedVersion, opts);
    }

    @Override
    protected CompletableFuture<Void> storeScanChildren(String parentPath, ScanConsumer consumer, Set<Option> opts) {
        // Oxia's hierarchical sort makes [parentPath + "/", parentPath + "//") the canonical
        // range covering exactly the immediate children — same convention getChildrenFromStore
        // uses with `client.list(...)`.
        String firstKey = parentPath.endsWith("/") ? parentPath : parentPath + "/";
        String lastKey = firstKey + "/";
        CompletableFuture<Void> done = new CompletableFuture<>();
        try {
            client.rangeScan(firstKey, lastKey, new io.oxia.client.api.RangeScanConsumer() {
                @Override
                public boolean onNext(io.oxia.client.api.GetResult result) {
                    consumer.onNext(new GetResult(result.value(),
                            convertStat(result.key(), result.version())));
                    return true;
                }

                @Override
                public void onError(Throwable throwable) {
                    consumer.onError(throwable);
                    done.completeExceptionally(throwable);
                }

                @Override
                public void onCompleted() {
                    consumer.onCompleted();
                    done.complete(null);
                }
            }, rangeScanOptions(opts));
        } catch (Throwable t) {
            consumer.onError(t);
            done.completeExceptionally(t);
        }
        return done;
    }

    @Override
    protected CompletableFuture<Void> storeScanByIndex(
            String scanPathPrefix, String indexName,
            String fromKeyInclusive, String toKeyInclusive,
            Predicate<GetResult> fallbackFilter,
            ScanConsumer consumer, Set<Option> opts) {
        // Index entries are stored at "<parentPath>/<secondaryKey>" by doStorePut, where
        // parentPath == scanPathPrefix for records directly under the prefix. The API uses
        // inclusive-on-both-sides bounds; Oxia's rangeScan(start, end, ...) is half-open, and it compares
        // the bounds with whole index entries, which Oxia stores as the secondary key, a 0x01
        // separator and the escaped primary key. So the end that follows the entries of
        // `toKeyInclusive`, and precedes those of the keys that extend it (e.g. "k-12" for "k-1"),
        // is `toKeyInclusive` followed by 0x02. Without `toKeyInclusive`, the range ends at the end
        // of the level of the records, as the range [path + "/", path + "//") of
        // getChildrenFromStore does with Oxia's hierarchical key sorting.
        // The ranges follow that sorting, which orders the secondary keys by their number of '/'
        // first: a range without `toKeyInclusive` leaves out the keys with a '/' (e.g.
        // "tenant/ns1"), and the range ["b", "tenant/ns1"] also returns "zz".
        String scopedFrom = fromKeyInclusive == null
                ? scanPathPrefix + "/"
                : scanPathPrefix + "/" + fromKeyInclusive;
        String scopedTo = toKeyInclusive == null
                ? scanPathPrefix + "//"
                : scanPathPrefix + "/" + toKeyInclusive + "\u0002";
        // The scan reads the records along with the index: each shard returns the records it holds.
        // Getting them by their key afterwards would miss the records written with a partition key,
        // since a get without that key goes to the shard of the record's key, not of its partition key.
        // Native indexes already enforced the range; fallbackFilter is unused here (it's the
        // scan-and-filter compat-path predicate).
        Set<RangeScanOption> scanOpts = new HashSet<>(rangeScanOptions(opts));
        scanOpts.add(RangeScanOption.UseIndex(indexName));
        IndexScan scan = new IndexScan(consumer);
        try {
            client.rangeScan(scopedFrom, scopedTo, scan, scanOpts);
        } catch (Throwable t) {
            scan.fail(t);
        }
        return scan.done;
    }

    private CompletableFuture<Stat> doStorePut(
            String path, byte[] data, Optional<Long> optExpectedVersion, Set<Option> opts) {
        boolean sequential = OptionsHelper.isSequential(opts);
        boolean ephemeral = OptionsHelper.isEphemeral(opts);
        List<Long> sequenceKeysDeltas = OptionsHelper.sequenceKeysDeltas(opts);
        Map<String, String> secondaryIndexes = OptionsHelper.secondaryIndexes(opts);
        if (sequential && sequenceKeysDeltas != null) {
            return CompletableFuture.failedFuture(new MetadataStoreException(
                    "Sequential and SequenceKeysDeltas cannot be combined"));
        }
        CompletableFuture<Void> parentsCreated = createParents(path);
        return parentsCreated.thenCompose(
                __ -> {
                    var expectedVersion = optExpectedVersion;
                    if (expectedVersion.isPresent() && expectedVersion.get() != -1L
                            && (sequential || sequenceKeysDeltas != null)) {
                        return CompletableFuture.failedFuture(
                                new MetadataStoreException(
                                        "Can't have expectedVersion and Sequential/SequenceKeysDeltas at the "
                                                + "same time"));
                    }
                    CompletableFuture<String> actualPath;
                    if (sequential) {
                        var parent = parent(path);
                        var parentPath = parent == null ? "/" : parent;

                        actualPath =
                                client
                                        .put(parentPath, new byte[] {})
                                        .thenApply(
                                                r -> String.format("%s%010d", path, r.version().modificationsCount()));
                        expectedVersion = Optional.of(-1L);
                    } else {
                        actualPath = CompletableFuture.completedFuture(path);
                    }
                    Set<PutOption> putOptions = new HashSet<>();
                    expectedVersion
                            .map(
                                    ver -> {
                                        if (ver == -1) {
                                            return PutOption.IfRecordDoesNotExist;
                                        }
                                        return PutOption.IfVersionIdEquals(ver);
                                    })
                            .ifPresent(putOptions::add);

                    if (ephemeral) {
                        putOptions.add(PutOption.AsEphemeralRecord);
                    }
                    String partitionKey = OptionsHelper.partitionKey(opts);
                    if (partitionKey != null) {
                        putOptions.add(PutOption.PartitionKey(partitionKey));
                    }
                    if (sequenceKeysDeltas != null) {
                        putOptions.add(PutOption.SequenceKeysDeltas(sequenceKeysDeltas));
                    }
                    var parentPath = parent(path);
                    var parentPrefix = parentPath == null ? "" : parentPath;
                    secondaryIndexes.forEach((indexName, secondaryKey) ->
                            putOptions.add(PutOption.SecondaryIndex(indexName,
                                    parentPrefix + "/" + secondaryKey)));

                    return actualPath
                            .thenCompose(
                                    aPath ->
                                            client
                                                    .put(aPath, data, putOptions)
                                                    .thenApply(res -> new PathWithPutResult(aPath, res)))
                            // Use the effective key returned by Oxia — for SequenceKeysDeltas this is
                            // the server-assigned key with sequence suffixes appended.
                            .thenApply(res -> convertStat(res.result().key(), res.result().version()))
                            .exceptionallyCompose(this::convertException);
                });
    }

    /** Build the Oxia {@link GetOption} set from {@code opts}, currently routing the partition key. */
    private static Set<GetOption> getOptions(Set<Option> opts) {
        String partitionKey = OptionsHelper.partitionKey(opts);
        return partitionKey == null ? Set.of() : Set.of(GetOption.PartitionKey(partitionKey));
    }

    /** Build the Oxia {@link ListOption} set from {@code opts}, currently routing the partition key. */
    private static Set<ListOption> listOptions(Set<Option> opts) {
        String partitionKey = OptionsHelper.partitionKey(opts);
        return partitionKey == null ? Set.of() : Set.of(ListOption.PartitionKey(partitionKey));
    }

    /**
     * Build the Oxia {@link DeleteOption} set from {@code opts} together with the optional expected
     * version.
     */
    private static Set<DeleteOption> deleteOptions(Set<Option> opts, Optional<Long> expectedVersion) {
        String partitionKey = OptionsHelper.partitionKey(opts);
        if (partitionKey == null && expectedVersion.isEmpty()) {
            return Set.of();
        }
        Set<DeleteOption> result = new HashSet<>();
        expectedVersion.ifPresent(v -> result.add(DeleteOption.IfVersionIdEquals(v)));
        if (partitionKey != null) {
            result.add(DeleteOption.PartitionKey(partitionKey));
        }
        return result;
    }

    /** Build the Oxia {@link RangeScanOption} set from {@code opts}, currently routing the partition key. */
    private static Set<RangeScanOption> rangeScanOptions(Set<Option> opts) {
        String partitionKey = OptionsHelper.partitionKey(opts);
        return partitionKey == null ? Set.of() : Set.of(RangeScanOption.PartitionKey(partitionKey));
    }

    /**
     * Build the Oxia {@link GetSequenceUpdatesOption} set from {@code opts}, currently routing the
     * partition key.
     */
    private static Set<GetSequenceUpdatesOption> sequenceUpdatesOptions(Set<Option> opts) {
        String partitionKey = OptionsHelper.partitionKey(opts);
        return partitionKey == null
                ? Set.of()
                : Set.of(GetSequenceUpdatesOption.PartitionKey(partitionKey));
    }

    @Override
    public AutoCloseable subscribeSequence(String prefix, Consumer<String> listener, Set<Option> opts) {
        Closeable handle = client.getSequenceUpdates(prefix, listener, sequenceUpdatesOptions(opts));
        return handle::close;
    }

    @Override
    protected boolean supportsNativeSequenceKeys() {
        return true;
    }

    private <T> CompletionStage<T> convertException(Throwable ex) {
        Throwable actEx = FutureUtil.unwrapCompletionException(ex);
        if (actEx instanceof UnexpectedVersionIdException || actEx instanceof KeyAlreadyExistsException) {
            return CompletableFuture.failedFuture(
                    new MetadataStoreException.BadVersionException(actEx));
        } else if (actEx instanceof AlreadyClosedException || actEx instanceof IllegalStateException) {
            return CompletableFuture.failedFuture(new MetadataStoreException.AlreadyClosedException(actEx));
        } else if (actEx instanceof MetadataStoreException) {
            return CompletableFuture.failedFuture(actEx);
        } else {
            return CompletableFuture.failedFuture(new MetadataStoreException(actEx));
        }
    }

    private static final byte[] EMPTY_VALUE = new byte[0];
    private static final Set<PutOption> IF_RECORD_DOES_NOT_EXIST =
            Collections.singleton(PutOption.IfRecordDoesNotExist);

    private CompletableFuture<Void> createParents(String path) {
        var parent = parent(path);
        if (parent == null || parent.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return exists(parent)
                .thenCompose(
                        exists -> {
                            if (exists) {
                                return CompletableFuture.completedFuture(null);
                            } else {
                                return client
                                        .put(parent, EMPTY_VALUE, IF_RECORD_DOES_NOT_EXIST)
                                        .thenCompose(__ -> createParents(parent));
                            }
                        })
                .exceptionallyCompose(
                        ex -> {
                            if (ex.getCause() instanceof KeyAlreadyExistsException) {
                                return CompletableFuture.completedFuture(null);
                            }
                            return CompletableFuture.failedFuture(ex.getCause());
                        });
    }

    @Override
    public void close() throws Exception {
        if (isClosed.compareAndSet(false, true)) {
            try {
                if (sessionWatcher != null) {
                    // The watcher must be closed before the client: closing the client sweeps
                    // the session server-side, and the canary's KeyDeleted that the sweep
                    // delivers while the notification stream is still live must find the
                    // watcher closed, or a SessionLost would reach the listeners mid-shutdown.
                    sessionWatcher.close();
                }
            } finally {
                try {
                    if (client != null) {
                        client.close();
                    }
                } finally {
                    super.close();
                }
            }
        }
    }

    public Optional<MetadataEventSynchronizer> getMetadataEventSynchronizer() {
        return synchronizer;
    }

    @Override
    public void updateMetadataEventSynchronizer(MetadataEventSynchronizer synchronizer) {
        this.synchronizer = Optional.ofNullable(synchronizer);
        registerSyncListener(this.synchronizer);
    }

    private record PathWithPutResult(String path, PutResult result) {}

    /**
     * Passes the records of an index range scan on to a {@link ScanConsumer}, and fails the scan when it doesn't end
     * within the request timeout, as {@code list} does: the client retries the scan of a shard that doesn't answer
     * with no deadline, and doesn't report the failed attempts, so the scan would wait for as long as a shard is
     * unavailable.
     */
    private final class IndexScan implements RangeScanConsumer {

        private final ScanConsumer consumer;
        private final CompletableFuture<Void> done = new CompletableFuture<>();
        // Completed when the scan ends, which cancels its timeout
        private final CompletableFuture<Void> deadline = new CompletableFuture<>();
        // Guarded by this: the client doesn't overlap its callbacks, but the timeout can come at any time
        private boolean ended;
        private Throwable consumerError;

        IndexScan(ScanConsumer consumer) {
            this.consumer = consumer;
            // Handled off the timer thread, which the JDK shares among all the orTimeout calls, on the store's
            // callback executor rather than the common pool, which can have a single worker. When the store is
            // closing and the executor rejects the task, fail the scan on the timer thread.
            deadline.orTimeout(requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
                    .exceptionally(__ -> {
                        Runnable failScan = () -> fail(new TimeoutException(
                                "The index scan did not end within the request timeout of "
                                        + requestTimeout.toMillis() + " ms"));
                        safeExecuteCallback(failScan, rejection -> failScan.run());
                        return null;
                    });
        }

        @Override
        public synchronized boolean onNext(io.oxia.client.api.GetResult result) {
            if (ended) {
                // The scan timed out: stop it
                return false;
            }
            if (result.version().createdTimestamp() == 0) {
                // A record deleted after the scan read its index entry: Oxia returns it as not found, without a
                // version or a value
                return true;
            }
            try {
                consumer.onNext(new GetResult(result.value(), convertStat(result.key(), result.version())));
                return true;
            } catch (Throwable t) {
                // Stopping the scan makes the client call onCompleted, which fails it
                consumerError = t;
                return false;
            }
        }

        @Override
        public void onError(Throwable throwable) {
            fail(FutureUtil.unwrapCompletionException(throwable));
        }

        @Override
        public synchronized void onCompleted() {
            if (consumerError != null) {
                fail(consumerError);
            } else if (end()) {
                consumer.onCompleted();
                done.complete(null);
            }
        }

        synchronized void fail(Throwable cause) {
            if (end()) {
                consumer.onError(cause);
                done.completeExceptionally(cause);
            }
        }

        // Called with the monitor held: true for the one call that ends the scan
        private boolean end() {
            if (ended) {
                return false;
            }
            ended = true;
            deadline.complete(null);
            return true;
        }
    }
}
