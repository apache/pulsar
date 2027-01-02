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
package org.apache.pulsar.broker.resources;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import lombok.CustomLog;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata.CancelledSuccessors;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata.PendingLayoutTransition;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.CacheGetResult;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

/**
 * Metadata store access for scalable topic metadata.
 *
 * <p>Paths:
 * <ul>
 *   <li>{@code /topics/{tenant}/{namespace}/{encodedTopicName}} — {@link ScalableTopicMetadata}
 *       (segment DAG and global topic state)</li>
 *   <li>{@code /topics/{tenant}/{namespace}/{encodedTopicName}/controller} — controller leader
 *       lock (ephemeral, broker URL as value)</li>
 *   <li>{@code /topics/{tenant}/{namespace}/{encodedTopicName}/subscriptions/{encodedSubscription}} —
 *       {@link SubscriptionMetadata}</li>
 *   <li>{@code /topics/{tenant}/{namespace}/{encodedTopicName}/subscriptions/{encodedSubscription}
 *       /consumers/{encodedConsumerName}} — {@link ConsumerRegistration} (durable session entry)</li>
 *   <li>{@code /topic-creation-locks/{tenant}/{namespace}/{encodedTopicName}:{token}} — one
 *       ephemeral record per acquisition of the topic's creation lock, held while the topic is
 *       created or a regular topic is migrated to it (see {@link #runWithCreationLock}); outside
 *       the topic's path, so taking it doesn't create the topic's node</li>
 * </ul>
 *
 * <p>The topic, subscription and consumer names are each stored as a single path element, encoded
 * with {@link Codec#encode(String)} like the local name of a topic ({@code .} and {@code ..} as
 * {@code %2E} and {@code %2E%2E}), so a {@code /} in a name doesn't
 * create a deeper record that the listing of its parent would report under another name.
 */
@CustomLog
public class ScalableTopicResources extends BaseResources<ScalableTopicMetadata> {

    private static final String SCALABLE_TOPIC_PATH = "/topics";
    private static final String CREATION_LOCK_PATH = "/topic-creation-locks";
    /** Attempts to take a creation lock, waiting 10-20 ms, 20-40 ms, 40-80 ms... in between: about a second. */
    private static final int CREATION_LOCK_ATTEMPTS = 7;
    private static final long CREATION_LOCK_FIRST_RETRY_DELAY_MS = 10;
    private static final String SUBSCRIPTIONS_SEGMENT = "subscriptions";
    private static final String CONSUMERS_SEGMENT = "consumers";
    private static final String SEGMENTS_SEGMENT = "segments";
    private static final String LOAD_SEGMENT = "load";

    /**
     * Use the topic's {@code properties} map verbatim as the secondary-index entries.
     * Each property {@code k -> v} is registered as the index named {@code k} with
     * secondary key {@code v}; querying by that key/value pair via
     * {@link MetadataStore#findByIndex} returns the record. Index names live in a
     * per-record-type namespace, so there's no need to disambiguate them with a prefix.
     */
    private static final Function<ScalableTopicMetadata, Map<String, String>> PROPERTY_INDEX_EXTRACTOR =
            metadata -> metadata.getProperties() != null ? metadata.getProperties() : Map.of();

    private final MetadataCache<SubscriptionMetadata> subscriptionCache;
    private final MetadataCache<ConsumerRegistration> consumerRegistrationCache;
    private final MetadataCache<SegmentLoadStats> segmentLoadCache;

    /**
     * Per-path listeners for scalable-topic metadata events. Each listener watches a
     * single exact path (typically a topic record); the resources-level fan-out
     * dispatches notifications whose path equals the listener's registered path.
     * Used by {@link DagWatchSession}-style subscribers that want events for one
     * specific topic.
     *
     * <p>Hosted here — rather than letting each subscriber register a listener with the
     * store directly — so that the store has a single listener for all the subscribers,
     * instead of every metadata notification fanning out to a listener per subscriber,
     * whose registration every session would have to cancel when it ends. Mirrors
     * {@link TopicResources} for {@code TopicListener}.
     */
    private final Map<MetadataPathListener, String> pathListeners = new ConcurrentHashMap<>();

    /**
     * Per-namespace listeners for scalable-topic create / modify / delete events.
     * Used by namespace-wide watchers (e.g. multi-topic consumer wrappers); the
     * fan-out matches direct children of the listener's namespace base path. Same
     * leak-avoidance rationale as {@link #pathListeners}.
     */
    private final Map<NamespaceListener, NamespaceName> namespaceListeners =
            new ConcurrentHashMap<>();

    /** Broker-scoped observers sharing the existing metadata-store listener. */
    private final Set<Consumer<Notification>> metadataListeners = ConcurrentHashMap.newKeySet();

    private final Runnable cancelListener;
    private final Runnable cancelSessionListener;

    public ScalableTopicResources(MetadataStore store, int operationTimeoutSec) {
        super(store, ScalableTopicMetadata.class, operationTimeoutSec);
        this.subscriptionCache = store.getMetadataCache(SubscriptionMetadata.class);
        this.consumerRegistrationCache = store.getMetadataCache(ConsumerRegistration.class);
        this.segmentLoadCache = store.getMetadataCache(SegmentLoadStats.class);
        // Single shared metadata-store listener fans out to per-path and
        // per-namespace subscribers and broker-scoped observers. Lifecycle goes through the
        // register / deregister methods below.
        cancelListener = store.registerCancellableListener(this::handleNotification);
        cancelSessionListener = store instanceof MetadataStoreExtended storeExtended
                ? storeExtended.registerCancellableSessionListener(this::handleSessionEvent)
                : () -> { };
    }

    /**
     * Unregister the shared metadata-store listeners, so that the subscribers are no longer notified.
     */
    public void close() {
        cancelListener.run();
        cancelSessionListener.run();
    }

    // --- Per-path metadata listeners ---

    /**
     * Listener for metadata events on a specific scalable-topic-related path. The
     * fan-out in {@link ScalableTopicResources} compares each notification's path
     * against {@link #getMetadataPath()} and dispatches on exact match.
     */
    public interface MetadataPathListener {
        /** Exact path this listener is interested in (no wildcard / prefix). */
        String getMetadataPath();

        /** Called for every metadata event on the listener's path. */
        void onNotification(Notification notification);

        /**
         * Called when the metadata store has reconnected. The events of the changes made while it was
         * disconnected are lost: the listener has to read what it depends on again.
         */
        default void onReconnected() {
        }
    }

    /**
     * Register a per-path metadata listener. Idempotent — re-registering the same
     * listener just refreshes its path mapping (e.g. if the listener moved its path).
     */
    public void registerPathListener(MetadataPathListener listener) {
        pathListeners.put(listener, listener.getMetadataPath());
    }

    /**
     * Deregister a previously-registered listener. Safe to call multiple times or for
     * listeners that were never registered.
     */
    public void deregisterPathListener(MetadataPathListener listener) {
        pathListeners.remove(listener);
    }

    // --- Namespace-level scalable-topics listeners ---

    /**
     * Listener for scalable-topic create / modify / delete events under a single
     * namespace. The fan-out in {@link ScalableTopicResources} filters notifications
     * to the listener's namespace and to direct topic records (skipping subtree paths
     * like {@code <topic>/subscriptions/...} or {@code <topic>/controller}).
     */
    public interface NamespaceListener {
        /** Namespace this listener is scoped to. */
        NamespaceName getNamespaceName();

        /** Called for every metadata event affecting a topic record in the namespace. */
        void onNotification(Notification notification);

        /**
         * Called when the metadata store has reconnected. The events of the changes made while it was
         * disconnected are lost: the listener has to read what it depends on again.
         */
        default void onReconnected() {
        }
    }

    /**
     * Register a per-namespace listener. The listener will receive every
     * Created / Modified / Deleted event whose path is a direct child of
     * {@code /topics/<tenant>/<ns>}. Idempotent — re-registering the same listener
     * just updates the namespace mapping.
     */
    public void registerNamespaceListener(NamespaceListener listener) {
        namespaceListeners.put(listener, listener.getNamespaceName());
    }

    /**
     * Deregister a previously-registered namespace listener. Safe to call multiple
     * times or for listeners that were never registered.
     */
    public void deregisterNamespaceListener(NamespaceListener listener) {
        namespaceListeners.remove(listener);
    }

    /**
     * Register a broker-scoped observer of every notification below {@code /topics/}, including
     * controller and subscription paths. Registering the same observer again is idempotent.
     *
     * <p>This reuses the existing store listener; it does not register another store listener.
     * The caller must invoke {@link #deregisterMetadataListener(Consumer)} when it closes to avoid
     * retaining the observer and its broker-scoped state.
     */
    public void registerMetadataListener(Consumer<Notification> listener) {
        metadataListeners.add(listener);
    }

    /**
     * Deregister an observer on caller shutdown. Safe to call repeatedly or for an unregistered observer.
     * A notification already being dispatched may still reach the observer.
     */
    public void deregisterMetadataListener(Consumer<Notification> listener) {
        metadataListeners.remove(listener);
    }

    /**
     * Single fan-out path. For each registered subscriber:
     * <ul>
     *   <li>Path listener: dispatch when the notification's path equals the listener's
     *       registered path.</li>
     *   <li>Namespace listener: dispatch when the notification's path is a direct
     *       child of {@code /topics/<tenant>/<ns>} (skips subtree events like
     *       subscriptions / controller lock).</li>
     *   <li>Broker-scoped observer: dispatch every notification below {@code /topics/}.</li>
     * </ul>
     */
    void handleNotification(Notification notification) {
        String path = notification.getPath();

        // Path listeners — exact match.
        if (!pathListeners.isEmpty()) {
            for (Map.Entry<MetadataPathListener, String> entry : pathListeners.entrySet()) {
                if (entry.getValue().equals(path)) {
                    try {
                        entry.getKey().onNotification(notification);
                    } catch (Exception e) {
                        log.warn().attr("listener", entry.getKey())
                                .attr("path", path)
                                .exceptionMessage(e)
                                .log("Failed to dispatch scalable-topic path notification");
                    }
                }
            }
        }

        // Namespace listeners — direct child of /topics/<ns>.
        if (!namespaceListeners.isEmpty() && path.startsWith(SCALABLE_TOPIC_PATH + "/")) {
            for (Map.Entry<NamespaceListener, NamespaceName> entry : namespaceListeners.entrySet()) {
                String basePath = namespacePath(entry.getValue());
                if (!path.startsWith(basePath + "/")) {
                    continue;
                }
                String rest = path.substring(basePath.length() + 1);
                if (rest.indexOf('/') >= 0) {
                    continue;
                }
                try {
                    entry.getKey().onNotification(notification);
                } catch (Exception e) {
                    log.warn().attr("listener", entry.getKey())
                            .attr("path", path)
                            .exceptionMessage(e)
                            .log("Failed to dispatch scalable-topic namespace notification");
                }
            }
        }

        if (!metadataListeners.isEmpty() && path.startsWith(SCALABLE_TOPIC_PATH + "/")) {
            for (Consumer<Notification> listener : metadataListeners) {
                try {
                    listener.accept(notification);
                } catch (Exception e) {
                    log.warn().attr("listener", listener)
                            .attr("path", path)
                            .exceptionMessage(e)
                            .log("Failed to dispatch scalable-topic metadata notification");
                }
            }
        }
    }

    /**
     * Tell the path and namespace listeners when the store has reconnected. Both events that report it are
     * needed: for a new session, the store sends {@link SessionEvent#Reconnected} before it watches for changes
     * again, and {@link SessionEvent#SessionReestablished} after. The broker-scoped observers get the session
     * events from the broker instead.
     */
    private void handleSessionEvent(SessionEvent event) {
        if (!event.isConnected()) {
            return;
        }
        pathListeners.keySet().forEach(listener -> notifyReconnected(listener, listener::onReconnected));
        namespaceListeners.keySet().forEach(listener -> notifyReconnected(listener, listener::onReconnected));
    }

    private static void notifyReconnected(Object listener, Runnable onReconnected) {
        try {
            onReconnected.run();
        } catch (Exception e) {
            log.warn().attr("listener", listener)
                    .exceptionMessage(e)
                    .log("Failed to notify a scalable-topic listener of the metadata store reconnection");
        }
    }

    /**
     * Create the record of a scalable topic, failing with {@link MetadataStoreException.AlreadyExistsException} if
     * the topic exists. A node at its path that holds no record (see {@link #listScalableTopicsWithRecordAsync}) is
     * what a deleted topic of the same name left: it is deleted first, with everything under it. Run it under the
     * creation lock of the topic (see {@link #runWithCreationLock}), so that no other creation of the topic writes
     * its record in between.
     */
    public CompletableFuture<Void> createScalableTopicAsync(TopicName tn, ScalableTopicMetadata metadata) {
        String path = topicPath(tn);
        return deleteNodeWithoutRecordAsync(path)
                .thenCompose(__ -> getCache().create(path, metadata, PROPERTY_INDEX_EXTRACTOR));
    }

    /** The creation lock of a scalable topic, while {@link #runWithCreationLock} holds it. */
    public interface CreationLock {
        /**
         * Complete normally if the lock is still held, or fail with {@link MetadataStoreException.LockBusyException}.
         * An action checks it before each change the lock guards: a broker whose metadata session expired lost the
         * lock, which another broker may have taken since.
         */
        CompletableFuture<Void> checkHeld();
    }

    /**
     * Run {@code action} while holding the creation lock of the scalable topic {@code tn}.
     *
     * <p>Creating a scalable topic and migrating a regular topic to it take this lock, so they exclude each other,
     * on every broker: a migration checks that the scalable topic doesn't exist, grants the regular topic's
     * permissions on it and creates it, with no creation of the same topic in between that would get those
     * permissions. A lock held by another creation or migration is retried for about a second, which covers a
     * concurrent creation, as it holds the lock only while it writes the topic's metadata. Then this fails with
     * {@link MetadataStoreException.LockBusyException}, without running {@code action}.
     *
     * <p>Each acquisition creates an ephemeral record of its own, named after the topic and a random token, and
     * holds the lock if no other record of the topic exists then. So a broker that goes away doesn't keep the lock;
     * releasing it deletes that record only, never the one of an acquisition made after this broker's metadata
     * session expired; and a create that the store retried after its response was lost finds its own record.
     */
    public <T> CompletableFuture<T> runWithCreationLock(TopicName tn,
                                                        Function<CreationLock, CompletableFuture<T>> action) {
        String lockDir = joinPath(CREATION_LOCK_PATH, tn.getNamespace());
        String prefix = tn.getEncodedLocalName() + ":";
        String name = prefix + UUID.randomUUID();
        String path = joinPath(lockDir, name);
        CreationLock lock = () -> getStore().get(path).thenAccept(record -> {
            if (record.isEmpty() || !record.get().getStat().isCreatedBySelf()) {
                throw new CompletionException(new MetadataStoreException.LockBusyException(
                        "Lost the creation lock of " + tn));
            }
        });
        return acquireCreationLock(lockDir, prefix, name, 1).thenCompose(__ -> {
            CompletableFuture<T> result = FutureUtil.supplySafely(() -> action.apply(lock));
            return result.handle((___, ____) -> null)
                    .thenCompose(___ -> releaseCreationLock(path))
                    .thenCompose(___ -> result);
        });
    }

    private CompletableFuture<Void> acquireCreationLock(String lockDir, String prefix, String name, int attempt) {
        String path = joinPath(lockDir, name);
        return getStore().put(path, new byte[0], Optional.of(-1L), Set.of(Option.Ephemeral.INSTANCE))
                .<Void>thenApply(__ -> null)
                .exceptionallyCompose(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.BadVersionException) {
                        // The record exists: the store retried a create of this acquisition whose response was
                        // lost. No other acquisition uses this name.
                        return CompletableFuture.completedFuture(null);
                    }
                    return CompletableFuture.failedFuture(ex);
                })
                // Read the store, not the cache, which may miss the record of a concurrent acquisition.
                .thenCompose(__ -> getStore().getChildrenFromStore(lockDir))
                .exceptionallyCompose(ex ->
                        // The record may have been created: delete it, or the lock would stay taken.
                        releaseCreationLock(path).thenCompose(__ -> CompletableFuture.failedFuture(ex)))
                .thenCompose(records -> {
                    if (records.stream().noneMatch(record -> record.startsWith(prefix) && !record.equals(name))) {
                        return CompletableFuture.completedFuture(null);
                    }
                    // Another acquisition holds the lock, or is taking it: of two acquisitions, the second one to
                    // create its record sees the other one, and the first one may. Back off and retry.
                    return releaseCreationLock(path).thenCompose(__ -> {
                        if (attempt == CREATION_LOCK_ATTEMPTS) {
                            return CompletableFuture.failedFuture(new MetadataStoreException.LockBusyException(
                                    "Another creation or migration of the scalable topic is in progress: " + path));
                        }
                        // With jitter, so two acquisitions that see each other don't keep retrying together.
                        long delayMs = CREATION_LOCK_FIRST_RETRY_DELAY_MS << (attempt - 1);
                        Executor delayed = CompletableFuture.delayedExecutor(
                                delayMs + ThreadLocalRandom.current().nextLong(delayMs), TimeUnit.MILLISECONDS);
                        return CompletableFuture.supplyAsync(() -> null, delayed)
                                .thenCompose(___ -> acquireCreationLock(lockDir, prefix, name, attempt + 1));
                    });
                });
    }

    /** Delete the record of an acquisition, if it's there. It's named after the acquisition, so it's no other's. */
    private CompletableFuture<Void> releaseCreationLock(String path) {
        return getStore().delete(path, Optional.empty())
                .exceptionally(ex -> {
                    if (!(FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.NotFoundException)) {
                        // It goes away with the broker's metadata session anyway.
                        log.warn().attr("path", path).exceptionMessage(ex).log("Failed to release a creation lock");
                    }
                    return null;
                });
    }

    /**
     * Read the record of a scalable topic. A node that holds no record (see {@link #listScalableTopicsWithRecordAsync})
     * is no topic, so it reads as absent.
     */
    public CompletableFuture<Optional<ScalableTopicMetadata>> getScalableTopicMetadataAsync(TopicName tn) {
        String path = topicPath(tn);
        return absentIfNoRecord(path, getAsync(path));
    }

    /** As {@link #getScalableTopicMetadataAsync(TopicName)}, reading the store rather than the cache if refresh. */
    public CompletableFuture<Optional<ScalableTopicMetadata>> getScalableTopicMetadataAsync(TopicName tn,
                                                                                             boolean refresh) {
        String path = topicPath(tn);
        return absentIfNoRecord(path, refresh ? refreshAndGetAsync(path) : getAsync(path));
    }

    private CompletableFuture<Optional<ScalableTopicMetadata>> absentIfNoRecord(
            String topicPath, CompletableFuture<Optional<ScalableTopicMetadata>> read) {
        return read.exceptionallyCompose(ex -> failUnlessNoRecordAsync(topicPath, ex)
                .thenApply(__ -> Optional.empty()));
    }

    /**
     * Update the record of a scalable topic, failing with {@link MetadataStoreException.NotFoundException} if the
     * topic doesn't exist, as when its node holds no record (see {@link #listScalableTopicsWithRecordAsync}).
     */
    public CompletableFuture<Void> updateScalableTopicAsync(TopicName tn,
                                                             Function<ScalableTopicMetadata,
                                                                     ScalableTopicMetadata> updateFunction) {
        String path = topicPath(tn);
        // Refresh property indexes on every update — the modify function may add or remove
        // properties and the underlying store needs to see the post-modification view.
        return updateTopicRecordAsync(tn, md -> {
            PendingLayoutTransition pending = md.getPendingLayoutTransition();
            CancelledSuccessors cancelled = md.getCancelledSuccessors();
            String incarnationId = md.getIncarnationId();
            long originalEpoch = md.getEpoch();
            long originalNextSegmentId = md.getNextSegmentId();
            Map<Long, SegmentInfo> originalSegments = new LinkedHashMap<>(md.getSegments());
            ScalableTopicMetadata updated = updateFunction.apply(md);
            if (incarnationId != null) {
                // Generic projections must preserve the record's lifetime identity and outstanding cleanup.
                updated = updated.toBuilder().incarnationId(incarnationId).cancelledSuccessors(cancelled).build();
            }
            if (pending != null) {
                // Policy/property/deletion updates may proceed, but must preserve the recovery plan.
                // Every layout writer, including GC, must wait until the reserved plan is committed.
                if (updated.getEpoch() != originalEpoch
                        || updated.getNextSegmentId() != originalNextSegmentId
                        || !updated.getSegments().equals(originalSegments)) {
                    throw new IllegalStateException("A scalable topic layout transition is pending: " + tn);
                }
                updated = updated.toBuilder().pendingLayoutTransition(pending).build();
            }
            return updated;
        }).exceptionallyCompose(ex -> failUnlessNoRecordAsync(path, ex)
                .thenCompose(__ -> CompletableFuture.failedFuture(
                        new MetadataStoreException.NotFoundException(path))));
    }

    /** Upgrade an old record once, before a controller serves or plans physical layout changes. */
    public CompletableFuture<String> ensureScalableTopicIncarnationAsync(TopicName tn, BooleanSupplier currentTerm) {
        String incarnationId = UUID.randomUUID().toString();
        return getScalableTopicMetadataAsync(tn, true).thenCompose(optMd -> {
            ScalableTopicMetadata existing = optMd.orElseThrow();
            if (!currentTerm.getAsBoolean() || existing.isDeleted()) {
                throw new IllegalStateException("Lost scalable topic leadership: " + tn);
            }
            if (existing.getIncarnationId() != null) {
                return CompletableFuture.completedFuture(existing.getIncarnationId());
            }
            return getCache().readModifyUpdate(topicPath(tn), md -> {
                if (!currentTerm.getAsBoolean() || md.isDeleted()) {
                    throw new IllegalStateException("Lost scalable topic leadership: " + tn);
                }
                return md.getIncarnationId() == null ? md.toBuilder().incarnationId(incarnationId).build() : md;
            }, PROPERTY_INDEX_EXTRACTOR).thenApply(ScalableTopicMetadata::getIncarnationId);
        });
    }

    /** Reserve a fixed plan without publishing its successor IDs or advancing the DAG epoch. */
    public CompletableFuture<Void> reserveLayoutTransitionAsync(TopicName tn, PendingLayoutTransition pending,
                                                                BooleanSupplier currentTerm) {
        return updateTopicRecordAsync(tn, md -> {
            validateTransitionBase(tn, md, pending, currentTerm);
            PendingLayoutTransition existing = md.getPendingLayoutTransition();
            if (existing != null && !existing.equals(pending)) {
                throw new IllegalStateException("Another scalable topic layout transition is pending: " + tn);
            }
            return md.toBuilder().pendingLayoutTransition(pending).build();
        });
    }

    /**
     * Mark the reserved plan as sealing before its first source is terminated, and return the marked
     * plan. Idempotent. Fails if the plan was cancelled or replaced: its sources must then not be sealed.
     */
    public CompletableFuture<PendingLayoutTransition> markLayoutTransitionSealingAsync(TopicName tn,
            PendingLayoutTransition pending, BooleanSupplier currentTerm) {
        PendingLayoutTransition sealing = pending.withSealing();
        return updateTopicRecordAsync(tn, md -> {
            validateTransitionBase(tn, md, pending, currentTerm);
            PendingLayoutTransition stored = md.getPendingLayoutTransition();
            if (!pending.equals(stored) && !sealing.equals(stored)) {
                throw new IllegalStateException("Scalable topic layout transition was replaced: " + tn);
            }
            return md.toBuilder().pendingLayoutTransition(sealing).build();
        }).thenApply(__ -> sealing);
    }

    /**
     * Cancel a reserved plan that has not started sealing: the published layout stays as it is. The
     * successor IDs of the plan are not reused, since its successor topics may already exist. Record
     * them for deletion in the same write so a crash after cancellation cannot orphan them.
     */
    public CompletableFuture<Void> cancelLayoutTransitionAsync(TopicName tn, PendingLayoutTransition pending,
                                                               BooleanSupplier currentTerm) {
        return updateTopicRecordAsync(tn, md -> {
            validateTransitionBase(tn, md, pending, currentTerm);
            if (pending.sealing() || !pending.equals(md.getPendingLayoutTransition())) {
                throw new IllegalStateException(
                        "Scalable topic layout transition was replaced or started sealing: " + tn);
            }
            Map<Long, SegmentInfo> cancelled = new LinkedHashMap<>(md.cancelledSuccessorsForCurrentIncarnation());
            pending.replacements().forEach((id, segment) -> {
                if (!pending.sources().containsKey(id)) {
                    cancelled.put(id, segment);
                }
            });
            return md.toBuilder().nextSegmentId(pending.nextSegmentId()).pendingLayoutTransition(null)
                    .cancelledSuccessors(new CancelledSuccessors(pending.incarnationId(), cancelled)).build();
        });
    }

    /** Acknowledge only the deleted successor, preserving later cancellations and layout changes. */
    public CompletableFuture<Void> removeCancelledSuccessorAsync(TopicName tn, String incarnationId,
                                                                 SegmentInfo successor, BooleanSupplier currentTerm) {
        return updateTopicRecordAsync(tn, md -> {
            if (!currentTerm.getAsBoolean() || md.isDeleted() || !incarnationId.equals(md.getIncarnationId())) {
                throw new IllegalStateException("Lost scalable topic leadership: " + tn);
            }
            Map<Long, SegmentInfo> remaining = new LinkedHashMap<>(md.cancelledSuccessorsForCurrentIncarnation());
            if (!remaining.remove(successor.segmentId(), successor)) {
                return md;
            }
            return md.toBuilder().cancelledSuccessors(remaining.isEmpty() ? null
                    : new CancelledSuccessors(incarnationId, remaining)).build();
        });
    }

    /**
     * Publish exactly the reserved plan and remove its intent atomically in the topic record. Its sources are
     * recorded as sealed at {@code sealedAtMs}, when their termination was confirmed, if that is later than the
     * time of the plan: a source accepts messages until it is terminated, and a seek to a timestamp skips a
     * segment sealed before it.
     */
    public CompletableFuture<Void> commitLayoutTransitionAsync(TopicName tn, PendingLayoutTransition pending,
                                                               long sealedAtMs, BooleanSupplier currentTerm) {
        return updateTopicRecordAsync(tn, md -> {
            validateTransitionBase(tn, md, pending, currentTerm);
            if (!pending.equals(md.getPendingLayoutTransition())) {
                throw new IllegalStateException("Scalable topic layout transition was replaced: " + tn);
            }
            Map<Long, SegmentInfo> segments = new LinkedHashMap<>(md.getSegments());
            pending.replacements().forEach((id, segment) -> segments.put(id,
                    pending.sources().containsKey(id) && segment.isSealed() && segment.sealedAtMs() < sealedAtMs
                            ? segment.sealed(segment.sealedAtEpoch(), sealedAtMs, segment.childIds())
                            : segment));
            return md.toBuilder().epoch(pending.baseEpoch() + 1).nextSegmentId(pending.nextSegmentId())
                    .segments(segments).pendingLayoutTransition(null).build();
        });
    }

    /**
     * Fence callbacks against the stored record lifetime and the current election term. The store's
     * versioned CAS still provides the write boundary: these checks cannot cancel an already-issued
     * store write or physical segment request across a concurrent topic delete and recreation.
     */
    private static void validateTransitionBase(TopicName tn, ScalableTopicMetadata md,
                                               PendingLayoutTransition pending, BooleanSupplier currentTerm) {
        if (!currentTerm.getAsBoolean() || md.isDeleted()
                || pending.incarnationId() == null || !pending.incarnationId().equals(md.getIncarnationId())
                || md.getEpoch() != pending.baseEpoch()
                || md.getNextSegmentId() != pending.baseNextSegmentId()
                || !pending.sources().entrySet().stream()
                        .allMatch(entry -> entry.getValue().equals(md.getSegments().get(entry.getKey())))) {
            throw new IllegalStateException("Scalable topic layout transition lost its source generation: " + tn);
        }
    }

    private CompletableFuture<Void> updateTopicRecordAsync(TopicName tn,
                                      Function<ScalableTopicMetadata, ScalableTopicMetadata> updateFunction) {
        return getCache().readModifyUpdate(topicPath(tn), updateFunction, PROPERTY_INDEX_EXTRACTOR)
                .thenApply(__ -> null);
    }

    /**
     * Complete normally if reading the record of a scalable topic failed with {@code ex} because its node holds no
     * record, as the empty value fails to deserialize. Fail with {@code ex} otherwise.
     */
    private CompletableFuture<Void> failUnlessNoRecordAsync(String topicPath, Throwable ex) {
        if (!(FutureUtil.unwrapCompletionException(ex)
                instanceof MetadataStoreException.ContentDeserializationException)) {
            return CompletableFuture.failedFuture(ex);
        }
        return hasRecordAsync(topicPath).thenCompose(hasRecord -> hasRecord
                ? CompletableFuture.failedFuture(ex)
                : CompletableFuture.completedFuture(null));
    }

    public CompletableFuture<Void> deleteScalableTopicAsync(TopicName tn) {
        // Recursive: the topic record has children — the controller leader lock, the
        // subscriptions (and their consumer registrations), and the per-segment load
        // records — all of which must go with the topic.
        return getStore().deleteRecursive(topicPath(tn));
    }

    /**
     * Delete the node of the scalable topic {@code tn} if it holds no record (see
     * {@link #listScalableTopicsWithRecordAsync}), with everything under it. Under the creation lock of the topic, so
     * that no creation of the topic writes its record in between. Completes with whether there was such a node.
     */
    public CompletableFuture<Boolean> deleteScalableTopicWithoutRecordAsync(TopicName tn) {
        return runWithCreationLock(tn, __ -> deleteNodeWithoutRecordAsync(topicPath(tn)));
    }

    /**
     * Delete the node at {@code topicPath} if it holds no topic record, with everything under it, and complete with
     * whether there was such a node: an empty record (Oxia, ZooKeeper), or no record with nodes under it (the stores
     * that don't create the parents of the node they write).
     */
    private CompletableFuture<Boolean> deleteNodeWithoutRecordAsync(String topicPath) {
        // From the store, not the cache, which may miss a node that a write on another broker created
        return getStore().get(topicPath)
                .thenCompose(result -> result.isPresent()
                        ? CompletableFuture.completedFuture(result.get().getValue().length == 0)
                        : getStore().getChildrenFromStore(topicPath).thenApply(children -> !children.isEmpty()))
                .thenCompose(withoutRecord -> withoutRecord
                        ? getStore().deleteRecursive(topicPath).thenApply(__ -> true)
                        : CompletableFuture.completedFuture(false));
    }

    /**
     * Mark the topic as being deleted, before its metadata is deleted. See
     * {@link ScalableTopicMetadata#isDeleted()}.
     */
    public CompletableFuture<Void> markScalableTopicDeletedAsync(TopicName tn) {
        return updateScalableTopicAsync(tn, md -> {
            md.setDeleted(true);
            return md;
        });
    }

    public CompletableFuture<Boolean> scalableTopicExistsAsync(TopicName tn) {
        return existsAsync(topicPath(tn));
    }

    public CompletableFuture<List<String>> listScalableTopicsAsync(NamespaceName ns) {
        return getChildrenAsync(joinPath(SCALABLE_TOPIC_PATH, ns.toString()))
                .thenApply(list -> list.stream()
                        .map(encoded -> TopicName.get("topic", ns, Codec.decode(encoded)).toString())
                        .collect(Collectors.toList()));
    }

    /**
     * Like {@link #listScalableTopicsAsync}, leaving out the nodes that hold no topic record. Such a node is what a
     * write under a deleted scalable topic leaves: the store creates the missing parents of the node it writes, so a
     * write there, like the load that the owner of one of the topic's segments reports until the segment topic is
     * deleted, creates the node of the topic again, with no record. It is not a topic, and
     * {@link #clearNamespaceAsync} deletes it.
     */
    public CompletableFuture<List<String>> listScalableTopicsWithRecordAsync(NamespaceName ns) {
        String nsPath = namespacePath(ns);
        return getChildrenAsync(nsPath)
                .thenCompose(children -> {
                    List<CompletableFuture<Boolean>> hasRecord = children.stream()
                            .map(child -> hasRecordAsync(joinPath(nsPath, child)))
                            .toList();
                    return FutureUtil.waitForAll(hasRecord).thenApply(__ -> {
                        List<String> topics = new ArrayList<>();
                        for (int i = 0; i < children.size(); i++) {
                            if (hasRecord.get(i).join()) {
                                topics.add(TopicName.get("topic", ns, Codec.decode(children.get(i))).toString());
                            }
                        }
                        return topics;
                    });
                });
    }

    /**
     * Delete the node of a namespace whose scalable topics are deleted, with the nodes under it that hold no topic
     * record (see {@link #listScalableTopicsWithRecordAsync}). Not recursive otherwise, so a scalable topic still in
     * the namespace fails it.
     */
    public CompletableFuture<Void> clearNamespaceAsync(NamespaceName ns) {
        String nsPath = namespacePath(ns);
        // From the store, not the cache: a node with no record that a stale list misses fails the namespace node delete
        return getStore().getChildrenFromStore(nsPath)
                .thenCompose(children -> FutureUtil.waitForAll(children.stream()
                        .map(child -> joinPath(nsPath, child))
                        .map(path -> hasRecordAsync(path).thenCompose(hasRecord -> hasRecord
                                ? CompletableFuture.<Void>completedFuture(null)
                                : getStore().deleteRecursive(path)))
                        .toList()))
                .thenCompose(__ -> getStore().deleteIfExists(nsPath, Optional.empty()));
    }

    private CompletableFuture<Boolean> hasRecordAsync(String topicPath) {
        return getStore().get(topicPath)
                .thenApply(result -> result.map(GetResult::getValue).filter(value -> value.length > 0).isPresent());
    }

    /** Delete the scalable topic records of a tenant whose namespaces are deleted. */
    public CompletableFuture<Void> clearTenantAsync(String tenant) {
        return getStore().deleteRecursive(joinPath(SCALABLE_TOPIC_PATH, tenant));
    }

    /**
     * List scalable topics in a namespace whose {@code properties} map contains every
     * key/value pair in {@code propertyFilters} (AND semantics).
     *
     * <p>Stores with native secondary-index support (Oxia) serve the most-restrictive
     * lookup via the index for one of the filters, then a record-level check rejects
     * anything that doesn't satisfy the rest. Stores without native index support fall
     * through to a children scan + the same predicate. An empty {@code propertyFilters}
     * map degenerates to {@link #listScalableTopicsAsync}.
     *
     * @param ns              the namespace to scope the query to
     * @param propertyFilters property name/value pairs that all must match (AND)
     * @return fully qualified scalable topic names matching every filter
     */
    public CompletableFuture<List<String>> findScalableTopicsByPropertiesAsync(
            NamespaceName ns, Map<String, String> propertyFilters) {
        if (propertyFilters == null || propertyFilters.isEmpty()) {
            return listScalableTopicsAsync(ns);
        }
        String scanPathPrefix = joinPath(SCALABLE_TOPIC_PATH, ns.toString());
        ObjectMapper mapper = ObjectMapperFactory.getMapper().getObjectMapper();

        // Pick any single filter to drive the index lookup (native stores will use it
        // to narrow the candidate set; iteration order is acceptable since we don't
        // know index cardinalities up front). The predicate then enforces AND across
        // every filter on the loaded record.
        Map.Entry<String, String> indexFilter = propertyFilters.entrySet().iterator().next();
        Predicate<GetResult> matchesAll = result -> {
            try {
                ScalableTopicMetadata md =
                        mapper.readValue(result.getValue(), ScalableTopicMetadata.class);
                Map<String, String> props = md.getProperties();
                if (props == null) {
                    return false;
                }
                for (Map.Entry<String, String> e : propertyFilters.entrySet()) {
                    if (!e.getValue().equals(props.get(e.getKey()))) {
                        return false;
                    }
                }
                return true;
            } catch (IOException e) {
                return false;
            }
        };
        List<GetResult> results = new ArrayList<>();
        return getStore().scanByIndex(scanPathPrefix,
                        indexFilter.getKey(), indexFilter.getValue(), indexFilter.getValue(),
                        matchesAll,
                        ScanConsumer.collectInto(results))
                .thenApply(__ ->
                        // Native-index implementations don't apply the fallback predicate, so
                        // re-check here. On the fallback path this is a no-op (predicate already
                        // applied) but cheap.
                        results.stream()
                                .filter(matchesAll)
                                // The scan returns the records in no particular order: list them in the
                                // order of the namespace's children, as listScalableTopicsAsync does
                                .sorted(Comparator.comparing(r -> r.getStat().getPath()))
                                .map(r -> {
                                    String path = r.getStat().getPath();
                                    String encoded = path.substring(path.lastIndexOf('/') + 1);
                                    return TopicName.get("topic", ns, Codec.decode(encoded)).toString();
                                })
                                .collect(Collectors.toList()));
    }

    // --- Subscriptions ---

    /**
     * Create a subscription record. Fails if it already exists.
     */
    public CompletableFuture<Void> createSubscriptionAsync(TopicName tn, String subscription,
                                                            SubscriptionType type) {
        return subscriptionCache.create(subscriptionPath(tn, subscription),
                new SubscriptionMetadata(type));
    }

    public CompletableFuture<Optional<SubscriptionMetadata>> getSubscriptionAsync(TopicName tn, String subscription) {
        return subscriptionCache.get(subscriptionPath(tn, subscription));
    }

    /** An explicit subscription has data, unlike the parent created by a consumer registration. */
    public CompletableFuture<Boolean> hasSubscriptionRecordAsync(TopicName tn, String subscription) {
        return hasRecordAsync(subscriptionPath(tn, subscription));
    }

    public CompletableFuture<Boolean> subscriptionExistsAsync(TopicName tn, String subscription) {
        return subscriptionCache.exists(subscriptionPath(tn, subscription));
    }

    /**
     * Delete a subscription and all its consumer registration children. Best-effort on
     * children — a missing child is ignored.
     */
    public CompletableFuture<Void> deleteSubscriptionAsync(TopicName tn, String subscription) {
        String subPath = subscriptionPath(tn, subscription);
        String consumersPath = joinPath(subPath, CONSUMERS_SEGMENT);
        // Delete all consumer children first, then the consumers dir, then the subscription:
        // ZooKeeper and Oxia refuse to delete a record that has children.
        return subscriptionCache.getChildren(consumersPath)
                .thenCompose(children -> {
                    if (children == null || children.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    CompletableFuture<?>[] futs = children.stream()
                            .map(c -> consumerRegistrationCache
                                    .delete(joinPath(consumersPath, c))
                                    .exceptionally(ignoreMissing()))
                            .toArray(CompletableFuture[]::new);
                    return CompletableFuture.allOf(futs);
                })
                .thenCompose(__ -> deleteEmptyParent(consumersPath))
                .thenCompose(__ -> subscriptionCache.delete(subPath)
                        .exceptionally(ignoreMissing()));
    }

    /**
     * Retire only the empty parents created for a consumer registration. Never recursively delete a
     * child or remove a subscription record.
     */
    public CompletableFuture<Void> removeEmptySubscriptionParentsAsync(TopicName tn, String subscription) {
        String path = subscriptionPath(tn, subscription);
        return deleteEmptyParent(joinPath(path, CONSUMERS_SEGMENT))
                .thenCompose(__ -> deleteEmptyParent(path));
    }

    private CompletableFuture<Void> deleteEmptyParent(String path) {
        return getStore().get(path).thenCompose(record -> {
            if (record.isEmpty() || record.get().getValue().length != 0) {
                return CompletableFuture.completedFuture(null);
            }
            // Bypass the children cache: the last registration may have been replaced on another broker.
            return getStore().getChildrenFromStore(path).thenCompose(children -> {
                if (!children.isEmpty()) {
                    return CompletableFuture.completedFuture(null);
                }
                return getStore().delete(path, Optional.of(record.get().getStat().getVersion()))
                        .exceptionally(ignoreMissing());
            });
        });
    }

    public CompletableFuture<List<String>> listSubscriptionsAsync(TopicName tn) {
        // Stores with implicit parents can still cache a group after its last leaf has gone.
        // A layout transition must never copy such a stale entry onto its successors.
        return getStore().getChildrenFromStore(joinPath(topicPath(tn), SUBSCRIPTIONS_SEGMENT))
                .thenApply(ScalableTopicResources::decodeNames);
    }

    // --- Consumer registrations ---

    /**
     * Persist a consumer registration under a subscription. This is the durable session
     * entry — once written, the consumer's segment assignment survives controller leader
     * failover, client restarts, and TCP disconnects within the session grace period.
     *
     * <p>Idempotent: if the registration already exists, this completes successfully without
     * overwriting it. Used by the controller leader on consumer register.
     */
    public CompletableFuture<Void> registerConsumerAsync(TopicName tn, String subscription, String consumerName) {
        String path = consumerPath(tn, subscription, consumerName);
        return consumerRegistrationCache.create(path, new ConsumerRegistration())
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof MetadataStoreException.AlreadyExistsException) {
                        // Already registered — treat as success.
                        return null;
                    }
                    throw FutureUtil.wrapToCompletionException(ex);
                });
    }

    /**
     * Remove a persisted consumer registration. Missing entries are ignored.
     */
    public CompletableFuture<Void> unregisterConsumerAsync(TopicName tn, String subscription, String consumerName) {
        return consumerRegistrationCache.delete(consumerPath(tn, subscription, consumerName))
                .exceptionally(ignoreMissing());
    }

    /**
     * List all persisted consumer names for a subscription. Used by the controller leader
     * on initialize() / failover to restore the in-memory session state.
     */
    public CompletableFuture<List<String>> listConsumersAsync(TopicName tn, String subscription) {
        return consumerRegistrationCache
                .getChildren(joinPath(subscriptionPath(tn, subscription), CONSUMERS_SEGMENT))
                .thenApply(ScalableTopicResources::decodeNames);
    }

    // --- Paths ---

    /**
     * Get the metadata store path for the controller leader lock.
     */
    // --- Segment load records (PIP-483 auto split/merge) ---

    /**
     * Upsert a segment's load record. Written by the broker that owns the segment's
     * {@code segment://} topic, only when the rates have changed materially since the last
     * write (the materiality decision lives in {@code SegmentLoadReporter}).
     *
     * <p>An identical value is NOT rewritten: the record's {@code Stat} modification time is
     * what the controller uses as "cold since" for the merge window, so a no-op rewrite —
     * e.g. the first report after segment ownership moved to a broker with an empty
     * last-written cache — would spuriously reset the window and starve merges under
     * frequent rebalancing.
     */
    public CompletableFuture<Void> reportSegmentLoadAsync(TopicName tn, long segmentId,
                                                          SegmentLoadStats stats) {
        String path = segmentLoadPath(tn, segmentId);
        return segmentLoadCache.get(path).thenCompose(existing -> {
            if (existing.isPresent() && existing.get().equals(stats)) {
                return CompletableFuture.completedFuture(null);
            }
            return segmentLoadCache.readModifyUpdateOrCreate(path, __ -> stats)
                    .thenApply(__ -> null);
        });
    }

    /**
     * Read a segment's load record together with its metadata {@link Stat} — the controller's
     * auto-scaling evaluator uses {@code stat.getModificationTimestamp()} to tell how long the
     * segment has held its current load (the "cold for at least mergeWindow" check).
     *
     * @return the value and its stat, or empty if no record has been written yet
     */
    public CompletableFuture<Optional<CacheGetResult<SegmentLoadStats>>> getSegmentLoadAsync(
            TopicName tn, long segmentId) {
        return segmentLoadCache.getWithStats(segmentLoadPath(tn, segmentId));
    }

    /** Delete a segment's load record (best-effort; tolerates a missing record). */
    public CompletableFuture<Void> deleteSegmentLoadAsync(TopicName tn, long segmentId) {
        return segmentLoadCache.delete(segmentLoadPath(tn, segmentId))
                .exceptionally(ignoreMissing());
    }

    public String segmentLoadPath(TopicName tn, long segmentId) {
        return joinPath(topicPath(tn), SEGMENTS_SEGMENT, Long.toString(segmentId), LOAD_SEGMENT);
    }

    public String controllerLockPath(TopicName tn) {
        return joinPath(topicPath(tn), "controller");
    }

    public String topicPath(TopicName tn) {
        return joinPath(SCALABLE_TOPIC_PATH, tn.getNamespace(), tn.getEncodedLocalName());
    }

    /**
     * Path under which all scalable topic records for a namespace live as direct
     * children. Used by namespace-wide watchers as the prefix to filter metadata
     * notifications down to events that touch a topic record.
     */
    public String namespacePath(NamespaceName ns) {
        return joinPath(SCALABLE_TOPIC_PATH, ns.toString());
    }

    public String subscriptionPath(TopicName tn, String subscription) {
        return joinPath(topicPath(tn), SUBSCRIPTIONS_SEGMENT, encodeName(subscription));
    }

    public String consumerPath(TopicName tn, String subscription, String consumerName) {
        return joinPath(subscriptionPath(tn, subscription), CONSUMERS_SEGMENT, encodeName(consumerName));
    }

    /**
     * Encode a subscription or consumer name as one path element. {@link Codec#encode(String)} keeps {@code .},
     * and a path element that is {@code .} or {@code ..} is invalid in ZooKeeper, so those are escaped too.
     */
    private static String encodeName(String name) {
        String encoded = Codec.encode(name);
        return encoded.equals(".") || encoded.equals("..") ? encoded.replace(".", "%2E") : encoded;
    }

    private static List<String> decodeNames(List<String> encodedNames) {
        if (encodedNames == null) {
            return List.of();
        }
        return encodedNames.stream().map(ScalableTopicResources::decodeName).collect(Collectors.toList());
    }

    /**
     * Decode a subscription or consumer name listed from the store. A record written before the names were encoded
     * may not be valid percent-encoding (for example {@code 100%off}): it is listed under its raw name, so that it
     * can't fail the listing of the other names.
     */
    private static String decodeName(String encodedName) {
        try {
            return Codec.decode(encodedName);
        } catch (IllegalArgumentException e) {
            return encodedName;
        }
    }

    private static <T> Function<Throwable, T> ignoreMissing() {
        return ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof MetadataStoreException.NotFoundException) {
                return null;
            }
            throw FutureUtil.wrapToCompletionException(ex);
        };
    }
}
