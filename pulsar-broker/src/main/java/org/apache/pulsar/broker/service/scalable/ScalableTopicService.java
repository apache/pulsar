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
package org.apache.pulsar.broker.service.scalable;

import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.OpenTelemetry;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.lang.ref.WeakReference;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;

/**
 * Central service managing all scalable topics on this broker.
 *
 * <p>Lifecycle is tied to {@link BrokerService}. This service handles:
 * <ul>
 *   <li>Creating and deleting scalable topics</li>
 *   <li>Managing {@link ScalableTopicController} instances for topics this broker coordinates</li>
 *   <li>Admin operations: split/merge</li>
 * </ul>
 */
@CustomLog
public class ScalableTopicService {

    /**
     * Options used to read a segment's backing-topic stats, both for the per-segment stats
     * endpoint and for the per-segment collection behind the topic-level stats: imprecise
     * backlog (no ledger scan), per-subscription backlog size, no earliest-time-in-backlog
     * lookup, publishers and consumers included.
     */
    public static final GetStatsOptions SEGMENT_STATS_OPTIONS =
            new GetStatsOptions(false, true, false, false, false);

    /** How long a request waits for a controller taking over as the leader, before going on. */
    private static final Duration TAKEOVER_WAIT = Duration.ofSeconds(10);

    private final BrokerService brokerService;
    private final ScalableTopicResources resources;
    private final CoordinationService coordinationService;
    private final ScalableTopicControllerMetrics metrics;
    private final Set<TopicName> controllerStatsInFlight = ConcurrentHashMap.newKeySet();

    /**
     * Active controllers for topics this broker coordinates. The value is a future so
     * concurrent {@link #getOrCreateController(TopicName)} callers share a single
     * initialize() attempt rather than racing to create separate instances.
     */
    private final ConcurrentHashMap<String, ControllerEntry> controllers = new ConcurrentHashMap<>();

    /**
     * A topic's controller, and the order of the registrations and unsubscribes that wait for it: they are put and
     * removed as one. Without the order, they would be dependents of one future, which run last in, first out.
     */
    static final class ControllerEntry extends CompletableFuture<ScalableTopicController> {
        private final FutureUtil.Sequencer<Void> sessionChanges = FutureUtil.Sequencer.create();
    }

    private final Map<WeakReference<PersistentTopic>, ScheduledFuture<?>> ownerChecks = new HashMap<>();
    private boolean ownerChecksStopped;

    public ScalableTopicService(BrokerService brokerService,
                                ScalableTopicResources resources,
                                CoordinationService coordinationService) {
        this.brokerService = brokerService;
        this.resources = resources;
        this.coordinationService = coordinationService;
        this.metrics = createControllerMetrics();
    }

    private ScalableTopicControllerMetrics createControllerMetrics() {
        try {
            var pulsar = brokerService.getPulsar();
            var telemetry = pulsar.getOpenTelemetry();
            var config = pulsar.getConfiguration();
            return new ScalableTopicControllerMetrics(telemetry != null ? telemetry.getMeter()
                    : OpenTelemetry.noop().getMeter(ScalableTopicService.class.getName()),
                    config != null ? Objects.toString(config.getClusterName(), "") : "", this::metricCounts);
        } catch (RuntimeException e) {
            log.warn().exceptionMessage(e)
                    .log("Failed to initialize scalable-topic controller metrics; continuing without them");
            return ScalableTopicControllerMetrics.NOOP;
        }
    }

    private ScalableTopicControllerMetrics.Counts metricCounts() {
        long leaders = 0;
        long active = 0;
        long sealed = 0;
        for (CompletableFuture<ScalableTopicController> future : controllers.values()) {
            if (!future.isDone() || future.isCompletedExceptionally()) {
                continue;
            }
            ScalableTopicControllerMetrics.Counts counts = future.join().metricCounts();
            leaders += counts.controllers();
            active += counts.active();
            sealed += counts.sealed();
        }
        return new ScalableTopicControllerMetrics.Counts(leaders, active, sealed);
    }

    private volatile ScalableTopicConsumerMetrics consumerMetrics;

    // --- Lifecycle ---

    public synchronized void start() {
        if (consumerMetrics != null) {
            return;
        }
        try {
            consumerMetrics = new ScalableTopicConsumerMetrics(
                    brokerService.getPulsar().getOpenTelemetry().getMeter(), PrometheusRegistry.defaultRegistry,
                    brokerService.getPulsar().getConfiguration().getClusterName(), this::consumerStats);
        } catch (RuntimeException e) {
            log.warn().exceptionMessage(e)
                    .log("Failed to initialize scalable-topic consumer metrics; continuing without them");
        }
        log.info("ScalableTopicService started");
    }

    /** Release only this service's instruments, without changing controller or metadata-store lifecycles. */
    public void closeMetrics() {
        if (consumerMetrics != null) {
            consumerMetrics.close();
        }
        metrics.close();
    }

    public void close() {
        stopControllerOwnerChecks();
        closeMetrics();
        log.info().attr("controllerCount", controllers.size())
                .log("Closing ScalableTopicService, releasing controllers");
        List<CompletableFuture<Void>> closeFutures = controllers.values().stream()
                .map(future -> future
                        .thenCompose(ScalableTopicController::close)
                        .exceptionally(ex -> {
                            log.warn().exceptionMessage(ex).log("Error closing controller");
                            return null;
                        }))
                .toList();
        FutureUtil.waitForAll(closeFutures).join();
        controllers.clear();
    }

    SubscriptionCoordinator.ConsumerStats consumerStats() {
        SubscriptionCoordinator.ConsumerStats stats = SubscriptionCoordinator.ConsumerStats.EMPTY;
        for (CompletableFuture<ScalableTopicController> future : controllers.values()) {
            // Collection never waits for controller initialization or a failed takeover.
            if (!future.isDone() || future.isCompletedExceptionally()) {
                continue;
            }
            ScalableTopicController controller = future.getNow(null);
            if (controller != null) {
                stats = stats.plus(controller.consumerStats());
            }
        }
        return stats;
    }

    // --- Controller management ---

    /** Cancel delayed checks before the broker shuts down its shared executor. */
    public synchronized void stopControllerOwnerChecks() {
        ownerChecksStopped = true;
        ownerChecks.values().forEach(check -> check.cancel(false));
        ownerChecks.clear();
    }

    /** Check once per successful segment load so a producer-only topic can acquire a controller. */
    public synchronized void scheduleControllerOwnerCheck(TopicName segment, PersistentTopic loadedTopic) {
        if (ownerChecksStopped) {
            return;
        }
        // A delayed task must not keep an unloaded topic alive or act on a later load of the same name.
        var reference = new WeakReference<>(loadedTopic);
        var pulsar = brokerService.getPulsar();
        BooleanSupplier stillLoaded = () -> {
            PersistentTopic topic = reference.get();
            return topic != null && !topic.isClosingOrDeleting() && pulsar.isRunning()
                    && brokerService.getTopicReference(segment.toString()).orElse(null) == topic;
        };
        TopicName parent = SegmentTopicName.getParentTopicName(segment);
        try {
            var check = pulsar.getExecutor().schedule(() -> {
                synchronized (this) {
                    ownerChecks.remove(reference);
                    if (ownerChecksStopped) {
                        return;
                    }
                }
                if (stillLoaded.getAsBoolean()) {
                    checkControllerOwner(parent, stillLoaded).exceptionally(error -> {
                        log.warn().attr("segment", segment).attr("topic", parent).exceptionMessage(error)
                                .log("Failed to check or start the scalable topic controller");
                        return null;
                    });
                }
            }, 5, TimeUnit.MINUTES);
            ownerChecks.put(reference, check);
        } catch (RejectedExecutionException e) {
            log.debug().attr("segment", segment).exceptionMessage(e).log("Controller check was not scheduled");
        }
    }

    private CompletableFuture<?> checkControllerOwner(TopicName parent, BooleanSupplier stillLoaded) {
        return FutureUtil.supplySafely(() -> resources.getStore().get(resources.controllerLockPath(parent)))
                .thenCompose(owner -> {
                    if (owner.isPresent() || !stillLoaded.getAsBoolean()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return requestControllerStats(parent);
                });
    }

    private CompletableFuture<ScalableTopicStats> requestControllerStats(TopicName parent) {
        // A single stats request already fans out to every segment of this parent.
        if (!controllerStatsInFlight.add(parent)) {
            return CompletableFuture.completedFuture(null);
        }
        return FutureUtil.supplySafely(() -> {
            try {
                return brokerService.getPulsar().getAdminClient().scalableTopics().getStatsAsync(parent.toString());
            } catch (PulsarServerException e) {
                return CompletableFuture.failedFuture(e);
            }
        }).whenComplete((__, ___) -> controllerStatsInFlight.remove(parent));
    }

    /**
     * Get or create a controller for a scalable topic. The controller will attempt
     * leader election; only the leader actively coordinates consumers. A controller that
     * closed itself, having found its topic deleted while taking over, is replaced. A takeover
     * in progress is waited for, bounded, so that a request arriving meanwhile doesn't fail.
     */
    public CompletableFuture<ScalableTopicController> getOrCreateController(TopicName topic) {
        return whenServing(topic, controllerEntry(topic));
    }

    @VisibleForTesting
    ControllerEntry controllerEntry(TopicName topic) {
        String key = topic.toString();
        return controllers.compute(key,
                (k, existing) -> existing == null || isClosed(existing) ? newController(key, topic) : existing);
    }

    private CompletableFuture<ScalableTopicController> whenServing(TopicName topic, ControllerEntry stored) {
        String key = topic.toString();
        // Evict failed futures so subsequent callers can retry. This runs *outside*
        // compute, so modifying the map here is safe.
        return stored.exceptionally(ex -> {
            controllers.remove(key, stored);
            throw new RuntimeException("Failed to initialize controller for " + topic, ex);
        }).thenCompose(this::awaitTakeOver);
    }

    private ControllerEntry newController(String key, TopicName topic) {
        ScalableTopicController controller = new ScalableTopicController(
                topic, resources, brokerService, coordinationService);
        controller.setMetrics(metrics);
        if (consumerMetrics != null) {
            controller.setRebalanceListener(consumerMetrics::recordRebalance);
        }
        ControllerEntry future = new ControllerEntry();
        // Released once its topic is deleted: the admin delete stops the controller on the
        // broker serving it, not the ones other brokers hold for the topic. Closed before it is
        // removed, as in releaseController().
        controller.setTopicDeletedAction(() -> controller.close()
                .whenComplete((__, ___) -> controllers.remove(key, future)));
        controller.initialize().whenComplete((__, ex) -> {
            if (ex == null) {
                future.complete(controller);
            } else {
                // Release its leader election, and the lock if it was elected: the next
                // controller of the topic gets an election of its own once this one is closed.
                controller.close().exceptionally(closeEx -> {
                    log.warn().attr("topic", topic).exceptionMessage(closeEx)
                            .log("Failed to close a controller that failed to initialize");
                    return null;
                });
                future.completeExceptionally(ex);
            }
        });
        return future;
    }

    /**
     * Apply {@code change} to the controller once {@code controller} has it, after the changes that were given to
     * the same entry before.
     *
     * <p>The order is that of the calls. A request that {@code ServerCnx} authorizes first takes its place here
     * only then, so one that was authorized late comes after the ones authorized meanwhile.
     */
    @VisibleForTesting
    <T> CompletableFuture<T> inArrivalOrder(ControllerEntry entry,
            CompletableFuture<ScalableTopicController> controller,
            Function<ScalableTopicController, CompletableFuture<T>> change) {
        var result = new CompletableFuture<T>();
        // Only the change's start waits for its turn, not its completion.
        entry.sessionChanges.sequential(() -> controller.handle((c, ex) -> {
            if (ex == null) {
                FutureUtil.completeAfter(result, FutureUtil.supplySafely(() -> change.apply(c)));
            } else {
                result.completeExceptionally(ex);
            }
            return null;
        }));
        return result;
    }

    private static boolean isClosed(CompletableFuture<ScalableTopicController> controller) {
        return controller.isDone() && !controller.isCompletedExceptionally() && controller.join().isClosed();
    }

    private CompletableFuture<ScalableTopicController> awaitTakeOver(ScalableTopicController controller) {
        CompletableFuture<Void> takeover = controller.takeOverInProgress();
        if (takeover.isDone()) {
            return CompletableFuture.completedFuture(controller);
        }
        // Timed out, or the term ended without serving: the request goes on and finds that the
        // controller doesn't serve.
        return FutureUtil.addTimeoutHandling(takeover.thenApply(__ -> controller), TAKEOVER_WAIT,
                        brokerService.getPulsar().getExecutor(),
                        () -> FutureUtil.createTimeoutException("The controller of " + controller.getTopicName()
                                + " did not take over in time", ScalableTopicService.class, "awaitTakeOver"))
                .handle((__, ___) -> controller);
    }

    /**
     * Release the controller for a topic (e.g., on topic unload). It is closed before it is
     * removed, so that a controller created for the topic afterwards gets a leader election of
     * its own, rather than this one's.
     */
    public CompletableFuture<Void> releaseController(TopicName topic) {
        String key = topic.toString();
        CompletableFuture<ScalableTopicController> future = controllers.get(key);
        if (future != null) {
            return future.thenCompose(ScalableTopicController::close)
                    .whenComplete((__, ___) -> controllers.remove(key, future));
        }
        return CompletableFuture.completedFuture(null);
    }

    /** Drop a topic's entry, as when its controller finds the topic deleted, whatever its load has come to. */
    @VisibleForTesting
    void removeControllerEntry(TopicName topic) {
        controllers.remove(topic.toString());
    }

    @VisibleForTesting
    int controllerEntries() {
        return controllers.size();
    }

    // --- Admin operations ---

    /**
     * Rejects a scalable topic name ending with {@code -partition-<index>}. {@link TopicName} parses that
     * suffix as a partition index in every domain, so the topic's {@code segment://} topics would be resolved
     * as partitions of a partitioned topic that does not exist, and they could never be created.
     *
     * @throws IllegalArgumentException if the name ends with {@code -partition-<index>}
     */
    public static void validateScalableTopicName(TopicName topic) {
        if (topic.isPartitioned()) {
            throw new IllegalArgumentException("Scalable topic name must not end with '"
                    + TopicName.PARTITIONED_TOPIC_SUFFIX + "<index>': " + topic);
        }
    }

    /**
     * Create a new scalable topic with the given number of initial segments.
     */
    public CompletableFuture<Void> createScalableTopic(TopicName topic, int numInitialSegments) {
        return createScalableTopic(topic, numInitialSegments, Map.of());
    }

    public CompletableFuture<Void> createScalableTopic(TopicName topic, int numInitialSegments,
                                                        Map<String, String> properties) {
        if (topic.getDomain() != TopicDomain.topic) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Expected topic domain, got: " + topic.getDomain()));
        }
        if (numInitialSegments < 1) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("numInitialSegments must be >= 1"));
        }
        try {
            validateScalableTopicName(topic);
        } catch (IllegalArgumentException e) {
            return CompletableFuture.failedFuture(e);
        }

        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(
                numInitialSegments,
                brokerService.getPulsar().getConfiguration().getScalableTopicEntryBucketBudget(),
                brokerService.getPulsar().getConfiguration().getScalableTopicEntryBucketMaxPerSegment(),
                properties);

        // Write the scalable metadata FIRST, then materialize the underlying segment topics.
        // The metadata is the source of truth: its presence is what defines whether the topic
        // "exists"; segment topics are derived state. Writing metadata first means a partial
        // failure (a segment create throws, or the broker crashes mid-way) leaves no orphaned
        // segment topics dangling without a parent — everything created is already referenced
        // by valid metadata. An active segment whose backing topic is missing is
        // (re)materialized on demand the first time a client connects to it — see the
        // active-segment reconciliation in BrokerService.isAllowAutoTopicCreationAsync — so
        // eager materialization here is a happy-path latency optimization, not a correctness
        // requirement. The creation lock keeps it from interleaving with a migration of the
        // regular topic of the same name (see ScalableTopicResources#runWithCreationLock).
        return validateNamespaceExistsAsync(topic)
                .thenCompose(__ -> resources.runWithCreationLock(
                        topic, ignored -> resources.createScalableTopicAsync(topic, metadata)))
                .thenCompose(__ -> {
                    List<CompletableFuture<Void>> segmentFutures =
                            metadata.getSegments().values().stream()
                                    .map(segment -> createUnderlyingSegmentTopic(topic, segment))
                                    .toList();
                    return FutureUtil.waitForAll(segmentFutures);
                });
    }

    private CompletableFuture<Void> validateNamespaceExistsAsync(TopicName topic) {
        NamespaceName namespace = topic.getNamespaceObject();
        NamespaceResources namespaceResources =
                brokerService.getPulsar().getPulsarResources().getNamespaceResources();
        return namespaceResources.namespaceExistsAsync(namespace)
                .thenCompose(exists -> {
                    if (!exists) {
                        return CompletableFuture.failedFuture(new IllegalArgumentException("Namespace not found"));
                    }
                    return namespaceResources.getPoliciesAsync(namespace)
                            .thenCompose(policies -> {
                                if (policies.isEmpty() || policies.get().deleted) {
                                    return CompletableFuture.failedFuture(
                                            new IllegalArgumentException("Namespace not found"));
                                }
                                return CompletableFuture.completedFuture(null);
                            });
                });
    }

    /**
     * Split a segment (delegates to controller). Callers must be the controller leader;
     * the REST layer redirects non-leaders via
     * {@code ScalableTopics.redirectToControllerLeaderIfNeeded}, and the controller's
     * {@code checkLeader()} enforces leadership on the service side.
     */
    public CompletableFuture<Void> splitSegment(TopicName topic, long segmentId) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.splitSegment(segmentId))
                .thenApply(__ -> null);
    }

    /**
     * Rebucket a segment (delegates to controller). Same leader contract as
     * {@link #splitSegment(TopicName, long)}.
     */
    public CompletableFuture<Void> rebucketSegment(TopicName topic, long segmentId, int bucketCount) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.rebucketSegment(segmentId, bucketCount))
                .thenApply(__ -> null);
    }

    /**
     * Merge two adjacent segments (delegates to controller). Same leader contract as
     * {@link #splitSegment(TopicName, long)}.
     */
    public CompletableFuture<Void> mergeSegments(TopicName topic, long segmentId1, long segmentId2) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.mergeSegments(segmentId1, segmentId2))
                .thenApply(__ -> null);
    }

    /**
     * Create a subscription on a scalable topic (delegates to controller leader).
     * Propagates the subscription to all active segments.
     */
    public CompletableFuture<Void> createSubscription(TopicName topic, String subscription,
            org.apache.pulsar.broker.resources.SubscriptionType type) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.createSubscription(subscription, type));
    }

    /**
     * Delete a subscription from a scalable topic (delegates to controller leader).
     * Deletes the subscription from every segment. Refused if a consumer is connected.
     */
    public CompletableFuture<Void> deleteSubscription(TopicName topic, String subscription) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.deleteSubscription(subscription));
    }

    /**
     * Reset a subscription's cursor across every segment to the given wall-clock
     * timestamp. Delegates to the controller leader; the controller uses each
     * segment's recorded {@code [createdAtMs, sealedAtMs)} window to dispatch the
     * cheapest per-segment op (skip-all, seek-by-timestamp, or seek-to-earliest).
     */
    public CompletableFuture<Void> seekSubscription(TopicName topic, String subscription,
                                                     long timestampMs) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.seekSubscription(subscription, timestampMs));
    }

    /**
     * Skip every undelivered message on the subscription, across every segment in
     * the DAG. Delegates to the controller leader.
     */
    public CompletableFuture<Void> clearBacklog(TopicName topic, String subscription) {
        return getOrCreateController(topic)
                .thenCompose(controller -> controller.clearBacklog(subscription));
    }

    /**
     * Get the stats of a scalable topic as a whole: the segment DAG with per-segment load,
     * the subscriptions with their backlog across segments, and the producers. Delegates to
     * the controller, which fans out to the segment-owning brokers; the REST layer routes
     * the request to the controller leader so the STREAM consumer sessions it holds are
     * part of the picture.
     */
    public CompletableFuture<ScalableTopicStats> getStats(TopicName topic) {
        return getOrCreateController(topic)
                .thenCompose(ScalableTopicController::getStats);
    }

    /**
     * Delete a scalable topic and all its segment topics.
     */
    public CompletableFuture<Void> deleteScalableTopic(TopicName topic) {
        return releaseController(topic)
                .thenCompose(__ -> resources.getScalableTopicMetadataAsync(topic))
                // Delete the metadata before the segment topics, like the admin delete: the segment delete
                // only deletes the durable transaction state of a segment no longer active in the layout.
                .thenCompose(optMd -> resources.deleteScalableTopicAsync(topic).thenApply(__ -> optMd))
                .thenCompose(optMd -> {
                    if (optMd.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    ScalableTopicMetadata metadata = optMd.get();
                    // Delete all underlying segment topics.
                    return FutureUtil.waitForAll(
                            metadata.getSegments().values().stream()
                                    .map(segment -> deleteUnderlyingSegmentTopic(topic, segment))
                                    .toList()
                    );
                })
                // The segments share the schema of the scalable topic; deleting them leaves it in place.
                .thenCompose(__ -> brokerService.deleteSchema(topic))
                .thenApply(__ -> null);
    }

    /**
     * Register a scalable consumer with the controller leader for {@code topic}.
     * Persists a durable session and returns the consumer's segment assignment.
     *
     * <p>The {@code consumerType} drives broker-side semantics that depend on the
     * consumer mode — most importantly whether the {@link SubscriptionCoordinator}
     * enforces parent-drain ordering before handing out children of a split. STREAM
     * consumers want it (per-key ordering); CHECKPOINT and QUEUE consumers don't
     * (they either track position client-side or have shared, already-out-of-order
     * delivery semantics).
     */
    public CompletableFuture<ConsumerAssignment> registerConsumer(TopicName topic, String subscription,
                                                                   String consumerName, long consumerId,
                                                                   ScalableConsumerType
                                                                           consumerType,
                                                                   org.apache.pulsar.broker.service.TransportCnx cnx) {
        ControllerEntry entry = controllerEntry(topic);
        return inArrivalOrder(entry, whenServing(topic, entry), controller ->
                controller.registerConsumer(subscription, consumerName, consumerId, consumerType, cnx));
    }

    /**
     * Called when a scalable consumer's transport connection drops. Forwards to the
     * controller which marks the session disconnected and starts its grace timer, unless the
     * consumer is attached to another connection than {@code cnx}, the one that dropped.
     * No-op if the controller is not held locally.
     */
    public void onConsumerDisconnect(TopicName topic, String subscription, String consumerName,
                                     TransportCnx cnx) {
        CompletableFuture<ScalableTopicController> future = controllers.get(topic.toString());
        if (future != null) {
            future.thenAccept(c -> c.onConsumerDisconnect(subscription, consumerName, cnx))
                    .exceptionally(ex -> null);
        }
    }

    /**
     * Explicit clean leave: forwards to the locally-held controller, which deletes the
     * persisted registration and rebalances the remaining consumers immediately. No-op when
     * no controller entry exists here — which happens only for a consumer that never
     * registered on this broker, a deleted topic, or a shutting-down service. (A deposed
     * leader keeps its entry and fails via {@code checkLeader()}, taking the error path
     * instead, which preserves the caller's registration ref and grace fallback.)
     */
    public CompletableFuture<Void> unregisterConsumer(TopicName topic, String subscription,
                                                      String consumerName, long consumerId,
                                                      TransportCnx cnx) {
        ControllerEntry entry = controllers.get(topic.toString());
        if (entry == null) {
            return CompletableFuture.completedFuture(null);
        }
        return inArrivalOrder(entry, entry,
                c -> c.unregisterConsumer(subscription, consumerName, consumerId, cnx));
    }

    // --- Internal helpers ---

    private CompletableFuture<Void> createUnderlyingSegmentTopic(TopicName parentTopic, SegmentInfo segment) {
        String segmentName = SegmentTopicName.fromParent(
                parentTopic, segment.hashRange(), segment.segmentId()).toString();
        try {
            return brokerService.getPulsar().getAdminClient()
                    .scalableTopics().createSegmentAsync(segmentName, java.util.List.of())
                    .thenRun(() -> log.info().attr("segment", segmentName)
                            .log("Created segment topic"));
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private CompletableFuture<Void> deleteUnderlyingSegmentTopic(TopicName parentTopic, SegmentInfo segment) {
        String segmentName = SegmentTopicName.backingTopicName(parentTopic, segment);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            // The segment endpoints can't address the persistent:// topic a legacy segment wraps.
            CompletableFuture<Void> delete = segment.isLegacy()
                    ? admin.topics().deleteAsync(segmentName, true)
                    : admin.scalableTopics().deleteSegmentAsync(segmentName, true);
            return delete
                    .exceptionally(ex -> {
                        log.warn().attr("segment", segmentName).exceptionMessage(ex)
                                .log("Failed to delete segment topic");
                        return null;
                    });
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }
}
