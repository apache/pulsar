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

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import jakarta.ws.rs.core.Response;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.impl.PersistentTopicsBase;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata.PendingLayoutTransition;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LeaderElection;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;

/**
 * Per-topic coordinator that manages the segment layout and consumer assignments
 * for a single scalable topic.
 *
 * <p>Only one instance of this controller runs across the cluster for a given topic,
 * ensured by leader election via the metadata store. The leader stores its broker URL
 * so that clients can discover and connect to it.
 */
public class ScalableTopicController {

    private static final Logger LOG = Logger.get(ScalableTopicController.class);
    private final Logger log;

    /** Default cadence for the sealed-segment GC tick on the leader. */
    static final Duration DEFAULT_GC_INTERVAL = Duration.ofSeconds(60);

    @Getter
    private final TopicName topicName;
    private final ScalableTopicResources resources;
    private final BrokerService brokerService;
    private final LeaderElection<String> leaderElection;
    /** Wall-clock source used for sealed-segment retention math. Tests override. */
    private final Clock clock;
    /** Cadence of the GC tick. Tests override to a small value. */
    private final Duration gcInterval;

    private volatile SegmentLayout currentLayout;
    private volatile String incarnationId;
    private volatile boolean hasPendingDeletes;
    private ScalableTopicControllerMetrics metrics = ScalableTopicControllerMetrics.NOOP;
    /** Monotonic start of the election term, including takeover retry backoff. Guarded by this. */
    private long takeoverStartedNanos;

    void setMetrics(ScalableTopicControllerMetrics metrics) {
        this.metrics = metrics;
    }

    /**
     * Read volatile state and an immutable layout without acquiring the controller monitor: controller work
     * must not block the shared Prometheus scrape or OpenTelemetry collection of unrelated metrics.
     */
    ScalableTopicControllerMetrics.Counts metricCounts() {
        SegmentLayout layout = currentLayout;
        if (closed || leaderState != LeaderElectionState.Leading || layout == null) {
            return new ScalableTopicControllerMetrics.Counts(0, 0, 0);
        }
        long active = layout.getActiveSegments().size();
        return new ScalableTopicControllerMetrics.Counts(1, active, layout.getAllSegments().size() - active);
    }

    private Consumer<SubscriptionCoordinator.RebalanceReason> rebalanceListener = __ -> { };

    /** Per-subscription consumer tracking. */
    private final ConcurrentHashMap<String, SubscriptionCoordinator> subscriptions = new ConcurrentHashMap<>();

    /** Sealed-segment GC scheduled task. Non-null only while this broker is leader. */
    private volatile ScheduledFuture<?> gcTask;

    /** Periodic auto split/merge evaluation task (PIP-483). Non-null only while leader. */
    private volatile ScheduledFuture<?> autoScaleTask;

    /** Each election term owns its evaluation gate and its coalesced re-run request. */
    private volatile AutoScaleEvaluationState autoScaleEvaluation = new AutoScaleEvaluationState();

    private record AutoScaleEvaluationState(AtomicBoolean inFlight, AtomicBoolean reEvaluate) {
        private AutoScaleEvaluationState() {
            this(new AtomicBoolean(), new AtomicBoolean());
        }
    }

    /** Epoch millis of the last split on this topic (manual or auto); MIN_VALUE if none. */
    private volatile long lastSplitAtMs = Long.MIN_VALUE;
    /** Epoch millis of the last merge on this topic (manual or auto); MIN_VALUE if none. */
    private volatile long lastMergeAtMs = Long.MIN_VALUE;
    private volatile long lastRebucketAtMs = Long.MIN_VALUE;
    private volatile String autoScaleBlockedReason;
    private volatile LastLayoutOperation lastLayoutOperation;

    /**
     * Layout changes, subscription mutations and session changes share an asynchronous queue per term.
     * A new term must not wait behind an old term's physical request whose response may never arrive.
     */
    private volatile FutureUtil.Sequencer<SegmentLayout> layoutMutations = FutureUtil.Sequencer.create();
    private ScheduledFuture<?> layoutRecoveryTask;
    private final Backoff layoutRecoveryBackoff = Backoff.builder()
            .initialDelay(Duration.ofSeconds(1))
            .maxBackoff(Duration.ofMinutes(1))
            .build();

    private record LastLayoutOperation(String operation, String trigger, List<Long> segmentIds,
                                       String status, String at, String error) {
        ScalableTopicStats.LayoutOperationStats toStats() {
            var stats = new ScalableTopicStats.LayoutOperationStats();
            stats.setOperation(operation);
            stats.setTrigger(trigger);
            stats.setSegmentIds(new ArrayList<>(segmentIds));
            stats.setStatus(status);
            stats.setAt(at);
            stats.setError(error);
            return stats;
        }
    }

    private record ResolvedAutoScalePolicy(AutoScaleConfig config, AutoScalePolicyOverride policy,
                                           String blockedReason) {
    }

    /**
     * {@link LeaderElectionState#Leading} while this controller serves as the leader, which starts once it
     * has taken over (see {@link #takeOverLeadership()}), after its election reported Leading.
     */
    @Getter
    private volatile LeaderElectionState leaderState = LeaderElectionState.NoLeader;

    /** The state its leader election last reported to this controller. Guarded by {@code this}. */
    private LeaderElectionState electionState = LeaderElectionState.NoLeader;

    /**
     * Incremented on every change of {@link #electionState}: a takeover started before the last change is
     * stale, and must neither restore consumer sessions nor serve. Guarded by {@code this}.
     */
    private long term;

    /**
     * One per term the election makes this controller the leader in: completed once the controller
     * serves, or once the term ends, across failed takeover attempts. Completed outside of a term.
     * Guarded by {@code this}.
     */
    private CompletableFuture<Void> leadership = CompletableFuture.completedFuture(null);

    /** The latest takeover attempt of the current term, completed if none. Guarded by {@code this}. */
    private CompletableFuture<Void> takeOverAttempt = CompletableFuture.completedFuture(null);

    /**
     * Cadence of the retries of a failed takeover, e.g. on a metadata store error. Reset on every
     * takeover. Guarded by {@code this}.
     */
    private final Backoff takeOverBackoff = Backoff.builder()
            .initialDelay(Duration.ofSeconds(1))
            .maxBackoff(Duration.ofMinutes(1))
            .build();

    private volatile boolean closed = false;

    /** Registered when this controller elects, see {@link #onControllerLockDeleted()}. */
    private final ControllerLockListener controllerLockListener = new ControllerLockListener();
    /** Registered when this controller elects, see {@link #onTopicRecordDeleted()}. */
    private final TopicRecordListener topicRecordListener = new TopicRecordListener();

    /** Set while re-electing after the controller lock was deleted, retries included. */
    private final AtomicBoolean reElecting = new AtomicBoolean(false);

    /** Run once this controller finds its topic deleted. Set by {@link ScalableTopicService}. */
    private volatile Runnable topicDeletedAction = () -> { };

    ScalableTopicController(TopicName topicName,
                            ScalableTopicResources resources,
                            BrokerService brokerService,
                            CoordinationService coordinationService) {
        this(topicName, resources, brokerService, coordinationService,
                Clock.systemUTC(), DEFAULT_GC_INTERVAL);
    }

    /**
     * Test constructor: overrides the wall-clock source and the GC tick cadence.
     */
    ScalableTopicController(TopicName topicName,
                            ScalableTopicResources resources,
                            BrokerService brokerService,
                            CoordinationService coordinationService,
                            Clock clock,
                            Duration gcInterval) {
        this.topicName = topicName;
        this.resources = resources;
        this.brokerService = brokerService;
        this.clock = clock;
        this.gcInterval = gcInterval;
        this.log = LOG.with().attr("topic", topicName).build();
        this.leaderElection = coordinationService.getLeaderElection(
                String.class,
                resources.controllerLockPath(topicName),
                this::onLeaderStateChange);
    }

    /**
     * Reacts to leader election state transitions, including those of the elections the
     * leader election runs by itself after the one {@link #initialize()} started: when the
     * controller lock is deleted (its holder released it or lost its metadata session) and
     * when the metadata session is re-established. Leading makes this controller take over
     * as the leader; any other state makes it stop serving as the leader at once, so that a
     * deposed leader never acts alongside the new one. On {@link LeaderElectionState#NoLeader}
     * we kick off another {@link #initialize()} so the cluster always converges toward
     * having a leader.
     *
     * <p>The election calls this while holding its monitor, one state change at a time.
     */
    private void onLeaderStateChange(LeaderElectionState state) {
        log.info().attr("state", state).log("Leader state change for scalable topic");
        if (state == LeaderElectionState.Leading) {
            takeOverLeadership();
        } else {
            stopServingAsLeader(state);
        }
        if (state == LeaderElectionState.NoLeader && !closed) {
            initialize().exceptionally(ex -> {
                log.warn().exceptionMessage(ex).log("Failed to re-elect after NoLeader");
                return null;
            });
        }
    }

    /**
     * The controller lock was deleted while this broker follows the leader: the leader released
     * the controller or lost its metadata session, or the topic is being deleted. A follower's
     * election is closed once it settles (see {@link #electLeader()} and
     * {@link #stopServingAsLeader(LeaderElectionState)}), so it doesn't take the lock over by
     * itself, even for a topic being deleted, where it would re-create the lock under the record
     * the delete is about to remove (failing that delete on stores that refuse to delete a node
     * with children). Re-elect through {@link #initialize()} instead, unless the topic is gone or
     * marked deleted, retrying with backoff while that fails.
     */
    private void onControllerLockDeleted() {
        if (closed || !isFollowing() || !reElecting.compareAndSet(false, true)) {
            return;
        }
        reElect(Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(30))
                .build());
    }

    private void reElect(Backoff backoff) {
        readTopicRecord()
                .thenCompose(optMd -> {
                    if (closed || optMd.isEmpty() || optMd.get().isDeleted()) {
                        log.debug().log("Controller lock released for a deleted topic, not re-electing");
                        return CompletableFuture.completedFuture(null);
                    }
                    return initialize();
                })
                .whenComplete((__, ex) -> {
                    if (ex == null || closed) {
                        reElecting.set(false);
                        return;
                    }
                    long delayMs = backoff.next().toMillis();
                    log.warn().attr("retryInMs", delayMs).exceptionMessage(ex)
                            .log("Failed to re-elect after the controller lock was released");
                    scheduler().schedule(() -> reElect(backoff), delayMs, TimeUnit.MILLISECONDS);
                });
    }

    /**
     * The topic record was deleted. The admin delete stops the controller on the broker serving
     * it, but other brokers can hold one for the topic too; left running, it keeps serving
     * consumers from the deleted layout. The event can arrive after the topic was re-created under
     * the same name, so act only if the record is still gone.
     */
    private void onTopicRecordDeleted() {
        if (closed) {
            return;
        }
        readTopicRecord()
                .thenAccept(optMd -> {
                    if (optMd.isEmpty() && !closed) {
                        log.debug().log("Scalable topic deleted, releasing its controller");
                        topicDeletedAction.run();
                    }
                })
                .exceptionally(ex -> {
                    log.warn().exceptionMessage(ex).log("Failed to check the record of a deleted topic");
                    return null;
                });
    }

    void setTopicDeletedAction(Runnable topicDeletedAction) {
        this.topicDeletedAction = topicDeletedAction;
    }

    private final class ControllerLockListener implements ScalableTopicResources.MetadataPathListener {
        @Override
        public String getMetadataPath() {
            return resources.controllerLockPath(topicName);
        }

        @Override
        public void onNotification(Notification notification) {
            if (notification.getType() == NotificationType.Deleted) {
                onControllerLockDeleted();
            }
        }

        @Override
        public void onReconnected() {
            // The lock may have been deleted meanwhile, and another broker may have taken it since. Electing again
            // covers both: it takes the lock if it's free, or else learns which broker holds it.
            onControllerLockDeleted();
        }
    }

    private final class TopicRecordListener implements ScalableTopicResources.MetadataPathListener {
        @Override
        public String getMetadataPath() {
            return resources.topicPath(topicName);
        }

        @Override
        public void onNotification(Notification notification) {
            if (notification.getType() == NotificationType.Deleted) {
                onTopicRecordDeleted();
            }
        }

        @Override
        public void onReconnected() {
            // The topic may have been deleted meanwhile: this checks whether its record is still there.
            onTopicRecordDeleted();
        }
    }

    /**
     * Initialize: load current layout from metadata store and attempt to become leader.
     *
     * <p>On successful election, also loads all persisted subscriptions and consumer
     * registrations from the metadata store. Each restored consumer is installed in a
     * "just disconnected" state with a fresh grace-period timer, so consumers that were
     * registered under a previous leader will have the full grace window to reconnect to
     * this new leader without losing their segment assignment.
     */
    public CompletableFuture<Void> initialize() {
        return resources.getScalableTopicMetadataAsync(topicName, true)
                .thenCompose(optMd -> {
                    if (optMd.isEmpty()) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("Scalable topic not found: " + topicName));
                    }
                    if (optMd.get().isDeleted()) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("Scalable topic is being deleted: " + topicName));
                    }
                    this.currentLayout = SegmentLayout.fromMetadata(optMd.get());
                    return electLeader();
                })
                // The election reported its outcome to onLeaderStateChange before completing:
                // wait for the takeover attempt that started, if it made this controller the leader.
                .thenCompose(__ -> currentTakeOverAttempt());
    }

    private synchronized CompletableFuture<Void> currentTakeOverAttempt() {
        return takeOverAttempt;
    }

    /**
     * The takeover in progress if the leader election made this controller the leader and it
     * doesn't serve yet, completed otherwise: a request arriving meanwhile can wait for it rather
     * than fail as reaching a broker that is not the leader.
     */
    synchronized CompletableFuture<Void> takeOverInProgress() {
        return leadership;
    }

    /** Whether no state change of the leader election, nor a close, came after {@code term}. */
    private synchronized boolean isCurrentTerm(long term) {
        return !closed && term == this.term;
    }

    private synchronized boolean isFollowing() {
        return electionState == LeaderElectionState.Following;
    }

    /**
     * The leader election made this controller the leader: take over. The layout is reloaded,
     * since the previous leader may have changed it after this controller loaded it, the
     * cooldowns and the consumer sessions of the previous leader are recovered, and the active
     * segments are healed. Only then does this controller serve as the leader: a consumer
     * registering before the sessions are restored would be handed segments that a restored
     * session owns. A failed takeover is retried, backing off, as long as the election keeps
     * this controller the leader.
     */
    private void takeOverLeadership() {
        long term;
        synchronized (this) {
            if (closed || electionState == LeaderElectionState.Leading) {
                return;
            }
            electionState = LeaderElectionState.Leading;
            term = ++this.term;
            layoutMutations = FutureUtil.Sequencer.create();
            autoScaleEvaluation = new AutoScaleEvaluationState();
            lastLayoutOperation = null;
            autoScaleBlockedReason = null;
            takeoverStartedNanos = System.nanoTime();
            leadership = new CompletableFuture<>();
            takeOverBackoff.reset();
        }
        startTakeOver(term);
    }

    private void startTakeOver(long term) {
        long startedNanos;
        synchronized (this) {
            if (!isCurrentTerm(term)) {
                return;
            }
            startedNanos = takeoverStartedNanos;
        }
        // Not under the monitor: a takeover that finds the topic deleted closes this controller,
        // and with it the leader election, whose monitor comes first.
        CompletableFuture<Void> takeover = FutureUtil.supplySafely(() -> takeOver(term))
                .whenComplete((__, ex) -> {
                    // Superseded or closed attempts are abandoned, not failed takeovers.
                    // Successful takeover is recorded at the actual transition to serving.
                    if (ex != null && isCurrentTerm(term)) {
                        metrics.recordTakeover(elapsedSeconds(startedNanos), false);
                    }
                });
        long retryDelayMs;
        synchronized (this) {
            if (term != this.term) {
                return;
            }
            takeOverAttempt = takeover;
            retryDelayMs = takeOverBackoff.next().toMillis();
        }
        takeover.exceptionally(ex -> {
            if (!isCurrentTerm(term)) {
                // Closed, e.g. for a deleted topic, or overtaken by a later state change.
                return null;
            }
            log.warn().attr("retryDelayMs", retryDelayMs).exceptionMessage(ex)
                    .log("Failed to take over as the scalable topic leader, retrying");
            scheduler().schedule(() -> startTakeOver(term), retryDelayMs, TimeUnit.MILLISECONDS);
            return null;
        });
    }

    /**
     * A topic deleted or being deleted has nothing to serve. The delete marks the topic before
     * releasing its leader, but this controller may have read the record before the mark and won
     * the election after the release, re-creating the lock under the record the delete is about
     * to remove: it gives the lock back by closing, and the takeover fails. ScalableTopicService
     * replaces a closed controller.
     */
    private CompletableFuture<Void> takeOver(long term) {
        return readTopicRecord()
                .thenCompose(optMd -> {
                    if (!isCurrentTerm(term)) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (optMd.isEmpty() || optMd.get().isDeleted()) {
                        log.info().log("Scalable topic deleted while taking over as its leader, closing"
                                + " the controller");
                        return close().thenCompose(__ -> CompletableFuture.failedFuture(
                                new IllegalStateException("Scalable topic is being deleted: " + topicName)));
                    }
                    // An unpublished layout can already have durably terminated parents. Complete
                    // its exact reserved plan before restoring sessions or serving the old DAG.
                    return resources.ensureScalableTopicIncarnationAsync(topicName, () -> isCurrentTerm(term))
                            .thenCompose(id -> {
                                synchronized (this) {
                                    if (isCurrentTerm(term)) {
                                        incarnationId = id;
                                    }
                                }
                                return recoverPendingLayoutTransition(term);
                            })
                            .thenCompose(__ -> refreshLayout(term, false))
                            .thenCompose(__ -> ensureActiveSegmentsExist())
                            .thenCompose(__ -> restoreSessionsFromStore(term))
                            .thenRun(() -> serveAsLeader(term));
                });
    }

    /**
     * The record of the topic, read from the store. Empty if it is missing or can't be read, like
     * the empty one that a store re-creating missing parents leaves under the lock of a deleted
     * topic.
     */
    private CompletableFuture<Optional<ScalableTopicMetadata>> readTopicRecord() {
        return resources.getScalableTopicMetadataAsync(topicName, true)
                .exceptionally(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.ContentDeserializationException) {
                        return Optional.empty();
                    }
                    throw FutureUtil.wrapToCompletionException(ex);
                });
    }

    private void serveAsLeader(long term) {
        CompletableFuture<Void> served;
        long startedNanos;
        synchronized (this) {
            if (closed || term != this.term) {
                return;
            }
            leaderState = LeaderElectionState.Leading;
            scheduleGcTask();
            scheduleAutoScaleTask();
            served = leadership;
            startedNanos = takeoverStartedNanos;
        }
        // Record the completed takeover before waiters can close or supersede the serving controller.
        metrics.recordTakeover(elapsedSeconds(startedNanos), true);
        // Not under the monitor: the requests that waited for the takeover go on from here.
        served.complete(null);
    }

    /**
     * The leader election lost the controller lock, or reported that another broker holds it:
     * stop serving as the leader at once. Besides the GC and auto split/merge ticks, the
     * consumer sessions are dropped: a deposed leader must neither push assignments nor evict
     * the consumers whose grace period runs out. The consumers connected here are made to
     * subscribe again, with whichever broker leads now, which restores their sessions from the
     * metadata store: nothing else would tell them to move.
     */
    private void stopServingAsLeader(LeaderElectionState state) {
        CompletableFuture<Void> endedTerm = null;
        synchronized (this) {
            if (closed) {
                return;
            }
            if (state != electionState) {
                electionState = state;
                term++;
                leaderState = state;
                endedTerm = leadership;
                takeOverAttempt = CompletableFuture.completedFuture(null);
                cancelGcTask();
                cancelAutoScaleTask();
                cancelLayoutRecovery();
                closeSubscriptions(true);
            }
        }
        if (endedTerm != null) {
            // The requests waiting for a takeover go on, and find that this controller doesn't serve.
            endedTerm.complete(null);
        }
        if (state == LeaderElectionState.Following) {
            // Like in electLeader(): a follower holds no lock, and closing its election keeps it
            // from taking the lock over by itself once the lock is deleted, before this controller
            // can check the topic. onControllerLockDeleted() re-elects. Not under the monitor: the
            // election's comes first.
            leaderElection.asyncClose();
        }
    }

    /**
     * Recover the auto split/merge/rebucket cooldown clocks after winning leadership. The
     * timestamps are in-memory only, but the layout itself records when each segment was
     * created — a merge's child has two parents, and a single-parent child is a split child
     * (strictly narrower hash range than its parent) or a rebucket successor (the same hash
     * range as its parent) — so the most recent creation time of each class is exactly when
     * the last operation of that kind happened. Without this, every leader failover would
     * reset the cooldowns and e.g. allow an auto merge or rollover seconds after one just
     * ran on the previous leader.
     */
    private void seedAutoScaleCooldownsFromLayout() {
        long split = Long.MIN_VALUE;
        long merge = Long.MIN_VALUE;
        long rebucket = Long.MIN_VALUE;
        for (SegmentInfo segment : currentLayout.getAllSegments().values()) {
            int parents = segment.parentIds().size();
            if (parents == 1) {
                SegmentInfo parent = currentLayout.getAllSegments().get(segment.parentIds().get(0));
                if (parent != null && parent.hashRange().equals(segment.hashRange())) {
                    rebucket = Math.max(rebucket, segment.createdAtMs());
                } else {
                    split = Math.max(split, segment.createdAtMs());
                }
            } else if (parents >= 2) {
                merge = Math.max(merge, segment.createdAtMs());
            }
        }
        // GC removes lineage edges and can make a completed operation invisible in the DAG.
        // Preserve clocks already observed by this controller rather than shortening its cooldowns.
        lastSplitAtMs = Math.max(lastSplitAtMs, split);
        lastMergeAtMs = Math.max(lastMergeAtMs, merge);
        lastRebucketAtMs = Math.max(lastRebucketAtMs, rebucket);
    }

    /**
     * Recovery path for active segments whose backing topics are missing — e.g.,
     * a {@code createScalableTopic} call that committed metadata but failed to
     * materialize all initial segments before crashing, or a force-delete of an
     * active segment.
     *
     * <p>Idempotent: {@code createSegmentAsync} on an existing segment is a
     * no-op at the broker (it just loads the existing topic).
     *
     * <p>Sealed segments are intentionally NOT healed here — if a sealed segment's
     * backing topic is gone the data is permanently gone (retention applied or
     * an explicit delete), and re-creating an empty topic would mask that. The
     * V5 checkpoint consumer skips sealed segments whose topics return
     * {@code TopicDoesNotExist}.
     */
    private CompletableFuture<Void> ensureActiveSegmentsExist() {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (SegmentInfo seg : currentLayout.getActiveSegments().values()) {
            futures.add(createSegmentTopic(seg, List.of())
                    .exceptionally(ex -> {
                        log.warn().attr("segmentId", seg.segmentId())
                                .exceptionMessage(ex)
                                .log("Failed to ensure active segment topic at controller init; "
                                        + "next attempt to use this segment will retry");
                        return null;
                    }));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /**
     * Schedule the periodic sealed-segment GC tick. Only fires on the controller leader;
     * idempotent (re-entry just no-ops). Cancelled on close / leader-loss.
     */
    private synchronized void scheduleGcTask() {
        if (closed || gcTask != null) {
            return;
        }
        gcTask = scheduler().scheduleAtFixedRate(this::runGcTickSafely,
                gcInterval.toMillis(), gcInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    private synchronized void cancelGcTask() {
        if (gcTask != null) {
            gcTask.cancel(false);
            gcTask = null;
        }
    }

    private ScheduledExecutorService scheduler() {
        return brokerService.getPulsar().getExecutor();
    }

    private void runGcTickSafely() {
        if (!isLeader() || closed) {
            return;
        }
        try {
            runGcTickAsync().exceptionally(ex -> {
                log.warn().exceptionMessage(ex).log("Scalable-topic GC tick failed");
                return null;
            });
        } catch (Throwable t) {
            // Defensive: scheduleAtFixedRate would suppress the next firing if a tick
            // throws synchronously, so log and swallow here.
            log.warn().exception(t).log("Scalable-topic GC tick threw");
        }
    }

    // --- Auto split/merge (PIP-483) ---

    /**
     * Schedule the periodic traffic-driven auto split/merge evaluation. Only fires on the
     * controller leader; idempotent. Cancelled on close / leader-loss. Consumer-count
     * changes are handled event-driven (see {@link #onConsumerCountChanged()}), not by this
     * tick.
     *
     * <p>The tick is scheduled even when auto-scaling is currently disabled: the enabled
     * flag is dynamic and re-checked on every evaluation, so flipping it on takes effect at
     * the next tick rather than waiting for a leadership cycle. A disabled tick is a cheap
     * no-op.
     */
    private synchronized void scheduleAutoScaleTask() {
        if (closed || autoScaleTask != null) {
            return;
        }
        ServiceConfiguration config = brokerConfig();
        if (config == null) {
            return;
        }
        long intervalMs = Duration.ofSeconds(
                config.getScalableTopicAutoScaleIntervalSeconds()).toMillis();
        if (intervalMs <= 0) {
            return;
        }
        autoScaleTask = scheduler().scheduleAtFixedRate(
                () -> runAutoScaleSafely("tick"), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private synchronized void cancelAutoScaleTask() {
        if (autoScaleTask != null) {
            autoScaleTask.cancel(false);
            autoScaleTask = null;
        }
    }

    /**
     * Event-driven trigger: a stream/checkpoint consumer registered or unregistered, which
     * may change the per-subscription consumer count. Evaluates the consumer-count split rule
     * within seconds rather than waiting for the periodic tick.
     */
    private void onConsumerCountChanged() {
        runAutoScaleSafely("consumer-change");
    }

    private void runAutoScaleSafely(String trigger) {
        runAutoScaleSafely(trigger, autoScaleEvaluation);
    }

    private void runAutoScaleSafely(String trigger, AutoScaleEvaluationState evaluation) {
        if (evaluation != autoScaleEvaluation || !isLeader() || closed) {
            return;
        }
        try {
            evaluateAndAct(trigger, evaluation).exceptionally(ex -> {
                log.warn().attr("trigger", trigger).exceptionMessage(ex)
                        .log("Auto split/merge evaluation failed");
                return null;
            });
        } catch (Throwable t) {
            log.warn().attr("trigger", trigger).exception(t)
                    .log("Auto split/merge evaluation threw");
        }
    }

    /**
     * Collect the current inputs, run the pure {@link AutoScalePolicyEvaluator}, and dispatch
     * the resulting action. The current term's evaluation gate is held from before the decision
     * through the end of the dispatched split/merge.
     */
    private CompletableFuture<Void> evaluateAndAct(String trigger) {
        return evaluateAndAct(trigger, autoScaleEvaluation);
    }

    private CompletableFuture<Void> evaluateAndAct(String trigger, AutoScaleEvaluationState evaluation) {
        ServiceConfiguration brokerConfig = brokerConfig();
        if (brokerConfig == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (evaluation != autoScaleEvaluation) {
            return CompletableFuture.completedFuture(null);
        }
        if (!evaluation.inFlight().compareAndSet(false, true)) {
            // Another evaluation or auto operation is already running. Don't drop the
            // trigger: mark it pending so the in-flight run re-evaluates on completion —
            // e.g. a consumer registering mid-evaluation would otherwise not be considered
            // until the next periodic tick.
            evaluation.reEvaluate().set(true);
            return CompletableFuture.completedFuture(null);
        }
        try {
            return resolveAutoScaleConfig(brokerConfig)
                    .thenCompose(resolved -> {
                        AutoScaleConfig config = resolved.config();
                        synchronized (this) {
                            if (evaluation != autoScaleEvaluation || !isLeader() || closed) {
                                return CompletableFuture.<Void>completedFuture(null);
                            }
                            autoScaleBlockedReason = resolved.blockedReason();
                        }
                        // Policy resolution is shared with stats; only evaluations count blocked decisions.
                        if ("invalid_policy".equals(resolved.blockedReason()) && isLeader()) {
                            metrics.recordBlocked("invalid_policy");
                        }
                        if (!config.enabled()) {
                            return CompletableFuture.<Void>completedFuture(null);
                        }
                        Set<String> bucketSharing = bucketSharingSubscriptions();
                        return collectConsumerCounts()
                                .thenCombine(collectLoadSamples(), (consumers, load) -> {
                                    SegmentLayout layout = currentLayout;
                                    AutoScaleDecision decision = AutoScalePolicyEvaluator.decide(layout, load,
                                            consumers, bucketSharing, config, clock.millis(),
                                            lastSplitAtMs, lastMergeAtMs, lastRebucketAtMs);
                                    synchronized (this) {
                                        if (evaluation != autoScaleEvaluation || !isLeader() || closed) {
                                            return AutoScaleDecision.NONE;
                                        }
                                        autoScaleBlockedReason = AutoScalePolicyEvaluator.blockedReasonForStats(
                                                layout, decision, consumers, bucketSharing, config);
                                        return decision;
                                    }
                                })
                                .thenCompose(decision -> dispatch(decision, config, trigger, evaluation));
                    })
                    .whenComplete((__, ex) -> {
                        evaluation.inFlight().set(false);
                        if (evaluation.reEvaluate().getAndSet(false) && evaluation == autoScaleEvaluation) {
                            // Re-run off the completion thread for the trigger(s) coalesced
                            // while this evaluation was in flight.
                            scheduler().execute(() -> runAutoScaleSafely("coalesced", evaluation));
                        }
                    });
        } catch (Throwable t) {
            // A synchronous throw between the CAS and the future chain would otherwise leave
            // the in-flight flag set forever, silently disabling auto-scaling on this topic.
            evaluation.inFlight().set(false);
            throw t;
        }
    }

    /**
     * Resolve the effective auto split/merge policy for this topic: broker defaults overlaid
     * with the namespace-level override ({@code Policies.scalableTopicAutoScalePolicy}) and
     * then the per-topic override ({@code ScalableTopicMetadata.autoScalePolicy}). Both reads
     * are metadata-cache-backed, so this is cheap per evaluation and override changes take
     * effect on the next tick without controller restarts.
     *
     * <p>Set-time validation is best-effort only (the namespace override can change after a
     * topic override was validated against it, and broker defaults can change across
     * restarts), so the stored combination can be invalid here. In that case auto split/merge
     * is treated as <b>disabled</b> for the topic — predictable, and loudly logged on every
     * evaluation until an operator fixes the overrides — rather than failing the evaluation
     * chain.
     */
    private CompletableFuture<ResolvedAutoScalePolicy> resolveAutoScaleConfig(
            ServiceConfiguration brokerConfig) {
        CompletableFuture<AutoScalePolicyOverride> namespaceOverride =
                brokerService.getPulsar().getPulsarResources().getNamespaceResources()
                        .getPoliciesAsync(topicName.getNamespaceObject())
                        .thenApply(opt -> opt.map(p -> p.scalableTopicAutoScalePolicy)
                                .orElse(null));
        CompletableFuture<AutoScalePolicyOverride> topicOverride =
                resources.getScalableTopicMetadataAsync(topicName)
                        .thenApply(opt -> opt.map(ScalableTopicMetadata::getAutoScalePolicy)
                                .orElse(null));
        return namespaceOverride.thenCombine(topicOverride, (ns, topic) -> {
            AutoScaleConfig effective = AutoScaleConfig.resolveUnvalidated(brokerConfig, ns, topic);
            try {
                return new ResolvedAutoScalePolicy(effective.validated(), effective.toPolicyOverride(), null);
            } catch (IllegalArgumentException e) {
                log.warn().attr("reason", e.getMessage())
                        .log("Resolved auto split/merge policy is invalid; treating auto "
                                + "split/merge as disabled for this topic until the namespace "
                                + "or topic override is fixed");
                // Built from the UNVALIDATED broker defaults: if the broker config itself is
                // the invalid part, re-validating here would just rethrow on every tick
                // instead of the documented "treated as disabled". Only `enabled` is ever
                // consulted on this object.
                return new ResolvedAutoScalePolicy(AutoScaleConfig.disabledFallback(brokerConfig),
                        effective.toPolicyOverride(), "invalid_policy");
            }
        });
    }

    private CompletableFuture<Void> dispatch(AutoScaleDecision decision, AutoScaleConfig config,
                                             String trigger, AutoScaleEvaluationState evaluation) {
        if (evaluation != autoScaleEvaluation || !isLeader() || closed) {
            return CompletableFuture.completedFuture(null);
        }
        if (decision instanceof AutoScaleDecision.Blocked blocked) {
            metrics.recordBlocked(blocked.reason());
        }
        if (decision instanceof AutoScaleDecision.Split split) {
            log.info().attr("segmentId", split.segmentId()).attr("reason", split.reason())
                    .attr("trigger", trigger).log("Auto split");
            LayoutOperation operation = new LayoutOperation("split", "auto", List.of(split.segmentId()), evaluation);
            return operation.track(() -> splitSegment(split.segmentId(), operation))
                    .thenApply(__ -> {
                        synchronized (this) {
                            if (evaluation == autoScaleEvaluation) {
                                scheduleFollowUpEvaluation(config);
                            }
                        }
                        return null;
                    });
        }
        if (decision instanceof AutoScaleDecision.Rebucket rebucket) {
            log.info().attr("segmentIds", rebucket.segmentIds())
                    .attr("bucketCount", rebucket.newBucketCount()).attr("reason", rebucket.reason())
                    .attr("trigger", trigger).log("Auto rebucket");
            // Roll the whole batch sequentially (each rollover is its own seal → successor →
            // CAS → notify). A mid-batch failure aborts the rest; the follow-up evaluation —
            // scheduled from whenComplete so it survives that failure — retries the remainder
            // once the rebucket cooldown expires.
            CompletableFuture<Void> chain = CompletableFuture.completedFuture(null);
            for (long segmentId : rebucket.segmentIds()) {
                chain = chain.thenCompose(__ -> {
                    if (evaluation != autoScaleEvaluation || !isLeader() || closed) {
                        return CompletableFuture.completedFuture(currentLayout);
                    }
                    LayoutOperation operation = new LayoutOperation("rebucket", "auto", List.of(segmentId), evaluation);
                    return operation.track(() -> rebucketSegment(segmentId, rebucket.newBucketCount(), operation));
                }).thenApply(__ -> null);
            }
            return chain.whenComplete((__, ___) -> {
                // Like post-split: a consumer burst may need another rollover once the
                // cooldown expires (e.g. when the target was clamped by the per-segment
                // bucket ceiling); the chain stops at the first NoAction. Delayed by the
                // REBUCKET cooldown — the two cooldowns are configured independently.
                synchronized (this) {
                    if (evaluation == autoScaleEvaluation) {
                        scheduleFollowUpEvaluation(config.rebucketCooldown().toMillis() + 1, "post-rebucket");
                    }
                }
            });
        }
        if (decision instanceof AutoScaleDecision.Merge merge) {
            log.info().attr("segmentId1", merge.segmentId1()).attr("segmentId2", merge.segmentId2())
                    .attr("reason", merge.reason()).attr("trigger", trigger).log("Auto merge");
            LayoutOperation operation = new LayoutOperation("merge", "auto",
                    List.of(merge.segmentId1(), merge.segmentId2()), evaluation);
            return operation.track(() -> mergeSegments(merge.segmentId1(), merge.segmentId2(), operation))
                    .thenApply(__ -> null);
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * After a successful auto split, schedule one follow-up evaluation right after the split
     * cooldown expires. A burst of consumers joining at once needs one split per cooldown to
     * converge (e.g. 1 segment → N); without this it converges one split per periodic tick
     * instead, which is slower whenever the cooldown is shorter than the tick. The chain
     * stops naturally at the first evaluation that decides {@code NoAction}.
     */
    private void scheduleFollowUpEvaluation(AutoScaleConfig config) {
        scheduleFollowUpEvaluation(config.splitCooldown().toMillis() + 1, "post-split");
    }

    private void scheduleFollowUpEvaluation(long delayMs, String trigger) {
        if (closed || !isLeader()) {
            return;
        }
        AutoScaleEvaluationState evaluation = autoScaleEvaluation;
        scheduler().schedule(() -> runAutoScaleSafely(trigger, evaluation), delayMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Per-subscription consumer counts for the controller-managed (STREAM/CHECKPOINT)
     * subscriptions. QUEUE subscriptions bypass the controller and have no coordinator here,
     * so they are naturally excluded — exactly the set the consumer-count split rule wants.
     */
    private CompletableFuture<Map<String, Integer>> collectConsumerCounts() {
        Map<String, Integer> counts = new LinkedHashMap<>();
        subscriptions.forEach((name, coordinator) ->
                counts.put(name, coordinator.getConsumers().size()));
        return CompletableFuture.completedFuture(counts);
    }

    /**
     * The controller-managed subscriptions whose consumers can share a segment by entry-bucket
     * (see {@link SubscriptionCoordinator#canShareSegmentsByEntryBucket}). Only these count toward
     * a rebucket rollover; a checkpoint group, or a subscription restored on failover whose
     * consumer type is not known yet, counts toward a split only.
     */
    private Set<String> bucketSharingSubscriptions() {
        Set<String> names = new HashSet<>();
        subscriptions.forEach((name, coordinator) -> {
            if (coordinator.canShareSegmentsByEntryBucket()) {
                names.add(name);
            }
        });
        return names;
    }

    /** Read the load record (value + Stat modified time) for every active segment. */
    private CompletableFuture<Map<Long, SegmentLoadSample>> collectLoadSamples() {
        Map<Long, SegmentLoadSample> samples = new ConcurrentHashMap<>();
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (Long segmentId : currentLayout.getActiveSegments().keySet()) {
            futures.add(resources.getSegmentLoadAsync(topicName, segmentId)
                    .thenAccept(opt -> opt.ifPresent(result -> samples.put(segmentId,
                            new SegmentLoadSample(result.getValue(),
                                    result.getStat().getModificationTimestamp())))));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .thenApply(__ -> samples);
    }

    private ServiceConfiguration brokerConfig() {
        return brokerService.getPulsar().getConfig();
    }

    /**
     * Run one auto split/merge evaluation synchronously-awaitable, for tests. Production code
     * triggers evaluation via the periodic tick and consumer-change events.
     */
    @VisibleForTesting
    CompletableFuture<Void> evaluateAutoScaleForTest() {
        return evaluateAndAct("test");
    }

    /**
     * Whether an auto split/merge evaluation is running or a coalesced re-run is pending, for
     * tests. {@link #evaluateAutoScaleForTest()} is folded into a running evaluation, so tests
     * that trigger an event-driven evaluation (e.g. {@link #registerConsumer}) must wait for
     * this to clear before evaluating.
     */
    @VisibleForTesting
    boolean isAutoScaleEvaluationInFlight() {
        AutoScaleEvaluationState evaluation = autoScaleEvaluation;
        return evaluation.inFlight().get() || evaluation.reEvaluate().get();
    }

    /**
     * Load persisted subscriptions and consumer registrations from the metadata store and
     * install them into per-subscription {@link SubscriptionCoordinator} instances. Called
     * on successful leader election so the newly-elected leader can resume servicing
     * consumers that were registered under a previous leader.
     */
    private CompletableFuture<Void> restoreSessionsFromStore(long term) {
        return resources.listSubscriptionsAsync(topicName)
                .thenCompose(subNames -> {
                    if (subNames.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    CompletableFuture<?>[] futures = subNames.stream()
                            .map(subscription -> restoreSubscription(subscription, term))
                            .toArray(CompletableFuture[]::new);
                    return CompletableFuture.allOf(futures);
                });
    }

    private CompletableFuture<Void> restoreSubscription(String subscription, long term) {
        return resources.listConsumersAsync(topicName, subscription)
                .thenAccept(consumerNames -> {
                    synchronized (this) {
                        if (closed || term != this.term) {
                            // Stopped serving meanwhile: the sessions are the next leader's.
                            return;
                        }
                        SubscriptionCoordinator coordinator = subscriptions.computeIfAbsent(
                                subscription, this::createCoordinator);
                        coordinator.restoreConsumers(consumerNames);
                    }
                    log.info().attr("subscription", subscription)
                            .attr("consumerCount", consumerNames.size())
                            .log("Restored subscription");
                });
    }

    /**
     * Restore-path entry: consumer type isn't persisted in metadata yet, so we don't
     * know whether the original subscription was STREAM (needs parent-drain ordering)
     * or CHECKPOINT / QUEUE (mustn't have it — CHECKPOINT never drains parents because
     * it doesn't create per-segment cursors). Default to <em>no enforcement</em>; on the
     * first register-after-restore the controller calls
     * {@link SubscriptionCoordinator#installDrainChecker} if the type is STREAM.
     */
    private SubscriptionCoordinator createCoordinator(String subscription) {
        return createCoordinator(subscription, null);
    }

    private SubscriptionCoordinator createCoordinator(String subscription,
            ScalableConsumerType consumerType) {
        SubscriptionCoordinator coordinator = newCoordinator(subscription, consumerType);
        coordinator.setRebalanceListener(rebalanceListener);
        coordinator.setEvictionScheduler(evict -> serializeSessionChange(() ->
                evict.get().thenCompose(__ -> retireEmptyCoordinator(subscription, coordinator)))
                .exceptionally(ex -> {
                    log.warn().attr("subscription", subscription).exceptionMessage(ex)
                            .log("Failed to expire a consumer session");
                    return null;
                }));
        return coordinator;
    }

    /** Set before initialization, so restored and newly registered coordinators share the broker counter. */
    void setRebalanceListener(Consumer<SubscriptionCoordinator.RebalanceReason> listener) {
        rebalanceListener = listener;
    }

    SubscriptionCoordinator.ConsumerStats consumerStats() {
        if (closed || !isLeader()) {
            return SubscriptionCoordinator.ConsumerStats.EMPTY;
        }
        SubscriptionCoordinator.ConsumerStats stats = SubscriptionCoordinator.ConsumerStats.EMPTY;
        for (SubscriptionCoordinator coordinator : subscriptions.values()) {
            stats = stats.plus(coordinator.consumerStats());
        }
        // Leadership may have ended while the lock-free snapshots were being read.
        return closed || !isLeader() ? SubscriptionCoordinator.ConsumerStats.EMPTY : stats;
    }

    private SubscriptionCoordinator newCoordinator(String subscription,
            ScalableConsumerType consumerType) {
        // Parent-drain ordering matters only for STREAM consumers (Exclusive per-segment
        // subscription with broker-tracked cursors → preserving per-key order across a
        // split requires waiting for the parent to drain before handing out children).
        // CHECKPOINT consumers track position client-side via Checkpoints and don't even
        // create per-segment cursors — their parent never reports as drained, so the
        // ordering machinery would block their children indefinitely. QUEUE consumers
        // are shared and accept out-of-order delivery by design. Null type (restore
        // path) starts without a checker; it's installed lazily on first STREAM
        // register.
        SegmentDrainChecker checker =
                consumerType == ScalableConsumerType.STREAM ? this::isSegmentDrained : null;

        // Defensive: PulsarService.getConfig() is null in some unit-test mocks. Fall
        // back to the SubscriptionCoordinator's default grace period in that case.
        var config = brokerService.getPulsar().getConfig();
        if (config == null) {
            return new SubscriptionCoordinator(
                    subscription,
                    topicName,
                    currentLayout,
                    resources,
                    brokerService.getPulsar().getExecutor());
        }
        Duration gracePeriod = Duration.ofSeconds(
                config.getScalableTopicConsumerSessionGracePeriodSeconds());
        var drainInterval = config.resolveScalableTopicDrainPollIntervalSeconds();
        return new SubscriptionCoordinator(
                subscription,
                topicName,
                currentLayout,
                resources,
                brokerService.getPulsar().getExecutor(),
                gracePeriod,
                checker,
                Duration.ofSeconds(drainInterval.lowerEndpoint()),
                Duration.ofSeconds(drainInterval.upperEndpoint()));
    }

    /**
     * Drain check used by every {@link SubscriptionCoordinator} on this topic. Asks the
     * segment topic's owning broker for the per-subscription backlog via the
     * {@code /segments/.../subscription/.../backlog} admin endpoint, which redirects to
     * the topic owner — works whether the controller and the segment colocate or not.
     *
     * <p>Returns {@code false} if the segment topic or subscription is not yet loaded
     * (the admin endpoint replies 404). The next poll will succeed once the consumer's
     * subscribe lands the topic on its owning broker.
     *
     * <p>A legacy segment is checked on the {@code persistent://} topic it wraps, which the
     * segment endpoints can't address. If that topic no longer exists (deleted out of band,
     * e.g. by the inactive-topic GC), nothing is left to read on it: it counts as drained.
     */
    private CompletableFuture<Boolean> isSegmentDrained(SegmentInfo segment, String subscription) {
        if (segment.isLegacy()) {
            return legacySubscriptionBacklogs(segment).thenApply(backlogs -> backlogs
                    .map(bySubscription -> {
                        Long backlog = bySubscription.get(subscription);
                        // No cursor: the subscription hasn't attached to the legacy topic yet.
                        return backlog != null && backlog <= 0;
                    })
                    .orElse(true));
        }
        String segmentTopicName = toSegmentPersistentName(segment);
        try {
            return brokerService.getPulsar().getAdminClient()
                    .scalableTopics()
                    .getSegmentSubscriptionBacklogAsync(segmentTopicName, subscription)
                    .thenApply(backlog -> backlog != null && backlog <= 0)
                    .exceptionally(ex -> {
                        Throwable cause =
                                org.apache.pulsar.common.util.FutureUtil.unwrapCompletionException(ex);
                        if (cause instanceof org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException) {
                            // Topic or subscription not loaded yet — try again on the
                            // next poll. The consumer's subscribe will materialize it.
                            return false;
                        }
                        throw org.apache.pulsar.common.util.FutureUtil.wrapToCompletionException(cause);
                    });
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * The backlog of every durable subscription, other than the compaction cursor, of the
     * {@code persistent://} topic a legacy segment wraps, read through the regular topic stats
     * endpoint. Empty if that topic no longer exists.
     */
    private CompletableFuture<Optional<Map<String, Long>>> legacySubscriptionBacklogs(SegmentInfo segment) {
        final PulsarAdmin admin;
        try {
            admin = brokerService.getPulsar().getAdminClient();
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
        return admin.topics().getStatsAsync(segment.legacyTopicName())
                .thenApply(stats -> {
                    Map<String, Long> backlogs = new HashMap<>();
                    stats.getSubscriptions().forEach((name, sub) -> {
                        if (sub.isDurable() && !Compactor.COMPACTION_SUBSCRIPTION.equals(name)) {
                            backlogs.put(name, sub.getMsgBacklog());
                        }
                    });
                    return Optional.of(backlogs);
                })
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof PulsarAdminException.NotFoundException) {
                        return Optional.empty();
                    }
                    throw FutureUtil.wrapToCompletionException(cause);
                });
    }

    /**
     * The durable subscriptions of the topic backing a segment: the cursors in its managed-ledger metadata, other
     * than the compaction, deduplication and replicator cursors. They include the subscriptions that the scalable
     * topic doesn't know, such as a QUEUE consumer's, which subscribes to each segment's topic directly, and those
     * whose cursor the topic hasn't loaded, as with {@code lazyCursorRecovery}. Empty if the segment's managed ledger
     * doesn't exist.
     *
     * <p>Only the cursor names are read, from the metadata store rather than its local cache, so the list has every
     * cursor created before the call, also on another broker, and a cursor deleted meanwhile can't fail the read.
     */
    private CompletableFuture<Optional<Set<String>>> segmentDurableSubscriptions(SegmentInfo segment) {
        TopicName backingTopic = TopicName.get(SegmentTopicName.backingTopicName(topicName, segment));
        PulsarService pulsar = brokerService.getPulsar();
        return pulsar.getPulsarResources().getTopicResources().getManagedLedgerCursorsFromStoreAsync(backingTopic)
                .thenApply(cursors -> cursors.map(names -> {
                    ServiceConfiguration config = pulsar.getConfig();
                    Set<String> subscriptions = new HashSet<>();
                    for (String cursor : names) {
                        // The cursors that aren't subscriptions, as in PersistentTopic.
                        if (cursor.equals(PersistentTopic.DEDUPLICATION_CURSOR_NAME)
                                || (config != null
                                    && AbstractReplicator.isReplicatorCursor(config.getReplicatorPrefix(), cursor))) {
                            continue;
                        }
                        String subscription = Codec.decode(cursor);
                        if (!Compactor.COMPACTION_SUBSCRIPTION.equals(subscription)) {
                            subscriptions.add(subscription);
                        }
                    }
                    return subscriptions;
                }));
    }

    private CompletableFuture<Void> electLeader() {
        // Store the brokerId as the leader-election value — not the raw pulsar:// URL.
        // Callers that need a service URL (DagWatchSession for clients, the REST layer for
        // HTTP redirection) look up the broker's advertised addresses via
        // NamespaceService.createLookupResult(brokerId, ...), matching the pattern used by
        // the cluster-leader redirection in NamespacesBase.
        String brokerId = brokerService.getPulsar().getBrokerId();
        // Registered before electing, so that no deletion is missed once the election settles.
        resources.registerPathListener(controllerLockListener);
        resources.registerPathListener(topicRecordListener);
        if (closed) {
            // close() may have deregistered them before they were registered.
            resources.deregisterPathListener(controllerLockListener);
            resources.deregisterPathListener(topicRecordListener);
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Controller closed for scalable topic: " + topicName));
        }
        return leaderElection.elect(brokerId)
                .thenAccept(state -> {
                    if (state == LeaderElectionState.Following || closed) {
                        // A follower holds no lock. Closing its election keeps the election from
                        // taking the lock over by itself once the lock is deleted, before this
                        // controller can check the topic: onControllerLockDeleted() re-elects.
                        // Closed while electing, this controller closes what elect() reopened.
                        leaderElection.asyncClose();
                    }
                    log.info().attr("state", state)
                            .log("Leader election for scalable topic");
                });
    }

    public boolean isLeader() {
        return leaderState == LeaderElectionState.Leading;
    }

    /**
     * Get the current leader's brokerId (as stored in leader election). Callers resolve
     * it to a service URL via
     * {@link org.apache.pulsar.broker.namespace.NamespaceService#createLookupResult(String,
     * boolean, String)}.
     */
    public CompletableFuture<Optional<String>> getLeaderBrokerId() {
        return leaderElection.getLeaderValue();
    }

    // --- Layout operations (only valid on leader) ---

    public CompletableFuture<SegmentLayout> getLayout() {
        return CompletableFuture.completedFuture(currentLayout);
    }

    /**
     * Split an active segment at its midpoint.
     *
     * <p>Critical ordering: child segment topics and their subscription cursors are created
     * BEFORE the metadata update. This ensures that when producers discover the new segments
     * (via DAG watch) and start writing, all subscription cursors already exist. Without this,
     * messages published before a consumer subscribes would be missed.
     */
    public CompletableFuture<SegmentLayout> splitSegment(long segmentId) {
        return splitSegment(segmentId, "manual");
    }

    private CompletableFuture<SegmentLayout> splitSegment(long segmentId, String trigger) {
        LayoutOperation operation = new LayoutOperation("split", trigger, List.of(segmentId));
        return operation.track(() -> splitSegment(segmentId, operation));
    }

    private CompletableFuture<SegmentLayout> splitSegment(long segmentId, LayoutOperation operation) {
        return runLayoutTransition(operation, (layout, nowMs) -> layout.splitSegment(segmentId, nowMs));
    }

    /**
     * Rebucket an active segment (PIP-486 rollover): seal it and roll over to a single
     * <b>same-range</b> successor with {@code newBucketCount} entry-buckets. A segment's
     * bucketing is immutable for its life, so changing it rides the ordinary seal →
     * successor flow — producers redirect through the standard segment-gone retry and
     * per-key order is preserved by the existing machinery.
     *
     * <p>Same ordering invariant as split: the successor topic and subscription cursors are
     * created before the parent is terminated, and the metadata CAS lands last.
     */
    public CompletableFuture<SegmentLayout> rebucketSegment(long segmentId, int newBucketCount) {
        return rebucketSegment(segmentId, newBucketCount, "manual");
    }

    private CompletableFuture<SegmentLayout> rebucketSegment(long segmentId, int newBucketCount, String trigger) {
        LayoutOperation operation = new LayoutOperation("rebucket", trigger, List.of(segmentId));
        return operation.track(() -> rebucketSegment(segmentId, newBucketCount, operation));
    }

    private CompletableFuture<SegmentLayout> rebucketSegment(long segmentId, int newBucketCount,
                                                           LayoutOperation operation) {
        return runLayoutTransition(operation, (layout, nowMs) -> {
            int maxBuckets = maxEntryBucketsPerSegment();
            if (newBucketCount < 1 || newBucketCount > maxBuckets) {
                throw new IllegalArgumentException(
                        "bucketCount must be in [1, " + maxBuckets + "]: " + newBucketCount);
            }
            return layout.rebucketSegment(segmentId, EntryBucketSplits.equalWidth(newBucketCount), nowMs);
        });
    }

    private int maxEntryBucketsPerSegment() {
        // Defensive: PulsarService.getConfig() is null in some unit-test mocks.
        var config = brokerService.getPulsar().getConfig();
        return config != null ? config.getScalableTopicEntryBucketMaxPerSegment() : 1024;
    }

    /**
     * Merge two adjacent active segments.
     *
     * <p>Same ordering invariant as split: merged segment topic and subscription cursors
     * are created before the metadata update.
     */
    public CompletableFuture<SegmentLayout> mergeSegments(long segmentId1, long segmentId2) {
        return mergeSegments(segmentId1, segmentId2, "manual");
    }

    private CompletableFuture<SegmentLayout> mergeSegments(long segmentId1, long segmentId2, String trigger) {
        LayoutOperation operation = new LayoutOperation("merge", trigger, List.of(segmentId1, segmentId2));
        return operation.track(() -> mergeSegments(segmentId1, segmentId2, operation));
    }

    private CompletableFuture<SegmentLayout> mergeSegments(long segmentId1, long segmentId2,
                                                          LayoutOperation operation) {
        return runLayoutTransition(operation, (layout, nowMs) ->
                layout.mergeSegments(segmentId1, segmentId2, nowMs, maxEntryBucketsPerSegment()));
    }

    /**
     * Reserve the complete plan before the first physical side effect. In particular, CAS retries
     * must never derive a different set of successor IDs after those topics have been created.
     */
    private CompletableFuture<SegmentLayout> runLayoutTransition(LayoutOperation operation,
                                BiFunction<SegmentLayout, Long, SegmentLayout> planner) {
        return layoutMutations.sequential(() -> {
            checkLeader();
            if (!operation.startedAsLeader) {
                throw new IllegalStateException("Scalable topic layout operation belongs to an old term: " + topicName);
            }
            long operationTerm;
            synchronized (this) {
                operationTerm = operation.operationTerm;
                if (!isCurrentTerm(operationTerm)) {
                    throw new IllegalStateException("Lost scalable topic leadership: " + topicName);
                }
            }
            return recoverPendingLayoutTransition(operationTerm)
                    .thenCompose(__ -> readTopicRecord())
                    .thenCompose(optMd -> {
                        ScalableTopicMetadata md = optMd.orElseThrow();
                        if (!isCurrentTerm(operationTerm) || md.isDeleted()) {
                            throw new IllegalStateException("Lost scalable topic leadership: " + topicName);
                        }
                        long nowMs = clock.millis();
                        SegmentLayout base = SegmentLayout.fromMetadata(md);
                        SegmentLayout planned = planner.apply(base, nowMs);
                        Map<Long, SegmentInfo> sources = new LinkedHashMap<>();
                        operation.segmentIds.forEach(id -> sources.put(id, base.getAllSegments().get(id)));
                        Map<Long, SegmentInfo> replacements = new LinkedHashMap<>();
                        planned.getAllSegments().forEach((id, segment) -> {
                            if (!segment.equals(base.getAllSegments().get(id))) {
                                replacements.put(id, segment);
                            }
                        });
                        PendingLayoutTransition pending = new PendingLayoutTransition(UUID.randomUUID().toString(),
                                md.getIncarnationId(), operation.operation, operation.trigger,
                                base.getEpoch(), base.getNextSegmentId(),
                                nowMs, sources, replacements, planned.getNextSegmentId(), false);
                        return resources.reserveLayoutTransitionAsync(topicName, pending,
                                        () -> isCurrentTerm(operationTerm))
                                .thenCompose(__ -> replayLayoutTransition(pending, operationTerm, operation))
                                // Failed before sealing a source: give the plan up, so that the published
                                // layout keeps serving, and report the failure.
                                .exceptionallyCompose(ex -> cancelUnsealedLayoutTransition(pending, operationTerm, ex)
                                        .thenCompose(__ -> CompletableFuture.<Void>failedFuture(
                                                FutureUtil.unwrapCompletionException(ex))))
                                .thenCompose(__ -> refreshCommittedLayout(operationTerm, planned));
                    })
                    .whenComplete((__, ex) -> {
                        if (ex != null) {
                            scheduleLayoutRecovery(operationTerm);
                        }
                    });
        });
    }

    /**
     * Settle the plan a previous attempt or leader left pending, then make sure the installed layout is
     * the published one: a lane entry acting on the layout must never start from an older DAG, e.g.
     * after a commit whose readback failed.
     */
    private CompletableFuture<Void> recoverPendingLayoutTransition(long operationTerm) {
        return readTopicRecord().thenCompose(optMd -> {
            ScalableTopicMetadata md = optMd.orElseThrow();
            if (!isCurrentTerm(operationTerm) || md.isDeleted()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Lost scalable topic leadership: " + topicName));
            }
            PendingLayoutTransition pending = md.getPendingLayoutTransition();
            if (pending == null) {
                return installLayoutIfChanged(operationTerm, md);
            }
            log.debug().attr("transition", pending.id()).attr("operation", pending.operation())
                    .attr("sealing", pending.sealing()).log("Recovering a pending layout transition");
            return replayLayoutTransition(pending, operationTerm, null)
                    // A plan that cannot complete before sealing must not block takeover or subscription
                    // changes: once it is cancelled, the published layout is still the one to serve.
                    .exceptionallyCompose(ex -> cancelUnsealedLayoutTransition(pending, operationTerm, ex)
                            .thenCompose(cancelled -> cancelled ? CompletableFuture.<Void>completedFuture(null)
                                    : CompletableFuture.<Void>failedFuture(FutureUtil.unwrapCompletionException(ex))))
                    .thenCompose(__ -> readTopicRecord())
                    .thenCompose(latest -> installLayoutIfChanged(operationTerm, latest.orElseThrow()));
        });
    }

    /**
     * Cancel {@code pending} if none of its sources can have been sealed yet, and delete the successor
     * topics it may have created. Completes with whether it was cancelled: a plan that started sealing,
     * or that is no longer current, is left to be completed.
     */
    private CompletableFuture<Boolean> cancelUnsealedLayoutTransition(PendingLayoutTransition pending,
                                                                      long operationTerm, Throwable failure) {
        if (pending.sealing()) {
            return CompletableFuture.completedFuture(false);
        }
        return resources.cancelLayoutTransitionAsync(topicName, pending, () -> isCurrentTerm(operationTerm))
                .thenApply(__ -> {
                    log.warn().attr("transition", pending.id()).attr("operation", pending.operation())
                            .attr("trigger", pending.trigger()).exceptionMessage(failure)
                            .log("Cancelled a layout transition that failed before sealing a segment");
                    deleteCancelledSuccessors(pending);
                    return true;
                })
                .exceptionally(ex -> {
                    log.debug().attr("transition", pending.id()).exceptionMessage(ex)
                            .log("Kept the layout transition: it started sealing or is no longer current");
                    return false;
                });
    }

    /**
     * Best effort: the successor IDs of a cancelled plan are never published nor reused. Each successor is
     * deleted only while the topic record is still the one the plan was made for: once the topic is deleted
     * and created again, a segment of the new topic can have the same name.
     */
    private void deleteCancelledSuccessors(PendingLayoutTransition pending) {
        PulsarAdmin admin;
        try {
            admin = brokerService.getPulsar().getAdminClient();
        } catch (PulsarServerException e) {
            log.warn().attr("transition", pending.id()).exceptionMessage(e)
                    .log("Failed to delete the successors of a cancelled layout transition");
            return;
        }
        for (SegmentInfo successor : pending.replacements().values()) {
            if (pending.sources().containsKey(successor.segmentId())) {
                continue;
            }
            String segmentTopicName = toSegmentPersistentName(successor);
            readTopicRecord()
                    .thenCompose(optMd -> {
                        if (optMd.isEmpty() || optMd.get().isDeleted()
                                || !pending.incarnationId().equals(optMd.get().getIncarnationId())) {
                            log.debug().attr("segment", segmentTopicName).log("Kept a successor of a cancelled"
                                    + " layout transition: the topic was deleted or created again");
                            return CompletableFuture.completedFuture(null);
                        }
                        return admin.scalableTopics().deleteSegmentAsync(segmentTopicName, true);
                    })
                    .exceptionally(ex -> {
                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                        if (!(cause instanceof PulsarAdminException.NotFoundException)) {
                            log.warn().attr("segment", segmentTopicName).exceptionMessage(cause)
                                    .log("Failed to delete a successor of a cancelled layout transition");
                        }
                        return null;
                    });
        }
    }

    /**
     * Idempotent on every broker: create cursors, mark the plan as sealing, durably seal every source,
     * then publish once.
     */
    private CompletableFuture<Void> replayLayoutTransition(PendingLayoutTransition pending, long operationTerm,
                                                           LayoutOperation operation) {
        return validatePendingLayoutTransition(pending, operationTerm)
                .thenCompose(__ -> successorSubscriptions(pending))
                .thenCompose(subscriptions -> {
                    CompletableFuture<Void> created = CompletableFuture.completedFuture(null);
                    for (SegmentInfo successor : pending.replacements().values()) {
                        if (!pending.sources().containsKey(successor.segmentId())) {
                            created = created.thenCompose(__ -> validatePendingLayoutTransition(pending, operationTerm))
                                    .thenCompose(__ -> createSuccessorTopic(successor, subscriptions, pending,
                                            operationTerm));
                        }
                    }
                    return created;
                })
                // The irreversible step starts here: from now on the plan can no longer be cancelled.
                .thenCompose(__ -> pending.sealing() ? CompletableFuture.completedFuture(pending)
                        : resources.markLayoutTransitionSealingAsync(topicName, pending,
                                () -> isCurrentTerm(operationTerm)))
                .thenCompose(sealing -> {
                    CompletableFuture<Void> sealed = CompletableFuture.completedFuture(null);
                    for (SegmentInfo source : sealing.sources().values()) {
                        sealed = sealed.thenCompose(___ -> validatePendingLayoutTransition(sealing, operationTerm))
                                .thenCompose(___ -> sealSource(source))
                                .thenRun(() -> {
                                    if (operation != null) {
                                        operation.sealed();
                                    }
                                });
                    }
                    // Every source is terminated by now: from here on, none of them accepts a message.
                    return sealed.thenCompose(___ -> resources.commitLayoutTransitionAsync(topicName, sealing,
                            clock.millis(), () -> isCurrentTerm(operationTerm)));
                })
                .thenRun(() -> {
                    if (operation != null) {
                        operation.committed();
                    }
                });
    }

    /**
     * A checkpoint group uses non-durable readers. If a transition wins the race with its last
     * session's expiry, its directory must not seed a durable cursor on the successors. Keep explicit
     * subscriptions here. Durable cursors on the sources are collected independently below.
     */
    private CompletableFuture<List<String>> subscriptionsWithCursors(List<String> names) {
        Map<String, CompletableFuture<Boolean>> records = new HashMap<>();
        for (String name : names) {
            SubscriptionCoordinator coordinator = subscriptions.get(name);
            if (coordinator != null && coordinator.isCheckpointGroup()) {
                records.put(name, resources.hasSubscriptionRecordAsync(topicName, name));
            }
        }
        if (records.isEmpty()) {
            return CompletableFuture.completedFuture(names);
        }
        return FutureUtil.waitForAll(records.values()).thenApply(__ -> names.stream()
                .filter(name -> !records.containsKey(name) || records.get(name).join()).toList());
    }

    /**
     * The subscriptions to create on the successors of {@code pending}, each with its properties: those registered
     * on the scalable topic, and every durable subscription of the sources' topics: the cursor names in their
     * managed-ledger metadata, read from the metadata store (see {@link #segmentDurableSubscriptions}). The latter
     * include those that the scalable topic doesn't know, such as a QUEUE consumer's, which subscribes to each
     * segment's topic directly: created on the successors before they can take a message, they hold every message
     * the successors store, also while no consumer is connected.
     *
     * <p>A subscription gets the properties of its cursor on the sources, which a consumer that comes back doesn't
     * set again on an existing cursor. When the sources of a merge have different properties for it, it gets those
     * of the source with the lowest segment id that has any: the properties are taken as a whole, never merged key
     * by key.
     *
     * <p>Once the plan is marked sealing, every successor was created with its subscriptions before the marker.
     * A replay then creates the successors with the registered subscriptions only, which leaves the existing
     * cursors as they are, rather than reading the sources again.
     */
    private CompletableFuture<Map<String, Map<String, String>>> successorSubscriptions(
            PendingLayoutTransition pending) {
        CompletableFuture<List<String>> registered = resources.listSubscriptionsAsync(topicName)
                .thenCompose(this::subscriptionsWithCursors);
        if (pending.sealing()) {
            return registered.thenApply(names -> {
                Map<String, Map<String, String>> subscriptions = new LinkedHashMap<>();
                names.forEach(name -> subscriptions.put(name, Map.of()));
                return subscriptions;
            });
        }
        List<SegmentInfo> sources = pending.sources().values().stream()
                .sorted(Comparator.comparingLong(SegmentInfo::segmentId))
                .toList();
        List<CompletableFuture<Map<String, Map<String, String>>>> ofSources =
                sources.stream().map(this::segmentSubscriptionProperties).toList();
        return registered.thenCombine(CompletableFuture.allOf(ofSources.toArray(CompletableFuture<?>[]::new)),
                (registeredNames, __) -> {
                    Map<String, Map<String, String>> subscriptions = new LinkedHashMap<>();
                    registeredNames.forEach(name -> subscriptions.put(name, Map.of()));
                    List<String> unregistered = new ArrayList<>();
                    Set<String> differing = new LinkedHashSet<>();
                    for (var ofSource : ofSources) {
                        ofSource.join().forEach((name, properties) -> {
                            Map<String, String> taken = subscriptions.get(name);
                            if (taken == null) {
                                unregistered.add(name);
                                subscriptions.put(name, properties);
                            } else if (taken.isEmpty()) {
                                subscriptions.put(name, properties);
                            } else if (!properties.isEmpty() && !properties.equals(taken)) {
                                differing.add(name);
                            }
                        });
                    }
                    if (!unregistered.isEmpty()) {
                        // Such as a QUEUE consumer's, or a cursor that deleting a subscription left behind.
                        log.info().attr("subscriptions", unregistered)
                                .attr("sources", pending.sources().keySet())
                                .log("Creating on the successors the subscriptions of their sources"
                                        + " that aren't registered on the scalable topic");
                    }
                    if (!differing.isEmpty()) {
                        log.warn().attr("subscriptions", differing)
                                .attr("sources", pending.sources().keySet())
                                .log("The sources have different properties for these subscriptions: the successors"
                                        + " get those of the source with the lowest segment id");
                    }
                    return subscriptions;
                });
    }

    /**
     * The durable subscriptions of a segment's topic (see {@link #segmentDurableSubscriptions}), each with the
     * properties of its cursor. None if the segment's managed ledger doesn't exist. A cursor deleted after it was
     * listed has no properties: its subscription is still created on the successors. The broker's internal cursor
     * properties, such as the delayed-delivery bucket snapshots, belong to the segment and aren't returned.
     */
    private CompletableFuture<Map<String, Map<String, String>>> segmentSubscriptionProperties(SegmentInfo segment) {
        return segmentDurableSubscriptions(segment).thenCompose(durable -> {
            if (durable.isEmpty() || durable.get().isEmpty()) {
                return CompletableFuture.completedFuture(Map.of());
            }
            TopicName backingTopic = TopicName.get(SegmentTopicName.backingTopicName(topicName, segment));
            return brokerService.getManagedLedgerFactoryForTopic(backingTopic).thenCompose(factory -> {
                Map<String, CompletableFuture<Map<String, String>>> reads = new LinkedHashMap<>();
                for (String subscription : durable.get()) {
                    // The cursor of a subscription is named as in PersistentTopic.
                    reads.put(subscription, factory.getCursorPropertiesAsync(
                            backingTopic.getPersistenceNamingEncoding(), Codec.encode(subscription)));
                }
                return FutureUtil.waitForAll(reads.values()).thenApply(___ -> {
                    Map<String, Map<String, String>> subscriptions = new LinkedHashMap<>();
                    reads.forEach((subscription, read) -> {
                        Map<String, String> properties = new TreeMap<>(read.join());
                        properties.keySet().removeIf(key -> key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX));
                        subscriptions.put(subscription, properties);
                    });
                    return subscriptions;
                });
            });
        });
    }

    /**
     * Create the topic of a successor with {@code subscriptions}. Those with properties are created one by one after
     * the topic, through the endpoint that takes them, before the successor can take a message. Each of those
     * creates checks first that {@code pending} is still current, as the successor's topic did.
     */
    private CompletableFuture<Void> createSuccessorTopic(SegmentInfo successor,
                                                         Map<String, Map<String, String>> subscriptions,
                                                         PendingLayoutTransition pending, long operationTerm) {
        List<String> withoutProperties = new ArrayList<>();
        subscriptions.forEach((name, properties) -> {
            if (properties.isEmpty()) {
                withoutProperties.add(name);
            }
        });
        CompletableFuture<Void> created = createSegmentTopic(successor, withoutProperties);
        for (var subscription : subscriptions.entrySet()) {
            if (!subscription.getValue().isEmpty()) {
                created = created.thenCompose(__ -> validatePendingLayoutTransition(pending, operationTerm))
                        .thenCompose(__ -> {
                            try {
                                return brokerService.getPulsar().getAdminClient().scalableTopics()
                                        .createSegmentSubscriptionAsync(toSegmentPersistentName(successor),
                                                subscription.getKey(), subscription.getValue());
                            } catch (PulsarServerException e) {
                                return CompletableFuture.failedFuture(e);
                            }
                        });
            }
        }
        return created;
    }

    /**
     * Terminate a source of a plan that started sealing. A source whose backing topic is missing, e.g.
     * force-deleted, is created again empty first, as the active-segment healer would: the plan can only
     * complete once every source is durably terminated.
     */
    private CompletableFuture<Void> sealSource(SegmentInfo source) {
        String segmentTopicName = toSegmentPersistentName(source);
        return terminateSegmentTopic(segmentTopicName).exceptionallyCompose(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (source.isLegacy() || !(cause instanceof PulsarAdminException.NotFoundException)) {
                return CompletableFuture.failedFuture(cause);
            }
            log.warn().attr("segment", segmentTopicName)
                    .log("Source segment topic of a layout transition is missing, creating it again to seal it");
            return createSegmentTopic(source, List.of())
                    .thenCompose(__ -> terminateSegmentTopic(segmentTopicName));
        });
    }

    /** A stale callback must not act on a replacement intent or a deleted/re-created topic. */
    private CompletableFuture<Void> validatePendingLayoutTransition(PendingLayoutTransition pending,
                                                                     long operationTerm) {
        return readTopicRecord().thenAccept(optMd -> {
            ScalableTopicMetadata md = optMd.orElseThrow();
            if (!isCurrentTerm(operationTerm) || md.isDeleted()
                    || !pending.equals(md.getPendingLayoutTransition())
                    || pending.incarnationId() == null || !pending.incarnationId().equals(md.getIncarnationId())
                    || md.getEpoch() != pending.baseEpoch()
                    || md.getNextSegmentId() != pending.baseNextSegmentId()
                    || !pending.sources().entrySet().stream()
                            .allMatch(entry -> entry.getValue().equals(md.getSegments().get(entry.getKey())))) {
                throw new IllegalStateException("Scalable topic layout transition is no longer current: " + topicName);
            }
        });
    }

    /**
     * Acknowledged durable commits retain their successful caller outcome after leadership loss.
     * Their callbacks still must not install an old layout or notify a replacement term's sessions.
     */
    private CompletableFuture<SegmentLayout> refreshCommittedLayout(long operationTerm, SegmentLayout committed) {
        if (!isCurrentTerm(operationTerm)) {
            return CompletableFuture.completedFuture(committed);
        }
        return refreshLayout(operationTerm, true).exceptionally(ex -> {
            if (!isCurrentTerm(operationTerm)) {
                return committed;
            }
            throw FutureUtil.wrapToCompletionException(ex);
        });
    }

    private CompletableFuture<SegmentLayout> refreshLayout(long operationTerm, boolean notify) {
        return readTopicRecord().thenCompose(optMd -> installLayout(operationTerm, optMd.orElseThrow(), notify));
    }

    /**
     * Install the published layout of {@code md} if its epoch moved past the installed one, notifying the
     * sessions when serving. Every layout change advances the epoch, so an equal epoch is the same DAG.
     */
    private CompletableFuture<Void> installLayoutIfChanged(long operationTerm, ScalableTopicMetadata md) {
        if (isCurrentTerm(operationTerm) && !md.isDeleted() && md.getPendingLayoutTransition() == null
                && md.getEpoch() == currentLayout.getEpoch()) {
            return CompletableFuture.completedFuture(null);
        }
        return installLayout(operationTerm, md, isLeader()).thenApply(__ -> null);
    }

    private CompletableFuture<SegmentLayout> installLayout(long operationTerm, ScalableTopicMetadata md,
                                                           boolean notify) {
        SegmentLayout layout = SegmentLayout.fromMetadata(md);
        List<SubscriptionCoordinator> coordinators;
        synchronized (this) {
            if (!isCurrentTerm(operationTerm) || md.isDeleted() || md.getPendingLayoutTransition() != null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Scalable topic layout is not ready: " + topicName));
            }
            currentLayout = layout;
            hasPendingDeletes = !md.getPendingSegmentDeletes().isEmpty();
            seedAutoScaleCooldownsFromLayout();
            // A term change closes these coordinators; a delayed callback must never look up
            // and update the replacement term's sessions with its old layout.
            coordinators = notify ? List.copyOf(subscriptions.values()) : List.of();
        }
        CompletableFuture<?>[] notifications = coordinators.stream()
                .map(coordinator -> coordinator.onLayoutChange(layout))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(notifications).thenApply(__ -> layout);
    }

    /** Transient failures must recover even when auto scaling is disabled and leadership stays put. */
    private synchronized void scheduleLayoutRecovery(long operationTerm) {
        if (!isCurrentTerm(operationTerm) || !isLeader() || layoutRecoveryTask != null) {
            return;
        }
        long retryDelayMs = layoutRecoveryBackoff.next().toMillis();
        layoutRecoveryTask = scheduler().schedule(() -> {
            synchronized (ScalableTopicController.this) {
                if (!isCurrentTerm(operationTerm)) {
                    return;
                }
                layoutRecoveryTask = null;
            }
            layoutMutations.sequential(() -> recoverPendingLayoutTransition(operationTerm)
                            .thenCompose(__ -> refreshLayout(operationTerm, true)))
                    .whenComplete((__, ex) -> {
                        if (ex == null) {
                            synchronized (ScalableTopicController.this) {
                                layoutRecoveryBackoff.reset();
                            }
                        } else if (isCurrentTerm(operationTerm)) {
                            // A plan that started sealing can only complete: an operator must see one
                            // that keeps failing, since subscription changes wait for it.
                            log.warn().exceptionMessage(ex)
                                    .log("Failed to recover the pending layout transition, retrying");
                            scheduleLayoutRecovery(operationTerm);
                        }
                    });
        }, retryDelayMs, TimeUnit.MILLISECONDS);
    }

    private synchronized void cancelLayoutRecovery() {
        if (layoutRecoveryTask != null) {
            layoutRecoveryTask.cancel(false);
            layoutRecoveryTask = null;
        }
        layoutRecoveryBackoff.reset();
    }

    private static double elapsedSeconds(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000_000.0;
    }

    /** Tracks the irreversible boundaries separately from notification/readback failures. */
    private final class LayoutOperation {
        private final String operation;
        private final String trigger;
        private final List<Long> segmentIds;
        private final long operationTerm;
        private final long startedNanos = System.nanoTime();
        private final boolean startedAsLeader;
        private long sealedNanos;
        private boolean committed;
        private final AtomicInteger pendingStorageDeletes = new AtomicInteger();
        private boolean layoutChanged;
        private volatile Throwable storageError;

        private LayoutOperation(String operation, String trigger, List<Long> segmentIds) {
            this(operation, trigger, segmentIds, null);
        }

        private LayoutOperation(String operation, String trigger, List<Long> segmentIds,
                                AutoScaleEvaluationState evaluation) {
            this.operation = operation;
            this.trigger = trigger;
            this.segmentIds = List.copyOf(segmentIds);
            synchronized (ScalableTopicController.this) {
                operationTerm = term;
                startedAsLeader = isLeader() && (evaluation == null || evaluation == autoScaleEvaluation);
            }
        }

        private void sealed() {
            if (sealedNanos == 0) {
                sealedNanos = System.nanoTime();
            }
        }

        private void committed() {
            committed = true;
            if (startedAsLeader && sealedNanos != 0) {
                metrics.recordSeal(operation, elapsedSeconds(sealedNanos));
            }
        }

        private <T> CompletableFuture<T> track(Supplier<CompletableFuture<T>> action) {
            return FutureUtil.supplySafely(action).whenComplete((__, ex) -> {
                // Outcomes belong to the broker that started the operation, even after leadership changes.
                // Requests rejected before starting as leader still contribute nothing.
                if (!startedAsLeader) {
                    return;
                }
                if ("prune".equals(operation) && !layoutChanged && (committed || ex == null)) {
                    return;
                }
                boolean partial = "prune".equals(operation)
                        ? committed && pendingStorageDeletes.get() > 0
                        : sealedNanos != 0 && !committed;
                String status = partial ? "partial" : ex == null ? "success" : "failure";
                metrics.recordOperation(operation, trigger, status, elapsedSeconds(startedNanos));
                Throwable error = ex != null ? FutureUtil.unwrapCompletionException(ex) : storageError;
                LastLayoutOperation completed = new LastLayoutOperation(operation, trigger, segmentIds,
                        status, clock.instant().toString(), error == null ? null : error.toString());
                synchronized (ScalableTopicController.this) {
                    // A completion from a previous leadership term is not this leader's history.
                    if (operationTerm == term && isLeader() && !closed) {
                        lastLayoutOperation = completed;
                    }
                }
            });
        }
    }

    // --- Consumer management ---

    /**
     * Register a consumer for a subscription. The controller persists a durable session
     * entry and returns the consumer's segment assignment.
     *
     * <p>If a session with the same {@code consumerName} already exists (for example
     * because the consumer is reconnecting within the grace period), the existing
     * assignment is reused and no rebalance occurs.
     *
     * <p>The {@code consumerType} is used at coordinator creation time to decide whether
     * to enforce parent-drain ordering on assignments — see
     * {@link SubscriptionCoordinator} — and whether segments may be shared by entry-bucket
     * (STREAM only). The coordinator's setting is fixed at first
     * registration (a subscription's type doesn't change in practice); subsequent
     * registers with a different type still work but won't change the ordering policy.
     *
     * <p>A subscription named {@code .} or {@code ..} is rejected: its segment cursors can't be
     * created on every metadata store, and the REST paths that seek, clear and delete segment
     * subscriptions reject dot segments.
     */
    public CompletableFuture<ConsumerAssignment> registerConsumer(String subscription,
                                                                   String consumerName,
                                                                   long consumerId,
                                                                   ScalableConsumerType
                                                                           consumerType,
                                                                   TransportCnx cnx) {
        if (".".equals(subscription) || "..".equals(subscription)) {
            return CompletableFuture.failedFuture(new IllegalArgumentException(
                    "Invalid subscription name '" + subscription + "': '.' and '..' aren't allowed"));
        }
        checkLeader();
        return serializeSessionChange(() -> registerConsumerInOrder(subscription, consumerName, consumerId,
                consumerType, cnx)).thenApply(assignment -> {
                    onConsumerCountChanged();
                    return assignment;
                });
    }

    private CompletableFuture<ConsumerAssignment> registerConsumerInOrder(
            String subscription, String consumerName, long consumerId, ScalableConsumerType consumerType,
            TransportCnx cnx) {
        SubscriptionCoordinator coordinator;
        synchronized (this) {
            // Under the monitor: stopping to serve in between would miss the coordinator.
            checkLeader();
            coordinator = subscriptions.computeIfAbsent(
                    subscription, sub -> createCoordinator(sub, consumerType));
        }
        // The coordinator may have been created on the failover-restore path (consumer
        // type unknown then; we defaulted to "no parent-drain enforcement"). Now that we
        // know the type, upgrade if it's STREAM. installDrainChecker is a no-op if the
        // coordinator already has a checker, so safe to call unconditionally. A CHECKPOINT
        // group must be marked before its first assignment is computed: it never shares a
        // segment between members.
        if (consumerType == ScalableConsumerType.STREAM) {
            coordinator.installDrainChecker(this::isSegmentDrained);
        } else if (consumerType == ScalableConsumerType.CHECKPOINT) {
            coordinator.markCheckpointGroup();
        }
        return coordinator.registerConsumer(consumerName, consumerId, cnx)
                .thenApply(assignments -> {
                    // Look up by name since the key may have been an existing session
                    return assignments.entrySet().stream()
                            .filter(e -> consumerName.equals(e.getKey().getConsumerName()))
                            .map(Map.Entry::getValue)
                            .findFirst()
                            .orElse(null);
                });
    }

    /**
     * Explicit unregister: the consumer is leaving the subscription for good. Deletes the
     * persisted session entry and rebalances remaining consumers.
     */
    @VisibleForTesting
    CompletableFuture<Void> unregisterConsumer(String subscription, String consumerName,
                                               long consumerId) {
        return unregisterConsumer(subscription, consumerName, consumerId, null);
    }

    /** Explicit unregister of the session that the connection {@code cnx} owns; null for whatever connection. */
    public CompletableFuture<Void> unregisterConsumer(String subscription, String consumerName,
                                                      long consumerId, TransportCnx cnx) {
        checkLeader();
        return serializeSessionChange(() -> {
            SubscriptionCoordinator coordinator = subscriptions.get(subscription);
            if (coordinator == null) {
                return CompletableFuture.completedFuture(null);
            }
            return coordinator.unregisterConsumer(consumerName, consumerId, cnx)
                    .thenCompose(__ -> retireEmptyCoordinator(subscription, coordinator));
        });
    }

    // A last leave, its parent deletes and a fresh registration must be ordered with each other and with
    // the layout operations that read the registered subscriptions. Do not enqueue from inside a mutation.
    private <T> CompletableFuture<T> serializeSessionChange(Supplier<CompletableFuture<T>> action) {
        long operationTerm;
        synchronized (this) {
            operationTerm = term;
        }
        AtomicReference<T> result = new AtomicReference<>();
        return layoutMutations.sequential(() -> {
            if (!isCurrentTerm(operationTerm)) {
                return CompletableFuture.failedFuture(
                        new NotControllerLeaderException("Lost leadership: " + topicName));
            }
            return action.get().thenApply(value -> {
                result.set(value);
                return currentLayout;
            });
        }).thenApply(__ -> result.get());
    }

    private CompletableFuture<Void> retireEmptyCoordinator(String subscription, SubscriptionCoordinator coordinator) {
        if (!coordinator.getConsumers().isEmpty() || !subscriptions.remove(subscription, coordinator)) {
            return CompletableFuture.completedFuture(null);
        }
        coordinator.close();
        return resources.removeEmptySubscriptionParentsAsync(topicName, subscription)
                .exceptionally(ex -> {
                    log.warn().attr("subscription", subscription).exceptionMessage(ex)
                            .log("Failed to clean up empty consumer registration parents");
                    return null;
                });
    }

    /**
     * Called when a consumer's transport connection drops. Does <em>not</em> delete the
     * persisted session — the coordinator marks the consumer disconnected and starts the
     * grace-period timer. The consumer can reconnect within the grace period and resume
     * with the same segment assignment. {@code cnx} is the connection that dropped; the
     * coordinator ignores it when the consumer is attached to another connection by now.
     */
    public void onConsumerDisconnect(String subscription, String consumerName, TransportCnx cnx) {
        SubscriptionCoordinator coordinator = subscriptions.get(subscription);
        if (coordinator != null) {
            coordinator.onConsumerDisconnect(consumerName, cnx);
        }
    }

    // --- Subscription management ---

    /**
     * Create a subscription on the scalable topic. Persists the {@code SubscriptionMetadata}
     * entry and then propagates the subscription to every active segment topic, creating a
     * cursor at the earliest position on each so that no messages are lost.
     *
     * <p>Idempotent: re-creating an existing subscription succeeds and is a no-op on the
     * metadata store; per-segment cursor creation tolerates already-existing subscriptions.
     */
    public CompletableFuture<Void> createSubscription(String subscription,
            org.apache.pulsar.broker.resources.SubscriptionType type) {
        checkLeader();
        return serializeSubscriptionMutation(() -> resources.createSubscriptionAsync(topicName, subscription, type)
                .exceptionally(ex -> {
                    Throwable cause = org.apache.pulsar.common.util.FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyExistsException) {
                        return null;
                    }
                    throw org.apache.pulsar.common.util.FutureUtil.wrapToCompletionException(cause);
                })
                .thenCompose(__ -> createSubscriptionOnActiveSegments(subscription)));
    }

    /**
     * Delete a subscription from the scalable topic. Unregisters its disconnected consumers on
     * this leader, deletes the persisted {@code SubscriptionMetadata} (and all its consumer
     * registration children), and removes the subscription from every segment topic.
     *
     * <p>Refused with {@code 412 Precondition Failed} before anything is deleted if a registered consumer
     * is connected: without its registration, it wouldn't be told about later changes of the layout. A QUEUE
     * consumer doesn't register, but the segments refuse the delete while it is attached to them.
     *
     * <p>A segment that fails to delete its cursor fails the call once the other segments are done. As long
     * as a cursor is left, the subscription still exists, and the delete can be repeated.
     */
    public CompletableFuture<Void> deleteSubscription(String subscription) {
        checkLeader();
        return serializeSubscriptionMutation(() -> requireSubscriptionExists(subscription, this.currentLayout)
                .thenCompose(exists -> {
                    SubscriptionCoordinator registered = subscriptions.get(subscription);
                    if (registered != null
                            && registered.getConsumers().stream().anyMatch(ConsumerSession::isInUse)) {
                        return CompletableFuture.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED,
                                PersistentTopicsBase.SUBSCRIPTION_BUSY_MESSAGE));
                    }
                    // Remove in-memory coordinator first so no new consumers attach during teardown.
                    SubscriptionCoordinator coordinator = subscriptions.remove(subscription);
                    CompletableFuture<Void> coordinatorClosed = coordinator == null
                            ? CompletableFuture.completedFuture(null) : dropAllConsumers(coordinator);
                    return coordinatorClosed
                            .thenCompose(__ -> resources.deleteSubscriptionAsync(topicName, subscription))
                            .thenCompose(__ -> deleteSubscriptionOnAllSegments(subscription));
                }));
    }

    private CompletableFuture<Void> requireSubscriptionExists(String subscription, SegmentLayout layout) {
        return subscriptionExists(subscription, layout).thenCompose(exists -> exists
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.failedFuture(new RestException(Response.Status.NOT_FOUND,
                        "Subscription not found for scalable topic " + topicName + ": " + subscription)));
    }

    private CompletableFuture<Boolean> subscriptionExists(String subscription, SegmentLayout layout) {
        return resources.hasSubscriptionRecordAsync(topicName, subscription)
                .thenCompose(hasRecord -> {
                    if (hasRecord) {
                        return CompletableFuture.completedFuture(true);
                    }
                    return resources.listConsumersAsync(topicName, subscription)
                            .thenCompose(consumers -> {
                                if (!consumers.isEmpty()) {
                                    return CompletableFuture.completedFuture(true);
                                }
                                return hasSubscriptionCursor(layout, subscription);
                            });
                });
    }

    private CompletableFuture<Boolean> hasSubscriptionCursor(SegmentLayout layout, String subscription) {
        List<CompletableFuture<Boolean>> checks = layout.getAllSegments().values().stream()
                .map(segment -> segmentDurableSubscriptions(segment)
                        .handle((durable, ex) -> {
                            if (ex != null) {
                                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                log.warn().attr("subscription", subscription)
                                        .attr("segment", SegmentTopicName.backingTopicName(topicName, segment))
                                        .exceptionMessage(cause)
                                        .log("Failed to read segment subscriptions while checking existence");
                                return false;
                            }
                            return durable.map(names -> names.contains(subscription)).orElse(false);
                        }))
                .toList();
        return FutureUtil.waitForAll(checks).thenApply(__ -> checks.stream().anyMatch(CompletableFuture::join));
    }

    /** New subscriptions must see either all predecessors or all successors of a transition. */
    private CompletableFuture<Void> serializeSubscriptionMutation(Supplier<CompletableFuture<Void>> action) {
        long operationTerm;
        synchronized (this) {
            operationTerm = term;
        }
        return layoutMutations.sequential(() -> recoverPendingLayoutTransition(operationTerm)
                        .thenCompose(__ -> FutureUtil.supplySafely(action))
                        .thenApply(__ -> currentLayout))
                .thenApply(__ -> null);
    }

    private CompletableFuture<Void> dropAllConsumers(SubscriptionCoordinator coordinator) {
        CompletableFuture<?>[] futures = coordinator.getConsumers().stream()
                .map(session -> coordinator.unregisterConsumer(
                        session.getConsumerName(), session.getConsumerId()))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(futures);
    }

    private CompletableFuture<Void> createSubscriptionOnActiveSegments(String subscription) {
        CompletableFuture<?>[] futures = currentLayout.getActiveSegments().values().stream()
                .map(segment -> createSubscriptionOnSegment(segment, subscription))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(futures);
    }

    private CompletableFuture<Void> deleteSubscriptionOnAllSegments(String subscription) {
        // Delete from every segment in the DAG, including sealed ones, so catch-up readers
        // aren't left with orphaned cursors.
        CompletableFuture<?>[] futures = currentLayout.getAllSegments().values().stream()
                .map(segment -> deleteSubscriptionOnSegment(segment, subscription))
                .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(futures);
    }

    /**
     * Reset a subscription's cursor across every segment to the given wall-clock
     * timestamp. We use each segment's recorded {@code [createdAtMs, sealedAtMs)}
     * window to dispatch the cheapest possible per-segment op:
     *
     * <ul>
     *   <li>Segment was sealed before {@code timestampMs} — all of its data is from
     *       earlier; cursor → end of segment (skip-all).</li>
     *   <li>Segment was created at-or-after {@code timestampMs} — all of its data is
     *       from at-or-after; cursor → earliest (seek to {@code timestamp=0}).</li>
     *   <li>Segment is alive at {@code timestampMs} (active or straddling sealed) —
     *       cursor seeks to {@code timestamp}.</li>
     * </ul>
     *
     * <p>Per-segment failures are surfaced (the call fails-fast). A {@code 404 Not Found}
     * from a segment means "subscription not present on this segment": the controller
     * creates the cursor at the requested position and retries, so no segment is skipped.
     * Transient unloads / ownership churn surface as {@code 503} from the segment endpoint
     * and propagate to the caller, who can retry the parent-level operation. A subscription
     * that doesn't exist anywhere (neither a scalable-topic record nor a segment cursor)
     * is answered with {@code 404}.
     */
    public CompletableFuture<Void> seekSubscription(String subscription, long timestampMs) {
        checkLeader();
        return serializeSubscriptionMutation(() -> {
            SegmentLayout layout = this.currentLayout;
            return requireSubscriptionExists(subscription, layout).thenCompose(__ -> {
                CompletableFuture<?>[] futures = layout.getAllSegments().values().stream()
                        .map(segment -> seekSubscriptionOnSegment(segment, subscription, timestampMs))
                        .toArray(CompletableFuture[]::new);
                return CompletableFuture.allOf(futures);
            });
        });
    }

    /**
     * Skip every undelivered message on the subscription, across every segment in the
     * DAG. Equivalent to advancing each per-segment cursor to the end. A subscription
     * that doesn't exist anywhere is answered with {@code 404}.
     */
    public CompletableFuture<Void> clearBacklog(String subscription) {
        checkLeader();
        return serializeSubscriptionMutation(() -> {
            SegmentLayout layout = this.currentLayout;
            return requireSubscriptionExists(subscription, layout).thenCompose(__ -> {
                CompletableFuture<?>[] futures = layout.getAllSegments().values().stream()
                        .map(segment -> clearSubscriptionBacklogOnSegment(segment, subscription))
                        .toArray(CompletableFuture[]::new);
                return CompletableFuture.allOf(futures);
            });
        });
    }

    private CompletableFuture<Void> seekSubscriptionOnSegment(SegmentInfo segment,
                                                              String subscription,
                                                              long timestampMs) {
        // Classify the segment relative to the requested timestamp using the recorded
        // sealed-time / created-time. This is what makes the parent-level seek O(N segments)
        // worth of cheap RPCs rather than O(N) timestamp-based scans of every segment's
        // managed ledger.
        if (segment.isSealed() && segment.sealedAtMs() > 0
                && segment.sealedAtMs() <= timestampMs) {
            // Segment fully predates timestamp → skip everything on this segment.
            return clearSubscriptionBacklogOnSegment(segment, subscription);
        }
        long effective = timestampMs;
        // A legacy segment was created by the migration, after the data of the topic it wraps.
        if (!segment.isLegacy() && segment.createdAtMs() > 0 && segment.createdAtMs() >= timestampMs) {
            // Segment fully postdates timestamp → seek to start (timestamp=0 == earliest
            // for managed-ledger reset-cursor-by-timestamp semantics).
            effective = 0L;
        }
        long effectiveTimestampMs = effective;
        return seekSubscriptionOnSegmentOnce(segment, subscription, effectiveTimestampMs)
                .handle((__, ex) -> (Throwable) ex)
                .thenCompose(ex -> {
                    if (ex == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (!(cause instanceof PulsarAdminException.NotFoundException)) {
                        return CompletableFuture.failedFuture(cause);
                    }
                    // The subscription exists, but this segment has no cursor for it yet:
                    // create it and retry at the requested position.
                    return createMissingSegmentCursor(segment, subscription)
                            .thenCompose(created -> created
                                    ? seekSubscriptionOnSegmentOnce(segment, subscription, effectiveTimestampMs)
                                    : CompletableFuture.completedFuture(null));
                });
    }

    private CompletableFuture<Void> seekSubscriptionOnSegmentOnce(SegmentInfo segment,
                                                                  String subscription,
                                                                  long effectiveTimestampMs) {
        String segmentName = SegmentTopicName.backingTopicName(topicName, segment);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            // The segment endpoints can't address the persistent:// topic a legacy segment wraps:
            // use the regular topic endpoint.
            return segment.isLegacy()
                    ? admin.topics().resetCursorAsync(segmentName, subscription, effectiveTimestampMs)
                    : admin.scalableTopics().seekSegmentSubscriptionAsync(segmentName, subscription,
                            effectiveTimestampMs);
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private CompletableFuture<Void> clearSubscriptionBacklogOnSegment(SegmentInfo segment,
                                                                       String subscription) {
        return clearSubscriptionBacklogOnSegmentOnce(segment, subscription)
                .handle((__, ex) -> (Throwable) ex)
                .thenCompose(ex -> {
                    if (ex == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (!(cause instanceof PulsarAdminException.NotFoundException)) {
                        return CompletableFuture.failedFuture(cause);
                    }
                    return createMissingSegmentCursor(segment, subscription)
                            .thenCompose(created -> created
                                    ? clearSubscriptionBacklogOnSegmentOnce(segment, subscription)
                                    : CompletableFuture.completedFuture(null));
                });
    }

    private CompletableFuture<Void> clearSubscriptionBacklogOnSegmentOnce(SegmentInfo segment,
                                                                           String subscription) {
        String segmentName = SegmentTopicName.backingTopicName(topicName, segment);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            // A legacy segment goes through the regular topic endpoint (see the seek path).
            return segment.isLegacy()
                    ? admin.topics().skipAllMessagesAsync(segmentName, subscription)
                    : admin.scalableTopics().clearSegmentSubscriptionBacklogAsync(segmentName, subscription);
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Create the cursor of an existing subscription on a segment that doesn't have it yet,
     * initially at the earliest position; the caller then retries its seek/clear operation
     * to place the cursor at the requested position. Completes with {@code false} when a
     * legacy segment's backing topic is gone, so there is nothing to create a cursor on.
     */
    private CompletableFuture<Boolean> createMissingSegmentCursor(SegmentInfo segment, String subscription) {
        String segmentName = SegmentTopicName.backingTopicName(topicName, segment);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            if (segment.isLegacy()) {
                return segmentDurableSubscriptions(segment).thenCompose(durable -> {
                    if (durable.isEmpty()) {
                        return CompletableFuture.completedFuture(false);
                    }
                    return admin.topics()
                            .createSubscriptionAsync(segmentName, subscription, MessageId.earliest)
                            .handle((__, ex) -> {
                                if (ex == null) {
                                    return true;
                                }
                                Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                if (cause instanceof PulsarAdminException.ConflictException) {
                                    // Created concurrently; the retried operation acts on that cursor.
                                    return true;
                                }
                                throw FutureUtil.wrapToCompletionException(cause);
                            });
                });
            }
            return admin.scalableTopics().createSegmentSubscriptionAsync(segmentName, subscription)
                    .thenApply(__ -> true);
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private CompletableFuture<Void> createSubscriptionOnSegment(SegmentInfo segment, String subscription) {
        String segmentTopicName = toSegmentPersistentName(segment);
        try {
            return brokerService.getPulsar().getAdminClient()
                    .scalableTopics()
                    .createSegmentSubscriptionAsync(segmentTopicName, subscription);
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private CompletableFuture<Void> deleteSubscriptionOnSegment(SegmentInfo segment, String subscription) {
        String segmentTopicName = SegmentTopicName.backingTopicName(topicName, segment);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            // A legacy segment goes through the regular topic endpoint (see the seek path).
            CompletableFuture<Void> delete = segment.isLegacy()
                    ? admin.topics().deleteSubscriptionAsync(segmentTopicName, subscription)
                    : admin.scalableTopics().deleteSegmentSubscriptionAsync(segmentTopicName, subscription);
            return delete
                    .exceptionally(ex -> {
                        Throwable cause = org.apache.pulsar.common.util.FutureUtil.unwrapCompletionException(ex);
                        if (cause instanceof org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException) {
                            return null;
                        }
                        log.warn().attr("subscription", subscription)
                                .attr("segment", segmentTopicName).exceptionMessage(cause)
                                .log("Failed to delete subscription from segment");
                        if (cause instanceof PulsarAdminException.PreconditionFailedException) {
                            // As a client error, which the REST endpoint doesn't log as an error of the broker.
                            throw new RestException(Response.Status.PRECONDITION_FAILED, cause.getMessage());
                        }
                        throw FutureUtil.wrapToCompletionException(cause);
                    });
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // --- Stats ---

    /**
     * Build a snapshot of the scalable topic: the segment DAG with the load each segment's
     * owning broker reports, every subscription with its backlog broken down per segment, and
     * the producers attached to the segments. The per-segment {@link SegmentTopicStats} are collected
     * in parallel — locally for segments this broker owns, through the segment-stats admin
     * endpoint otherwise — and a segment whose stats cannot be collected is reported without
     * load rather than failing the whole snapshot.
     *
     * <p>STREAM consumer sessions (connected state, segment assignment) are the leader's
     * in-memory state, which is why the REST layer routes stats requests to the controller
     * leader.
     *
     * <p>The latest load records are read from metadata, not sampled by updating or resetting
     * traffic rate meters. These on-demand reads retain normal metadata-store and cache metrics
     * accounting, just like other admin reads.
     */
    public CompletableFuture<ScalableTopicStats> getStats() {
        SegmentLayout layout = this.currentLayout;
        List<CompletableFuture<?>> futures = new ArrayList<>();

        Map<Long, SegmentTopicStats> segmentStats = new ConcurrentHashMap<>();
        for (SegmentInfo segment : layout.getAllSegments().values()) {
            futures.add(fetchSegmentStats(segment)
                    .thenAccept(ts -> {
                        if (ts != null) {
                            segmentStats.put(segment.segmentId(), ts);
                        }
                    })
                    .exceptionally(ex -> {
                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                        if (cause instanceof PulsarAdminException.NotFoundException) {
                            log.debug().attr("segmentId", segment.segmentId())
                                    .log("Segment topic not found while collecting stats");
                        } else {
                            log.warn().attr("segmentId", segment.segmentId()).exceptionMessage(cause)
                                    .log("Failed to collect segment stats");
                        }
                        return null;
                    }));
        }

        Map<String, ScalableSubscriptionType> persistedTypes = new ConcurrentHashMap<>();
        futures.add(resources.listSubscriptionsAsync(topicName).thenCompose(subNames -> {
            CompletableFuture<?>[] typeFutures = subNames.stream()
                    .map(subName -> resources.getSubscriptionAsync(topicName, subName)
                            .thenAccept(optMd -> optMd.ifPresent(md -> persistedTypes.put(subName,
                                    ScalableSubscriptionType.valueOf(md.type().name()))))
                            .exceptionally(ex -> {
                                // A subscription node created implicitly by a consumer
                                // registration carries no metadata record: its type is
                                // inferred from the controller's state instead.
                                log.debug().attr("subscription", subName).exceptionMessage(ex)
                                        .log("No subscription metadata record");
                                return null;
                            }))
                    .toArray(CompletableFuture[]::new);
            return CompletableFuture.allOf(typeFutures);
        }));

        Map<String, List<ScalableTopicStatsBuilder.StreamConsumer>> streamConsumers = new LinkedHashMap<>();
        Map<String, Set<Long>> blockedSegments = new LinkedHashMap<>();
        Set<String> checkpointGroups = new HashSet<>();
        subscriptions.forEach((subName, coordinator) -> {
            List<ScalableTopicStatsBuilder.StreamConsumer> consumers = new ArrayList<>();
            coordinator.currentAssignment().forEach((session, assignment) ->
                    consumers.add(new ScalableTopicStatsBuilder.StreamConsumer(
                            session.getConsumerName(),
                            session.isConnected(),
                            assignment.assignedSegments().stream()
                                    .map(ConsumerAssignment.AssignedSegment::segmentId)
                                    .toList())));
            streamConsumers.put(subName, consumers);
            blockedSegments.put(subName, coordinator.getBlockedSegmentIds());
            if (coordinator.isCheckpointGroup()) {
                checkpointGroups.add(subName);
            }
        });

        Map<Long, SegmentLoadSample> loadSamples = new ConcurrentHashMap<>();
        for (long segmentId : layout.getAllSegments().keySet()) {
            futures.add(resources.getSegmentLoadAsync(topicName, segmentId)
                    .thenAccept(opt -> opt.ifPresent(result -> loadSamples.put(segmentId,
                            new SegmentLoadSample(result.getValue(), result.getStat().getModificationTimestamp()))))
                    .exceptionally(ex -> {
                        log.debug().attr("segmentId", segmentId).exceptionMessage(ex)
                                .log("Failed to collect segment load record for stats");
                        return null;
                    }));
        }
        ServiceConfiguration config = brokerConfig();
        CompletableFuture<ResolvedAutoScalePolicy> policy = config == null
                ? CompletableFuture.completedFuture(null)
                : FutureUtil.supplySafely(() -> resolveAutoScaleConfig(config)).exceptionally(ex -> {
                    log.debug().exceptionMessage(ex).log("Failed to collect auto-scale policy for stats");
                    return null;
                });
        return FutureUtil.waitForAll(futures).thenCombine(policy, (__, resolved) -> {
            ScalableTopicStats stats = ScalableTopicStatsBuilder.build(topicName, layout, segmentStats,
                    persistedTypes, streamConsumers, blockedSegments, checkpointGroups);
            stats.setControllerBroker(brokerService.getPulsar().getBrokerId());
            var autoScale = new ScalableTopicStats.AutoScaleStats();
            if (resolved != null) {
                autoScale.setPolicy(resolved.policy());
            }
            autoScale.setBlockedReason(resolved != null && resolved.blockedReason() != null
                    ? resolved.blockedReason() : autoScaleBlockedReason);
            autoScale.setLastSplitAt(isoTimestamp(lastSplitAtMs));
            autoScale.setLastMergeAt(isoTimestamp(lastMergeAtMs));
            autoScale.setLastRebucketAt(isoTimestamp(lastRebucketAtMs));
            stats.setAutoScale(autoScale);
            LastLayoutOperation operation = lastLayoutOperation;
            if (operation != null) {
                stats.getLayout().setLastOperation(operation.toStats());
            }
            long nowMs = clock.millis();
            loadSamples.forEach((segmentId, sample) -> {
                ScalableTopicStats.LayoutSegment segment = stats.getLayout().getSegments().get(segmentId);
                if (segment != null) {
                    var load = new ScalableTopicStats.SegmentLoadStats();
                    load.setMsgRateIn(sample.stats().msgRateIn());
                    load.setByteRateIn(sample.stats().byteRateIn());
                    load.setMsgRateOut(sample.stats().msgRateOut());
                    load.setByteRateOut(sample.stats().byteRateOut());
                    load.setAgeSeconds(Math.max(0, (nowMs - sample.modifiedAtMs()) / 1000.0));
                    segment.setLoad(load);
                }
            });
            return stats;
        });
    }

    private static String isoTimestamp(long timestampMs) {
        return timestampMs == Long.MIN_VALUE ? null : Instant.ofEpochMilli(timestampMs).toString();
    }

    /**
     * Fetch the {@link SegmentTopicStats} of the topic backing {@code segment}: directly when
     * this broker owns it, otherwise through the segment-stats admin endpoint, which redirects
     * to the owning broker. Completes with {@code null} for a segment whose backing topic
     * doesn't exist.
     */
    private CompletableFuture<SegmentTopicStats> fetchSegmentStats(SegmentInfo segment) {
        String backingTopic = SegmentTopicName.backingTopicName(topicName, segment);
        final PulsarAdmin admin;
        try {
            admin = brokerService.getPulsar().getAdminClient();
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
        return brokerService.getPulsar().getNamespaceService()
                .isServiceUnitOwnedAsync(TopicName.get(backingTopic))
                .thenCompose(owned -> {
                    if (!owned) {
                        return admin.scalableTopics()
                                .getSegmentStatsAsync(topicName.toString(), segment.segmentId());
                    }
                    return brokerService.getTopicIfExists(backingTopic)
                            .thenCompose(optTopic -> optTopic.isEmpty()
                                    ? CompletableFuture.<SegmentTopicStats>completedFuture(null)
                                    : optTopic.get()
                                            .asyncGetStats(ScalableTopicService.SEGMENT_STATS_OPTIONS)
                                            .thenApply(stats -> SegmentTopicStatsBuilder.fromTopicStats(stats,
                                                    optTopic.get() instanceof PersistentTopic persistentTopic
                                                            && persistentTopic.getManagedLedger().isTerminated(),
                                                    optTopic.get().getSubscriptions())));
                });
    }

    // --- Sealed-segment GC ---

    /**
     * One iteration of the sealed-segment GC. For every sealed segment in the current
     * layout whose retention window has expired, checks the backlog of every registered
     * subscription and of every durable subscription of its backing topic; if all of them
     * are drained, prunes the segment from the DAG (CAS) and deletes its backing
     * managed-ledger topic.
     *
     * <p>The retention window is resolved from topic-policies on the parent
     * {@code topic://...} → namespace policy → broker default, the same precedence
     * Pulsar uses for regular topics.
     *
     * <p>Visible for tests; in production it's invoked by the scheduled task.
     */
    CompletableFuture<Void> runGcTickAsync() {
        if (!isLeader() || closed) {
            return CompletableFuture.completedFuture(null);
        }
        if (hasPendingDeletes) {
            // Retry even if retention has since changed or there are no new candidates.
            long retryTerm;
            synchronized (this) {
                retryTerm = term;
            }
            return layoutMutations.sequential(() -> refreshAndCleanPrunedSegments(retryTerm, null)
                    .thenApply(__ -> currentLayout)).thenCompose(__ -> isCurrentTerm(retryTerm)
                            ? pruneExpiredSegments() : CompletableFuture.completedFuture(null));
        }
        return pruneExpiredSegments();
    }

    private CompletableFuture<Void> pruneExpiredSegments() {
        final SegmentLayout layout = currentLayout;
        if (layout == null) {
            return CompletableFuture.completedFuture(null);
        }

        // Candidates: sealed segments past their retention horizon. We resolve
        // retention once per tick — cheap, and avoids per-segment policy lookups.
        return resolveRetentionMillisAsync()
                .thenCompose(retentionMs -> {
                    if (retentionMs == null) {
                        // Negative / unset → retain forever. No GC this tick.
                        return CompletableFuture.completedFuture(null);
                    }
                    long now = clock.millis();
                    List<SegmentInfo> candidates = new ArrayList<>();
                    for (SegmentInfo seg : layout.getAllSegments().values()) {
                        // Ancestors first: a segment whose parent is still in the DAG stays until
                        // the parent is pruned (see pruneEligibleAsync).
                        if (seg.isSealed() && seg.sealedAtMs() > 0
                                && (now - seg.sealedAtMs()) >= retentionMs
                                && layout.getParents(seg.segmentId()).isEmpty()) {
                            candidates.add(seg);
                        }
                    }
                    if (candidates.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return pruneEligibleAsync(candidates);
                });
    }

    /**
     * For each candidate sealed segment, check that every existing subscription has
     * drained it (backlog == 0); prune the ones that pass. The drain checks fan out
     * concurrently, but the resulting layout mutation is coalesced into a <em>single</em>
     * CAS write so multiple eligible segments don't compete on the same metadata znode.
     *
     * <p><b>Subscription-type behaviour.</b> The drain check reads the backlogs from the
     * segment's stats, for the registered subscriptions and for every cursor in the
     * managed-ledger metadata of its backing topic (see {@link #prunable}). A QUEUE consumer's
     * subscription is never registered, so only the latter covers it. A sealed segment with
     * the cursor at the end reports backlog 0. For CHECKPOINT subscriptions there is no
     * broker-side cursor, so the stats don't have them — the segment is treated as
     * "still in use" and never pruned while a CHECKPOINT subscription is registered.
     *
     * <p><b>Parent-vs-child ordering.</b> {@link SegmentLayout#pruneSegment} drops the
     * pruned segment from its children's parent lists, so consumers using the post-prune
     * layout see it as "no longer present" — equivalent to "drained" for parent-drain
     * ordering. That only holds if none of its own ancestors are still present: otherwise
     * its children would lose their link to an ancestor that may still hold older messages
     * of their keys, and be read before it. So only segments with no parent left in the
     * DAG are candidates: ancestors are pruned first, one generation per tick.
     */
    private CompletableFuture<Void> pruneEligibleAsync(List<SegmentInfo> candidates) {
        return resources.listSubscriptionsAsync(topicName)
                .thenCompose(subs -> {
                    // Fan out drain checks; collect the survivors.
                    List<CompletableFuture<SegmentInfo>> filtered = new ArrayList<>();
                    for (SegmentInfo seg : candidates) {
                        filtered.add(prunable(seg, subs)
                                .thenApply(ok -> ok ? seg : null)
                                .exceptionally(ex -> {
                                    log.warn().attr("segmentId", seg.segmentId())
                                            .exceptionMessage(ex)
                                            .log("GC: failed to evaluate prunability;"
                                                    + " will retry on next tick");
                                    return null;
                                }));
                    }
                    return CompletableFuture.allOf(filtered.toArray(CompletableFuture[]::new))
                            .thenApply(__ -> {
                                List<SegmentInfo> drained = new ArrayList<>();
                                for (var f : filtered) {
                                    SegmentInfo s = f.join();
                                    if (s != null) {
                                        drained.add(s);
                                    }
                                }
                                return drained;
                            }).thenCompose(drained -> pruneAllAsync(drained, Set.copyOf(subs)));
                });
    }

    /**
     * Coalesce all drained-and-eligible segments into a single layout-mutation CAS,
     * then fan out the per-segment backing-topic deletes. This is the path that
     * actually mutates state. Re-validates leadership before the CAS — drain checks
     * can take seconds, leadership may have flipped in the meantime, and we don't
     * want a deposed leader writing layout updates.
     */
    private CompletableFuture<Void> pruneAllAsync(List<SegmentInfo> drained, Set<String> checked) {
        if (drained.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (!isLeader() || closed) {
            return CompletableFuture.completedFuture(null);
        }
        LayoutOperation operation = new LayoutOperation("prune", "auto",
                drained.stream().map(SegmentInfo::segmentId).toList());
        operation.pendingStorageDeletes.set(drained.size());
        return operation.track(() -> layoutMutations.sequential(() -> {
            checkLeader();
            // Drain probes run outside the mutation queue. A new group may now need the sealed data.
            return resources.listSubscriptionsAsync(topicName).thenCompose(latest -> {
                if (!checked.containsAll(latest)) {
                    return CompletableFuture.completedFuture(currentLayout);
                }
                return pruneAllAsync(drained, operation).thenApply(__ -> currentLayout);
            });
        }).thenApply(__ -> null));
    }

    private CompletableFuture<Void> pruneAllAsync(List<SegmentInfo> drained, LayoutOperation operation) {
        for (SegmentInfo s : drained) {
            log.info().attr("segmentId", s.segmentId())
                    .attr("sealedAtMs", s.sealedAtMs())
                    .log("GC: pruning sealed segment past retention");
        }
        // Keep the retry enabled even if the write succeeds but its readback fails.
        hasPendingDeletes = true;
        return resources.updateScalableTopicAsync(topicName, md -> {
            checkGcOwner(md, operation.operationTerm);
            Map<Long, SegmentInfo> pending = new LinkedHashMap<>(md.getPendingSegmentDeletes());
            SegmentLayout latest = SegmentLayout.fromMetadata(md);
            SegmentLayout updated = latest;
            for (SegmentInfo s : drained) {
                // Re-validate per segment: another writer (or a previous failed
                // tick of this same loop) may have already pruned it.
                if (updated.getAllSegments().containsKey(s.segmentId())) {
                    pending.put(s.segmentId(), updated.getAllSegments().get(s.segmentId()));
                    updated = updated.pruneSegment(s.segmentId());
                }
            }
            operation.layoutChanged = updated != latest;
            return updated == latest ? md : updated.toMetadata(md).toBuilder().pendingSegmentDeletes(pending).build();
        }).thenRun(operation::committed)
          .thenCompose(__ -> refreshAndCleanPrunedSegments(operation.operationTerm, operation));
    }

    private CompletableFuture<Void> refreshAndCleanPrunedSegments(long gcTerm, LayoutOperation operation) {
        return readTopicRecord().thenCompose(record -> {
            ScalableTopicMetadata md = record.orElseThrow();
            checkGcOwner(md, gcTerm);
            hasPendingDeletes = !md.getPendingSegmentDeletes().isEmpty();
            return installLayoutIfChanged(gcTerm, md).thenCompose(__ -> cleanPrunedSegments(md, gcTerm, operation));
        });
    }

    private void checkGcOwner(ScalableTopicMetadata md, long gcTerm) {
        if (!isCurrentTerm(gcTerm) || md.isDeleted() || !incarnationId.equals(md.getIncarnationId())) {
            throw new IllegalStateException("Lost scalable topic leadership: " + topicName);
        }
    }

    private CompletableFuture<Void> cleanPrunedSegments(ScalableTopicMetadata md, long gcTerm,
                                                        LayoutOperation operation) {
        checkGcOwner(md, gcTerm);
        var targets = operation == null ? md.getPendingSegmentDeletes().keySet() : operation.segmentIds;
        Set<Long> completed = ConcurrentHashMap.newKeySet();
        CompletableFuture<?>[] deletes = targets.stream()
                .filter(id -> md.getPendingSegmentDeletes().containsKey(id) && !md.getSegments().containsKey(id))
                .map(md.getPendingSegmentDeletes()::get)
                .map(seg -> deleteSegmentBackingTopic(seg, operation).thenCompose(gone -> {
                    if (!gone || !isCurrentTerm(gcTerm)) {
                        return CompletableFuture.completedFuture(null);
                    }
                    completed.add(seg.segmentId());
                    return resources.deleteSegmentLoadAsync(topicName, seg.segmentId());
                })).toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(deletes).thenCompose(__ -> {
            if (completed.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            return resources.updateScalableTopicAsync(topicName, latest -> {
                checkGcOwner(latest, gcTerm);
                Map<Long, SegmentInfo> remaining = new LinkedHashMap<>(latest.getPendingSegmentDeletes());
                completed.forEach(remaining::remove);
                return latest.toBuilder().pendingSegmentDeletes(remaining).build();
            }).thenRun(() -> {
                if (isCurrentTerm(gcTerm)) {
                    hasPendingDeletes = completed.size() != md.getPendingSegmentDeletes().size();
                }
            });
        });
    }

    /**
     * Whether every subscription has drained {@code seg}. A segment also waits for the subscriptions that
     * its topic has without the scalable topic knowing them: those of a QUEUE consumer, which subscribes
     * to each segment's topic directly, and for a legacy segment those that the {@code persistent://}
     * topic it wraps has from before the migration. Deleting the topic drops their backlog.
     *
     * <p>A segment that isn't legacy takes its durable subscriptions from the managed-ledger metadata
     * rather than from the stats, which list only the cursors that the topic has loaded: with
     * {@code lazyCursorRecovery}, a cursor recovered after the topic was loaded is missing from them. Such
     * a subscription keeps the segment until a consumer attaches to it.
     */
    private CompletableFuture<Boolean> prunable(SegmentInfo seg, List<String> subs) {
        if (seg.isLegacy()) {
            return legacySubscriptionBacklogs(seg).thenApply(backlogs -> backlogs
                    .map(bySubscription -> bySubscription.keySet().containsAll(subs)
                            && bySubscription.values().stream().allMatch(backlog -> backlog <= 0))
                    // The topic is gone, and its data with it.
                    .orElse(true));
        }
        // The stats first: the cursors read after them from the metadata store include every durable subscription
        // in the stats, and a subscription created between the two reads is among the durable ones but not in the
        // stats, which keeps the segment.
        CompletableFuture<SegmentTopicStats> stats = fetchSegmentStats(seg);
        return stats.handle((__, ex) -> null)
                .thenCompose(__ -> segmentDurableSubscriptions(seg))
                .thenApply(durable -> {
                    if (durable.isEmpty()) {
                        // The managed ledger is gone, and its data with it.
                        return true;
                    }
                    // The topic exists, so a failed stats read, such as a 404 from an owner whose cached layout
                    // doesn't have the segment yet, fails the check: the segment is kept until the next tick.
                    SegmentTopicStats segmentStats = stats.join();
                    if (segmentStats == null) {
                        return false;
                    }
                    Map<String, SegmentTopicStats.SubscriptionStats> bySubscription = segmentStats.getSubscriptions();
                    return Stream.concat(subs.stream(), durable.get().stream()).allMatch(name -> {
                        SegmentTopicStats.SubscriptionStats sub = bySubscription.get(name);
                        // No cursor, as for a CHECKPOINT subscription or a STREAM one that hasn't attached yet,
                        // or a cursor that the topic hasn't loaded: not drained.
                        return sub != null && sub.getMsgBacklog() <= 0;
                    });
                });
    }

    /**
     * Delete the segment's backing storage via the {@code scalableTopics} admin
     * endpoint, which understands the {@code segment://} naming scheme and routes
     * to the segment's owning broker, or for a legacy segment the {@code persistent://}
     * topic it wraps via the regular topic endpoint. Only acknowledge a successful delete or a missing topic.
     */
    private CompletableFuture<Boolean> deleteSegmentBackingTopic(SegmentInfo seg, LayoutOperation operation) {
        String name = SegmentTopicName.backingTopicName(topicName, seg);
        try {
            PulsarAdmin admin = brokerService.getPulsar().getAdminClient();
            CompletableFuture<Void> delete = seg.isLegacy()
                    ? admin.topics().deleteAsync(name, /* force */ true)
                    : admin.scalableTopics().deleteSegmentAsync(name, /* force */ true);
            return delete.handle((__, ex) -> {
                Throwable cause = ex == null ? null : FutureUtil.unwrapCompletionException(ex);
                if (cause == null || cause instanceof PulsarAdminException.NotFoundException) {
                    if (operation != null) {
                        operation.pendingStorageDeletes.decrementAndGet();
                    }
                    return true;
                }
                if (operation != null) {
                    operation.storageError = cause;
                }
                log.warn().attr("segment", name).exceptionMessage(cause)
                        .log("GC: failed to delete backing segment topic; will retry on next tick");
                return false;
            });
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Resolve the effective retention-time-in-millis for this scalable topic by
     * layering: local topic policy → global topic policy (both on the parent
     * {@code topic://...}) → namespace policy → broker config default. Returns
     * {@code null} if retention is unset or negative (= keep forever) — the GC tick
     * treats that as "skip".
     */
    private CompletableFuture<Long> resolveRetentionMillisAsync() {
        TopicPoliciesService topicPoliciesService =
                brokerService.getPulsar().getTopicPoliciesService();
        // Topic-level (override) layer: the local scope wins over the global one.
        return topicRetentionAsync(topicPoliciesService, TopicPoliciesService.GetType.LOCAL_ONLY)
                .thenCompose(local -> local.isPresent()
                        ? CompletableFuture.completedFuture(local)
                        : topicRetentionAsync(topicPoliciesService,
                                TopicPoliciesService.GetType.GLOBAL_ONLY))
                .thenCompose(rp -> {
                    if (rp.isPresent()) {
                        return CompletableFuture.completedFuture(toRetentionMillis(rp.get()));
                    }
                    // Namespace layer.
                    NamespaceName ns = topicName.getNamespaceObject();
                    return brokerService.getPulsar().getPulsarResources()
                            .getNamespaceResources()
                            .getPoliciesAsync(ns)
                            .thenApply(nsOpt -> {
                                RetentionPolicies nsRp = nsOpt
                                        .map(p -> p.retention_policies)
                                        .orElse(null);
                                if (nsRp != null) {
                                    return toRetentionMillis(nsRp);
                                }
                                return defaultRetentionMillisFromBrokerConfig();
                            });
                });
    }

    private CompletableFuture<Optional<RetentionPolicies>> topicRetentionAsync(
            TopicPoliciesService topicPoliciesService, TopicPoliciesService.GetType scope) {
        return topicPoliciesService.getTopicPoliciesAsync(topicName, scope)
                .thenApply(policies -> policies
                        .map(TopicPolicies::getRetentionPolicies)
                        .filter(Objects::nonNull));
    }

    private static Long toRetentionMillis(RetentionPolicies rp) {
        if (rp.getRetentionTimeInMinutes() < 0) {
            return null; // keep forever
        }
        return TimeUnit.MINUTES.toMillis(rp.getRetentionTimeInMinutes());
    }

    private Long defaultRetentionMillisFromBrokerConfig() {
        var conf = brokerService.getPulsar().getConfig();
        if (conf == null) {
            return null;
        }
        int min = conf.getDefaultRetentionTimeInMinutes();
        return min < 0 ? null : TimeUnit.MINUTES.toMillis(min);
    }

    /** Test hook: count of sealed segments currently in the layout. */
    int sealedSegmentCount() {
        SegmentLayout layout = currentLayout;
        if (layout == null) {
            return 0;
        }
        int n = 0;
        for (SegmentInfo s : layout.getAllSegments().values()) {
            if (s.isSealed()) {
                n++;
            }
        }
        return n;
    }

    // --- Lifecycle ---

    /**
     * Release the controller: its leader election is closed, which releases the controller lock
     * if it holds it. The consumers connected here are not moved: on a broker shutdown their
     * connections close anyway, and a deleted topic has nothing left to subscribe to.
     */
    public CompletableFuture<Void> close() {
        // The election first, outside the monitor (the election calls onLeaderStateChange
        // holding its own): ScalableTopicService replaces a controller seen closed, and the
        // replacement gets an election of its own only once this one is closed.
        CompletableFuture<Void> electionClosed = leaderElection.asyncClose();
        CompletableFuture<Void> endedTerm;
        synchronized (this) {
            closed = true;
            resources.deregisterPathListener(controllerLockListener);
            resources.deregisterPathListener(topicRecordListener);
            leaderState = LeaderElectionState.NoLeader;
            endedTerm = leadership;
            cancelGcTask();
            cancelAutoScaleTask();
            cancelLayoutRecovery();
            closeSubscriptions(false);
        }
        endedTerm.complete(null);
        return electionClosed;
    }

    public boolean isClosed() {
        return closed;
    }

    private void closeSubscriptions(boolean resubscribeConsumers) {
        // Stop each coordinator's drain poller and grace timers before clearing — otherwise
        // the scheduler tasks keep running after the controller stops serving.
        subscriptions.values().forEach(coordinator -> {
            coordinator.close();
            if (resubscribeConsumers) {
                coordinator.getConsumers().forEach(ConsumerSession::resubscribe);
            }
        });
        subscriptions.clear();
    }

    // --- Internal helpers ---

    private void checkLeader() {
        if (!isLeader()) {
            throw new NotControllerLeaderException("This broker is not the leader for topic: " + topicName);
        }
    }

    private String toSegmentPersistentName(SegmentInfo segment) {
        TopicName segmentTopicName = SegmentTopicName.fromParent(
                topicName, segment.hashRange(), segment.segmentId());
        return segmentTopicName.toString();
    }

    private CompletableFuture<Void> terminateSegmentTopic(String segmentTopicName) {
        try {
            return brokerService.getPulsar().getAdminClient()
                    .scalableTopics().terminateSegmentAsync(segmentTopicName)
                    .thenRun(() -> log.info().attr("segment", segmentTopicName)
                            .log("Terminated segment topic"));
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private CompletableFuture<Void> createSegmentTopic(SegmentInfo segment, java.util.List<String> subscriptions) {
        String segmentName = toSegmentPersistentName(segment);
        try {
            return brokerService.getPulsar().getAdminClient()
                    .scalableTopics().createSegmentAsync(segmentName, subscriptions)
                    .thenRun(() -> log.info().attr("segment", segmentName)
                            .log("Created segment topic"));
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
    }


    /**
     * Create initial segment layout for a new scalable topic.
     */
    public static ScalableTopicMetadata createInitialMetadata(int numInitialSegments,
                                                        int entryBucketBudget,
                                                        Map<String, String> properties) {
        return createInitialMetadata(numInitialSegments, entryBucketBudget,
                EntryBucketSplits.MAX_BUCKETS, properties);
    }

    /**
     * As {@link #createInitialMetadata(int, int, Map)}, clamping each initial segment's
     * budget-derived entry-bucket count to {@code maxBucketsPerSegment} (the configured
     * per-segment ceiling — the budget is a dynamic setting and must not exceed it).
     */
    public static ScalableTopicMetadata createInitialMetadata(int numInitialSegments,
                                                        int entryBucketBudget,
                                                        int maxBucketsPerSegment,
                                                        Map<String, String> properties) {
        if (numInitialSegments < 1) {
            throw new IllegalArgumentException("Must have at least 1 segment");
        }

        int rangeSize = (HashRange.MAX_HASH + 1) / numInitialSegments;
        Map<Long, SegmentInfo> segments = new LinkedHashMap<>();

        // PIP-486: share the topic's entry-bucket budget equally across the initial segments.
        List<Integer> entryBucketSplits = EntryBucketSplits.equalWidth(
                Math.min(EntryBucketSplits.bucketsForBudget(entryBucketBudget, numInitialSegments),
                        maxBucketsPerSegment));

        long nowMs = System.currentTimeMillis();
        for (int i = 0; i < numInitialSegments; i++) {
            int start = i * rangeSize;
            int end = (i == numInitialSegments - 1) ? HashRange.MAX_HASH : (start + rangeSize - 1);
            HashRange range = HashRange.of(start, end);
            SegmentInfo segment = SegmentInfo.active(i, range, 0, nowMs)
                    .withEntryBucketSplits(entryBucketSplits);
            segments.put((long) i, segment);
        }

        return ScalableTopicMetadata.builder()
                .incarnationId(UUID.randomUUID().toString())
                .epoch(0)
                .nextSegmentId(numInitialSegments)
                .segments(segments)
                .properties(properties != null ? properties : Map.of())
                .build();
    }

    /**
     * Build the initial scalable-topic layout for a regular-to-scalable migration (PIP-475).
     *
     * <p>Each of the {@code partitions} old partitions (or the whole topic, for a
     * non-partitioned source where {@code partitions <= 0}) becomes a <b>sealed legacy
     * parent</b> segment that wraps the existing {@code persistent://...} topic. Alongside
     * them, {@code N} fresh <b>active children</b> are created with equal-width contiguous
     * hash ranges tiling {@code [0x0000, MAX_HASH]} and standard range-based routing.
     *
     * <p>The parents each span the <i>full</i> hash range because v4 partitioned routing
     * ({@code signSafeMod(hash, N)}) scattered keys for any child's range across every
     * partition. Consequently every child lists <i>all</i> parents as predecessors: the
     * subscription controller's drain-before-assign protocol then drains all parents before
     * a consumer is assigned to any child, preserving per-key ordering across the migration.
     *
     * <p>Segment IDs: parents are {@code 0..N-1}, children are {@code N..2N-1},
     * {@code nextSegmentId == 2N}.
     *
     * @param persistentBase the source topic in the {@code persistent://} domain (its
     *                       partitions are {@code persistentBase-partition-K})
     * @param partitions     the source partition count; {@code <= 0} means non-partitioned
     */
    public static ScalableTopicMetadata createMigratedMetadata(TopicName persistentBase,
                                                               int partitions,
                                                               int entryBucketBudget) {
        return createMigratedMetadata(persistentBase, partitions, entryBucketBudget,
                EntryBucketSplits.MAX_BUCKETS);
    }

    /**
     * As {@link #createMigratedMetadata(TopicName, int, int)}, clamping each child's
     * budget-derived entry-bucket count to {@code maxBucketsPerSegment} (the configured
     * per-segment ceiling — the migration path must honour it like creation and merge do,
     * since the evaluator only ever grows a segment's buckets and would never correct an
     * over-ceiling migration).
     */
    public static ScalableTopicMetadata createMigratedMetadata(TopicName persistentBase,
                                                               int partitions,
                                                               int entryBucketBudget,
                                                               int maxBucketsPerSegment) {
        int n = Math.max(partitions, 1);
        long nowMs = System.currentTimeMillis();
        Map<Long, SegmentInfo> segments = new LinkedHashMap<>();

        // PIP-486: the active children share the topic's entry-bucket budget. The sealed legacy parents
        // take no new writes, so they keep a single bucket (no splits).
        List<Integer> childEntryBucketSplits = EntryBucketSplits.equalWidth(
                Math.min(EntryBucketSplits.bucketsForBudget(entryBucketBudget, n),
                        maxBucketsPerSegment));

        // Child IDs are N..2N-1; every child lists every parent (full fan-in).
        List<Long> childIds = new ArrayList<>(n);
        for (int j = 0; j < n; j++) {
            childIds.add((long) (n + j));
        }
        List<Long> parentIds = new ArrayList<>(n);
        for (int k = 0; k < n; k++) {
            parentIds.add((long) k);
        }

        // N sealed legacy parents — the old partitions, each spanning the full hash range.
        for (int k = 0; k < n; k++) {
            String legacyTopic = partitions <= 0
                    ? persistentBase.toString()
                    : persistentBase.getPartition(k).toString();
            SegmentInfo parent = SegmentInfo
                    .activeLegacy(k, HashRange.of(0x0000, HashRange.MAX_HASH), legacyTopic, 0, nowMs)
                    .sealed(0, nowMs, childIds);
            segments.put((long) k, parent);
        }

        // N active range-based children tiling [0x0000, MAX_HASH]; each has all parents.
        int rangeSize = (HashRange.MAX_HASH + 1) / n;
        for (int j = 0; j < n; j++) {
            long segId = n + j;
            int start = j * rangeSize;
            int end = (j == n - 1) ? HashRange.MAX_HASH : (start + rangeSize - 1);
            SegmentInfo child = SegmentInfo.active(segId, HashRange.of(start, end), parentIds, 0, nowMs)
                    .withEntryBucketSplits(childEntryBucketSplits);
            segments.put(segId, child);
        }

        return ScalableTopicMetadata.builder()
                .incarnationId(UUID.randomUUID().toString())
                .epoch(0)
                .nextSegmentId(2L * n)
                .segments(segments)
                .properties(Map.of())
                .build();
    }
}
