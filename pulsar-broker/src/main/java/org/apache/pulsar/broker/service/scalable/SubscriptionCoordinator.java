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

import static org.apache.pulsar.broker.ServiceConfiguration.DEFAULT_DRAIN_POLL_INITIAL_SECONDS;
import static org.apache.pulsar.broker.ServiceConfiguration.DEFAULT_DRAIN_POLL_MAX_SECONDS;
import io.github.merlimat.slog.Logger;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.Getter;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.Backoff;

/**
 * Manages segment-to-consumer assignments within a single subscription of a scalable topic.
 *
 * <p>Consumer sessions are persisted in the metadata store (as
 * {@link org.apache.pulsar.broker.resources.ConsumerRegistration}) and tracked in-memory
 * as {@link ConsumerSession} objects. The distinction is important: the session <em>itself</em>
 * is durable (survives TCP disconnects, client restarts, and controller leader failovers),
 * but the keep-alive tracking (connected / grace-period timer) is in-memory only.
 *
 * <p>When a consumer's connection drops, the coordinator does <em>not</em> immediately evict
 * it. Instead it marks the session disconnected and starts a grace-period timer. If the
 * consumer reconnects (with the same {@code consumerName}) before the timer fires, its
 * existing assignment is restored with no rebalance. If the timer fires, the persisted
 * registration is deleted and a rebalance is triggered.
 *
 * <p>On controller leader failover, the new leader reloads persisted registrations via
 * {@link #restoreConsumers(Collection)}, which installs them in a "just disconnected" state
 * with fresh grace-period timers — giving every consumer the full window to reconnect to the
 * new leader regardless of how long they had been disconnected under the old one.
 */
public class SubscriptionCoordinator {

    enum RebalanceReason {
        CONSUMER_JOIN,
        CONSUMER_LEAVE,
        CONSUMER_EVICT,
        LAYOUT_CHANGE,
        SEGMENT_DRAINED
    }

    record ConsumerStats(long active, long idle, long disconnected, long blocked) {
        static final ConsumerStats EMPTY = new ConsumerStats(0, 0, 0, 0);

        ConsumerStats plus(ConsumerStats other) {
            return new ConsumerStats(active + other.active, idle + other.idle,
                    disconnected + other.disconnected, blocked + other.blocked);
        }
    }

    private Consumer<RebalanceReason> rebalanceListener = __ -> { };
    private Consumer<Supplier<CompletableFuture<Void>>> evictionScheduler = Supplier::get;
    // Updated under this coordinator's monitor; exporters only read the immutable volatile snapshot.
    private volatile ConsumerStats consumerStatsSnapshot = ConsumerStats.EMPTY;
    private Set<String> assignedConsumerNames = Set.of();
    private long blockedSegmentCount;

    private static final Logger LOG = Logger.get(SubscriptionCoordinator.class);
    private final Logger log;

    // TODO: make configurable via broker config (e.g. scalableTopicConsumerSessionTimeoutSeconds)
    private static final Duration DEFAULT_GRACE_PERIOD = Duration.ofSeconds(60);

    /**
     * First drain-status check fires this long after a sealed segment shows up — fast
     * enough that a freshly subscribed EARLIEST consumer doesn't wait for backlog
     * unblocking on a small topic.
     */
    private static final Duration DEFAULT_DRAIN_INITIAL_DELAY = Duration.ofSeconds(DEFAULT_DRAIN_POLL_INITIAL_SECONDS);

    /**
     * Upper bound on the drain-poll interval. Reached by exponential backoff while a
     * sealed segment remains undrained — long-tail backlog (consumers stalled for hours)
     * shouldn't have us hammering the segment owner every couple seconds. Reset on every
     * progress event (drain detected / layout changed / new consumer).
     */
    private static final Duration DEFAULT_DRAIN_MAX_DELAY = Duration.ofSeconds(DEFAULT_DRAIN_POLL_MAX_SECONDS);

    @Getter
    private final String subscriptionName;
    private final TopicName topicName;
    private final ScalableTopicResources resources;
    private final ScheduledExecutorService scheduler;
    private final Duration gracePeriod;
    private final Duration drainInitialDelay;
    private final Duration drainMaxDelay;

    /** Keyed by consumerName — the stable session identity. */
    private final Map<String, ConsumerSession> sessions = new ConcurrentHashMap<>();
    private Map<Long, ConsumerSession> segmentAssignments = new LinkedHashMap<>();
    private SegmentLayout currentLayout;

    /**
     * Sealed segments confirmed drained for this subscription (cursor at end). In-memory
     * only — on controller-leader failover the new leader rediscovers drain status by
     * polling. {@link #computeAssignment} consults this set to decide which segments
     * of a split / merge are eligible to be assigned (a segment stays blocked until
     * <em>every</em> ancestor is drained, so message order isn't broken).
     */
    private final Set<Long> drainedSegmentIds = ConcurrentHashMap.newKeySet();

    /**
     * Backoff governing the drain-poll cadence. Starts at {@link #drainInitialDelay},
     * grows exponentially up to {@link #drainMaxDelay}, and is reset on every progress
     * event (a segment is observed drained, the layout changes, a new consumer joins).
     */
    private final Backoff drainBackoff;
    private ScheduledFuture<?> drainPollTask;
    private boolean drainPollInProgress;
    private boolean closed;
    /**
     * Drain checker installed on the coordinator. Mutable: starts null on the
     * controller-leader-failover restore path (consumer type unknown until reconnect),
     * upgraded to a real checker on first STREAM register via {@link #installDrainChecker}.
     * Once non-null it stays non-null (we don't downgrade to no-ordering mid-flight).
     */
    private SegmentDrainChecker drainChecker;
    /**
     * Whether this coordinator serves a CHECKPOINT consumer group. Its members read each segment
     * through their own Reader, with no shared subscription the broker could split entry-buckets
     * on, so a segment is only ever assigned whole, to a single member. Unknown (false) on the
     * controller-failover restore path until the first member registers, which happens before any
     * assignment is sent.
     */
    private boolean checkpointGroup;

    public SubscriptionCoordinator(String subscriptionName,
                                   TopicName topicName,
                                   SegmentLayout initialLayout,
                                   ScalableTopicResources resources,
                                   ScheduledExecutorService scheduler) {
        this(subscriptionName, topicName, initialLayout, resources, scheduler,
                DEFAULT_GRACE_PERIOD, null, DEFAULT_DRAIN_INITIAL_DELAY, DEFAULT_DRAIN_MAX_DELAY);
    }

    public SubscriptionCoordinator(String subscriptionName,
                                   TopicName topicName,
                                   SegmentLayout initialLayout,
                                   ScalableTopicResources resources,
                                   ScheduledExecutorService scheduler,
                                   Duration gracePeriod) {
        this(subscriptionName, topicName, initialLayout, resources, scheduler, gracePeriod,
                null, DEFAULT_DRAIN_INITIAL_DELAY, DEFAULT_DRAIN_MAX_DELAY);
    }

    public SubscriptionCoordinator(String subscriptionName,
                                   TopicName topicName,
                                   SegmentLayout initialLayout,
                                   ScalableTopicResources resources,
                                   ScheduledExecutorService scheduler,
                                   Duration gracePeriod,
                                   SegmentDrainChecker drainChecker,
                                   Duration drainInitialDelay,
                                   Duration drainMaxDelay) {
        this.subscriptionName = subscriptionName;
        this.topicName = topicName;
        this.currentLayout = initialLayout;
        this.resources = resources;
        this.scheduler = scheduler;
        this.gracePeriod = gracePeriod;
        this.drainChecker = drainChecker;
        this.drainInitialDelay = drainInitialDelay;
        this.drainMaxDelay = drainMaxDelay;
        this.drainBackoff = Backoff.builder()
                .initialDelay(drainInitialDelay)
                .maxBackoff(drainMaxDelay)
                .build();
        this.log = LOG.with().attr("topic", topicName).attr("subscription", subscriptionName).build();
    }


    // --- Register / unregister / reconnect ---

    /**
     * Register a consumer — either a fresh registration or a reconnect of an existing
     * session. If the {@code consumerName} already has a persisted session, its assignment
     * is preserved and the new connection is attached; otherwise the registration is
     * persisted and a rebalance is triggered.
     *
     * <p>Both paths push the registering consumer its assignment while holding the monitor. The
     * connection answers the consumer's subscribe with that push, which orders the response with
     * every later push (see {@code ServerCnx#sendScalableConsumerAssignment}).
     *
     * @return assignment map for all consumers (unchanged on reconnect, recomputed on fresh register)
     */
    public synchronized CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> registerConsumer(
            String consumerName, long consumerId, TransportCnx cnx) {
        return registerConsumer(consumerName, consumerId, cnx, false);
    }

    synchronized CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> registerConsumer(
            String consumerName, long consumerId, TransportCnx cnx, boolean readCompacted) {
        if (closed) {
            return CompletableFuture.failedFuture(notServing());
        }
        ConsumerSession existing = sessions.get(consumerName);
        if (existing != null) {
            // Reconnect: attach the new connection, cancel any grace timer, and push the
            // current assignment without rebalancing other consumers.
            if (!cnx.isActive()) {
                // The connection closed while the registration was on its way: the consumer may
                // be on a newer one, and the report of this one's close may be past already.
                return CompletableFuture.completedFuture(computeAssignment(currentLayout, sessions.values()));
            }
            existing.attach(consumerId, cnx);
            // Restored sessions only know the consumer name. A changed mode can affect every peer.
            if (existing.isReadCompacted() != readCompacted) {
                existing.setReadCompacted(readCompacted);
                return CompletableFuture.completedFuture(rebalanceAndNotify(null));
            }
            Map<ConsumerSession, ConsumerAssignment> current =
                    computeAssignment(currentLayout, sessions.values());
            ConsumerAssignment assignment = current.get(existing);
            if (assignment != null) {
                // Only this consumer receives an assignment on reconnect. A pending eviction
                // may change the computed assignments of peers that have not been notified yet.
                Set<String> assigned = new HashSet<>(assignedConsumerNames);
                if (assignment.assignedSegments().isEmpty()) {
                    assigned.remove(consumerName);
                } else {
                    assigned.add(consumerName);
                }
                assignedConsumerNames = assigned;
            }
            publishConsumerStats();
            if (assignment != null) {
                existing.sendAssignmentUpdate(assignment);
            }
            return CompletableFuture.completedFuture(current);
        }

        // Fresh registration — persist first, then install in-memory and rebalance.
        ConsumerSession session = newSession(consumerName, consumerId, cnx);
        session.setReadCompacted(readCompacted);
        return resources.registerConsumerAsync(topicName, subscriptionName, consumerName)
                .thenApply(__ -> {
                    synchronized (this) {
                        if (closed) {
                            // The registration is persisted: the next leader restores it.
                            throw notServing();
                        }
                        // Under the monitor, so that either this sees a closed connection or the report of
                        // its close, which comes after, sees the session.
                        if (!cnx.isActive()) {
                            session.markDisconnected();
                        }
                        ConsumerSession previous = sessions.put(consumerName, session);
                        Map<ConsumerSession, ConsumerAssignment> result = rebalanceAndNotify(
                                previous == null ? RebalanceReason.CONSUMER_JOIN : null);
                        // First consumer (or rejoining one) — kick off drain checks at the
                        // shortest delay rather than whatever long backoff we'd accumulated
                        // while idle.
                        resetAndRearmDrainPoll();
                        return result;
                    }
                });
    }

    /** {@link #unregisterConsumer(String, long, TransportCnx)} for whatever connection owns the session. */
    public CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> unregisterConsumer(
            String consumerName, long expectedConsumerId) {
        return unregisterConsumer(consumerName, expectedConsumerId, null);
    }

    /**
     * Explicit unregister (consumer asked to leave the subscription). Deletes the persisted
     * registration first, and only on success removes the in-memory session, cancels its
     * grace timer, and rebalances. A failed delete therefore changes nothing: the session
     * stays registered and connected, so the channelInactive → grace-period fallback still
     * works, and a retried unregister actually retries the deletion instead of short-
     * circuiting on an already-removed session.
     *
     * <p>{@code expectedConsumerId} guards the removal against a same-name rejoin racing the
     * in-flight delete: a re-register attaches a new consumer id to the session, so if the
     * id no longer matches when the delete completes, the departed consumer's leave must not
     * take the rejoined consumer down with it — the session is kept and the persisted
     * registration the delete just erased is restored.
     *
     * <p>{@code cnx} is the connection that asked: a session that another connection owns isn't removed, whatever
     * its consumer ID.
     */
    public synchronized CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> unregisterConsumer(
            String consumerName, long expectedConsumerId, TransportCnx cnx) {
        ConsumerSession session = sessions.get(consumerName);
        if (session == null || !session.isOwnedBy(expectedConsumerId, cnx)) {
            return CompletableFuture.completedFuture(snapshotAssignments());
        }
        return resources.unregisterConsumerAsync(topicName, subscriptionName, consumerName)
                .thenApply(__ -> {
                    synchronized (this) {
                        if (closed) {
                            return Map.<ConsumerSession, ConsumerAssignment>of();
                        }
                        ConsumerSession current = sessions.get(consumerName);
                        if (current != null && !current.isOwnedBy(expectedConsumerId, cnx)) {
                            // A same-name consumer rejoined while the delete was in flight
                            // (the reconnect branch attached a new id). Keep it, and restore
                            // the persisted registration the delete just erased so a
                            // controller failover still knows this member.
                            resources.registerConsumerAsync(topicName, subscriptionName,
                                            consumerName)
                                    .exceptionally(ex -> {
                                        log.warn().attr("consumer", consumerName)
                                                .exceptionMessage(ex)
                                                .log("Failed to restore the rejoined consumer's "
                                                        + "persisted registration");
                                        return null;
                                    });
                            return snapshotAssignments();
                        }
                        ConsumerSession removed = sessions.remove(consumerName);
                        if (removed != null) {
                            removed.cancelGraceTimer();
                        }
                        RebalanceReason reason = removed == null ? null : RebalanceReason.CONSUMER_LEAVE;
                        if (sessions.isEmpty()) {
                            segmentAssignments.clear();
                            updateConsumerStats(Map.of());
                            if (reason != null) {
                                rebalanceListener.accept(reason);
                            }
                            return Map.of();
                        }
                        // Preserve the existing notification/index refresh even if another in-flight
                        // removal already removed this session; only the event count is suppressed.
                        return rebalanceAndNotify(reason);
                    }
                });
    }

    /**
     * Called when a consumer's transport connection drops (not an explicit unregister).
     * Marks the session disconnected and schedules an eviction task after the grace period.
     * If the consumer reconnects with the same name before the timer fires, the timer is
     * cancelled and no rebalance happens.
     *
     * <p>{@code cnx} is the connection that dropped. The report is ignored when the session is
     * attached to another connection: a consumer that has registered again on a new connection
     * before the broker noticed its previous one closing (a half-open connection) is still
     * connected, and the late close of the previous connection must not start its grace period.
     */
    public synchronized void onConsumerDisconnect(String consumerName, TransportCnx cnx) {
        ConsumerSession session = sessions.get(consumerName);
        if (closed || session == null || !session.isConnected()) {
            return;
        }
        if (session.getCnx() != cnx) {
            log.debug().attr("consumerName", consumerName)
                    .log("Ignoring the close of a connection the consumer is no longer attached to");
            return;
        }
        session.markDisconnected();
        publishConsumerStats();
    }

    /**
     * Restore consumer sessions loaded from the metadata store on controller leader failover.
     * All restored sessions start in the "just disconnected" state with a fresh grace-period
     * timer — consumers reconnecting within that window resume with the same assignment.
     */
    public synchronized Map<ConsumerSession, ConsumerAssignment> restoreConsumers(
            Collection<String> persistedConsumerNames) {
        if (closed) {
            return Map.of();
        }
        for (String name : persistedConsumerNames) {
            if (sessions.containsKey(name)) {
                continue;
            }
            // restored() arms the grace timer internally. The eviction callback takes the
            // coordinator's monitor, which we hold here, so ordering against the upcoming
            // sessions.put is guaranteed.
            ConsumerSession session = ConsumerSession.restored(name, gracePeriod, scheduler,
                    () -> evictExpiredConsumer(name), log);
            sessions.put(name, session);
        }
        // Compute the deterministic assignment against the current layout. No sends: the
        // consumers aren't connected yet. They will receive their assignment on reconnect.
        Map<ConsumerSession, ConsumerAssignment> result =
                computeAssignment(currentLayout, sessions.values());
        updateSegmentAssignmentIndex(result);
        updateConsumerStats(result);
        return result;
    }

    /**
     * Handle a layout change (split/merge). Recompute and push assignments to connected
     * consumers, then make sure the drain poller is running so any new sealed segments
     * get noticed quickly (backoff reset → next check fires at the initial delay).
     */
    public synchronized CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> onLayoutChange(
            SegmentLayout newLayout) {
        if (closed) {
            return CompletableFuture.completedFuture(Map.of());
        }
        this.currentLayout = newLayout;
        if (sessions.isEmpty()) {
            segmentAssignments.clear();
            updateConsumerStats(Map.of());
            return CompletableFuture.completedFuture(Map.of());
        }
        Map<ConsumerSession, ConsumerAssignment> result = rebalanceAndNotify(RebalanceReason.LAYOUT_CHANGE);
        // New sealed segments may have appeared — restart drain checks from the
        // initial delay rather than continuing whatever long backoff we'd settled into.
        resetAndRearmDrainPoll();
        return CompletableFuture.completedFuture(result);
    }

    /**
     * Install a drain checker on a coordinator that doesn't have one yet. Used on the
     * first STREAM register against a coordinator that was created on the
     * controller-failover restore path (where consumer type wasn't known and we
     * defaulted to "no enforcement"). No-op if a checker is already installed.
     */
    synchronized void installDrainChecker(SegmentDrainChecker checker) {
        if (closed || this.drainChecker != null || checker == null) {
            return;
        }
        this.drainChecker = checker;
        log.info().log("Drain checker installed on existing coordinator; rebalancing");
        if (!sessions.isEmpty()) {
            // Restoring STREAM ordering on reconnect is not a membership or layout change.
            rebalanceAndNotify(null);
        }
        resetAndRearmDrainPoll();
    }

    /**
     * Mark this coordinator as serving a CHECKPOINT consumer group (see {@link #checkpointGroup}).
     * Called on every CHECKPOINT register, before the registration computes the assignment.
     */
    synchronized void markCheckpointGroup() {
        checkpointGroup = true;
    }

    /**
     * Whether this subscription's consumers can share a segment by entry-bucket: it is a STREAM
     * subscription (it has a drain checker, installed at creation or on its first STREAM register)
     * with no checkpoint or compacted readers. False on the controller-failover restore path until the first
     * member registers, since the consumer type is not persisted and it may be a checkpoint group.
     */
    synchronized boolean canShareSegmentsByEntryBucket() {
        return drainChecker != null && !requiresWholeSegments(sessions.values());
    }

    private boolean requiresWholeSegments(Collection<ConsumerSession> consumers) {
        // Compacted reads cannot use the Key_Shared subscription required for entry-bucket dispatch.
        return checkpointGroup || consumers.stream().anyMatch(ConsumerSession::isReadCompacted);
    }

    /**
     * Stop the periodic drain-status poller and the grace-period timers. Called by the
     * controller on close and when it stops serving as the leader. Idempotent. Also flips a
     * {@code closed} flag so any {@link #pollDrainStatus()} iteration that's mid-flight aborts
     * its rearm step instead of leaking a task into the executor. Nothing that completes after
     * it (a drain poll, a grace timer, a registration in flight) acts on the sessions or pushes
     * an assignment, and new registrations fail: the sessions are left, persisted, to the next
     * leader.
     */
    public synchronized void close() {
        closed = true;
        consumerStatsSnapshot = ConsumerStats.EMPTY;
        assignedConsumerNames = Set.of();
        if (drainPollTask != null) {
            drainPollTask.cancel(false);
            drainPollTask = null;
        }
        sessions.values().forEach(ConsumerSession::cancelGraceTimer);
    }

    /** Segments withheld specifically for ancestor ordering, not already-drained segments. */
    synchronized Set<Long> getBlockedSegmentIds() {
        if (drainChecker == null || checkpointGroup) {
            return Set.of();
        }
        Set<Long> blocked = new HashSet<>();
        for (SegmentInfo segment : currentLayout.getAllSegments().values()) {
            if (!segment.isActive() && drainedSegmentIds.contains(segment.segmentId())) {
                continue;
            }
            if (!ancestorsDrained(segment, currentLayout)) {
                blocked.add(segment.segmentId());
            }
        }
        return Set.copyOf(blocked);
    }

    synchronized boolean isCheckpointGroup() {
        return checkpointGroup;
    }

    // --- Drain tracking ---

    /**
     * A segment, sealed or active, is assignable to consumers once every ancestor in the
     * current layout has been drained for this subscription. The ancestors hold the older
     * messages of the segment's keys: handing the segment out earlier would break per-key
     * ordering against them. Every ancestor, not just the parents: a parent can be drained
     * while its own parent is not (an empty segment has no backlog), and the segment's keys
     * can still have unread messages there. An ancestor missing from the layout was pruned,
     * so its data is gone, and so are its own ancestors (the GC prunes ancestors first).
     *
     * <p>A sealed segment stops being assignable once it is drained itself: it carries no
     * traffic, and keeping it would pin consumers to a dead segment forever (the drain
     * rebalance would spread the group across it and its successor).
     *
     * <p>If no {@link SegmentDrainChecker} was configured (e.g., the simple test
     * constructor), the parent-drain ordering is disabled and every segment is treated
     * as assignable.
     */
    private boolean isAssignable(SegmentInfo segment, SegmentLayout layout) {
        if (drainChecker == null) {
            return true;
        }
        if (!segment.isActive() && drainedSegmentIds.contains(segment.segmentId())) {
            return false;
        }
        return ancestorsDrained(segment, layout);
    }

    private boolean ancestorsDrained(SegmentInfo segment, SegmentLayout layout) {
        Map<Long, SegmentInfo> segments = layout.getAllSegments();
        Set<Long> visited = new HashSet<>();
        Deque<Long> ancestors = new ArrayDeque<>(segment.parentIds());
        while (!ancestors.isEmpty()) {
            long ancestorId = ancestors.pop();
            SegmentInfo ancestor = segments.get(ancestorId);
            if (ancestor == null || !visited.add(ancestorId)) {
                // Pruned, or already reached through another parent (after a merge).
                continue;
            }
            if (!drainedSegmentIds.contains(ancestorId)) {
                return false;
            }
            ancestors.addAll(ancestor.parentIds());
        }
        return true;
    }

    /**
     * Mark the given sealed segments as drained. Visible for testing — production code
     * goes through {@link #pollDrainStatus()}, which queries the broker.
     */
    synchronized void markSegmentsDrained(Set<Long> segmentIds) {
        if (closed) {
            return;
        }
        boolean changed = false;
        for (long id : segmentIds) {
            if (drainedSegmentIds.add(id)) {
                changed = true;
            }
        }
        if (changed) {
            // Progress: a sealed segment is now drained. Reset the backoff and re-arm so
            // the next poll lands at the initial delay — once one parent drains, others
            // on the same DAG branch often follow shortly.
            if (!sessions.isEmpty()) {
                log.info().attr("drained", segmentIds).log("Sealed segments drained, rebalancing");
                rebalanceAndNotify(RebalanceReason.SEGMENT_DRAINED);
            }
            resetAndRearmDrainPoll();
        }
    }

    /**
     * Cancel any pending drain-poll task, reset the backoff, and re-arm the poller. Used
     * on every progress event (drain detected, layout change, fresh consumer) so the
     * next check lands at {@link #drainInitialDelay} rather than at whatever long backoff
     * we'd settled into during a quiet period.
     */
    private synchronized void resetAndRearmDrainPoll() {
        drainBackoff.reset();
        if (drainPollTask != null) {
            drainPollTask.cancel(false);
            drainPollTask = null;
        }
        ensureDrainPollerRunning();
    }

    /**
     * (Re-)arm the drain poller. No-op when no {@link SegmentDrainChecker} was configured
     * or when the coordinator has been {@link #close() closed}. Each iteration
     * self-schedules the next via the {@link Backoff} so the cadence grows exponentially
     * while sealed segments stay undrained — short delays at first (a fresh EARLIEST
     * consumer typically drains the parent within seconds), capped at
     * {@link #drainMaxDelay} for long-tail backlogs.
     */
    private void ensureDrainPollerRunning() {
        if (closed || drainChecker == null) {
            return;
        }
        if (drainPollTask != null && !drainPollTask.isCancelled() && !drainPollTask.isDone()) {
            return;
        }
        long delayMs = drainBackoff.next().toMillis();
        drainPollTask = scheduler.schedule(this::pollDrainStatus, delayMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Single poll iteration: ask the drain checker about every sealed segment that isn't
     * already known to be drained, collect the newly-drained ones, and rebalance. Schedule
     * the next iteration via the backoff (or stop, if there's nothing left to check).
     */
    private void pollDrainStatus() {
        SegmentLayout layout;
        List<SegmentInfo> toCheck;
        synchronized (this) {
            drainPollTask = null;
            if (closed || drainPollInProgress || sessions.isEmpty()) {
                return;
            }
            layout = currentLayout;
            toCheck = layout.getAllSegments().values().stream()
                    .filter(seg -> !seg.isActive() && !drainedSegmentIds.contains(seg.segmentId()))
                    .toList();
            if (toCheck.isEmpty()) {
                // Every sealed segment is already drained — no need to keep polling. The
                // poller re-arms when onLayoutChange / registerConsumer adds new work.
                drainBackoff.reset();
                return;
            }
            drainPollInProgress = true;
        }

        Set<Long> newlyDrained = ConcurrentHashMap.newKeySet();
        @SuppressWarnings("rawtypes")
        CompletableFuture[] futures = new CompletableFuture[toCheck.size()];
        for (int i = 0; i < toCheck.size(); i++) {
            SegmentInfo seg = toCheck.get(i);
            futures[i] = drainChecker.isDrained(seg, subscriptionName)
                    .handle((drained, ex) -> {
                        if (ex != null) {
                            // Log at debug — drain checks happen often and transient errors
                            // (e.g., topic still being looked up) shouldn't spam.
                            log.debug().attr("segmentId", seg.segmentId())
                                    .exceptionMessage(ex)
                                    .log("Drain check failed; will retry next poll");
                            return null;
                        }
                        if (Boolean.TRUE.equals(drained)) {
                            newlyDrained.add(seg.segmentId());
                        }
                        return null;
                    });
        }
        CompletableFuture.allOf(futures).whenComplete((__, ex) -> {
            try {
                if (!newlyDrained.isEmpty()) {
                    // markSegmentsDrained resets the backoff for us.
                    markSegmentsDrained(new HashSet<>(newlyDrained));
                }
            } finally {
                synchronized (SubscriptionCoordinator.this) {
                    drainPollInProgress = false;
                    // Re-arm: undrained sealed segments still pending → keep polling, but
                    // with the next (longer) backoff if no progress was made this round.
                    ensureDrainPollerRunning();
                }
            }
        });
    }

    // --- Accessors ---

    public synchronized Set<ConsumerSession> getConsumers() {
        return Set.copyOf(sessions.values());
    }

    /** Installed before this coordinator is published. The listener must not acquire controller locks. */
    synchronized void setRebalanceListener(Consumer<RebalanceReason> listener) {
        rebalanceListener = listener;
    }

    /** Installed before publication. The scheduler runs outside this coordinator's monitor. */
    void setEvictionScheduler(Consumer<Supplier<CompletableFuture<Void>>> scheduler) {
        evictionScheduler = scheduler;
    }

    /** Collection never acquires coordination locks, computes assignments, or performs IO. */
    ConsumerStats consumerStats() {
        return consumerStatsSnapshot;
    }

    private void updateConsumerStats(Map<ConsumerSession, ConsumerAssignment> assignments) {
        Set<String> assigned = new HashSet<>();
        assignments.forEach((session, assignment) -> {
            if (!assignment.assignedSegments().isEmpty()) {
                assigned.add(session.getConsumerName());
            }
        });
        assignedConsumerNames = assigned;
        // Compute ancestor blocking on state transitions, never on a shared metrics scrape.
        blockedSegmentCount = drainChecker == null || sessions.isEmpty() ? 0
                : currentLayout.getAllSegments().values().stream()
                .filter(segment -> segment.isActive() || !drainedSegmentIds.contains(segment.segmentId()))
                .filter(segment -> !ancestorsDrained(segment, currentLayout))
                .count();
        publishConsumerStats();
    }

    private void publishConsumerStats() {
        if (closed || sessions.isEmpty()) {
            consumerStatsSnapshot = ConsumerStats.EMPTY;
            return;
        }
        long active = 0;
        long idle = 0;
        long disconnected = 0;
        for (ConsumerSession session : sessions.values()) {
            if (!session.isConnected()) {
                disconnected++;
            } else if (assignedConsumerNames.contains(session.getConsumerName())) {
                active++;
            } else {
                idle++;
            }
        }
        consumerStatsSnapshot = new ConsumerStats(active, idle, disconnected, blockedSegmentCount);
    }

    // --- Internals ---

    /**
     * Build a new {@link ConsumerSession} wired with this coordinator's grace period,
     * scheduler, logger context, and eviction callback.
     */
    private ConsumerSession newSession(String consumerName, long consumerId, TransportCnx cnx) {
        return new ConsumerSession(consumerName, consumerId, cnx, gracePeriod, scheduler,
                () -> evictExpiredConsumer(consumerName), log);
    }

    /**
     * Evict a consumer whose grace-period timer has fired. Runs on the scheduler thread.
     */
    private void evictExpiredConsumer(String consumerName) {
        ScheduledFuture<?> timer;
        synchronized (this) {
            ConsumerSession session = sessions.get(consumerName);
            if (closed || session == null || session.isConnected()) {
                return;
            }
            timer = session.getGraceTimer();
        }
        // A queued expiry must not evict a rejoined member, even if it has disconnected again.
        evictionScheduler.accept(() -> evictExpiredConsumer(consumerName, timer));
    }

    private CompletableFuture<Void> evictExpiredConsumer(String consumerName, ScheduledFuture<?> timer) {
        synchronized (this) {
            ConsumerSession session = sessions.get(consumerName);
            if (closed || session == null || session.isConnected() || session.getGraceTimer() != timer) {
                return CompletableFuture.completedFuture(null);
            }
            sessions.remove(consumerName);
            publishConsumerStats();
            log.info().attr("consumer", consumerName)
                    .log("Consumer evicted after grace period");
        }
        // Delete persisted registration outside the lock (async) and then rebalance.
        return resources.unregisterConsumerAsync(topicName, subscriptionName, consumerName)
                .exceptionally(ex -> {
                    log.warn().attr("consumer", consumerName).exception(ex)
                            .log("Failed to delete persisted registration");
                    return null;
                })
                .thenRun(() -> {
                    synchronized (this) {
                        if (closed) {
                            return;
                        }
                        if (!sessions.isEmpty()) {
                            rebalanceAndNotify(RebalanceReason.CONSUMER_EVICT);
                        } else {
                            segmentAssignments.clear();
                            updateConsumerStats(Map.of());
                            rebalanceListener.accept(RebalanceReason.CONSUMER_EVICT);
                        }
                    }
                });
    }

    private IllegalStateException notServing() {
        return new IllegalStateException("The controller no longer serves subscription " + subscriptionName
                + " of topic " + topicName);
    }

    /**
     * Compute a balanced assignment of segments to consumers.
     *
     * <p>Strategy: sort segments by hash range, then segment id (tiebreak), sort consumers by
     * name, then "segments first, entry-buckets absorb the surplus" (see the inline comment).
     * Deterministic: the same inputs always produce the same output, so a new leader recomputing
     * assignments after failover gets the same result as the old leader.
     *
     * <p><b>DAG replay.</b> The assignment includes the <em>sealed</em> segments of the
     * DAG that still have backlog. A fresh EARLIEST subscription needs to read messages
     * produced before it joined, and those may live on segments that have since been
     * sealed by a split / merge. They are read one generation at a time, by the
     * parent-drain ordering below.
     *
     * <p><b>Parent-drain ordering.</b> A segment, sealed or active, is only assigned once
     * <em>every</em> ancestor in the DAG has been drained for this subscription (tracked
     * in {@link #drainedSegmentIds}). Without this guard a consumer would be handed a
     * child immediately after a split and start receiving new messages for some key while
     * the same key's pre-split messages still sit unread on the sealed parent — breaking
     * per-key ordering. Initial segments (those with no ancestors in the layout) are
     * unaffected and assigned right away.
     *
     * <p>The client side (per-segment v4 consumer) drains a sealed-but-still-present
     * segment naturally and closes it on {@code TopicTerminated}; a sealed-and-already-
     * drained segment yields {@code TopicTerminated} immediately, so the cost of
     * including it is one short-lived v4 subscribe.
     */
    Map<ConsumerSession, ConsumerAssignment> computeAssignment(
            SegmentLayout layout, Collection<ConsumerSession> consumers) {

        if (consumers.isEmpty()) {
            return Map.of();
        }

        List<SegmentInfo> sortedSegments = layout.getAllSegments().values().stream()
                .filter(seg -> isAssignable(seg, layout))
                .sorted(Comparator.comparing(SegmentInfo::hashRange)
                        .thenComparingLong(SegmentInfo::segmentId))
                .toList();

        List<ConsumerSession> sortedConsumers = consumers.stream()
                .sorted(Comparator.comparing(ConsumerSession::getConsumerName))
                .toList();

        Map<ConsumerSession, List<ConsumerAssignment.AssignedSegment>> assignmentLists =
                new LinkedHashMap<>();
        for (ConsumerSession consumer : sortedConsumers) {
            assignmentLists.put(consumer, new ArrayList<>());
        }

        // PIP-486: "segments first, entry-buckets absorb the surplus". While consumers don't outnumber
        // segments, each whole segment goes to a single consumer for efficient single-active
        // (Exclusive) dispatch — no per-bucket pending tracking; empty bucketRanges signals the client
        // to subscribe Exclusive. Only when consumers outnumber segments does the controller fan
        // segments out by entry-bucket: each owner of a shared segment takes a contiguous slice of its
        // buckets and subscribes Key_Shared STICKY declaring exactly those ranges. A segment absorbs at
        // most bucketCount() consumers; consumers beyond the topic's total bucket capacity stay idle.
        // A CHECKPOINT group never fans out: each member reads a segment through its own Reader, so a
        // shared segment would be read in full by every sharer. Its surplus members stay idle.
        int segmentCount = sortedSegments.size();
        int consumerCount = sortedConsumers.size();
        if (consumerCount <= segmentCount || requiresWholeSegments(consumers)) {
            int consumerIndex = 0;
            for (SegmentInfo segment : sortedSegments) {
                // A legacy segment of a migrated topic is read from the persistent:// topic it wraps.
                String segmentTopic = SegmentTopicName.backingTopicName(topicName, segment);
                ConsumerSession consumer = sortedConsumers.get(consumerIndex % sortedConsumers.size());
                assignmentLists.get(consumer).add(new ConsumerAssignment.AssignedSegment(
                        segment.segmentId(), segment.hashRange(), segmentTopic, List.of()));
                consumerIndex++;
            }
        } else {
            // Per-segment owner counts: one each, then hand the surplus to segments that still have
            // bucket capacity, round-robin in segment order.
            int[] owners = new int[segmentCount];
            Arrays.fill(owners, 1);
            int surplus = consumerCount - segmentCount;
            boolean anyCapacityLeft = true;
            while (surplus > 0 && anyCapacityLeft) {
                anyCapacityLeft = false;
                for (int i = 0; i < segmentCount && surplus > 0; i++) {
                    if (owners[i] < sortedSegments.get(i).bucketCount()) {
                        owners[i]++;
                        surplus--;
                        anyCapacityLeft = true;
                    }
                }
            }
            int consumerIndex = 0;
            for (int i = 0; i < segmentCount; i++) {
                SegmentInfo segment = sortedSegments.get(i);
                String segmentTopic = SegmentTopicName.backingTopicName(topicName, segment);
                int k = owners[i];
                if (k == 1) {
                    ConsumerSession consumer = sortedConsumers.get(consumerIndex++);
                    assignmentLists.get(consumer).add(new ConsumerAssignment.AssignedSegment(
                            segment.segmentId(), segment.hashRange(), segmentTopic, List.of()));
                } else {
                    // Shared segment: every attached consumer subscribes Key_Shared declaring the
                    // segment's full (immutable) bucket boundary list — WHO owns WHICH bucket is
                    // decided broker-side by the segment dispatcher's deterministic spread, and
                    // bucket handoffs on membership changes drain broker-side too. The controller
                    // only directs membership.
                    List<HashRange> boundaries = EntryBucketSplits.ranges(segment.entryBucketSplits());
                    for (int c = 0; c < k; c++) {
                        ConsumerSession consumer = sortedConsumers.get(consumerIndex++);
                        assignmentLists.get(consumer).add(new ConsumerAssignment.AssignedSegment(
                                segment.segmentId(), segment.hashRange(), segmentTopic, boundaries));
                    }
                }
            }
            // Consumers past consumerIndex found no segment with spare bucket capacity: they keep an
            // empty assignment (idle) until the layout or the group changes.
        }

        Map<ConsumerSession, ConsumerAssignment> result = new LinkedHashMap<>();
        for (var entry : assignmentLists.entrySet()) {
            result.put(entry.getKey(), new ConsumerAssignment(
                    layout.getEpoch(), entry.getValue()));
        }
        return result;
    }

    private Map<ConsumerSession, ConsumerAssignment> rebalanceAndNotify(RebalanceReason reason) {
        Map<ConsumerSession, ConsumerAssignment> assignments =
                computeAssignment(currentLayout, sessions.values());
        updateSegmentAssignmentIndex(assignments);
        updateConsumerStats(assignments);
        if (reason != null) {
            rebalanceListener.accept(reason);
        }

        for (var entry : assignments.entrySet()) {
            entry.getKey().sendAssignmentUpdate(entry.getValue());
        }

        return assignments;
    }

    private void updateSegmentAssignmentIndex(Map<ConsumerSession, ConsumerAssignment> assignments) {
        segmentAssignments.clear();
        for (var entry : assignments.entrySet()) {
            for (ConsumerAssignment.AssignedSegment seg : entry.getValue().assignedSegments()) {
                segmentAssignments.put(seg.segmentId(), entry.getKey());
            }
        }
    }

    private Map<ConsumerSession, ConsumerAssignment> snapshotAssignments() {
        return computeAssignment(currentLayout, sessions.values());
    }

    /**
     * The assignment that would be sent right now, computed against the current layout and
     * the registered consumers (connected or within their grace period). Used by the
     * controller's stats snapshot and by unit tests.
     */
    synchronized Map<ConsumerSession, ConsumerAssignment> currentAssignment() {
        return computeAssignment(currentLayout, sessions.values());
    }
}
