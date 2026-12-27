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
package org.apache.pulsar.client.impl.v5;

import io.github.merlimat.slog.Logger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.ScalableConsumerSession;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.api.proto.ScalableAssignedSegment;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.util.Backoff;

/**
 * Client-side session for a scalable-topic consumer (Stream or Checkpoint).
 *
 * <p>Sends a {@code CommandScalableTopicSubscribe} on attach, awaits the initial
 * {@link ScalableConsumerAssignment}, and then accepts pushed updates via
 * {@link #onAssignmentUpdate}. The current assignment is exposed as a list of
 * {@link ActiveSegment} entries (segmentId, hashRange, segmentTopic) so the consumer
 * implementations can use the same segment-attach plumbing they already have.
 *
 * <p>Mirrors {@link DagWatchClient} in shape; the wire path is different — subscribe
 * is request/response (matched by request id) and updates are tagged with the
 * client-chosen consumer id.
 *
 * <p><b>Reconnect.</b> On {@link #connectionClosed} after the initial assignment has
 * arrived, the session re-runs lookup → connect → register → subscribe with backoff
 * and feeds the response back through {@link #onAssignmentUpdate}. Within the
 * controller's grace period the broker re-attaches the existing registration and
 * returns the same assignment (no listener-visible change); past grace the controller
 * rebalances and the listener applies the diff.
 */
final class ScalableConsumerClient implements ScalableConsumerSession, AutoCloseable {

    private static final Logger LOG = Logger.get(ScalableConsumerClient.class);
    private final Logger log;

    private final PulsarClientImpl v4Client;
    private final TopicName topicName;
    private final String subscription;
    private final String consumerName;
    private final long consumerId;
    private final ScalableConsumerType consumerType;
    /** When false, the DAG lookup must not auto-create the scalable topic if it's missing. Namespace
     *  (multi-topic) consumers set this false so a deleted topic isn't resurrected by a per-topic
     *  attach or reconnect. */
    private final boolean createIfMissing;
    private final boolean readCompacted;
    private final Backoff reconnectBackoff;

    private final AtomicReference<List<ActiveSegment>> currentAssignment =
            new AtomicReference<>(List.of());
    private volatile long currentEpoch = -1L;
    private final CompletableFuture<List<ActiveSegment>> initialAssignmentFuture =
            new CompletableFuture<>();
    private volatile AssignmentChangeListener listener;
    /**
     * The assignment the listener was last handed: at first the initial assignment, which the caller of
     * {@link #start} applies itself before setting the listener.
     */
    private volatile List<ActiveSegment> notifiedAssignment;
    /** Calls to {@link #notifyListener} not served yet; see there. */
    private final AtomicInteger pendingNotifications = new AtomicInteger();
    private volatile ClientCnx cnx;
    private volatile boolean closed = false;
    /**
     * Every subscribe attempt still in flight; close() awaits <em>all</em> of them before
     * unsubscribing (a single last-attempt slot can be overwritten when two reconnect
     * attempts overlap, letting the older one register after the unsubscribe was sent).
     */
    private final Set<CompletableFuture<ScalableConsumerAssignment>> inFlightSubscribes =
            ConcurrentHashMap.newKeySet();
    /** Collapses concurrent reconnect triggers (request failure + connectionClosed) into one. */
    private final AtomicBoolean reconnectPending = new AtomicBoolean(false);

    ScalableConsumerClient(PulsarClientImpl v4Client,
                           TopicName topicName,
                           String subscription,
                           String consumerName,
                           ScalableConsumerType consumerType) {
        this(v4Client, topicName, subscription, consumerName, consumerType, true, false);
    }

    ScalableConsumerClient(PulsarClientImpl v4Client,
                           TopicName topicName,
                           String subscription,
                           String consumerName,
                           ScalableConsumerType consumerType,
                           boolean createIfMissing, boolean readCompacted) {
        this.readCompacted = readCompacted;
        this.v4Client = v4Client;
        this.topicName = topicName;
        this.subscription = subscription;
        this.consumerName = consumerName;
        this.consumerId = v4Client.newConsumerId();
        this.consumerType = consumerType;
        this.createIfMissing = createIfMissing;
        this.reconnectBackoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(30))
                .build();
        this.log = LOG.with()
                .attr("topic", topicName)
                .attr("subscription", subscription)
                .attr("consumerName", consumerName)
                .attr("consumerId", consumerId)
                .build();
    }

    /**
     * Resolve the controller-leader broker URL via a DAG-watch lookup, open a
     * connection to it directly (no v4 topic lookup — scalable topic URIs aren't
     * resolvable through the v4 lookup service), then send the subscribe command and
     * complete with the initial assignment.
     */
    CompletableFuture<List<ActiveSegment>> start() {
        connectAndSubscribe()
                .thenAccept(assignment -> {
                    List<ActiveSegment> segments = applyAssignment(assignment);
                    // No listener is set yet: the caller applies the initial assignment itself, then sets
                    // the listener for the ones that follow.
                    notifiedAssignment = segments;
                    log.info().attr("epoch", currentEpoch)
                            .attr("segments", segments.size())
                            .log("Initial assignment received");
                    initialAssignmentFuture.complete(segments);
                })
                .exceptionally(ex -> {
                    initialAssignmentFuture.completeExceptionally(ex);
                    return null;
                });
        return initialAssignmentFuture;
    }

    /**
     * Open a connection to the controller, register this session, and send the
     * subscribe command. Resolves with the assignment returned by the controller, or
     * fails if any step (lookup, connect, write, or response) fails.
     */
    private CompletableFuture<ScalableConsumerAssignment> connectAndSubscribe() {
        CompletableFuture<ScalableConsumerAssignment> result = new CompletableFuture<>();
        // Registered before the closed-flag check below: close() chains its clean unsubscribe
        // on every attempt in this set, so either an attempt observes closed and never
        // subscribes, or close() observes the attempt and waits for its outcome — never an
        // unsubscribe that overtakes an in-flight registration (which would no-op and leave a
        // ghost registration behind). Settled attempts drop out; their registrations, if any,
        // already exist and are covered by the unsubscribe that follows.
        inFlightSubscribes.add(result);
        result.whenComplete((__, ___) -> inFlightSubscribes.remove(result));

        DagWatchClient watch = new DagWatchClient(v4Client, topicName, createIfMissing);
        watch.start()
                .thenCompose(layout -> {
                    if (watch.isUsingProxy()) {
                        // Behind a proxy the controller's advertised address isn't reachable
                        // directly. Pair to any broker through the proxy; that broker forwards the
                        // subscribe to the controller and relays assignment updates back.
                        log.debug().log("Connecting through proxy to any broker for subscribe");
                        return v4Client.getAnyBrokerProxyConnection();
                    }
                    String controllerUrl = layout.controllerBrokerUrl();
                    if (controllerUrl == null || controllerUrl.isEmpty()) {
                        // Controller leader election hasn't completed yet (or the broker
                        // doesn't advertise the URL). Fall back to the configured
                        // service URL — any broker will forward the subscribe request
                        // to the controller via getOrCreateController.
                        log.info()
                                .log("Layout has no controller URL; connecting to service URL");
                        return v4Client.getConnectionToServiceUrl();
                    }
                    URI uri = URI.create(controllerUrl);
                    InetSocketAddress addr = InetSocketAddress.createUnresolved(
                            uri.getHost(), uri.getPort());
                    return v4Client.getConnection(addr, addr,
                            v4Client.getCnxPool().genRandomKeyToSelectCon());
                })
                .whenComplete((cnx, ex) -> {
                    // Close the watch session as soon as we have the controller URL —
                    // the controller pushes assignment updates directly, so we don't
                    // need a long-lived layout watch on this consumer.
                    watch.close();
                })
                .thenAccept(cnx -> {
                    if (closed) {
                        result.completeExceptionally(
                                new PulsarClientException.AlreadyClosedException("Session closed"));
                        return;
                    }
                    this.cnx = cnx;
                    if (!cnx.isSupportsScalableTopics()) {
                        result.completeExceptionally(
                                new PulsarClientException.FeatureNotSupportedException(
                                        "Broker does not support scalable topics",
                                        PulsarClientException.FailedFeatureCheck.SupportsScalableTopics));
                        return;
                    }
                    cnx.registerScalableConsumerSession(consumerId, this);

                    long requestId = v4Client.newRequestId();
                    cnx.<ScalableConsumerAssignment>sendScalableSessionRequest(
                                    Commands.newScalableTopicSubscribe(
                                            requestId,
                                            watch.topicName().toString(),
                                            subscription,
                                            consumerName,
                                            consumerId,
                                            consumerType, readCompacted),
                                    requestId)
                            .whenComplete((assignment, ex) -> {
                                if (ex != null) {
                                    // Write failure, error response, or request timeout: the
                                    // broker holds no push route for us, so drop the local
                                    // session registration too (retries re-register).
                                    cnx.removeScalableConsumerSession(consumerId);
                                    result.completeExceptionally(ex);
                                } else {
                                    result.complete(assignment);
                                }
                            });
                })
                .exceptionally(ex -> {
                    result.completeExceptionally(ex);
                    return null;
                });
        return result;
    }

    @Override
    public void onAssignmentUpdate(ScalableConsumerAssignment assignment) {
        if (closed) {
            return;
        }
        long epoch = assignment.getLayoutEpoch();
        if (epoch < currentEpoch) {
            log.info().attr("staleEpoch", epoch).attr("currentEpoch", currentEpoch)
                    .log("Ignoring stale assignment update");
            return;
        }
        applyAssignment(assignment);
    }

    /**
     * Update the current assignment + epoch and notify the listener. Returns the new
     * segment list. Caller is responsible for the staleness check; this method always
     * applies what it's given.
     */
    private List<ActiveSegment> applyAssignment(ScalableConsumerAssignment assignment) {
        long epoch = assignment.getLayoutEpoch();
        List<ActiveSegment> newSegments = toSegmentList(assignment);
        currentAssignment.set(newSegments);
        currentEpoch = epoch;
        log.info().attr("epoch", epoch).attr("segments", newSegments.size())
                .log("Assignment updated");
        notifyListener();
        return newSegments;
    }

    /**
     * Hand the listener the current assignment if it hasn't had it yet. Both the I/O thread, on every
     * update, and {@link #setListener} call this, so the listener calls are serialized here without
     * holding a lock while the listener runs: the call that finds no other in progress delivers, and
     * delivers again for each call made meanwhile. The listener gets the assignments in order and the
     * current one last, skipping any replaced before it could be delivered.
     */
    private void notifyListener() {
        if (pendingNotifications.getAndIncrement() != 0) {
            return;
        }
        do {
            AssignmentChangeListener l = listener;
            List<ActiveSegment> segments = currentAssignment.get();
            List<ActiveSegment> previous = notifiedAssignment;
            if (l != null && segments != previous) {
                notifiedAssignment = segments;
                try {
                    l.onAssignmentChange(segments, previous);
                } catch (Throwable e) {
                    // Not just Exception: whatever escapes this loop leaves pendingNotifications above zero,
                    // and nothing would be delivered after it.
                    log.error().exception(e).log("Error in assignment change listener");
                }
            }
        } while (pendingNotifications.decrementAndGet() != 0);
    }

    @Override
    public void connectionClosed() {
        log.warn("Scalable consumer session connection closed");
        cnx = null;
        if (closed) {
            return;
        }
        if (!initialAssignmentFuture.isDone()) {
            // Initial subscribe never completed: surface the failure to the caller
            // rather than retrying silently. The application chose to fail the
            // subscribe, so failing here matches that expectation.
            initialAssignmentFuture.completeExceptionally(
                    new PulsarClientException("Connection closed before initial assignment arrived"));
            return;
        }
        scheduleReconnect();
    }

    private void scheduleReconnect() {
        if (closed) {
            return;
        }
        // A connection drop triggers this twice (the failed pending request and the
        // connectionClosed callback); collapse to a single scheduled attempt so two
        // overlapping connectAndSubscribe() calls never run.
        if (!reconnectPending.compareAndSet(false, true)) {
            return;
        }
        long delayMs = reconnectBackoff.next().toMillis();
        log.info().attr("delayMs", delayMs).log("Scheduling reconnect");
        v4Client.timer().newTimeout(timeout -> reconnect(),
                delayMs, TimeUnit.MILLISECONDS);
    }

    private void reconnect() {
        reconnectPending.set(false);
        if (closed) {
            return;
        }
        connectAndSubscribe()
                .thenAccept(assignment -> {
                    if (closed) {
                        return;
                    }
                    // Feed the response through the standard update path so the
                    // listener gets the diff. Within grace this is a no-op (same
                    // segments); past grace the controller has rebalanced and the
                    // listener attaches/detaches accordingly.
                    onAssignmentUpdate(assignment);
                    reconnectBackoff.reset();
                    log.info().log("Reconnect succeeded");
                })
                .exceptionally(ex -> {
                    log.warn().exceptionMessage(ex).log("Reconnect failed; will retry");
                    scheduleReconnect();
                    return null;
                });
    }

    private static List<ActiveSegment> toSegmentList(ScalableConsumerAssignment assignment) {
        List<ActiveSegment> segments = new ArrayList<>(assignment.getSegmentsCount());
        for (int i = 0; i < assignment.getSegmentsCount(); i++) {
            ScalableAssignedSegment s = assignment.getSegmentAt(i);
            // PIP-486: the entry-bucket hash ranges this consumer owns within the segment (empty =
            // the whole segment). Drives Shared vs Key_Shared STICKY when subscribing to the segment.
            List<HashRange> ownedBucketRanges = new ArrayList<>(s.getBucketRangesCount());
            for (int j = 0; j < s.getBucketRangesCount(); j++) {
                var range = s.getBucketRangeAt(j);
                ownedBucketRanges.add(HashRange.of(range.getStart(), range.getEnd()));
            }
            segments.add(new ActiveSegment(
                    s.getSegmentId(),
                    HashRange.of((int) s.getHashStart(), (int) s.getHashEnd()),
                    s.getSegmentTopic(),
                    /*legacyTopicName*/ null,
                    /*entryBucketSplits, producer-only*/ List.of(),
                    ownedBucketRanges));
        }
        return Collections.unmodifiableList(segments);
    }

    List<ActiveSegment> currentAssignment() {
        return currentAssignment.get();
    }

    /**
     * Set the listener for the assignments that follow the initial one, which {@link #start} completes
     * with and the caller applies itself first. An assignment that arrived meanwhile is handed to the
     * listener right away: the controller pushes each assignment only once, and there is no periodic
     * refresh to recover it. It may be one the caller already applied; appliers are idempotent.
     */
    void setListener(AssignmentChangeListener listener) {
        this.listener = listener;
        notifyListener();
    }

    long consumerId() {
        return consumerId;
    }

    /**
     * Test hook: forcibly close the underlying broker channel to simulate a network
     * drop. The cnx layer will fire {@link #connectionClosed()} which triggers the
     * automatic reconnect path. Reached via reflection from cross-module tests.
     */
    void forceCloseConnectionForTesting() {
        ClientCnx c = cnx;
        if (c != null) {
            c.ctx().channel().close();
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Deregister the local session immediately and unconditionally (as before the clean
        // leave existed): the subscribe response routes through pendingRequests, not through
        // the session registry, so nothing here needs to wait — and waiting on a subscribe
        // that is never answered would retain the closed session (and pin the pooled
        // connection non-idle) for the connection's lifetime.
        ClientCnx c = cnx;
        if (c != null) {
            c.removeScalableConsumerSession(consumerId);
        }
        // Clean leave: tell the controller to unregister this consumer and rebalance the group
        // immediately, instead of holding the registration for the disconnect grace period (the
        // controller connection is pooled, so closing this consumer does not close the channel
        // and the broker would otherwise never notice the departure while the client lives).
        // Chained on every in-flight subscribe attempt so the unsubscribe can never overtake a
        // registration (the broker records it before sending the subscribe response). Sent even
        // when a subscribe failed — the command is idempotent, and skipping on a razor-edge
        // failure would risk leaving a registration behind. Best-effort throughout: on any
        // failure the grace period remains the fallback for the eventual real disconnect.
        CompletableFuture<?>[] pending = inFlightSubscribes.toArray(CompletableFuture[]::new);
        if (pending.length == 0) {
            sendUnsubscribe();
        } else {
            CompletableFuture.allOf(pending).whenComplete((__, ___) -> sendUnsubscribe());
        }
    }

    private void sendUnsubscribe() {
        ClientCnx c = cnx;
        if (c == null) {
            return;
        }
        c.removeScalableConsumerSession(consumerId);
        try {
            long requestId = v4Client.newRequestId();
            c.<Void>sendScalableSessionRequest(
                            Commands.newScalableTopicUnsubscribe(requestId, consumerId), requestId)
                    .exceptionally(ex -> {
                        log.debug().exceptionMessage(ex)
                                .log("Clean unsubscribe failed; relying on the grace period");
                        return null;
                    });
        } catch (Exception e) {
            log.debug().exceptionMessage(e)
                    .log("Clean unsubscribe failed; relying on the grace period");
        }
    }

    interface AssignmentChangeListener {
        void onAssignmentChange(List<ActiveSegment> newSegments, List<ActiveSegment> oldSegments);
    }
}
