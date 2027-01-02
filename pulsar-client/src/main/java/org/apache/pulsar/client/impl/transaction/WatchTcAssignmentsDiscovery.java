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
package org.apache.pulsar.client.impl.transaction;

import com.google.common.annotations.VisibleForTesting;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import lombok.CustomLog;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TransactionMetaStoreHandler;
import org.apache.pulsar.client.util.MathUtils;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.Backoff;

/**
 * Coordinator discovery via the metadata-store leader election. Opens a single
 * {@code CommandWatchTcAssignments} watch on a service-URL connection; the broker replies with the
 * full {@code partition -> leader} snapshot and re-pushes it on every leadership change. Each
 * coordinator gets one {@link TransactionMetaStoreHandler} pointed at its elected leader broker —
 * dialled through the service URL when the watch connection is proxied or the client selects an
 * advertised listener, directly otherwise (no per-coordinator lookup); when a snapshot moves a
 * coordinator's leader, the handler is retargeted.
 * Used against brokers that advertise {@code supports_tc_metadata_discovery}.
 */
@CustomLog
class WatchTcAssignmentsDiscovery implements TcDiscovery, ClientCnx.TcAssignmentsWatcherSession {

    private static final AtomicLong WATCH_ID_GENERATOR = new AtomicLong(0);

    private final PulsarClientImpl pulsarClient;
    private final long watchId = WATCH_ID_GENERATOR.incrementAndGet();
    private final Backoff reconnectBackoff;

    private final Map<Long, TransactionMetaStoreHandler> handlers;
    private final AtomicLong epoch = new AtomicLong(0);
    private volatile int parallelism;

    private final CompletableFuture<Void> initialSnapshotFuture = new CompletableFuture<>();
    // Makes close() and the publish-and-register sequence of attach() mutually exclusive, so a close()
    // that runs while attach() is in flight cannot miss the watcher that attach() registers.
    private final Object attachCloseLock = new Object();
    private volatile ClientCnx cnx;
    private volatile boolean closed;
    private volatile long initialOpenDeadline;
    private volatile boolean useProxy;

    WatchTcAssignmentsDiscovery(PulsarClientImpl pulsarClient) {
        this(pulsarClient, new ConcurrentHashMap<>());
    }

    @VisibleForTesting
    WatchTcAssignmentsDiscovery(PulsarClientImpl pulsarClient,
                                Map<Long, TransactionMetaStoreHandler> handlers) {
        this.pulsarClient = pulsarClient;
        this.handlers = handlers;
        this.reconnectBackoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(30))
                .build();
    }

    @Override
    public CompletableFuture<Void> start() {
        // Bound initial-open retries by the client's lookup timeout (fall back to operation timeout
        // when unset, mirroring TransactionMetaStoreHandler). A transient failure on the watch broker
        // (e.g. ServiceNotReady while its TC initializes) then retries rather than hard-failing
        // transaction-client startup.
        long lookupTimeoutMs = pulsarClient.getConfiguration().getLookupTimeoutMs();
        if (lookupTimeoutMs < 0) {
            lookupTimeoutMs = pulsarClient.getConfiguration().getOperationTimeoutMs();
        }
        this.initialOpenDeadline = System.currentTimeMillis() + lookupTimeoutMs;
        openWatch();
        return initialSnapshotFuture;
    }

    private void openWatch() {
        if (closed) {
            return;
        }
        pulsarClient.getTcAssignmentsWatchConnection()
                .thenAccept(this::attach)
                .exceptionally(ex -> {
                    onAttachFailure(ex);
                    return null;
                });
    }

    private void attach(ClientCnx newCnx) {
        // close() takes the same lock: either it runs first and attach() sees `closed` and leaves the
        // connection alone, or it runs after attach() has registered the watcher and removes it.
        synchronized (attachCloseLock) {
            if (closed) {
                return;
            }
            // No capability check here: getTcAssignmentsWatchConnection() fails with
            // NotSupportedException instead of returning a connection without TC discovery, and
            // onAttachFailure fails the initial open on that, or retries a later one.
            this.cnx = newCnx;
            // Behind a proxy the leader's advertised broker address isn't directly reachable; handlers
            // must dial it through the proxy. The watch connection tells us which mode we're in.
            // The snapshot carries each leader's internal-listener URL, which a client that selects an
            // advertised listener may not reach either, so that client's handlers also go through the
            // service URL, until the snapshot can carry per-listener URLs.
            this.useProxy = newCnx.isProxied()
                    || StringUtils.isNotBlank(pulsarClient.getConfiguration().getListenerName());
            newCnx.registerTcAssignmentsWatcher(watchId, this);
            newCnx.ctx().writeAndFlush(Commands.newWatchTcAssignments(watchId))
                    .addListener(writeFuture -> {
                        if (!writeFuture.isSuccess()) {
                            newCnx.removeTcAssignmentsWatcher(watchId);
                            onAttachFailure(writeFuture.cause());
                        }
                    });
        }
    }

    private void onAttachFailure(Throwable ex) {
        if (closed) {
            return;
        }
        if (!initialSnapshotFuture.isDone()) {
            // During initial open, retry retryable failures until the lookup deadline rather than
            // failing transaction-client startup outright — the probe and the watch can land on
            // different brokers, and the watch broker may be briefly not-ready.
            Throwable cause = ex instanceof java.util.concurrent.CompletionException && ex.getCause() != null
                    ? ex.getCause() : ex;
            boolean retryable = !(cause instanceof PulsarClientException)
                    || PulsarClientException.isRetriableError((PulsarClientException) cause);
            if (retryable && System.currentTimeMillis() < initialOpenDeadline) {
                log.warn().exception(cause).log("TC-assignments watch open failed; retrying");
                scheduleReconnect();
                return;
            }
            initialSnapshotFuture.completeExceptionally(
                    PulsarClientException.wrap(cause, "Failed to open TC-assignments watch"));
            return;
        }
        scheduleReconnect();
    }

    @Override
    public void onSnapshot(int newParallelism, Map<Long, String[]> leaders) {
        if (closed) {
            return;
        }
        reconnectBackoff.reset();
        this.parallelism = newParallelism;
        // Apply the full snapshot: create handlers for newly-seen coordinators, retarget existing
        // ones whose leader moved. A coordinator absent from the snapshot is mid-election; leave its
        // handler in place to retry against its last-known leader until the next snapshot.
        boolean proxy = this.useProxy;
        for (Map.Entry<Long, String[]> e : leaders.entrySet()) {
            long tcId = e.getKey();
            try {
                URI leaderUri = selectLeaderUri(e.getValue()[0], e.getValue()[1]);
                handlers.compute(tcId, (id, existing) -> {
                    if (existing == null) {
                        TransactionMetaStoreHandler handler = new TransactionMetaStoreHandler(
                                id, pulsarClient, leaderUri, proxy, new CompletableFuture<>());
                        handler.start();
                        return handler;
                    }
                    existing.retargetLeader(leaderUri, proxy);
                    return existing;
                });
            } catch (RuntimeException ex) {
                // A bad/unusable leader URL for one partition (e.g. a TLS-only leader for a non-TLS
                // client) must not abort applying the rest of the snapshot or tear down the watch.
                log.warn().attr("tcId", tcId).exception(ex)
                        .log("Skipping TC assignment with unusable leader URL");
            }
        }
        if (closed) {
            // close() may have swept the handlers before this snapshot inserted its own, which nobody
            // else would close. close() sets closed before it sweeps, and a sweep closes every handler
            // it removes, so either close() sees a handler inserted above or this check sees closed.
            closeHandlers();
        }
        if (!initialSnapshotFuture.isDone()) {
            initialSnapshotFuture.complete(null);
        }
    }

    @Override
    public void onError(ServerError error, String message) {
        log.warn().attr("error", error).attr("message", message).log("WatchTcAssignments rejected");
        if (!initialSnapshotFuture.isDone()) {
            initialSnapshotFuture.completeExceptionally(new PulsarClientException(
                    "WatchTcAssignments failed: " + error + (message != null ? " - " + message : "")));
            return;
        }
        // Post-initial error: ClientCnx has already removed this session, so no connectionClosed()
        // will fire to drive recovery. Reconnect ourselves so a transient rejection (ServiceNotReady
        // while a broker re-initializes, or transient config drift) can't freeze the watch forever.
        cnx = null;
        scheduleReconnect();
    }

    @Override
    public void connectionClosed() {
        cnx = null;
        if (closed) {
            return;
        }
        if (!initialSnapshotFuture.isDone()) {
            initialSnapshotFuture.completeExceptionally(new PulsarClientException(
                    "Connection closed before initial TC-assignments snapshot arrived"));
            return;
        }
        scheduleReconnect();
    }

    private void scheduleReconnect() {
        if (closed) {
            return;
        }
        long delayMs = reconnectBackoff.next().toMillis();
        pulsarClient.timer().newTimeout(timeout -> openWatch(), delayMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Pick the leader URL matching the client's TLS setting and parse it. Throws if no usable URL is
     * present (e.g. a non-TLS client and a TLS-only leader, or a TLS client and a plaintext-only
     * leader) — the caller skips that partition rather than tearing down the watch.
     */
    private URI selectLeaderUri(String url, String urlTls) {
        boolean tls = pulsarClient.getConfiguration().isUseTls();
        String chosen = tls ? urlTls : url;
        if (chosen == null || chosen.isBlank()) {
            throw new IllegalArgumentException("No usable leader URL (useTls=" + tls
                    + ", url=" + url + ", urlTls=" + urlTls + ")");
        }
        return URI.create(chosen);
    }

    @Override
    public TransactionMetaStoreHandler handlerForCoordinator(long tcId) {
        return handlers.get(tcId);
    }

    @Override
    public TransactionMetaStoreHandler nextHandler() {
        int n = parallelism;
        if (n <= 0) {
            return null;
        }
        // Round-robin over coordinator ids 0..parallelism-1, skipping any mid-election gap.
        for (int attempt = 0; attempt < n; attempt++) {
            long tcId = MathUtils.signSafeMod(epoch.incrementAndGet(), n);
            TransactionMetaStoreHandler handler = handlers.get(tcId);
            if (handler != null) {
                return handler;
            }
        }
        return null;
    }

    @Override
    public java.util.Collection<TransactionMetaStoreHandler> handlers() {
        return new java.util.ArrayList<>(handlers.values());
    }

    @Override
    public void close() {
        synchronized (attachCloseLock) {
            closed = true;
            ClientCnx c = cnx;
            if (c != null) {
                c.removeTcAssignmentsWatcher(watchId);
                c.ctx().writeAndFlush(Commands.newWatchTcAssignmentsClose(watchId));
            }
        }
        closeHandlers();
    }

    private void closeHandlers() {
        // Whoever removes a handler from the map closes it. A handler inserted by a concurrent
        // snapshot is therefore never dropped unclosed, which clear() would do.
        for (Long tcId : handlers.keySet()) {
            TransactionMetaStoreHandler handler = handlers.remove(tcId);
            if (handler == null) {
                continue;
            }
            try {
                handler.close();
            } catch (Exception e) {
                log.warn().exception(e).log("Close transaction meta store handler error");
            }
        }
    }
}
