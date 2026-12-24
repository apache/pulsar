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
package org.apache.pulsar.client.impl;

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.HandlerState.State;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.Backoff;

public class ConnectionHandler {
    private static final Logger LOG = Logger.get(ConnectionHandler.class);
    private static final AtomicReferenceFieldUpdater<ConnectionHandler, ClientCnx> CLIENT_CNX_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(ConnectionHandler.class, ClientCnx.class, "clientCnx");
    @SuppressWarnings("unused")
    private volatile ClientCnx clientCnx = null;
    @Getter
    @Setter
    // Since the `clientCnx` variable will be set to null at some times, it is necessary to save this value here.
    private volatile int maxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE;

    private final Logger log;
    protected final HandlerState state;
    protected final Backoff backoff;
    private static final AtomicLongFieldUpdater<ConnectionHandler> EPOCH_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ConnectionHandler.class, "epoch");
    // Start with -1L because it gets incremented before sending on the first connection
    private volatile long epoch = -1L;
    protected volatile long lastConnectionClosedTimestamp = 0L;
    private final AtomicBoolean duringConnect = new AtomicBoolean(false);
    protected final int randomKeyForSelectConnection;

    private volatile Boolean useProxy;
    // The explicit target broker for connections that bypass topic lookup (v5 TC metadata-store
    // discovery). Remembered so the error-retry path (reconnectLater) re-dials the same leader
    // instead of falling back to the service URL. Null means "use the normal lookup path".
    private volatile URI explicitHostURI;

    interface Connection {

        /**
         * @apiNote If the returned future is completed exceptionally, reconnectLater will be called.
         */
        CompletableFuture<Void> connectionOpened(ClientCnx cnx);

        /**
         *
         * @param e What error happened when tries to get a connection
         * @return If "true", the connection handler will retry to get a connection, otherwise, it stops to get a new
         * connection. If it returns "false", you should release resources that consumers/producers occupied.
         */
        default boolean connectionFailed(PulsarClientException e) {
            return true;
        }
    }

    protected Connection connection;

    protected ConnectionHandler(HandlerState state, Backoff backoff, Connection connection) {
        this.state = state;
        this.randomKeyForSelectConnection = state.client.getCnxPool().genRandomKeyToSelectCon();
        this.connection = connection;
        this.backoff = backoff;
        this.log = LOG.with()
                .attr("topic", state.topic)
                .attr("handler", state.getHandlerName())
                .attr("state", () -> state.getState())
                .build();
        CLIENT_CNX_UPDATER.set(this, null);
    }

    protected void grabCnx() {
        grabCnx(Optional.empty());
    }

    /**
     * Connect to a specific broker {@code hostURI}, routing through the proxy when {@code useProxy}
     * is true (logical = the broker, physical = the proxy) or directly otherwise. Used by the v5
     * transaction coordinator's metadata-store discovery, where the elected leader's address is
     * known but, behind a proxy, isn't directly reachable.
     */
    protected void grabCnx(URI hostURI, boolean useProxy) {
        this.useProxy = useProxy;
        this.explicitHostURI = hostURI;
        grabCnx(Optional.of(hostURI));
    }

    /**
     * Change whether later connections to the explicit host set by {@link #grabCnx(URI, boolean)}
     * go through the proxy, without connecting now. Used when the v5 transaction coordinator
     * discovery retargets a connected handler, which reconnects once its current connection closes.
     */
    void setUseProxy(boolean useProxy) {
        this.useProxy = useProxy;
    }

    protected void grabCnx(Optional<URI> hostURI) {
        if (!duringConnect.compareAndSet(false, true)) {
            log.info().log("Skip grabbing the connection since there is a pending connection");
            return;
        }

        if (CLIENT_CNX_UPDATER.get(this) != null) {
            log.warn().log("Client cnx already set, ignoring reconnection request");
            return;
        }

        if (!isValidStateForReconnection()) {
            // Ignore connection closed when we are shutting down
            log.info("Ignoring reconnection request");
            return;
        }

        try {
            CompletableFuture<ClientCnx> cnxFuture;
            if (hostURI.isPresent() && useProxy != null) {
                URI uri = hostURI.get();
                InetSocketAddress address = InetSocketAddress.createUnresolved(uri.getHost(), uri.getPort());
                if (useProxy) {
                    cnxFuture = state.client.getProxyConnection(address, randomKeyForSelectConnection);
                } else {
                    cnxFuture = state.client.getConnection(address, address, randomKeyForSelectConnection);
                }
            } else if (state.redirectedClusterURI != null) {
                if (state.topic == null) {
                    InetSocketAddress address = InetSocketAddress.createUnresolved(state.redirectedClusterURI.getHost(),
                            state.redirectedClusterURI.getPort());
                    cnxFuture = state.client.getConnection(address, address, randomKeyForSelectConnection);
                } else {
                    // once, client receives redirection url, client has to perform lookup on migrated
                    // cluster to find the broker that owns the topic and then create connection.
                    // below method, performs the lookup for a given topic and then creates connection
                    cnxFuture = state.client.getConnection(state.topic, (state.redirectedClusterURI.toString()));
                }
            } else if (state.topic == null) {
                cnxFuture = state.client.getConnectionToServiceUrl();
            } else {
                cnxFuture = state.client.getConnection(state.topic, randomKeyForSelectConnection).thenApply(
                        connectionResult -> {
                            useProxy = connectionResult.getRight();
                            return connectionResult.getLeft();
                        });
            }
            cnxFuture.thenCompose(cnx -> connection.connectionOpened(cnx))
                    .thenAccept(__ -> duringConnect.set(false))
                    .exceptionally(this::handleConnectionError);
        } catch (Throwable t) {
            log.warn().exception(t)
                    .log("Exception thrown while getting connection");
            reconnectLater(t);
        }
    }

    private Void handleConnectionError(Throwable exception) {
        boolean toRetry = true;
        try {
            log.warn().exceptionMessage(exception)
                    .log("Error connecting to broker");
            if (exception instanceof PulsarClientException) {
                toRetry = connection.connectionFailed((PulsarClientException) exception);
            } else if (exception.getCause() instanceof PulsarClientException) {
                toRetry = connection.connectionFailed((PulsarClientException) exception.getCause());
            } else {
                toRetry = connection.connectionFailed(new PulsarClientException(exception));
            }
        } catch (Throwable throwable) {
            log.error().exception(throwable)
                    .log("Unexpected exception after the connection");
        }
        if (toRetry) {
            reconnectLater(exception);
        }
        return null;
    }

    void reconnectLater(Throwable exception) {
        CLIENT_CNX_UPDATER.set(this, null);
        duringConnect.set(false);
        if (!isValidStateForReconnection()) {
            log.info("Ignoring reconnection request");
            return;
        }
        long delayMs = backoff.next().toMillis();
        log.warn().exceptionMessage(exception)
                .attr("delaySec", delayMs / 1000.0)
                .log("Could not get connection to broker - Will try again");
        if (state.changeToConnecting()) {
            state.client.timer().newTimeout(timeout -> {
                log.info("Reconnecting after connection was closed");
                // Re-dial the explicit leader target (v5 TC discovery) if set; otherwise the normal
                // lookup path. Without this, a first-attempt failure during failover would fall back
                // to the service URL and never reach the partition's new leader.
                URI target = explicitHostURI;
                if (target != null) {
                    grabCnx(Optional.of(target));
                } else {
                    grabCnx();
                }
            }, delayMs, TimeUnit.MILLISECONDS);
        } else {
            log.info("Ignoring reconnection request");
        }
    }

    public void connectionClosed(ClientCnx cnx) {
        connectionClosed(cnx, Optional.empty(), Optional.empty());
    }

    public void connectionClosed(ClientCnx cnx, Optional<Long> initialConnectionDelayMs, Optional<URI> hostUrl) {
        lastConnectionClosedTimestamp = System.currentTimeMillis();
        duringConnect.set(false);
        // Only handlers already pinned to an explicit host (v5 TC metadata-store discovery) update
        // the pin here, so a later first-attempt failure (reconnectLater) re-dials the current
        // leader rather than falling back to the service URL. For lookup-based handlers
        // (producers/consumers), the broker-assigned redirect in hostUrl may be wrong or stale:
        // it is honored for the immediate reconnect attempt below only, and retries after a
        // failure go through a fresh topic lookup instead of staying pinned to it.
        if (explicitHostURI != null) {
            hostUrl.ifPresent(uri -> this.explicitHostURI = uri);
        }
        state.client.getCnxPool().releaseConnection(cnx);
        if (CLIENT_CNX_UPDATER.compareAndSet(this, cnx, null)) {
            if (!state.changeToConnecting()) {
                log.info("Ignoring reconnection request");
                return;
            }
            long delayMs = initialConnectionDelayMs.orElseGet(() -> backoff.next().toMillis());
            log.info().attr("connection", cnx.channel())
                    .attr("delaySec", delayMs / 1000.0)
                    .attr("hostUrl", hostUrl.orElse(null))
                    .log("Closed connection - Will try again");
            state.client.timer().newTimeout(timeout -> {
                log.info().attr("delaySec", delayMs / 1000.0)
                        .attr("hostUrl", hostUrl.orElse(null))
                        .log("Reconnecting after timeout");
                grabCnx(hostUrl);
            }, delayMs, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * Reconnects a handler that is ready again after {@link #connectionClosed} ignored a disconnection because of the
     * state at that time. Does nothing if the handler has a connection or is already reconnecting.
     */
    void reconnectIfDisconnected() {
        // connectionClosed clears the connection before it checks the state, and the caller has set the state to Ready
        // before this check. If both run at the same time, at least one of them schedules the reconnection.
        if (cnx() == null && state.compareAndSetState(State.Ready, State.Connecting)) {
            long delayMs = backoff.next().toMillis();
            log.info().attr("delaySec", delayMs / 1000.0)
                    .log("Connection was closed while the handler was closing - Will try again");
            state.client.timer().newTimeout(timeout -> grabCnx(Optional.ofNullable(explicitHostURI)),
                    delayMs, TimeUnit.MILLISECONDS);
        }
    }

    protected void resetBackoff() {
        backoff.reset();
    }

    public ClientCnx cnx() {
        return CLIENT_CNX_UPDATER.get(this);
    }

    protected void setClientCnx(ClientCnx clientCnx) {
        CLIENT_CNX_UPDATER.set(this, clientCnx);
    }

    /**
     * Update the {@link ClientCnx} for the class, then increment and get the epoch value. The epoch identifies the
     * connection attempt, see {@link #isSupersededAttempt}.
     * @param clientCnx - the new {@link ClientCnx}
     * @return the epoch value to use for this pair of {@link ClientCnx} and handler
     */
    protected long switchClientCnx(ClientCnx clientCnx) {
        setClientCnx(clientCnx);
        return EPOCH_UPDATER.incrementAndGet(this);
    }

    /**
     * Whether the connection attempt that {@link #switchClientCnx} started on {@code cnx} with {@code epoch} has been
     * superseded: the handler has since been disconnected from {@code cnx}, or has started another attempt. The
     * response to a superseded attempt can arrive after the handler is connected again, so it must not change the
     * handler.
     */
    boolean isSupersededAttempt(ClientCnx cnx, long epoch) {
        return cnx() != cnx || getEpoch() != epoch;
    }

    /**
     * Ends the connection attempt that {@link #switchClientCnx} started on {@code cnx} with {@code epoch}, if it is
     * still the current one, and tells whether it was. The handler is then left without a connection, so a
     * disconnection from {@code cnx} no longer reconnects it: only completing the failed attempt does. The caller
     * must hold the lock under which it calls {@link #switchClientCnx}.
     */
    boolean endAttempt(ClientCnx cnx, long epoch) {
        return getEpoch() == epoch && CLIENT_CNX_UPDATER.compareAndSet(this, cnx, null);
    }

    @VisibleForTesting
    public boolean isValidStateForReconnection() {
        State state = this.state.getState();
        switch (state) {
            case Uninitialized:
            case Connecting:
            case RegisteringSchema:
            case Ready:
                // Ok
                return true;

            case Closing:
            case Closed:
            case Failed:
            case ProducerFenced:
            case Terminated:
                return false;
        }
        return false;
    }

    public long getEpoch() {
        return epoch;
    }
}
