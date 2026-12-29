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
import io.netty.buffer.ByteBuf;
import io.netty.util.Recycler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.CustomLog;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandNewTxnResponse;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.Subscription;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.TxnPropertyLimits;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;

/**
 * Handler for transaction meta store.
 */
@CustomLog
public class TransactionMetaStoreHandler extends HandlerState
        implements ConnectionHandler.Connection, Closeable, TimerTask {

    // Completes the futures of requests failed on close. A blocked callback must not hold back the other
    // futures, so use the common pool only when it has more than one worker; otherwise use a thread per task, as
    // CompletableFuture's default async executor does on Java 21. On Java 25 that executor is always the common
    // pool, which has a single worker on a host with 2 CPUs.
    private static final Executor CLOSE_FAILURE_EXECUTOR = ForkJoinPool.getCommonPoolParallelism() > 1
            ? ForkJoinPool.commonPool()
            : task -> {
                Thread thread = new Thread(task, "pulsar-txn-close-failure");
                thread.setDaemon(true);
                thread.start();
            };

    private final long transactionCoordinatorId;
    private final ConnectionHandler connectionHandler;
    private final ConcurrentLongHashMap<OpBase<?>> pendingRequests =
            ConcurrentLongHashMap.<OpBase<?>>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    private final ConcurrentLinkedQueue<RequestTime> timeoutQueue;

    protected final Timer timer;
    private final ExecutorService internalPinnedExecutor;

    private static class RequestTime {
        final long creationTimeMs;
        final long requestId;

        public RequestTime(long creationTime, long requestId) {
            this.creationTimeMs = creationTime;
            this.requestId = requestId;
        }
    }

    private final boolean blockIfReachMaxPendingOps;
    private final Semaphore semaphore;

    private Timeout requestTimeout;

    private final CompletableFuture<Void> connectFuture;
    private final long lookupDeadline;
    private final AtomicInteger previousExceptionCount = new AtomicInteger();

    // Metadata-store discovery (watch mode): the elected leader broker for this coordinator and
    // whether it must be reached through the proxy. Null leaderUri means assign-topic mode.
    private volatile URI leaderUri;
    private volatile boolean useProxy;
    private final boolean scalable;



    public TransactionMetaStoreHandler(long transactionCoordinatorId, PulsarClientImpl pulsarClient, String topic,
                                       CompletableFuture<Void> connectFuture) {
        this(transactionCoordinatorId, pulsarClient, topic, null, false, connectFuture);
    }

    /**
     * Construct a handler that connects to a fixed leader broker (metadata-store discovery) rather
     * than resolving a coordinator via an assign-topic lookup. The leader address is dialled
     * through the proxy when {@code useProxy} is true (the broker URL isn't directly reachable
     * behind a proxy) or directly otherwise. Use {@link #retargetLeader} when the elected leader
     * changes.
     */
    public TransactionMetaStoreHandler(long transactionCoordinatorId, PulsarClientImpl pulsarClient,
                                       URI leaderUri, boolean useProxy,
                                       CompletableFuture<Void> connectFuture) {
        this(transactionCoordinatorId, pulsarClient, null, leaderUri, useProxy, connectFuture);
    }

    private TransactionMetaStoreHandler(long transactionCoordinatorId, PulsarClientImpl pulsarClient, String topic,
                                        URI leaderUri, boolean useProxy,
                                        CompletableFuture<Void> connectFuture) {
        super(pulsarClient, topic);
        this.leaderUri = leaderUri;
        this.useProxy = useProxy;
        // A handler built with a fixed leader URI is a v5 (metadata-store discovery) handler; one
        // built with a topic name is a legacy v4 handler. The flag routes each command to the
        // matching coordinator on the broker so v4 and v5 clients coexist.
        this.scalable = leaderUri != null;
        this.transactionCoordinatorId = transactionCoordinatorId;
        this.timeoutQueue = new ConcurrentLinkedQueue<>();
        this.blockIfReachMaxPendingOps = true;
        this.semaphore = new Semaphore(1000);
        this.requestTimeout = pulsarClient.timer().newTimeout(this,
                pulsarClient.getConfiguration().getOperationTimeoutMs(), TimeUnit.MILLISECONDS);
        this.connectionHandler = new ConnectionHandler(
            this,
            Backoff.builder()
                .initialDelay(Duration.ofNanos(pulsarClient.getConfiguration()
                        .getInitialBackoffIntervalNanos()))
                .maxBackoff(Duration.ofNanos(pulsarClient.getConfiguration().getMaxBackoffIntervalNanos()))
                .mandatoryStop(Duration.ofMillis(100))
                .build(),
            this);
        this.connectFuture = connectFuture;
        this.internalPinnedExecutor = pulsarClient.getInternalExecutorService();
        this.timer = pulsarClient.timer();
        this.lookupDeadline = System.currentTimeMillis() + client.getConfiguration().getLookupTimeoutMs();
    }

    public void start() {
        if (leaderUri != null) {
            // Metadata-store discovery: dial the elected leader (through the proxy if needed).
            this.connectionHandler.grabCnx(leaderUri, useProxy);
        } else {
            // Assign-topic discovery: resolve the coordinator via a topic lookup.
            this.connectionHandler.grabCnx();
        }
    }

    @Override
    public boolean connectionFailed(PulsarClientException exception) {
        boolean nonRetriableError = !PulsarClientException.isRetriableError(exception);
        // A metadata-discovery client is ready once its assignment watch opens, before every
        // partition handler has connected. Keep a transiently unavailable partition reconnectable
        // for that watch's lifetime; each queued operation still has its own bounded timeout.
        // Legacy discovery waits for this connect future, so retain its initial lookup deadline.
        boolean timeout = !scalable && System.currentTimeMillis() > lookupDeadline;
        if (nonRetriableError || timeout) {
            exception.setPreviousExceptionCount(previousExceptionCount);
            if (connectFuture.completeExceptionally(exception)) {
                if (nonRetriableError) {
                    log.error().attr("transactionCoordinatorId", transactionCoordinatorId)
                            .exception(exception)
                            .log("Transaction meta handler failed.");
                } else {
                    log.error().attr("transactionCoordinatorId", transactionCoordinatorId)
                            .exception(exception)
                            .log("Transaction meta handler with transaction"
                                    + " coordinator id connection failed"
                                    + " after timeout");
                }
                setState(State.Failed);
                return false;
            }
        } else {
            previousExceptionCount.getAndIncrement();
        }
        return true;
    }

    @Override
    public CompletableFuture<Void> connectionOpened(ClientCnx cnx) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            log.info().attr("transactionCoordinatorId", transactionCoordinatorId)
                    .log("Transaction meta handler with transaction coordinator id connection opened.");

            State state = getState();
            if (state == State.Closing || state == State.Closed) {
                setState(State.Closed);
                failPendingRequest();
                future.complete(null);
                return;
            }

            // if broker protocol version < 19, don't send TcClientConnectRequest to broker.
            if (cnx.getRemoteEndpointProtocolVersion() > ProtocolVersion.v18.getValue()) {
                long requestId = client.newRequestId();
                ByteBuf request =
                        Commands.newTcClientConnectRequest(transactionCoordinatorId, requestId, scalable);

                cnx.sendRequestWithId(request, requestId).thenRun(() -> {
                    internalPinnedExecutor.execute(() -> {
                        log.info().attr("transactionCoordinatorId", transactionCoordinatorId)
                                .log("Transaction coordinator client connect success! tcId");
                        if (registerToConnection(cnx)) {
                            this.connectionHandler.resetBackoff();
                            resendPendingRequests();
                        }
                        future.complete(null);
                    });
                }).exceptionally((e) -> {
                    internalPinnedExecutor.execute(() -> {
                        log.error().attr("transactionCoordinatorId", transactionCoordinatorId)
                                .exception(e.getCause())
                                .log("Transaction coordinator client connect fail! tcId");
                        if (getState() == State.Closing || getState() == State.Closed
                                || e.getCause() instanceof PulsarClientException.NotAllowedException) {
                            // Don't close a pooled connection shared with producers and consumers; this only
                            // closes it when pooling is disabled and the connection belongs to this handler.
                            client.getCnxPool().releaseConnection(cnx);
                            setState(State.Closed);
                            connectFuture.completeExceptionally(e.getCause());
                            future.complete(null);
                        } else {
                            future.completeExceptionally(e.getCause());
                        }
                    });
                    return null;
                });
            } else {
                log.warn().attr("version", cnx.getRemoteEndpointProtocolVersion())
                        .log("Can not connect to the transaction coordinator"
                                + " because the protocol version is"
                                + " lower than 19");
                if (registerToConnection(cnx)) {
                    resendPendingRequests();
                }
                future.complete(null);
            }
        });
        return future;
    }

    private boolean registerToConnection(ClientCnx cnx) {
        if (changeToReadyState()) {
            connectionHandler.setClientCnx(cnx);
            cnx.registerTransactionMetaStoreHandler(transactionCoordinatorId, this);
            connectFuture.complete(null);
            return true;
        } else {
            State state = getState();
            client.getCnxPool().releaseConnection(cnx);
            connectFuture.completeExceptionally(
                    new IllegalStateException("Failed to change the state from " + state + " to Ready"));
            return false;
        }
    }

    private void resendPendingRequests() {
        // this method is executed in internalPinnedExecutor.
        List<Long> failedRequestIds = new ArrayList<>();
        pendingRequests.forEach((requestId, op) -> {
            if (!checkStateAndSendRequest(op)) {
                // The op has been completed and recycled, it must not stay in pendingRequests.
                failedRequestIds.add(requestId);
            }
        });
        failedRequestIds.forEach(pendingRequests::remove);
    }

    private void failPendingRequest() {
        // this method is executed in internalPinnedExecutor, or once it has terminated.
        pendingRequests.forEach((k, op) -> {
            // Release the op even if its caller already completed or cancelled the future.
            if (op != null) {
                failRequestOnClose(op, new PulsarClientException.AlreadyClosedException(
                        "Could not get response from transaction meta store when "
                                + "the transaction meta store has already close."));
            }
        });
        this.pendingRequests.clear();
    }

    public CompletableFuture<TxnID> newTransactionAsync(long timeout, TimeUnit unit) {
        return newTransactionAsync(timeout, unit, Map.of());
    }

    public CompletableFuture<TxnID> newTransactionAsync(long timeout, TimeUnit unit, Map<String, String> properties) {
        log.debug().attr("timeoutMs", unit.toMillis(timeout)).log("New transaction with timeout");
        final Map<String, String> snapshot;
        try {
            snapshot = Map.copyOf(properties);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        // Fail before waiting for a permit or encoding an oversized command when already connected.
        ClientCnx current = cnx();
        if (!snapshot.isEmpty() && current != null && getState() == State.Ready) {
            String error = txnPropertiesError(current, snapshot);
            if (error != null) {
                return CompletableFuture.failedFuture(new TransactionCoordinatorClientException(error));
            }
        }
        CompletableFuture<TxnID> callback = new CompletableFuture<>();
        if (!canSendRequest(callback)) {
            return callback;
        }
        long requestId = client.newRequestId();
        ByteBuf cmd = Commands.newTxn(transactionCoordinatorId, requestId, unit.toMillis(timeout), scalable, snapshot);
        String description = String.format("Create new transaction %s", transactionCoordinatorId);
        OpForTxnIdCallBack op = OpForTxnIdCallBack.create(cmd, callback, client, description, current);
        op.properties = snapshot;
        registerAndSend(requestId, op);
        return callback;
    }

    private static String txnPropertiesError(ClientCnx cnx, Map<String, String> properties) {
        TxnPropertyLimits limits = cnx.getTxnPropertyLimits();
        return limits == null ? "The connected broker does not support transaction properties"
                : limits.validationError(properties);
    }

    void handleNewTxnResponse(CommandNewTxnResponse response) {
        final boolean hasError = response.hasError();
        final ServerError error;
        final String message;
        if (hasError) {
             error = response.getError();
             message = response.getMessage();
        } else {
            error = null;
            message = null;
        }
        final TxnID txnID = new TxnID(response.getTxnidMostBits(), response.getTxnidLeastBits());
        final long requestId = response.getRequestId();
        internalPinnedExecutor.execute(() -> {
            OpForTxnIdCallBack op = (OpForTxnIdCallBack) pendingRequests.remove(requestId);
            if (op == null) {
                    log.debug().attr("transaction", txnID).log("Got new txn response for transaction");
                return;
            }

            if (!hasError) {
                    log.debug().attr("response", txnID)
                            .attr("request", requestId)
                            .log("Got new txn response for request");
                op.callback.complete(txnID);
            } else {
                if (checkIfNeedRetryByError(error, message, op)) {
                        log.debug().attr("name", BaseCommand.Type.NEW_TXN)
                                .attr("requestId", requestId)
                                .log("Get a response for the request error"
                                        + " TransactionCoordinatorNotFound"
                                        + " and try it again");
                    pendingRequests.put(requestId, op);
                    timer.newTimeout(timeout -> {
                                internalPinnedExecutor.execute(() -> {
                                    if (!pendingRequests.containsKey(requestId)) {
                                            log.debug().attr("request", requestId).log("The request already timeout");
                                        return;
                                    }
                                    if (!checkStateAndSendRequest(op)) {
                                        pendingRequests.remove(requestId);
                                    }
                                });
                            }
                            , op.backoff.next().toMillis(), TimeUnit.MILLISECONDS);
                    return;
                }
                log.error().attr("name", BaseCommand.Type.NEW_TXN)
                        .attr("requestId", requestId)
                        .attr("error", error)
                        .log("Got for request error");
            }

            onResponse(op);
        });
    }

    public CompletableFuture<Void> addPublishPartitionToTxnAsync(TxnID txnID, List<String> partitions) {
            log.debug().attr("partition", partitions).attr("txn", txnID).log("Add publish partition to txn");
        CompletableFuture<Void> callback = new CompletableFuture<>();
        if (!canSendRequest(callback)) {
            return callback;
        }
        long requestId = client.newRequestId();
        ByteBuf cmd = Commands.newAddPartitionToTxn(
                requestId, txnID.getLeastSigBits(), txnID.getMostSigBits(), partitions, scalable);
        String description = String.format("Add partition %s to TXN %s", String.valueOf(partitions),
                String.valueOf(txnID));
        OpForVoidCallBack op = OpForVoidCallBack
                .create(cmd, callback, client, description, cnx());
        registerAndSend(requestId, op);

        return callback;
    }

    void handleAddPublishPartitionToTxnResponse(CommandAddPartitionToTxnResponse response) {
        final boolean hasError = response.hasError();
        final ServerError error;
        final String message;
        if (hasError) {
            error = response.getError();
            message = response.getMessage();
        } else {
            error = null;
            message = null;
        }
        final TxnID txnID = new TxnID(response.getTxnidMostBits(), response.getTxnidLeastBits());
        final long requestId = response.getRequestId();
        internalPinnedExecutor.execute(() -> {
            OpForVoidCallBack op = (OpForVoidCallBack) pendingRequests.remove(requestId);
            if (op == null) {
                    log.debug().attr("transaction", txnID)
                            .log("Got add publish partition to txn response for transaction");
                return;
            }

            if (!hasError) {
                    log.debug().attr("request", requestId).log("Add publish partition for request success.");
                op.callback.complete(null);
            } else {
                if (checkIfNeedRetryByError(error, message, op)) {
                        log.debug().attr("name", BaseCommand.Type.ADD_PARTITION_TO_TXN.name())
                                .attr("request", requestId)
                                .log("Get a response for the request"
                                        + " error TransactionCoordinatorNotFound"
                                        + " and try it again");
                    pendingRequests.put(requestId, op);
                    timer.newTimeout(timeout -> {
                                internalPinnedExecutor.execute(() -> {
                                    if (!pendingRequests.containsKey(requestId)) {
                                            log.debug().attr("request", requestId).log("The request already timeout");
                                        return;
                                    }
                                    if (!checkStateAndSendRequest(op)) {
                                        pendingRequests.remove(requestId);
                                    }
                                });
                            }
                            , op.backoff.next().toMillis(), TimeUnit.MILLISECONDS);
                    return;
                }
                log.error().attr("name", BaseCommand.Type.ADD_PARTITION_TO_TXN.name())
                        .attr("request", requestId)
                        .attr("transaction", txnID)
                        .attr("error", error)
                        .log("for request, transaction, error");

            }

            onResponse(op);
        });
    }

    public CompletableFuture<Void> addSubscriptionToTxn(TxnID txnID, List<Subscription> subscriptionList) {
            log.debug().attr("subscription", subscriptionList).attr("txn", txnID).log("Add subscription to txn.");

        CompletableFuture<Void> callback = new CompletableFuture<>();
        if (!canSendRequest(callback)) {
            return callback;
        }
        long requestId = client.newRequestId();
        ByteBuf cmd = Commands.newAddSubscriptionToTxn(
                requestId, txnID.getLeastSigBits(), txnID.getMostSigBits(), subscriptionList, scalable);
        String description = String.format("Add subscription %s to TXN %s", toStringSubscriptionList(subscriptionList),
                String.valueOf(txnID));
        OpForVoidCallBack op = OpForVoidCallBack.create(cmd, callback, client, description, cnx());
        registerAndSend(requestId, op);
        return callback;
    }

    private String toStringSubscriptionList(List<Subscription> list) {
        if (list == null || list.isEmpty()) {
            return "[]";
        }
        StringBuilder builder = new StringBuilder("[");
        for (Subscription subscription : list) {
            builder.append(String.format("%s %s", subscription.getTopic(), subscription.getSubscription()));
        }
        return builder.append("]").toString();
    }

    public void handleAddSubscriptionToTxnResponse(CommandAddSubscriptionToTxnResponse response) {
        final boolean hasError = response.hasError();
        final ServerError error;
        final String message;
        if (hasError) {
            error = response.getError();
            message = response.getMessage();
        } else {
            error = null;
            message = null;
        }
        final long requestId = response.getRequestId();
        final TxnID txnID = new TxnID(response.getTxnidMostBits(), response.getTxnidLeastBits());
        internalPinnedExecutor.execute(() -> {
            OpForVoidCallBack op = (OpForVoidCallBack) pendingRequests.remove(requestId);
            if (op == null) {
                    log.debug().attr("request", requestId).log("Add subscription to txn timeout for request.");
                return;
            }

            if (!hasError) {
                    log.debug().attr("request", requestId).log("Add subscription to txn success for request.");
                op.callback.complete(null);
            } else {
                log.error().attr("request", requestId)
                        .attr("transaction", txnID)
                        .attr("error", error)
                        .log("Add subscription to txn failed for request, transaction, error");
                if (checkIfNeedRetryByError(error, message, op)) {
                        log.debug().attr("name", BaseCommand.Type.ADD_SUBSCRIPTION_TO_TXN.name())
                                .attr("request", requestId)
                                .log("Get a response for request error"
                                        + " TransactionCoordinatorNotFound"
                                        + " and try it again");
                    pendingRequests.put(requestId, op);
                    timer.newTimeout(timeout -> {
                                internalPinnedExecutor.execute(() -> {
                                    if (!pendingRequests.containsKey(requestId)) {
                                            log.debug().attr("request", requestId).log("The request already timeout");
                                        return;
                                    }
                                    if (!checkStateAndSendRequest(op)) {
                                        pendingRequests.remove(requestId);
                                    }
                                });
                            }
                            , op.backoff.next().toMillis(), TimeUnit.MILLISECONDS);
                    return;
                }
                log.error().attr("name", BaseCommand.Type.ADD_SUBSCRIPTION_TO_TXN.name())
                        .attr("request", requestId)
                        .attr("error", error)
                        .log("failed for request error.");

            }
            onResponse(op);
        });
    }

    public CompletableFuture<Void> endTxnAsync(TxnID txnID, TxnAction action) {
            log.debug().attr("txn", txnID).attr("action", action).log("End txn, action");
        CompletableFuture<Void> callback = new CompletableFuture<>();
        if (!canSendRequest(callback)) {
            return callback;
        }
        long requestId = client.newRequestId();
        BaseCommand cmd = Commands.newEndTxn(requestId, txnID.getLeastSigBits(), txnID.getMostSigBits(),
                action, scalable);
        ByteBuf buf = Commands.serializeWithSize(cmd);
        String description = String.format("End [%s] TXN %s", String.valueOf(action), String.valueOf(txnID));
        OpForVoidCallBack op = OpForVoidCallBack.create(buf, callback, client, description, cnx());
        registerAndSend(requestId, op);
        return callback;
    }

    void handleEndTxnResponse(CommandEndTxnResponse response) {
        final boolean hasError = response.hasError();
        final ServerError error;
        final String message;
        if (hasError) {
            error = response.getError();
            message = response.getMessage();
        } else {
            error = null;
            message = null;
        }
        final TxnID txnID = new TxnID(response.getTxnidMostBits(), response.getTxnidLeastBits());
        final long requestId = response.getRequestId();
        internalPinnedExecutor.execute(() -> {
            OpForVoidCallBack op = (OpForVoidCallBack) pendingRequests.remove(requestId);
            if (op == null) {
                    log.debug().attr("txn", txnID)
                            .log("Got end txn response for transaction but no requests pending for txn");
                return;
            }

            if (!hasError) {
                    log.debug().attr("request", requestId)
                            .attr("txn", txnID)
                            .log("Got end txn response success for request, txn");
                op.callback.complete(null);
            } else {
                if (checkIfNeedRetryByError(error, message, op)) {
                        log.debug().attr("name", BaseCommand.Type.END_TXN.name())
                                .attr("request", requestId)
                                .log("Get a response for the request error"
                                        + " TransactionCoordinatorNotFound"
                                        + " and try it again");
                    pendingRequests.put(requestId, op);
                    timer.newTimeout(timeout -> {
                                internalPinnedExecutor.execute(() -> {
                                    if (!pendingRequests.containsKey(requestId)) {
                                            log.debug().attr("request", requestId).log("The request already timeout");
                                        return;
                                    }
                                    if (!checkStateAndSendRequest(op)) {
                                        pendingRequests.remove(requestId);
                                    }
                                });
                            }
                            , op.backoff.next().toMillis(), TimeUnit.MILLISECONDS);
                    return;
                }
                log.error().attr("name", BaseCommand.Type.END_TXN.name())
                        .attr("request", requestId)
                        .attr("transaction", txnID)
                        .attr("error", error)
                        .log("Got response for request, transaction, error");

            }
            onResponse(op);
        });
    }


    private boolean checkIfNeedRetryByError(ServerError error, String message, OpBase<?> op) {
        if (error == ServerError.TransactionCoordinatorNotFound) {
            if (getState() != State.Connecting) {
                connectionHandler.reconnectLater(new TransactionCoordinatorClientException
                        .CoordinatorNotFoundException(message));
            }
            return true;
        }

        if (op != null) {
            op.callback.completeExceptionally(getExceptionByServerError(error, message));
        }
        return false;
    }

    private abstract static class OpBase<T> {
        protected ByteBuf cmd;
        protected CompletableFuture<T> callback;
        protected Backoff backoff;
        protected String description;
        protected ClientCnx clientCnx;

        abstract void recycle();
    }

    private static class OpForTxnIdCallBack extends OpBase<TxnID> {
        private Map<String, String> properties;

        static OpForTxnIdCallBack create(ByteBuf cmd, CompletableFuture<TxnID> callback, PulsarClientImpl client,
                                         String description, ClientCnx clientCnx) {
            OpForTxnIdCallBack op = RECYCLER.get();
            op.callback = callback;
            op.cmd = cmd;
            op.backoff = Backoff.builder()
                    .initialDelay(Duration.ofNanos(client.getConfiguration()
                            .getInitialBackoffIntervalNanos()))
                    .maxBackoff(Duration.ofNanos(client.getConfiguration().getMaxBackoffIntervalNanos() / 10))
                    .build();
            op.description = description;
            op.clientCnx = clientCnx;
            return op;
        }

        private OpForTxnIdCallBack(Recycler.Handle<OpForTxnIdCallBack> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        @Override
        void recycle() {
            this.backoff = null;
            this.cmd = null;
            this.callback = null;
            this.description = null;
            this.clientCnx = null;
            this.properties = null;
            recyclerHandle.recycle(this);
        }

        private final Recycler.Handle<OpForTxnIdCallBack> recyclerHandle;
        private static final Recycler<OpForTxnIdCallBack> RECYCLER = new Recycler<OpForTxnIdCallBack>() {
            @Override
            protected OpForTxnIdCallBack newObject(Handle<OpForTxnIdCallBack> handle) {
                return new OpForTxnIdCallBack(handle);
            }
        };
    }

    private static class OpForVoidCallBack extends OpBase<Void> {


        static OpForVoidCallBack create(ByteBuf cmd, CompletableFuture<Void> callback, PulsarClientImpl client,
                                        String description, ClientCnx clientCnx) {
            OpForVoidCallBack op = RECYCLER.get();
            op.callback = callback;
            op.cmd = cmd;
            op.backoff = Backoff.builder()
                    .initialDelay(Duration.ofNanos(client.getConfiguration()
                            .getInitialBackoffIntervalNanos()))
                    .maxBackoff(Duration.ofNanos(client.getConfiguration().getMaxBackoffIntervalNanos() / 10))
                    .build();
            op.description = description;
            op.clientCnx = clientCnx;
            return op;
        }

        private OpForVoidCallBack(Recycler.Handle<OpForVoidCallBack> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        @Override
        void recycle() {
            this.backoff = null;
            this.cmd = null;
            this.callback = null;
            this.description = null;
            this.clientCnx = null;
            recyclerHandle.recycle(this);
        }

        private final Recycler.Handle<OpForVoidCallBack> recyclerHandle;
        private static final Recycler<OpForVoidCallBack> RECYCLER = new Recycler<OpForVoidCallBack>() {
            @Override
            protected OpForVoidCallBack newObject(Handle<OpForVoidCallBack> handle) {
                return new OpForVoidCallBack(handle);
            }
        };
    }

    public static TransactionCoordinatorClientException getExceptionByServerError(ServerError serverError, String msg) {
        switch (serverError) {
            case TransactionCoordinatorNotFound:
                return new TransactionCoordinatorClientException.CoordinatorNotFoundException(msg);
            case InvalidTxnStatus:
                return new TransactionCoordinatorClientException.InvalidTxnStatusException(msg);
            case TransactionNotFound:
                return new TransactionCoordinatorClientException.TransactionNotFoundException(msg);
            default:
                return new TransactionCoordinatorClientException(msg);
        }
    }

    private void onResponse(OpBase<?> op) {
        ReferenceCountUtil.safeRelease(op.cmd);
        op.recycle();
        semaphore.release();
    }

    private void failRequestOnClose(OpBase<?> op, Throwable cause) {
        CompletableFuture<?> callback = op.callback;
        onResponse(op);
        // Completing a future can invoke user callbacks inline, including one waiting for client shutdown.
        // Release the op on its owner thread first, and keep those callbacks off the shutdown thread.
        // The client's own executors may already have stopped, so use an executor that the client doesn't own.
        if (!callback.isDone()) {
            CompletableFuture.runAsync(() -> callback.completeExceptionally(cause), CLOSE_FAILURE_EXECUTOR);
        }
    }

    private boolean canSendRequest(CompletableFuture<?> callback) {
        try {
            if (blockIfReachMaxPendingOps) {
                semaphore.acquire();
            } else {
                if (!semaphore.tryAcquire()) {
                    callback.completeExceptionally(new TransactionCoordinatorClientException("Reach max pending ops."));
                    return false;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            callback.completeExceptionally(TransactionCoordinatorClientException.unwrap(e));
            return false;
        }
        return true;
    }

    // The op owns its buffer and a semaphore permit. As a cleanup task, this still runs if the client shuts the
    // executor down while it's busy, and then fails the op, the handler being closed by then. Once the executor is
    // stopped, it rejects the task: then fail and release the op here, since its caller only learns the outcome
    // from the request's future.
    private void registerAndSend(long requestId, OpBase<?> op) {
        try {
            internalPinnedExecutor.execute((ExecutorProvider.CleanupTask) () -> {
                pendingRequests.put(requestId, op);
                timeoutQueue.add(new RequestTime(System.currentTimeMillis(), requestId));
                if (!checkStateAndSendRequest(op)) {
                    pendingRequests.remove(requestId);
                }
            });
        } catch (RejectedExecutionException e) {
            failRequestOnClose(op, new PulsarClientException.AlreadyClosedException(
                    "Could not send the request to the transaction meta store: the client is already closed."));
        }
    }

    private boolean checkStateAndSendRequest(OpBase<?> op) {
        switch (getState()) {
            case Ready:
                ClientCnx cnx = cnx();
                if (cnx != null) {
                    // A queued or retried request may be sent to a different broker after a leader change.
                    if (op instanceof OpForTxnIdCallBack create && !create.properties.isEmpty()) {
                        String error = txnPropertiesError(cnx, create.properties);
                        if (error != null) {
                            op.callback.completeExceptionally(new TransactionCoordinatorClientException(error));
                            onResponse(op);
                            return false;
                        }
                    }
                    // Each write advances its own reader index. Keep the original intact for retries.
                    cnx.ctx().writeAndFlush(op.cmd.duplicate().retain(), cnx.ctx().voidPromise());
                } else {
                    log.error().exception(new NullPointerException())
                            .log("The cnx was null when the TC handler was ready");
                }
                return true;
            case Connecting:
            case Uninitialized:
                // Not connected yet, but the handler is (or will be) establishing the connection. For
                // the metadata-store coordinator the partition leader is still being resolved via the
                // assignment watch, so the handler can sit in Uninitialized briefly after the client is
                // built. Leave the op queued in pendingRequests; it is retried from connectionOpened
                // once the handler is Ready, and the operation-timeout sweep fails it if the connection
                // never comes. Failing fast here would make a freshly-built client's first request
                // race the asynchronous connect.
                return true;
            case Closing:
            case Closed:
                failRequestOnClose(op,
                        new TransactionCoordinatorClientException.MetaStoreHandlerNotReadyException(
                                "Transaction meta store handler for tcId "
                                        + transactionCoordinatorId
                                        + " is closing or closed."));
                return false;
            case Failed:
                op.callback.completeExceptionally(
                        new TransactionCoordinatorClientException.MetaStoreHandlerNotReadyException(
                                "Transaction meta store handler for tcId "
                                        + transactionCoordinatorId
                                        + " not connected."));
                onResponse(op);
                return false;
            default:
                op.callback.completeExceptionally(
                        new TransactionCoordinatorClientException.MetaStoreHandlerNotReadyException(
                                transactionCoordinatorId));
                onResponse(op);
                return false;
        }
    }

    @Override
    public void run(Timeout timeout) throws Exception {
        internalPinnedExecutor.execute(() -> {
            if (timeout.isCancelled()) {
                return;
            }
            long timeToWaitMs;
            if (getState() == State.Closing || getState() == State.Closed) {
                return;
            }
            RequestTime peeked = timeoutQueue.peek();
            while (peeked != null && peeked.creationTimeMs + client.getConfiguration().getOperationTimeoutMs()
                    - System.currentTimeMillis() <= 0) {
                RequestTime lastPolled = timeoutQueue.poll();
                if (lastPolled != null) {
                    OpBase<?> op = pendingRequests.remove(lastPolled.requestId);
                    // Release the op even if its caller already completed or cancelled the future.
                    if (op != null) {
                        op.callback.completeExceptionally(new PulsarClientException.TimeoutException(
                            String.format("%s failed due to timeout. connection: %s. pending-queue: %s",
                                op.description, op.clientCnx, pendingRequests.size())));
                            log.debug().attr("request", lastPolled.requestId)
                                    .log("Transaction coordinator request is timeout.");
                        onResponse(op);
                    }
                } else {
                    break;
                }
                peeked = timeoutQueue.peek();
            }

            if (peeked == null) {
                timeToWaitMs = client.getConfiguration().getOperationTimeoutMs();
            } else {
                long diff = (peeked.creationTimeMs + client.getConfiguration().getOperationTimeoutMs())
                        - System.currentTimeMillis();
                if (diff <= 0) {
                    timeToWaitMs = client.getConfiguration().getOperationTimeoutMs();
                } else {
                    timeToWaitMs = diff;
                }
            }
            requestTimeout = client.timer().newTimeout(this, timeToWaitMs, TimeUnit.MILLISECONDS);
        });
    }

    private ClientCnx cnx() {
        return this.connectionHandler.cnx();
    }

    /**
     * Point this handler at a (possibly new) elected leader broker and reconnect. Called by the
     * metadata-store discovery when an assignment snapshot moves this coordinator's leadership to a
     * different broker. If the leader and proxy-mode are unchanged and the handler is already
     * connected, this is a no-op; otherwise it (re)connects to the new leader.
     */
    public void retargetLeader(URI newLeaderUri, boolean newUseProxy) {
        if (newLeaderUri.equals(this.leaderUri) && newUseProxy == this.useProxy && cnx() != null) {
            return;
        }
        this.leaderUri = newLeaderUri;
        this.useProxy = newUseProxy;
        ClientCnx current = cnx();
        if (current != null) {
            // Drop only this handler's registration on the connection, which is pooled and shared with
            // producers and consumers, and re-grab against the new leader. That reconnect uses the
            // connection handler's proxy mode, so update it first.
            connectionHandler.setUseProxy(newUseProxy);
            current.removeTransactionMetaStoreHandler(transactionCoordinatorId, this);
            connectionClosed(current);
        } else {
            connectionHandler.grabCnx(newLeaderUri, newUseProxy);
        }
    }

    void connectionClosed(ClientCnx cnx) {
        if (leaderUri != null) {
            // Metadata-store discovery: reconnect to the elected leader (via the proxy if needed),
            // not the configured service URL. useProxy is preserved on the ConnectionHandler.
            this.connectionHandler.connectionClosed(cnx, Optional.empty(), Optional.of(leaderUri));
        } else {
            this.connectionHandler.connectionClosed(cnx);
        }
    }

    @Override
    public void close() throws IOException {
        this.requestTimeout.cancel();
        this.setState(State.Closed);
        // A closed handler doesn't reconnect and its timeout sweep is cancelled, so nothing else would complete
        // the pending requests and release their buffers. As a cleanup task, this still runs if the client shuts
        // the executor down while it's busy.
        internalPinnedExecutor.execute((ExecutorProvider.CleanupTask) this::failPendingRequest);
    }

    @VisibleForTesting
    int getPendingRequestsCount() {
        return (int) pendingRequests.size();
    }

    @VisibleForTesting
    int getAvailableRequestPermits() {
        return semaphore.availablePermits();
    }

    @VisibleForTesting
    public State getConnectHandleState() {
        return getState();
    }

    @Override
    public String getHandlerName() {
        return "Transaction meta store handler [" + transactionCoordinatorId + "]";
    }
}
