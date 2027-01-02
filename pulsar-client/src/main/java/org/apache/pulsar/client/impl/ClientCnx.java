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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.pulsar.client.impl.TransactionMetaStoreHandler.getExceptionByServerError;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.unix.Errors.NativeIoException;
import io.netty.handler.ssl.SslHandshakeCompletionEvent;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Promise;
import io.opentelemetry.api.common.Attributes;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.regex.Pattern;
import javax.net.ssl.SSLException;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.ConnectException;
import org.apache.pulsar.client.api.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.impl.BinaryProtoLookupService.LookupDataResult;
import org.apache.pulsar.client.impl.auth.v5.BinaryAuthenticationDriver;
import org.apache.pulsar.client.impl.auth.v5.BinaryAuthenticationDriver.AuthenticationExchange;
import org.apache.pulsar.client.impl.auth.v5.V5AuthenticationLoader;
import org.apache.pulsar.client.impl.auth.v5.V5BinaryAuthenticationDriver;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.client.impl.schema.SchemaInfoUtil;
import org.apache.pulsar.client.impl.transaction.TransactionBufferHandler;
import org.apache.pulsar.client.util.TimedCompletableFuture;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAckResponse;
import org.apache.pulsar.common.api.proto.CommandActiveConsumerChange;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxnResponse;
import org.apache.pulsar.common.api.proto.CommandAuthChallenge;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnected;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartitionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscriptionResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxnResponse;
import org.apache.pulsar.common.api.proto.CommandError;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageIdResponse;
import org.apache.pulsar.common.api.proto.CommandGetOrCreateSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetSchemaResponse;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespaceResponse;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandNewTxnResponse;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadataResponse;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.CommandReachedEndOfTopic;
import org.apache.pulsar.common.api.proto.CommandSendError;
import org.apache.pulsar.common.api.proto.CommandSendReceipt;
import org.apache.pulsar.common.api.proto.CommandSuccess;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTopicUpdate;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.FrameDecoderUtil;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;

/**
 * Channel handler for the Pulsar client.
 * <p>
 * Please see {@link org.apache.pulsar.common.protocol.PulsarDecoder} javadoc for important details about handle* method
 * parameter instance lifecycle.
 */
@SuppressWarnings("unchecked")
public class ClientCnx extends PulsarHandler {

    private static final Logger LOG = Logger.get(ClientCnx.class);

    private static final Pattern TLS_CLIENT_AUTHENTICATION_ALERT = Pattern.compile(
            "\\b(?:Received fatal alert: |(?:SSLV3|TLSV1|TLSV13)_ALERT_)"
                    + "(?:certificate_required|bad_certificate|unsupported_certificate|certificate_revoked"
                    + "|certificate_expired|certificate_unknown|unknown_ca)\\b",
            Pattern.CASE_INSENSITIVE);

    // Derived instance logger with channel context, set in channelActive().
    private Logger log = LOG;

    // PIP-478: the authentication the client drives. The client resolves exactly one v5 Authentication and
    // wraps it in this per-client driver, from which every connection attempt opens its own exchange; there
    // is no synchronous plugin path left on the connect/challenge routes.
    protected final BinaryAuthenticationDriver authDriver;
    protected State state;

    @VisibleForTesting
    protected AtomicLong duplicatedResponseCounter = new AtomicLong(0);

    @VisibleForTesting
    @Getter
    protected final ConcurrentLongHashMap<TimedCompletableFuture<? extends Object>> pendingRequests =
            ConcurrentLongHashMap.<TimedCompletableFuture<? extends Object>>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    // pendingRequests stores all pending request futures but does not preserve the command type,
    // so there is no way to distinguish lookup requests from other requests (e.g. producer/consumer creation,
    // getTopics, getLastMessageId). This set tracks which requestIds belong to lookup requests,
    // so that removePendingRequest can release the lookup semaphore correctly.
    private final Set<Long> pendingLookupRequestIds = ConcurrentHashMap.newKeySet();
    // Under lookupLock a submission either gets an active permit or joins the FIFO, and a completion
    // either passes its permit to the FIFO head or returns it. Disconnect detaches the FIFO and closes admission.
    private final Object lookupLock = new Object();
    private Queue<WaitingLookup> waitingLookupRequests = new ArrayDeque<>(1);

    @VisibleForTesting
    final ConcurrentLongHashMap<ProducerImpl<?>> producers =
            ConcurrentLongHashMap.<ProducerImpl<?>>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    @VisibleForTesting
    final ConcurrentLongHashMap<ConsumerImpl<?>> consumers =
            ConcurrentLongHashMap.<ConsumerImpl<?>>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    private final ConcurrentLongHashMap<TransactionMetaStoreHandler> transactionMetaStoreHandlers =
            ConcurrentLongHashMap.<TransactionMetaStoreHandler>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    @Getter(AccessLevel.PACKAGE)
    private final ConcurrentLongHashMap<TopicListWatcher> topicListWatchers =
            ConcurrentLongHashMap.<TopicListWatcher>newBuilder()
                    .expectedItems(16)
                    .concurrencyLevel(1)
                    .build();
    @Getter(AccessLevel.PACKAGE)
    private final ConcurrentLongHashMap<DagWatchSession> dagWatchSessions =
            ConcurrentLongHashMap.<DagWatchSession>newBuilder()
                    .expectedItems(4)
                    .concurrencyLevel(1)
                    .build();

    /**
     * Per-consumer scalable subscribe sessions, keyed by the {@code consumerId} the V5
     * client assigned at subscribe time. The broker tags every
     * {@link CommandScalableTopicAssignmentUpdate} with this id.
     */
    private final ConcurrentLongHashMap<ScalableConsumerSession> scalableConsumerSessions =
            ConcurrentLongHashMap.<ScalableConsumerSession>newBuilder()
                    .expectedItems(4)
                    .concurrencyLevel(1)
                    .build();

    /**
     * Per-watcher namespace scalable-topics watch sessions, keyed by the
     * {@code watchId} chosen by the client. The broker tags every
     * {@link org.apache.pulsar.common.api.proto.CommandWatchScalableTopicsUpdate} with
     * this id.
     */
    private final ConcurrentLongHashMap<ScalableTopicsWatcherSession> scalableTopicsWatchers =
            ConcurrentLongHashMap.<ScalableTopicsWatcherSession>newBuilder()
                    .expectedItems(4)
                    .concurrencyLevel(1)
                    .build();

    private final ConcurrentLongHashMap<TcAssignmentsWatcherSession> tcAssignmentsWatchers =
            ConcurrentLongHashMap.<TcAssignmentsWatcherSession>newBuilder()
                    .expectedItems(2)
                    .concurrencyLevel(1)
                    .build();

    private final CompletableFuture<Void> connectionFuture = new CompletableFuture<Void>();
    private final ConcurrentLinkedQueue<RequestTime> requestTimeoutQueue = new ConcurrentLinkedQueue<>();

    @VisibleForTesting
    @Getter(AccessLevel.PACKAGE)
    private final Semaphore pendingLookupRequestSemaphore;
    private final int maxWaitingLookupRequests;

    private static final AtomicIntegerFieldUpdater<ClientCnx> NUMBER_OF_REJECTED_REQUESTS_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(ClientCnx.class, "numberOfRejectRequests");

    // PIP-478: hard cap on broker challenge rounds within a single binary authentication exchange, mirroring
    // HttpAuthenticationDriver.MAX_CHALLENGE_ROUNDS. A broker or plugin that keeps issuing challenges past this
    // fails the connection instead of looping forever.
    static final int MAX_AUTH_CHALLENGE_ROUNDS = 10;
    @SuppressWarnings("unused")
    private volatile int numberOfRejectRequests = 0;

    @Getter
    private int maxMessageSize = Commands.DEFAULT_MAX_MESSAGE_SIZE;
    private final int maxNumberOfRejectedRequestPerConnection;
    private final int rejectedRequestResetTimeSec = 60;
    protected final int protocolVersion;
    private final long operationTimeoutMs;

    // Value set as proxyToTargetBrokerAddress to ask the proxy to pair this connection to any broker
    // it selects. It must be present-but-empty on the wire: a null proxyToBrokerUrl would be omitted
    // entirely, leaving the proxy in plain lookup mode instead of pairing the connection.
    static final String PROXY_TO_ANY_BROKER_URL = "";

    protected String proxyToTargetBrokerAddress = null;
    // Remote hostName with which client is connected
    protected String remoteHostName = null;

    private ScheduledFuture<?> timeoutTask;
    private SocketAddress localAddress;
    private SocketAddress remoteAddress;

    // Added for mutual authentication.
    @Getter
    protected AuthenticationDataProvider authenticationDataProvider;
    // PIP-478: the authentication exchange for the current connection attempt. Non-null only while a
    // connect driven through a BinaryAuthenticationDriver is in progress; a fresh exchange is created per
    // connect attempt and whenever the broker pushes the REFRESH sentinel.
    private AuthenticationExchange authenticationExchange;
    // PIP-478: guards for the async auth carve-out. Both are touched only on the channel's event loop
    // (connect resolution, handleAuthChallenge, and every continuation run there), so they need no
    // synchronization. authRoundGeneration is bumped when a round starts; a continuation whose generation
    // is no longer current (superseded by a newer REFRESH/challenge round) or whose channel has closed
    // no-ops instead of clobbering the published credential or writing to a dead channel.
    private int authRoundGeneration;
    private boolean authRoundInProgress;
    // PIP-478: number of broker challenge rounds serviced since the current authentication exchange began
    // (reset at connect and on each broker-pushed REFRESH, which opens a fresh exchange). Bounds a broker or
    // plugin that ping-pongs challenges forever; touched only on the event loop, so it needs no
    // synchronization. Mirrors the HTTP driver's per-request MAX_CHALLENGE_ROUNDS cap.
    private int authChallengeRounds;
    private TransactionBufferHandler transactionBufferHandler;
    @Getter
    private boolean supportsTopicWatchers;
    @Getter
    private boolean supportsGetPartitionedMetadataWithoutAutoCreation;
    @Getter
    private boolean brokerSupportsReplDedupByLidAndEid;
    @Getter
    private boolean supportsTopicWatcherReconcile;
    @Getter
    private boolean supportsScalableTopics;
    @Getter
    private boolean supportsTcMetadataDiscovery;
    @Getter
    private boolean supportsAutoProduceBytesWithoutSchema;

    /** Idle stat. **/
    @Getter
    private final ClientCnxIdleState idleState;

    @Getter
    private long lastDisconnectedTimestamp;

    protected final String clientVersion;
    protected final String originalPrincipal;

    protected enum State {
        None, SentConnectFrame, Ready, Failed, Connecting
    }

    private final Counter connectionsOpenedCounter;
    private final Counter connectionsClosedCounter;

    private record WaitingLookup(long requestId, ByteBuf request, TimedCompletableFuture<LookupDataResult> future) {
    }

    private static class RequestTime {
        private final long creationTimeNanos;
        final long requestId;
        final RequestType requestType;

        RequestTime(long requestId, RequestType requestType) {
            this.creationTimeNanos = System.nanoTime();
            this.requestId = requestId;
            this.requestType = requestType;
        }

        boolean isTimedOut(long timeoutMillis) {
            long requestAgeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - creationTimeNanos);
            return requestAgeMillis > timeoutMillis;
        }
    }

    private enum RequestType {
        Command,
        GetLastMessageId,
        GetTopics,
        GetSchema,
        GetOrCreateSchema,
        AckResponse,
        Lookup;

        String getDescription() {
            if (this == Command) {
                return "request";
            } else {
                return name() + " request";
            }
        }
    }

    public ClientCnx(InstrumentProvider instrumentProvider,
                     ClientConfigurationData conf, EventLoopGroup eventLoopGroup) {
        this(instrumentProvider, conf, eventLoopGroup, Commands.getCurrentProtocolVersion());
    }

    public ClientCnx(InstrumentProvider instrumentProvider, ClientConfigurationData conf, EventLoopGroup eventLoopGroup,
                     int protocolVersion) {
        super(conf.getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        checkArgument(conf.getMaxLookupRequest() > conf.getConcurrentLookupRequest());
        this.pendingLookupRequestSemaphore = new Semaphore(conf.getConcurrentLookupRequest(), false);
        this.maxWaitingLookupRequests = conf.getMaxLookupRequest() - conf.getConcurrentLookupRequest();
        this.authDriver = resolveAuthDriver(conf);
        this.maxNumberOfRejectedRequestPerConnection = conf.getMaxNumberOfRejectedRequestPerConnection();
        this.operationTimeoutMs = conf.getOperationTimeoutMs();
        this.state = State.None;
        this.protocolVersion = protocolVersion;
        this.idleState = new ClientCnxIdleState(this);
        this.clientVersion = "Pulsar-Java-v" + PulsarVersion.getVersion()
                + (conf.getDescription() == null ? "" : ("-" + conf.getDescription()));
        this.originalPrincipal = conf.getOriginalPrincipal();
        this.connectionsOpenedCounter =
                instrumentProvider.newCounter("pulsar.client.connection.opened", Unit.Connections,
                        "The number of connections opened", null, Attributes.empty());
        this.connectionsClosedCounter =
                instrumentProvider.newCounter("pulsar.client.connection.closed", Unit.Connections,
                        "The number of connections closed", null, Attributes.empty());

    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        super.channelActive(ctx);
        connectionsOpenedCounter.increment();
        this.localAddress = ctx.channel().localAddress();
        this.remoteAddress = ctx.channel().remoteAddress();
        this.log = LOG.with().attr("channel", ctx.channel()).build();

        // On the connection's own event loop, which also cancels it in channelInactive(): while the client shuts
        // down, the other loops of the group can terminate before this one is done with the connection
        this.timeoutTask = ctx.executor()
                .scheduleAtFixedRate(catchingAndLoggingThrowables(this::checkRequestTimeout), operationTimeoutMs,
                        operationTimeoutMs, TimeUnit.MILLISECONDS);

        if (proxyToTargetBrokerAddress == null) {
                log.debug("Connected to broker");
        } else {
            log.info().attr("proxyToTargetBrokerAddress", proxyToTargetBrokerAddress)
                    .log("Connected through proxy to target broker");
        }
        // Send CONNECT command. Sync and async plugins share a single state machine (PIP-478): the initial
        // credential is resolved as a CompletableFuture — already-completed for a plain v4 plugin (computed
        // inline, preserving today's behaviour verbatim) or pending for a BinaryAuthenticationDriver — and
        // fed to one continuation that assigns the data provider, builds the command, transitions state and
        // writes. The continuation runs inline when the future is already done and hops to the channel's
        // event executor only when it was pending.
        // PIP-478: reset the challenge-round counter — this is the start of a fresh exchange for the attempt.
        authChallengeRounds = 0;
        AuthRound round = startAuthRound();
        driveAuthResolution(round, resolveConnectAuthData(), this::completeConnect);
    }

    /**
     * Resolve the initial credential for {@code CommandConnect}. For a plain v4 plugin this is computed
     * inline (exactly as the previous synchronous connect path did) into an already-completed future so
     * the continuation runs synchronously on this thread; for an {@link BinaryAuthenticationDriver} it is a
     * fresh exchange's {@link AuthenticationExchange#getAuthDataAsync()}. The resolution carries the
     * {@link AuthenticationDataProvider} to publish — the real v4 provider for the sync path (so subsequent
     * synchronous challenge rounds keep working), or a minimal command-data adapter for the async path.
     */
    private CompletableFuture<ResolvedAuthData> resolveConnectAuthData() {
        // A single try/catch keeps the whole resolution off-throwing: any synchronous failure (a sync
        // plugin's getAuthData, or an async driver that throws instead of returning a failed future) is
        // funnelled into a failed future so the continuation always handles it — never a synchronous throw
        // on the event loop.
        try {
            authenticationExchange = authDriver.newAuthenticationExchange(remoteHostName);
            return authenticationExchange.getAuthDataAsync()
                    .thenApply(authData -> new ResolvedAuthData(commandDataProvider(authData), authData));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    /**
     * Continuation for the connect path: publish the resolved data provider (the single assignment site for
     * connect), build {@code CommandConnect} and write it. On credential failure the channel is closed,
     * matching today's synchronous path where a throw from the connect-command build ends in
     * {@code exceptionCaught} → {@code ctx.close()}.
     */
    private void completeConnect(ResolvedAuthData resolution, Throwable throwable) {
        if (throwable != null) {
            Throwable cause = FutureUtil.unwrapCompletionException(throwable);
            log.warn().exception(cause).log("Error during handshake");
            // PIP-478: surface the real (v4-mapped) credential failure to callers waiting on the
            // connection future before ctx.close() triggers channelInactive, whose generic "Connection
            // already closed" message would otherwise be all the caller ever sees.
            connectionFuture.completeExceptionally(cause);
            ctx.close();
            return;
        }
        final ByteBuf request;
        try {
            authenticationDataProvider = resolution.providerToPublish();
            request = buildConnectCommand(resolution.authData());
        } catch (Throwable t) {
            log.warn().exception(t).log("Error during handshake");
            connectionFuture.completeExceptionally(t);
            ctx.close();
            return;
        }
        ctx.writeAndFlush(request)
                .addListener(future -> {
                    if (future.isSuccess()) {
                            log.debug().attr("success", future.isSuccess()).log("Complete");
                        state = State.SentConnectFrame;
                    } else {
                        log.warn().exception(future.cause()).log("Error during handshake");
                        // PIP-478: a terminal connect-write failure must likewise fail the connection
                        // future with its cause rather than defer to channelInactive's generic message.
                        connectionFuture.completeExceptionally(future.cause());
                        ctx.close();
                    }
                });
    }

    /**
     * The authentication driver for this connection's configuration.
     *
     * <p>{@code PulsarClientImpl} resolves one per client, so that its initialization runs once and every
     * connection shares it. Not every {@code ClientCnx} comes from a {@code PulsarClient} though — the proxy
     * builds broker connections straight from a configuration — so resolve and memoize one here for those,
     * keyed on the configuration so connections sharing it still share a driver.
     *
     * @param conf the client configuration this connection is built from
     * @return the driver to open authentication exchanges against
     */
    private static BinaryAuthenticationDriver resolveAuthDriver(ClientConfigurationData conf) {
        BinaryAuthenticationDriver resolved = conf.getV5AuthenticationDriver();
        if (resolved != null) {
            return resolved;
        }
        synchronized (conf) {
            resolved = conf.getV5AuthenticationDriver();
            if (resolved == null) {
                resolved = new V5BinaryAuthenticationDriver(
                        V5AuthenticationLoader.forStartedV4Plugin(conf.getAuthentication()));
                conf.setV5AuthenticationDriver(resolved);
            }
            return resolved;
        }
    }

    /**
     * The auth method name to declare on the wire, taken from the exchange that produced the credential
     * being sent. It is not resolved at construction: a bridged legacy plugin only learns which capabilities
     * it can serve once its initialization has run, which happens on the first connection attempt.
     *
     * @return the auth method name for the current exchange
     */
    protected String authMethodName() {
        return authenticationExchange.authMethodName();
    }

    /**
     * Build the {@code CommandConnect} frame from an already-resolved credential. Overridable so subclasses
     * (e.g. the proxy's broker client) can customise the frame — the resolved {@link AuthData} is passed in
     * rather than re-fetched, so an override never has to know how the credential was obtained.
     *
     * @param authData the credential resolved for this connection attempt
     * @return the encoded {@code CommandConnect} frame
     * @throws Exception if the frame cannot be built
     */
    protected ByteBuf buildConnectCommand(AuthData authData) throws Exception {
        return Commands.newConnect(authMethodName(), authData, this.protocolVersion,
                clientVersion, proxyToTargetBrokerAddress, originalPrincipal, null, null);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        super.channelInactive(ctx);
        connectionsClosedCounter.increment();
        lastDisconnectedTimestamp = System.currentTimeMillis();
        log.info("Disconnected");
        Queue<WaitingLookup> waiting;
        synchronized (lookupLock) {
            waiting = waitingLookupRequests;
            waitingLookupRequests = null;
        }
        if (!connectionFuture.isDone()) {
            connectionFuture.completeExceptionally(new ConnectException("Connection already closed"));
        }

        ConnectException e = new ConnectException(
                "Disconnected from server at " + ctx.channel().remoteAddress());
        if (waiting != null) {
            WaitingLookup lookup;
            while ((lookup = waiting.poll()) != null) {
                ReferenceCountUtil.release(lookup.request());
                lookup.future().completeExceptionally(e);
            }
        }
        // Fail out all the pending ops
        pendingRequests.forEach((key, future) -> {
            if (removePendingRequest(key, future) && !future.isDone()) {
                future.completeExceptionally(e);
            }
        });

        // Notify all attached producers/consumers so they have a chance to reconnect
        producers.forEach((id, producer) -> producer.connectionClosed(this, Optional.empty(), Optional.empty()));
        consumers.forEach((id, consumer) -> consumer.connectionClosed(this, Optional.empty(), Optional.empty()));
        transactionMetaStoreHandlers.forEach((id, handler) -> handler.connectionClosed(this));
        topicListWatchers.forEach((__, watcher) -> watcher.connectionClosed(this));
        dagWatchSessions.forEach((__, session) -> session.connectionClosed());
        scalableConsumerSessions.forEach((__, session) -> session.connectionClosed());
        scalableTopicsWatchers.forEach((__, session) -> session.connectionClosed());
        tcAssignmentsWatchers.forEach((__, session) -> session.connectionClosed());

        producers.clear();
        consumers.clear();
        topicListWatchers.clear();
        dagWatchSessions.clear();
        scalableConsumerSessions.clear();
        scalableTopicsWatchers.clear();
        tcAssignmentsWatchers.clear();

        timeoutTask.cancel(true);
    }

    // Command Handlers

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object event) {
        if (event instanceof SslHandshakeCompletionEvent handshake && !handshake.isSuccess()) {
            failOnTlsAuthenticationError(handshake.cause());
        }
        super.userEventTriggered(ctx, event);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        // TLS 1.3 may report success locally before the peer rejects the client certificate, so also
        // handle alerts received after SslHandshakeCompletionEvent.SUCCESS.
        failOnTlsAuthenticationError(cause);
        if (state != State.Failed) {
            // No need to report stack trace for known exceptions that happen in disconnections
            log.warn().exception(cause)
                    .log("Got exception");
            state = State.Failed;
        } else {
            // At default info level, suppress all subsequent exceptions that are thrown when the connection has already
            // failed
                log.debug().exception(cause).log("Got exception");
        }

        ctx.close();
        if (cause instanceof OutOfMemoryError oomException) {
            // Netty throws this error past the allocator, for example when a buffer fails to grow
            PulsarByteBufAllocator.notifyOutOfMemory(oomException);
        }
    }

    private void failOnTlsAuthenticationError(Throwable cause) {
        for (Throwable error = cause; error != null; error = error.getCause()) {
            if (error instanceof SSLException && error.getMessage() != null
                    && TLS_CLIENT_AUTHENTICATION_ALERT.matcher(error.getMessage()).find()) {
                // Only explicit peer certificate alerts are terminal. A generic handshake failure,
                // timeout or connection reset can be transient and must retain the normal retry policy.
                connectionFuture.completeExceptionally(new PulsarClientException.InvalidConfigurationException(
                        "TLS client authentication failed: " + error.getMessage(), error));
                return;
            }
        }
    }

    public static boolean isKnownException(Throwable t) {
        return t instanceof NativeIoException || t instanceof ClosedChannelException;
    }

    @VisibleForTesting
    public long getDuplicatedResponseCount() {
        return duplicatedResponseCounter.get();
    }

    @Override
    protected void handleConnected(CommandConnected connected) {
        checkArgument(state == State.SentConnectFrame || state == State.Connecting);
        if (connected.hasMaxMessageSize()) {
                log.debug()
                        .attr("size", connected.getMaxMessageSize())
                        .log("Connection has max message size setting,"
                                + " replace old frameDecoder with"
                                + " server frame size");
            maxMessageSize = connected.getMaxMessageSize();
            FrameDecoderUtil.replaceFrameDecoder(ctx.pipeline(), connected.getMaxMessageSize());
        }
            log.debug("Connection is ready");

        supportsTopicWatchers =
            connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsTopicWatchers();
        supportsGetPartitionedMetadataWithoutAutoCreation =
            connected.hasFeatureFlags()
                    && connected.getFeatureFlags().isSupportsGetPartitionedMetadataWithoutAutoCreation();
        brokerSupportsReplDedupByLidAndEid =
            connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsReplDedupByLidAndEid();
        supportsTopicWatcherReconcile =
            connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsTopicWatcherReconcile();
        supportsScalableTopics =
            connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsScalableTopics();
        supportsTcMetadataDiscovery =
            connected.hasFeatureFlags() && connected.getFeatureFlags().isSupportsTcMetadataDiscovery();
        supportsAutoProduceBytesWithoutSchema = connected.hasFeatureFlags()
                && connected.getFeatureFlags().isSupportsAutoProduceBytesWithoutSchema();

        // set remote protocol version to the correct version before we complete the connection future
        setRemoteEndpointProtocolVersion(connected.getProtocolVersion());
        connectionFuture.complete(null);
        state = State.Ready;
    }

    @Override
    protected void handleAuthChallenge(CommandAuthChallenge authChallenge) {
        checkArgument(authChallenge.hasChallenge());
        checkArgument(authChallenge.getChallenge().hasAuthData());

        // mutual authn. If auth not complete, continue auth; if auth complete, complete connectionFuture.
        // Sync and async plugins share a single state machine (PIP-478): the response credential is resolved
        // as a CompletableFuture and fed to one continuation. This is generic across the broker-pushed
        // REFRESH sentinel, SASL multi-round and any custom challenge/response.
        AuthData challenge = AuthData.of(authChallenge.getChallenge().getAuthData());
        boolean refresh = Arrays.equals(AuthData.REFRESH_AUTH_DATA_BYTES, authChallenge.getChallenge().getAuthData());
        // PIP-478 (serialize-or-drop): the broker never pipelines challenges — it waits for each
        // CommandAuthResponse before sending the next — so a non-refresh challenge arriving while a round
        // is still in flight is anomalous, and servicing it would re-enter the same single-round,
        // non-thread-safe exchange concurrently. Drop it. A REFRESH is different: it deliberately restarts
        // authentication with a fresh exchange, so it may supersede an in-flight round — the superseded
        // round's continuation detects the newer generation (see driveAuthResolution) and no-ops.
        if (authRoundInProgress && !refresh) {
            log.debug().log("Dropping a broker auth challenge received while an auth round is in progress");
            return;
        }
        // PIP-478: bound the exchange. A REFRESH opens a fresh exchange, so it resets the counter; any other
        // challenge counts towards the cap. A broker or plugin that ping-pongs challenges past the cap fails the
        // connection rather than looping forever (mirrors the HTTP driver's MAX_CHALLENGE_ROUNDS).
        if (refresh) {
            authChallengeRounds = 0;
        } else if (++authChallengeRounds > MAX_AUTH_CHALLENGE_ROUNDS) {
            log.error().attr("maxChallengeRounds", MAX_AUTH_CHALLENGE_ROUNDS)
                    .log("Binary authentication exceeded the maximum challenge rounds; failing the connection");
            connectionFuture.completeExceptionally(new PulsarClientException.AuthenticationException(
                    "Binary authentication exchange exceeded the maximum of " + MAX_AUTH_CHALLENGE_ROUNDS
                            + " challenge rounds"));
            ctx.close();
            return;
        }
        AuthRound round = startAuthRound();
        driveAuthResolution(round, resolveChallengeAuthData(challenge, refresh), this::completeAuthChallenge);
    }

    /**
     * Resolve the response to a {@code CommandAuthChallenge}. The broker's REFRESH sentinel restarts
     * authentication: the sync path re-fetches the data provider, and the async path opens a fresh exchange
     * whose {@link AuthenticationExchange#getAuthDataAsync()} re-produces the current credential — both
     * mirror each other. Any other challenge is answered by the existing provider / current exchange, whose
     * state slot carries conversation state across rounds. The resolution only carries a provider to publish
     * on the REFRESH path (a non-refresh round keeps the current provider, exactly as before).
     */
    private CompletableFuture<ResolvedAuthData> resolveChallengeAuthData(AuthData challenge, boolean refresh) {
        // As in resolveConnectAuthData, one try/catch guarantees a failed future rather than a synchronous
        // throw on the event loop, for both the sync and the async plugin paths.
        try {
            if (refresh) {
                authenticationExchange = authDriver.newAuthenticationExchange(remoteHostName);
                return authenticationExchange.getAuthDataAsync()
                        .thenApply(authData -> new ResolvedAuthData(commandDataProvider(authData), authData));
            }
            return authenticationExchange.authenticateAsync(challenge)
                    .thenApply(authData -> new ResolvedAuthData(null, authData));
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    /**
     * Continuation for the challenge path: on a REFRESH round publish the freshly-resolved data provider
     * (the single assignment site for refresh), then send {@code CommandAuthResponse} and transition state.
     */
    private void completeAuthChallenge(ResolvedAuthData resolution, Throwable throwable) {
        if (throwable != null) {
            Throwable cause = FutureUtil.unwrapCompletionException(throwable);
            log.error().exception(cause).log("Error mutual verify");
            connectionFuture.completeExceptionally(cause);
            // Close the channel too, as the challenge-round cap above does. On a post-connect REFRESH the
            // connection future is already completed, so failing it is a no-op: without this the broker gets
            // no auth response, the channel stays open, and the client neither reauthenticates nor reconnects
            // until the broker times it out. Closing triggers channelInactive and the normal reconnect.
            ctx.close();
            return;
        }
        try {
            if (resolution.providerToPublish() != null) {
                authenticationDataProvider = resolution.providerToPublish();
            }
            AuthData authData = resolution.authData();

            checkState(!authData.isComplete());

            ByteBuf request = Commands.newAuthResponse(authMethodName(),
                    authData,
                    this.protocolVersion,
                    clientVersion);
                log.debug()
                        .attr("auth", authMethodName())
                        .log("Mutual auth");

            ctx.writeAndFlush(request).addListener(writeFuture -> {
                if (!writeFuture.isSuccess()) {
                    log.warn()
                            .exceptionMessage(writeFuture.cause())
                            .log("Failed to send request for mutual auth to broker");
                    connectionFuture.completeExceptionally(writeFuture.cause());
                    ctx.close();
                }
            });

            if (state == State.SentConnectFrame) {
                state = State.Connecting;
            }
        } catch (Exception e) {
            log.error().exception(e).log("Error mutual verify");
            connectionFuture.completeExceptionally(e);
            ctx.close();
        }
    }

    /**
     * Drive an authentication continuation. To preserve the synchronous path verbatim (and never touch
     * {@code ctx.executor()} for a plain v4 plugin), the continuation runs inline when the resolution future
     * is already complete; it hops onto the channel's event executor only when the resolution was pending
     * (an {@link BinaryAuthenticationDriver} performing off-event-loop credential I/O).
     */
    private void driveAuthResolution(AuthRound round, CompletableFuture<ResolvedAuthData> resolution,
            BiConsumer<ResolvedAuthData, Throwable> continuation) {
        BiConsumer<ResolvedAuthData, Throwable> guarded = (resolved, throwable) -> {
            // The current round owns the in-progress flag; clear it as its continuation lands. A stale
            // continuation (superseded by a newer round) leaves the flag to the round that now owns it.
            if (round.generation() == authRoundGeneration) {
                authRoundInProgress = false;
            }
            if (!isAuthRoundCurrent(round)) {
                // PIP-478: a continuation that is stale (a newer REFRESH/challenge round has started) or
                // whose channel has closed must not clobber the published credential or write to a dead
                // channel. The connection future is already handled — by the superseding round, or by
                // channelInactive when the channel closed.
                log.debug().log("Ignoring a stale or post-close auth continuation");
                return;
            }
            continuation.accept(resolved, throwable);
        };
        if (resolution.isDone()) {
            // Synchronous v4 path: already resolved (inline), so there is nothing to time out; preserve the
            // verbatim inline continuation.
            resolution.whenComplete(guarded);
        } else {
            // PIP-478: a BinaryAuthenticationDriver resolved this credential off the event loop; a hung
            // driver (getAuthDataAsync / authenticateAsync never completing) would otherwise wedge the connect
            // handshake. Bound it with the client's operation-timeout budget: on expiry the resolution is
            // completed with a mapped v4 auth exception, and the guarded continuation (still hopped to
            // ctx.executor(), so the thread-affinity and generation/liveness guards are preserved) fails the
            // connection future rather than leaving it pending forever.
            if (operationTimeoutMs > 0) {
                FutureUtil.addTimeoutHandling(resolution, Duration.ofMillis(operationTimeoutMs), ctx.executor(),
                        () -> new PulsarClientException.AuthenticationException(
                                "Authentication did not complete within " + operationTimeoutMs + " ms"));
            }
            resolution.whenCompleteAsync(guarded, ctx.executor());
        }
    }

    /**
     * Begin a new async auth round: mark a round in progress and bump the generation, capturing the
     * channel identity so the continuation can detect a superseded round or a closed/reused channel.
     * Called on the event loop at the start of connect, the REFRESH sentinel and every challenge round.
     *
     * @return the identity of the round just started
     */
    private AuthRound startAuthRound() {
        authRoundInProgress = true;
        return new AuthRound(++authRoundGeneration, ctx.channel());
    }

    /**
     * Whether {@code round} is still the authoritative in-flight round on a live channel — i.e. no newer
     * round has superseded it and its channel is unchanged and active.
     *
     * @param round the round captured when the continuation was scheduled
     * @return {@code true} if the round's continuation may still perform its side effects
     */
    private boolean isAuthRoundCurrent(AuthRound round) {
        return round.generation() == authRoundGeneration
                && round.channel() == ctx.channel()
                && round.channel().isActive();
    }

    /**
     * Identity of one async auth round — the generation at which it started and the channel it was issued
     * on — so a continuation landing after the round was superseded, or after the channel closed, no-ops.
     */
    private record AuthRound(int generation, Channel channel) {
    }

    /**
     * Adapt an already-resolved {@link AuthData} into a minimal {@link AuthenticationDataProvider} exposing
     * only the command credential. Used on the async path so {@link #getAuthenticationDataProvider()} reflects
     * the freshly-resolved credential ({@code getCommandData()} is an observable contract — see
     * {@code TokenOauth2AuthenticatedProducerConsumerTest}) without re-invoking the plugin.
     */
    private static AuthenticationDataProvider commandDataProvider(AuthData authData) {
        byte[] bytes = authData == null ? null : authData.getBytes();
        return new AuthenticationDataProvider() {
            @Override
            public boolean hasDataFromCommand() {
                return bytes != null;
            }

            @Override
            public String getCommandData() {
                return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
            }
        };
    }

    /**
     * The outcome of resolving one credential round: the {@link AuthData} to send on the wire, and the
     * {@link AuthenticationDataProvider} to publish as {@link #authenticationDataProvider} — or {@code null}
     * to keep the current provider (a non-refresh challenge round).
     */
    private record ResolvedAuthData(AuthenticationDataProvider providerToPublish, AuthData authData) {
    }

    @Override
    protected void handleSendReceipt(CommandSendReceipt sendReceipt) {
        checkArgument(state == State.Ready);

        long producerId = sendReceipt.getProducerId();
        long sequenceId = sendReceipt.getSequenceId();
        long highestSequenceId = sendReceipt.getHighestSequenceId();
        long ledgerId = -1;
        long entryId = -1;
        if (sendReceipt.hasMessageId()) {
            ledgerId = sendReceipt.getMessageId().getLedgerId();
            entryId = sendReceipt.getMessageId().getEntryId();
        }
        ProducerImpl<?> producer = producers.get(producerId);
        if (ledgerId == -1 && entryId == -1) {
            if (producer == null) {
                log.warn()
                        .attr("sequenceId", sequenceId)
                        .attr("highestSequenceId", highestSequenceId)
                        .attr("producerId", producerId)
                        .attr("name", "null")
                        .log("Message published by producer has been dropped");
            } else {
                producer.printWarnLogWhenCanNotDetermineDeduplication(ctx.channel(), sequenceId, highestSequenceId);
            }

        } else if (producer != null) {
                log.debug().attr("producerId", producerId)
                        .attr("producerName", producer.getProducerName())
                        .attr("sequenceId", sequenceId).attr("highestSequenceId", highestSequenceId)
                        .attr("ledgerId", ledgerId).attr("entryId", entryId)
                        .log("Got receipt for producer");
        }

        if (producer != null) {
            producer.ackReceived(this, sequenceId, highestSequenceId, ledgerId, entryId);
        } else {
                log.debug().attr("producerId", producerId)
                        .attr("ledgerId", ledgerId)
                        .attr("entryId", entryId)
                        .log("Producer is already closed, ignore published message [-]");
        }
    }

    @Override
    protected void handleAckResponse(CommandAckResponse ackResponse) {
        checkArgument(state == State.Ready);
        checkArgument(ackResponse.getRequestId() >= 0);
        long requestId = ackResponse.getRequestId();
        CompletableFuture<?> completableFuture = pendingRequests.get(requestId);
        if (completableFuture != null && removePendingRequest(requestId, completableFuture)) {
            if (!ackResponse.hasError()) {
                completableFuture.complete(null);
            } else {
                completableFuture.completeExceptionally(
                        getPulsarClientException(ackResponse.getError(),
                                                 buildError(ackResponse.getRequestId(), ackResponse.getMessage())));
            }
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", ackResponse.getRequestId())
                    .attr("consumerid", ackResponse.hasConsumerId())
                    .log("AckResponse has already completed when receiving response");
        }
    }


    @Override
    protected void handleMessage(CommandMessage cmdMessage, ByteBuf headersAndPayload) {
        checkArgument(state == State.Ready);
            log.debug().attr("cmdMessage", cmdMessage)
                    .log("Received a message from the server");
        ConsumerImpl<?> consumer = consumers.get(cmdMessage.getConsumerId());
        if (consumer != null) {
            consumer.messageReceived(cmdMessage, headersAndPayload, this);
        }
    }

    @Override
    protected void handleActiveConsumerChange(CommandActiveConsumerChange change) {
        checkArgument(state == State.Ready);
            log.debug().attr("change", change)
                    .log("Received a consumer group change message from the server");
        ConsumerImpl<?> consumer = consumers.get(change.getConsumerId());
        if (consumer != null) {
            consumer.activeConsumerChanged(change.isIsActive());
        }
    }

    @Override
    protected void handleSuccess(CommandSuccess success) {
        checkArgument(state == State.Ready);
            log.debug().attr("requestId", success.getRequestId())
                    .log("Received success response from server");
        long requestId = success.getRequestId();
        CompletableFuture<?> requestFuture = pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            requestFuture.complete(null);
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", success.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleGetLastMessageIdSuccess(CommandGetLastMessageIdResponse success) {
        checkArgument(state == State.Ready);
            log.debug().attr("requestId", success.getRequestId())
                    .log("Received success GetLastMessageId response from server");
        long requestId = success.getRequestId();
        CompletableFuture<CommandGetLastMessageIdResponse> requestFuture =
                (CompletableFuture<CommandGetLastMessageIdResponse>) pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            requestFuture.complete(new CommandGetLastMessageIdResponse().copyFrom(success));
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", success.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleProducerSuccess(CommandProducerSuccess success) {
        checkArgument(state == State.Ready);
            log.debug().attr("requestId", success.getRequestId())
                    .attr("producerName", success.getProducerName())
                    .log("Received producer success response from server");
        long requestId = success.getRequestId();
        if (!success.isProducerReady()) {
            // We got a success operation but the producer is not ready. This means that the producer has been queued up
            // in broker. We need to leave the future pending until we get the final confirmation. We just mark that
            // we have received a response, in order to avoid the timeout.
            TimedCompletableFuture<?> requestFuture = pendingRequests.get(requestId);
            if (requestFuture != null) {
                log.info()
                        .attr("producerName", success.getProducerName())
                        .attr("requestId", requestId)
                        .log("Producer has been queued up at broker");
                requestFuture.markAsResponded();
            }
            return;
        }

        CompletableFuture<ProducerResponse> requestFuture =
                (CompletableFuture<ProducerResponse>) pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            ProducerResponse pr = new ProducerResponse(success.getProducerName(),
                    success.getLastSequenceId(),
                    success.getSchemaVersion(),
                    success.hasTopicEpoch() ? Optional.of(success.getTopicEpoch()) : Optional.empty());
            requestFuture.complete(pr);
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", success.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleLookupResponse(CommandLookupTopicResponse lookupResult) {
        log.debug(e -> {
            CommandLookupTopicResponse.LookupType response =
                    lookupResult.hasResponse() ? lookupResult.getResponse() : null;
            e.attr("requestId", lookupResult.getRequestId()).attr("response", response)
                    .log("Received Broker lookup response");
        });

        long requestId = lookupResult.getRequestId();
        CompletableFuture<LookupDataResult> requestFuture =
                (CompletableFuture<LookupDataResult>) pendingRequests.get(requestId);

        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            if (requestFuture.isCompletedExceptionally()) {
                log.debug()
                        .attr("requestId", lookupResult.getRequestId())
                        .log("Request already timed-out");
                return;
            }
            // Complete future with exception if : Result.response=fail/null
            if (!lookupResult.hasResponse()
                    || CommandLookupTopicResponse.LookupType.Failed.equals(lookupResult.getResponse())) {
                if (lookupResult.hasError()) {
                    checkServerError(lookupResult.getError(),
                            lookupResult.hasMessage() ? lookupResult.getMessage() : lookupResult.getError().name());
                    requestFuture.completeExceptionally(
                            getPulsarClientException(lookupResult.getError(),
                                    buildError(lookupResult.getRequestId(),
                                            lookupResult.hasMessage() ? lookupResult.getMessage() : null)));
                } else {
                    requestFuture
                            .completeExceptionally(new PulsarClientException.LookupException("Empty lookup response"));
                }
            } else {
                requestFuture.complete(new LookupDataResult(lookupResult));
            }
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", lookupResult.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handlePartitionResponse(CommandPartitionedTopicMetadataResponse lookupResult) {
        log.debug(e -> {
            CommandPartitionedTopicMetadataResponse.LookupType response =
                    lookupResult.hasResponse() ? lookupResult.getResponse() : null;
            int partitions = lookupResult.hasPartitions() ? lookupResult.getPartitions() : -1;
            e.attr("requestId", lookupResult.getRequestId()).attr("response", response)
                    .attr("partitions", partitions).log("Received Broker Partition response");
        });

        long requestId = lookupResult.getRequestId();
        CompletableFuture<LookupDataResult> requestFuture =
                (CompletableFuture<LookupDataResult>) pendingRequests.get(requestId);

        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            if (requestFuture.isCompletedExceptionally()) {
                log.debug()
                        .attr("requestId", lookupResult.getRequestId())
                        .log("Request already timed-out");
                return;
            }
            // Complete future with exception if : Result.response=fail/null
            if (!lookupResult.hasResponse()
                    || CommandPartitionedTopicMetadataResponse.LookupType.Failed.equals(lookupResult.getResponse())) {
                if (lookupResult.hasError()) {
                    String message = buildError(lookupResult.getRequestId(),
                                                lookupResult.hasMessage() ? lookupResult.getMessage() : null);
                    checkServerError(lookupResult.getError(), message);
                    requestFuture.completeExceptionally(
                            getPulsarClientException(lookupResult.getError(), message));
                } else {
                    requestFuture
                            .completeExceptionally(new PulsarClientException.LookupException("Empty lookup response"));
                }
            } else {
                // return LookupDataResult when Result.response = success/redirect
                requestFuture.complete(new LookupDataResult(lookupResult.getPartitions()));
            }
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", lookupResult.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleReachedEndOfTopic(CommandReachedEndOfTopic commandReachedEndOfTopic) {
        final long consumerId = commandReachedEndOfTopic.getConsumerId();

        log.info().attr("consumerId", consumerId)
                .log("Broker notification reached the end of topic");

        ConsumerImpl<?> consumer = consumers.get(consumerId);
        if (consumer != null) {
            consumer.setTerminated();
        }
    }

    @Override
    protected void handleTopicMigrated(CommandTopicMigrated commandTopicMigrated) {
        final long resourceId = commandTopicMigrated.getResourceId();
        final String serviceUrl = commandTopicMigrated.hasBrokerServiceUrl()
                ? commandTopicMigrated.getBrokerServiceUrl()
                : null;
        final String serviceUrlTls = commandTopicMigrated.hasBrokerServiceUrlTls()
                ? commandTopicMigrated.getBrokerServiceUrlTls()
                : null;
        HandlerState resource = commandTopicMigrated.getResourceType() == ResourceType.Producer
                ? producers.get(resourceId)
                : consumers.get(resourceId);
        log.info().attr("resourceType", commandTopicMigrated.getResourceType().name())
                .attr("serviceUrl", serviceUrl)
                .attr("serviceUrlTls", serviceUrlTls)
                .log("Resource migrated to new service url");
        if (resource != null) {
            try {
                resource.setRedirectedClusterURI(serviceUrl, serviceUrlTls);
            } catch (URISyntaxException e) {
                log.info().attr("serviceUrl", serviceUrl)
                        .attr("serviceUrlTls", serviceUrlTls)
                        .attr("resourceId", resourceId)
                        .log("Invalid redirect URL");
            }
        }
    }

    // Called under lookupLock so disconnect can find every admitted or promoted request.
    private void registerPendingLookup(long requestId, TimedCompletableFuture<LookupDataResult> future) {
        pendingLookupRequestIds.add(requestId);
        pendingRequests.put(requestId, future);
    }

    @VisibleForTesting
    void releaseLookupPermit() {
        pendingLookupRequestSemaphore.release();
    }

    private void releasePermitAndDriveWaitingQueue() {
        while (true) {
            WaitingLookup next;
            synchronized (lookupLock) {
                next = waitingLookupRequests == null ? null : waitingLookupRequests.poll();
                if (next == null) {
                    releaseLookupPermit();
                    return;
                }
                // Transfer the active permit and publish the waiter before disconnect can scan pendingRequests.
                registerPendingLookup(next.requestId(), next.future());
            }

            try {
                // Let the current response finish first since a broker error may close the channel.
                // Once accepted, the task owns the unsent buffer even if disconnect completes the future.
                ctx.executor().execute(() -> writeLookup(next.request(), next.requestId(), next.future()));
                return;
            } catch (RejectedExecutionException e) {
                ReferenceCountUtil.release(next.request());
                if (!pendingRequests.remove(next.requestId(), next.future())) {
                    return; // Another completion owns the permit.
                }
                pendingLookupRequestIds.remove(next.requestId());
                next.future().completeExceptionally(e);
                // Still own the permit. Try the next waiter without recursing on a stopped executor.
            }
        }
    }

    private void writeLookup(ByteBuf request, long requestId, TimedCompletableFuture<LookupDataResult> future) {
        if (pendingRequests.get(requestId) != future) {
            // Disconnect removed the request before its write ran. Netty never received the buffer.
            ReferenceCountUtil.release(request);
            return;
        }
        requestTimeoutQueue.add(new RequestTime(requestId, RequestType.Lookup));
        ctx.writeAndFlush(request).addListener(writeFuture -> {
            if (!writeFuture.isSuccess()) {
                log.warn().attr("requestId", requestId).exceptionMessage(writeFuture.cause())
                        .log("Failed to send request to broker");
                if (removePendingRequest(requestId, future)) {
                    future.completeExceptionally(writeFuture.cause());
                }
            }
        });
    }

    /**
     * Claim a pending request on response, timeout, write failure, or disconnect.
     * Uses pendingRequests.remove(requestId, expectedFuture) as the single CAS contention point.
     * Only the thread that successfully removes the entry from pendingRequests owns the cleanup
     * responsibility (including permit release for lookup requests).
     *
     * @param requestId the request ID to remove
     * @param expectedFuture the expected future value for CAS comparison
     * @return true if this call successfully obtained ownership and performed cleanup
     */
    private boolean removePendingRequest(long requestId, CompletableFuture<?> expectedFuture) {
        // CAS: only one thread can successfully remove from pendingRequests
        if (!pendingRequests.remove(requestId, expectedFuture)) {
            return false;
        }
        // Won the CAS. If it's a lookup request, release the permit and drive waiting queue.
        if (pendingLookupRequestIds.remove(requestId)) {
            releasePermitAndDriveWaitingQueue();
        }
        return true;
    }

    @Override
    protected void handleSendError(CommandSendError sendError) {
        log.warn().attr("error", sendError.getError())
                .attr("message", sendError.getMessage()).log("Received send error from server");

        long producerId = sendError.getProducerId();
        long sequenceId = sendError.getSequenceId();

        ProducerImpl<?> producer = producers.get(producerId);
        if (producer == null) {
            log.warn().attr("producerId", producerId)
                    .log("Producer not found while handling send error");
            return;
        }

        switch (sendError.getError()) {
        case ChecksumError:
            producer.recoverChecksumError(this, sequenceId);
            break;
        case TopicTerminatedError:
            producer.terminated(this);
            break;
        case NotAllowedError:
            producer.recoverNotAllowedError(sequenceId, sendError.getMessage());
            break;
        default:
            // don't close this ctx, otherwise it will close all consumers and producers which use this ctx
            if (producer instanceof GeoReplicationProducerImpl geo) {
                geo.recordReconnectRetry(this, sendError);
            }
            producer.connectionClosed(this, Optional.empty(), Optional.empty());
        }
    }

    @Override
    protected void handleError(CommandError error) {
        checkArgument(state == State.SentConnectFrame || state == State.Ready);

        log.warn().attr("message", error.getMessage())
                .log("Received error from server");
        long requestId = error.getRequestId();
        if (error.getError() == ServerError.ProducerBlockedQuotaExceededError) {
            log.warn("Producer creation has been blocked because backlog quota exceeded for producer topic");
        }
        if (error.getError() == ServerError.AuthenticationError) {
            connectionFuture.completeExceptionally(
                    new PulsarClientException.AuthenticationException(error.getMessage()));
            log.error("Failed to authenticate the client");
        }
        if (error.getError() == ServerError.NotAllowedError) {
            log.error().attr("message", error.getMessage()).log("Get not allowed error");
            connectionFuture.completeExceptionally(new PulsarClientException.NotAllowedException(error.getMessage()));
        }
        CompletableFuture<?> requestFuture = pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            requestFuture.completeExceptionally(
                    getPulsarClientException(error.getError(),
                                             buildError(error.getRequestId(), error.getMessage())));
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", error.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleCloseProducer(CommandCloseProducer closeProducer) {
        final long producerId = closeProducer.getProducerId();
        log.info().attr("producerId", producerId)
                .attr("assignedBrokerUrl",
                        closeProducer.hasAssignedBrokerServiceUrl()
                                ? closeProducer.getAssignedBrokerServiceUrl() : null)
                .attr("assignedBrokerUrlTls",
                        closeProducer.hasAssignedBrokerServiceUrlTls()
                                ? closeProducer.getAssignedBrokerServiceUrlTls() : null)
                .log("Broker notification of closed producer");
        ProducerImpl<?> producer = producers.remove(producerId);
        if (producer != null) {
            String brokerServiceUrl = getBrokerServiceUrl(closeProducer, producer);
            Optional<URI> hostUri = parseUri(brokerServiceUrl,
                                             closeProducer.hasRequestId() ? closeProducer.getRequestId() : null);
            Optional<Long> initialConnectionDelayMs = hostUri.map(__ -> 0L);
            producer.connectionClosed(this, initialConnectionDelayMs, hostUri);
        } else {
            log.warn().attr("producerId", producerId)
                    .log("Producer not found while closing producer");
        }
    }

    private static String getBrokerServiceUrl(CommandCloseProducer closeProducer, ProducerImpl<?> producer) {
        if (producer.getClient().getConfiguration().isUseTls()) {
            if (closeProducer.hasAssignedBrokerServiceUrlTls()) {
                return closeProducer.getAssignedBrokerServiceUrlTls();
            }
        } else if (closeProducer.hasAssignedBrokerServiceUrl()) {
            return closeProducer.getAssignedBrokerServiceUrl();
        }
        return null;
    }

    @Override
    protected void handleCloseConsumer(CommandCloseConsumer closeConsumer) {
        final long consumerId = closeConsumer.getConsumerId();
        log.info().attr("consumerId", consumerId)
                .attr("assignedBrokerUrl",
                        closeConsumer.hasAssignedBrokerServiceUrl()
                                ? closeConsumer.getAssignedBrokerServiceUrl() : null)
                .attr("assignedBrokerUrlTls",
                        closeConsumer.hasAssignedBrokerServiceUrlTls()
                                ? closeConsumer.getAssignedBrokerServiceUrlTls() : null)
                .log("Broker notification of closed consumer");
        ConsumerImpl<?> consumer = consumers.remove(consumerId);
        if (consumer != null) {
            String brokerServiceUrl = getBrokerServiceUrl(closeConsumer, consumer);
            Optional<URI> hostUri = parseUri(brokerServiceUrl,
                                             closeConsumer.hasRequestId() ? closeConsumer.getRequestId() : null);
            Optional<Long> initialConnectionDelayMs = hostUri.map(__ -> 0L);
            consumer.connectionClosed(this, initialConnectionDelayMs, hostUri);
        } else {
            log.warn().attr("consumerId", consumerId)
                    .log("Consumer not found while closing consumer");
        }
    }

    private static String getBrokerServiceUrl(CommandCloseConsumer closeConsumer, ConsumerImpl<?> consumer) {
        if (consumer.getClient().getConfiguration().isUseTls()) {
            if (closeConsumer.hasAssignedBrokerServiceUrlTls()) {
                return closeConsumer.getAssignedBrokerServiceUrlTls();
            }
        } else if (closeConsumer.hasAssignedBrokerServiceUrl()) {
            return closeConsumer.getAssignedBrokerServiceUrl();
        }
        return null;
    }

    private Optional<URI> parseUri(String url, Long requestId) {
        try {
            if (url != null) {
                return Optional.of(new URI(url));
            }
        } catch (URISyntaxException e) {
            log.warn().attr("url", url)
                    .attr("requestId", requestId)
                    .exception(e)
                    .log("Invalid redirect URL");
        }
        return Optional.empty();
    }

    @Override
    protected boolean isHandshakeCompleted() {
        return state == State.Ready;
    }

    public CompletableFuture<LookupDataResult> newLookup(ByteBuf request, long requestId) {
        TimedCompletableFuture<LookupDataResult> future = new TimedCompletableFuture<>();

        boolean closed;
        boolean send;
        synchronized (lookupLock) {
            closed = waitingLookupRequests == null;
            send = !closed && pendingLookupRequestSemaphore.tryAcquire();
            if (send) {
                registerPendingLookup(requestId, future);
            } else if (!closed && waitingLookupRequests.size() < maxWaitingLookupRequests) {
                waitingLookupRequests.add(new WaitingLookup(requestId, request, future));
                return future;
            }
        }

        if (send) {
            writeLookup(request, requestId, future);
        } else {
            ReferenceCountUtil.release(request);
            if (closed) {
                future.completeExceptionally(new ConnectException("Disconnected from server at " + remoteAddress));
            } else {
                log.debug().attr("requestId", requestId).log("Failed to add lookup-request into waiting queue");
                future.completeExceptionally(new PulsarClientException.TooManyRequestsException(String.format(
                        "Requests number out of config: There are {%s} lookup requests outstanding and {%s} requests"
                                + " pending.", pendingLookupRequestIds.size(), maxWaitingLookupRequests)));
            }
        }
        return future;
    }

    public CompletableFuture<GetTopicsResult> newGetTopicsOfNamespace(ByteBuf request, long requestId) {
        return sendRequestAndHandleTimeout(request, requestId, RequestType.GetTopics, true);
    }

    public CompletableFuture<Void> newAckForReceipt(ByteBuf request, long requestId) {
        return sendRequestAndHandleTimeout(request, requestId, RequestType.AckResponse, true);
    }

    public void newAckForReceiptWithFuture(ByteBuf request, long requestId,
                                           TimedCompletableFuture<Void> future) {
        sendRequestAndHandleTimeout(request, requestId, RequestType.AckResponse, false, future);
    }

    @Override
    protected void handleGetTopicsOfNamespaceSuccess(CommandGetTopicsOfNamespaceResponse success) {
        checkArgument(state == State.Ready);

        long requestId = success.getRequestId();
        List<String> topics = success.getTopicsList();


        log.debug()
                .attr("requestId", success.getRequestId())
                .attr("topicsCount", topics.size())
                .log("Received get topics of namespace success response from server");

        CompletableFuture<GetTopicsResult> requestFuture =
                (CompletableFuture<GetTopicsResult>) pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            requestFuture.complete(new GetTopicsResult(topics,
                    success.hasTopicsHash() ? success.getTopicsHash() : null,
                    success.isFiltered(),
                    success.isChanged()));
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", success.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleGetSchemaResponse(CommandGetSchemaResponse commandGetSchemaResponse) {
        checkArgument(state == State.Ready);

        long requestId = commandGetSchemaResponse.getRequestId();

        CompletableFuture<CommandGetSchemaResponse> future =
                (CompletableFuture<CommandGetSchemaResponse>) pendingRequests.get(requestId);
        if (future == null || !removePendingRequest(requestId, future)) {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", requestId)
                    .log("Received unknown request id from server");
            return;
        }
        future.complete(new CommandGetSchemaResponse().copyFrom(commandGetSchemaResponse));
    }

    @Override
    protected void handleGetOrCreateSchemaResponse(CommandGetOrCreateSchemaResponse commandGetOrCreateSchemaResponse) {
        checkArgument(state == State.Ready);
        long requestId = commandGetOrCreateSchemaResponse.getRequestId();
        CompletableFuture<CommandGetOrCreateSchemaResponse> future =
                (CompletableFuture<CommandGetOrCreateSchemaResponse>) pendingRequests.get(requestId);
        if (future == null || !removePendingRequest(requestId, future)) {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", commandGetOrCreateSchemaResponse.getRequestId())
                    .log("Received unknown request id from server");
            return;
        }
        future.complete(new CommandGetOrCreateSchemaResponse().copyFrom(commandGetOrCreateSchemaResponse));
    }

    Promise<Void> newPromise() {
        return ctx.newPromise();
    }

    public ChannelHandlerContext ctx() {
        return ctx;
    }

    @VisibleForTesting
    protected Channel channel() {
        return ctx.channel();
    }

    CompletableFuture<Void> connectionFuture() {
        return connectionFuture;
    }

    CompletableFuture<ProducerResponse> sendRequestWithId(ByteBuf cmd, long requestId) {
        return sendRequestAndHandleTimeout(cmd, requestId, RequestType.Command, true);
    }

    CompletableFuture<ProducerResponse> closePendingProducer(long producerId, long createRequestId,
                                                             long closeRequestId) {
        var create = pendingRequests.get(createRequestId);
        CompletableFuture<ProducerResponse> close;
        if (create != null && !create.hasGotResponse() && ctx.executor().inEventLoop()) {
            // An off-loop create may still be in the event loop's queue. Don't let an inline close overtake it.
            close = FutureUtil.composeAsync(() -> sendRequestWithId(
                    Commands.newCloseProducer(producerId, closeRequestId), closeRequestId), ctx.executor());
        } else {
            close = sendRequestWithId(Commands.newCloseProducer(producerId, closeRequestId), closeRequestId);
        }
        return close.whenComplete((__, error) -> {
            // A queued create no longer times out and the broker may only answer the close.
            if (create != null && removePendingRequest(createRequestId, create)) {
                create.cancel(false);
            }
        });
    }

    /**
     * Send a scalable-topic session request (PIP-468/486) with the standard request
     * bookkeeping — pending-request registration, request-timeout tracking, and
     * write-failure completion — instead of hand-rolling it at the call site. The matching
     * response handler completes the returned future by request id.
     */
    public <T> CompletableFuture<T> sendScalableSessionRequest(ByteBuf requestMessage, long requestId) {
        return sendRequestAndHandleTimeout(requestMessage, requestId, RequestType.Command, true);
    }

    private <T> void sendRequestAndHandleTimeout(ByteBuf requestMessage, long requestId,
                                                 RequestType requestType, boolean flush,
                                                 TimedCompletableFuture<T> future) {
        pendingRequests.put(requestId, future);
        (flush ? ctx.writeAndFlush(requestMessage) : ctx.write(requestMessage)).addListener(writeFuture -> {
            if (!writeFuture.isSuccess()) {
                if (removePendingRequest(requestId, future)) {
                    log.warn()
                            .attr("send", requestType.getDescription())
                            .exceptionMessage(writeFuture.cause())
                            .log("Failed to send to broker");
                    future.completeExceptionally(writeFuture.cause());
                }
            }
        });
        requestTimeoutQueue.add(new RequestTime(requestId, requestType));
    }

    private <T> CompletableFuture<T> sendRequestAndHandleTimeout(ByteBuf requestMessage, long requestId,
                                                   RequestType requestType, boolean flush) {
        TimedCompletableFuture<T> future = new TimedCompletableFuture<>();
        sendRequestAndHandleTimeout(requestMessage, requestId, requestType, flush, future);
        return future;
    }

    public CompletableFuture<CommandGetLastMessageIdResponse> sendGetLastMessageId(ByteBuf request, long requestId) {
        return sendRequestAndHandleTimeout(request, requestId, RequestType.GetLastMessageId, true);
    }

    public CompletableFuture<Optional<SchemaInfo>> sendGetSchema(ByteBuf request, long requestId) {
        return sendGetRawSchema(request, requestId).thenCompose(commandGetSchemaResponse -> {
            if (commandGetSchemaResponse.hasErrorCode()) {
                // Request has failed
                ServerError rc = commandGetSchemaResponse.getErrorCode();
                if (rc == ServerError.TopicNotFound) {
                    return CompletableFuture.completedFuture(Optional.empty());
                } else {
                    return FutureUtil.failedFuture(
                        getPulsarClientException(rc,
                                buildError(requestId, commandGetSchemaResponse.getErrorMessage())));
                }
            } else {
                return CompletableFuture.completedFuture(
                    Optional.of(SchemaInfoUtil.newSchemaInfo(commandGetSchemaResponse.getSchema())));
            }
        });
    }

    public CompletableFuture<CommandGetSchemaResponse> sendGetRawSchema(ByteBuf request, long requestId) {
        return sendRequestAndHandleTimeout(request, requestId, RequestType.GetSchema, true);
    }

    public CompletableFuture<byte[]> sendGetOrCreateSchema(ByteBuf request, long requestId) {
        CompletableFuture<CommandGetOrCreateSchemaResponse> future = sendRequestAndHandleTimeout(request, requestId,
                RequestType.GetOrCreateSchema, true);
        return future.thenCompose(response -> {
            if (response.hasErrorCode()) {
                // Request has failed
                ServerError rc = response.getErrorCode();
                if (rc == ServerError.TopicNotFound) {
                    return CompletableFuture.completedFuture(SchemaVersion.Empty.bytes());
                } else {
                    return FutureUtil.failedFuture(getPulsarClientException(
                                                           rc, buildError(requestId, response.getErrorMessage())));
                }
            } else {
                return CompletableFuture.completedFuture(response.getSchemaVersion());
            }
        });
    }

    @Override
    protected void handleNewTxnResponse(CommandNewTxnResponse command) {
        TransactionMetaStoreHandler handler = checkAndGetTransactionMetaStoreHandler(command.getTxnidMostBits());
        if (handler != null) {
            handler.handleNewTxnResponse(command);
        }
    }

    @Override
    protected void handleAddPartitionToTxnResponse(CommandAddPartitionToTxnResponse command) {
        TransactionMetaStoreHandler handler = checkAndGetTransactionMetaStoreHandler(command.getTxnidMostBits());
        if (handler != null) {
            handler.handleAddPublishPartitionToTxnResponse(command);
        }
    }

    @Override
    protected void handleAddSubscriptionToTxnResponse(CommandAddSubscriptionToTxnResponse command) {
        TransactionMetaStoreHandler handler = checkAndGetTransactionMetaStoreHandler(command.getTxnidMostBits());
        if (handler != null) {
            handler.handleAddSubscriptionToTxnResponse(command);
        }
    }

    @Override
    protected void handleEndTxnOnPartitionResponse(CommandEndTxnOnPartitionResponse command) {
        TransactionBufferHandler handler = checkAndGetTransactionBufferHandler();
        if (handler != null) {
            handler.handleEndTxnOnTopicResponse(command.getRequestId(), command);
        }
    }

    @Override
    protected void handleEndTxnOnSubscriptionResponse(CommandEndTxnOnSubscriptionResponse command) {
        TransactionBufferHandler handler = checkAndGetTransactionBufferHandler();
        if (handler != null) {
            handler.handleEndTxnOnSubscriptionResponse(command.getRequestId(), command);
        }
    }

    @Override
    protected void handleEndTxnResponse(CommandEndTxnResponse command) {
        TransactionMetaStoreHandler handler = checkAndGetTransactionMetaStoreHandler(command.getTxnidMostBits());
        if (handler != null) {
            handler.handleEndTxnResponse(command);
        }
    }

    @Override
    protected void handleTcClientConnectResponse(CommandTcClientConnectResponse response) {
        checkArgument(state == State.Ready);

        log.debug()
                .attr("requestId", response.getRequestId())
                .log("Received tc client connect response from server");
        long requestId = response.getRequestId();
        CompletableFuture<?> requestFuture = pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            if (!response.hasError()) {
                requestFuture.complete(null);
            } else {
                ServerError error = response.getError();
                log.error().attr("requestId", response.getRequestId())
                        .attr("error", response.getError())
                        .attr("message", response.getMessage())
                        .log("Got tc client connect response error");
                requestFuture.completeExceptionally(getExceptionByServerError(error, response.getMessage()));
            }
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", response.getRequestId())
                    .log("Tc client connect command has been completed and get response for request");
        }
    }

    private TransactionMetaStoreHandler checkAndGetTransactionMetaStoreHandler(long tcId) {
        TransactionMetaStoreHandler handler = transactionMetaStoreHandlers.get(tcId);
        if (handler == null) {
            // The connection is shared with producers and consumers, and a handler that moved to another leader has
            // already deregistered from it, so a late response is dropped; the request is retried by its handler.
            log.warn().attr("tcId", tcId)
                    .log("Dropping a transaction coordinator response, no handler is registered");
        }
        return handler;
    }

    private TransactionBufferHandler checkAndGetTransactionBufferHandler() {
        if (transactionBufferHandler == null) {
            channel().close();
            log.warn("Close the channel since can't get the transaction buffer handler.");
        }
        return transactionBufferHandler;
    }

    public CompletableFuture<CommandWatchTopicListSuccess> newWatchTopicList(
            BaseCommand commandWatchTopicList, long requestId) {
        if (!supportsTopicWatchers) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.NotAllowedException(
                            "Broker does not support topic list watchers."));
        }
        return sendRequestAndHandleTimeout(Commands.serializeWithSize(commandWatchTopicList), requestId,
                RequestType.Command, true);
    }

    /**
     * Create and send a WatchTopicList request including the topics-hash.
     * Delegates to the existing BaseCommand-based method after building the command.
     */
    public CompletableFuture<CommandWatchTopicListSuccess> newWatchTopicList(
            long requestId, long watcherId, String namespace, String topicsPattern, String topicsHash) {
        BaseCommand cmd = Commands.newWatchTopicList(requestId, watcherId, namespace, topicsPattern, topicsHash);
        return newWatchTopicList(cmd, requestId);
    }

    public CompletableFuture<CommandSuccess> newWatchTopicListClose(
            BaseCommand commandWatchTopicListClose, long requestId) {
        return sendRequestAndHandleTimeout(
                Commands.serializeWithSize(commandWatchTopicListClose), requestId, RequestType.Command, true);
    }

    @Override
    protected void handleCommandWatchTopicListSuccess(CommandWatchTopicListSuccess commandWatchTopicListSuccess) {
        checkArgument(state == State.Ready);

        log.debug()
                .attr("requestId", commandWatchTopicListSuccess.getRequestId())
                .log("Received watchTopicListSuccess response from server");
        long requestId = commandWatchTopicListSuccess.getRequestId();
        CompletableFuture<CommandWatchTopicListSuccess> requestFuture =
                (CompletableFuture<CommandWatchTopicListSuccess>) pendingRequests.get(requestId);
        if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
            requestFuture.complete(new CommandWatchTopicListSuccess().copyFrom(commandWatchTopicListSuccess));
        } else {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", commandWatchTopicListSuccess.getRequestId())
                    .log("Received unknown request id from server");
        }
    }

    @Override
    protected void handleCommandWatchTopicUpdate(CommandWatchTopicUpdate commandWatchTopicUpdate) {
        checkArgument(state == State.Ready);

        log.debug()
                .attr("watcherId", commandWatchTopicUpdate.getWatcherId())
                .log("Received watchTopicUpdate command from server");
        long watcherId = commandWatchTopicUpdate.getWatcherId();
        TopicListWatcher watcher = topicListWatchers.get(watcherId);
        if (watcher != null) {
            watcher.handleCommandWatchTopicUpdate(commandWatchTopicUpdate);
        } else {
            log.warn().attr("watcherId", watcherId)
                    .log("Received topic list update for unknown watcher from server");
        }
    }

    @Override
    protected void handleCommandScalableTopicUpdate(
            org.apache.pulsar.common.api.proto.CommandScalableTopicUpdate cmd) {
        checkArgument(state == State.Ready);

        long sessionId = cmd.getSessionId();
        log.debug().attr("sessionId", sessionId).log("Received scalableTopicUpdate");

        if (cmd.hasError()) {
            // Error response for the initial lookup
            DagWatchSession session = dagWatchSessions.remove(sessionId);
            if (session != null) {
                session.onError(cmd.getError(), cmd.hasMessage() ? cmd.getMessage() : null);
            } else {
                log.warn().attr("sessionId", sessionId)
                        .log("Received scalable topic error for unknown session");
            }
            return;
        }

        DagWatchSession session = dagWatchSessions.get(sessionId);
        if (session != null) {
            String resolvedTopicName = cmd.hasResolvedTopicName() ? cmd.getResolvedTopicName() : null;
            session.onUpdate(cmd.getDag(), resolvedTopicName);
        } else {
            log.warn().attr("sessionId", sessionId)
                    .log("Received scalable topic update for unknown session");
        }
    }

    public void registerDagWatchSession(long sessionId, DagWatchSession session) {
        dagWatchSessions.put(sessionId, session);
    }

    public void removeDagWatchSession(long sessionId) {
        dagWatchSessions.remove(sessionId);
    }

    @Override
    protected void handleCommandScalableTopicSubscribeResponse(
            org.apache.pulsar.common.api.proto.CommandScalableTopicSubscribeResponse cmd) {
        checkArgument(state == State.Ready);

        long requestId = cmd.getRequestId();
        log.debug().attr("requestId", requestId).log("Received scalableTopicSubscribeResponse");

        if (cmd.hasError()) {
            CompletableFuture<? extends Object> requestFuture = pendingRequests.get(requestId);
            if (requestFuture != null && removePendingRequest(requestId, requestFuture)) {
                requestFuture.completeExceptionally(getPulsarClientException(cmd.getError(),
                        "Scalable topic subscribe failed: " + cmd.getError()
                                + (cmd.hasMessage() ? " - " + cmd.getMessage() : "")));
            }
            return;
        }

        @SuppressWarnings("unchecked")
        TimedCompletableFuture<org.apache.pulsar.common.api.proto.ScalableConsumerAssignment>
                requestFuture = (TimedCompletableFuture<
                org.apache.pulsar.common.api.proto.ScalableConsumerAssignment>) pendingRequests.get(requestId);
        if (requestFuture == null || !removePendingRequest(requestId, requestFuture)) {
            duplicatedResponseCounter.incrementAndGet();
            log.warn().attr("requestId", requestId)
                    .log("Received scalable topic subscribe response for unknown / completed request");
            return;
        }
        // Defensive copy: the proto payload's backing buffer is reused by the decoder
        // once we return. Build a snapshot the future's downstream consumers can hold.
        var assignment = new org.apache.pulsar.common.api.proto.ScalableConsumerAssignment();
        assignment.copyFrom(cmd.getAssignment());
        requestFuture.complete(assignment);
    }

    @Override
    protected void handleCommandScalableTopicAssignmentUpdate(
            org.apache.pulsar.common.api.proto.CommandScalableTopicAssignmentUpdate cmd) {
        checkArgument(state == State.Ready);

        long consumerId = cmd.getConsumerId();
        ScalableConsumerSession session = scalableConsumerSessions.get(consumerId);
        if (session == null) {
            log.warn().attr("consumerId", consumerId)
                    .log("Received scalable topic assignment update for unknown consumer");
            return;
        }
        var assignment = new org.apache.pulsar.common.api.proto.ScalableConsumerAssignment();
        assignment.copyFrom(cmd.getAssignment());
        session.onAssignmentUpdate(assignment);
    }

    public void registerScalableConsumerSession(long consumerId, ScalableConsumerSession session) {
        scalableConsumerSessions.put(consumerId, session);
    }

    public void removeScalableConsumerSession(long consumerId) {
        scalableConsumerSessions.remove(consumerId);
    }

    @Override
    protected void handleCommandWatchScalableTopicsUpdate(
            org.apache.pulsar.common.api.proto.CommandWatchScalableTopicsUpdate cmd) {
        checkArgument(state == State.Ready);

        long watchId = cmd.getWatchId();
        log.debug().attr("watchId", watchId).log("Received WatchScalableTopicsUpdate");

        if (cmd.hasError()) {
            // Error response — terminal for this watch (subscribe was rejected or the
            // server failed to compute the initial set). Drop the local registration so
            // a retry from the caller starts fresh.
            ScalableTopicsWatcherSession session = scalableTopicsWatchers.remove(watchId);
            if (session != null) {
                session.onError(cmd.getError(), cmd.hasMessage() ? cmd.getMessage() : null);
            } else {
                log.warn().attr("watchId", watchId)
                        .log("Received scalable-topics watch error for unknown watcher");
            }
            return;
        }

        ScalableTopicsWatcherSession session = scalableTopicsWatchers.get(watchId);
        if (session == null) {
            log.warn().attr("watchId", watchId)
                    .log("Received scalable-topics watch update for unknown watcher");
            return;
        }
        // Snapshot and diff are mutually exclusive via the proto oneof; switch on the
        // generated event-case enum and unpack accordingly.
        switch (cmd.getEventCase()) {
            case SNAPSHOT -> {
                var snapshot = cmd.getSnapshot();
                java.util.List<String> topics = new java.util.ArrayList<>(snapshot.getTopicsCount());
                for (int i = 0; i < snapshot.getTopicsCount(); i++) {
                    topics.add(snapshot.getTopicAt(i));
                }
                session.onSnapshot(topics);
            }
            case DIFF -> {
                var diff = cmd.getDiff();
                // LightProto pluralises count accessors with a trailing 's' on the field name,
                // hence `getAddedsCount` / `getRemovedsCount`.
                java.util.List<String> added = new java.util.ArrayList<>(diff.getAddedsCount());
                for (int i = 0; i < diff.getAddedsCount(); i++) {
                    added.add(diff.getAddedAt(i));
                }
                java.util.List<String> removed = new java.util.ArrayList<>(diff.getRemovedsCount());
                for (int i = 0; i < diff.getRemovedsCount(); i++) {
                    removed.add(diff.getRemovedAt(i));
                }
                session.onDiff(added, removed);
            }
            case NOT_SET -> log.warn().attr("watchId", watchId)
                    .log("Received scalable-topics watch update with no event payload");
            default -> log.warn().attr("watchId", watchId)
                    .attr("case", cmd.getEventCase())
                    .log("Received scalable-topics watch update with unknown event case");
        }
    }

    public void registerScalableTopicsWatcher(long watchId, ScalableTopicsWatcherSession watcher) {
        scalableTopicsWatchers.put(watchId, watcher);
    }

    public void removeScalableTopicsWatcher(long watchId) {
        scalableTopicsWatchers.remove(watchId);
    }

    /** Client-side receiver for transaction-coordinator assignment snapshots. */
    public interface TcAssignmentsWatcherSession {
        void onSnapshot(int parallelism, java.util.Map<Long, String[]> leaders);

        void onError(org.apache.pulsar.common.api.proto.ServerError error, String message);

        void connectionClosed();
    }

    public void registerTcAssignmentsWatcher(long watchId, TcAssignmentsWatcherSession watcher) {
        tcAssignmentsWatchers.put(watchId, watcher);
    }

    public void removeTcAssignmentsWatcher(long watchId) {
        tcAssignmentsWatchers.remove(watchId);
    }

    @Override
    protected void handleCommandWatchTcAssignmentsUpdate(
            org.apache.pulsar.common.api.proto.CommandWatchTcAssignmentsUpdate cmd) {
        checkArgument(state == State.Ready);
        long watchId = cmd.getWatchId();
        log.debug().attr("watchId", watchId).log("Received WatchTcAssignmentsUpdate");

        if (cmd.hasError()) {
            TcAssignmentsWatcherSession session = tcAssignmentsWatchers.remove(watchId);
            if (session != null) {
                session.onError(cmd.getError(), cmd.hasMessage() ? cmd.getMessage() : null);
            } else {
                log.warn().attr("watchId", watchId)
                        .log("Received TC-assignments watch error for unknown watcher");
            }
            return;
        }

        TcAssignmentsWatcherSession session = tcAssignmentsWatchers.get(watchId);
        if (session == null) {
            log.warn().attr("watchId", watchId)
                    .log("Received TC-assignments watch update for unknown watcher");
            return;
        }
        if (!cmd.hasSnapshot()) {
            log.warn().attr("watchId", watchId).log("TC-assignments update with no snapshot payload");
            return;
        }
        var snapshot = cmd.getSnapshot();
        java.util.Map<Long, String[]> leaders = new java.util.HashMap<>();
        for (int i = 0; i < snapshot.getAssignmentsCount(); i++) {
            var a = snapshot.getAssignmentAt(i);
            leaders.put(a.getTcId(), new String[] {
                    a.hasBrokerServiceUrl() ? a.getBrokerServiceUrl() : null,
                    a.hasBrokerServiceUrlTls() ? a.getBrokerServiceUrlTls() : null});
        }
        session.onSnapshot(snapshot.getParallelism(), leaders);
    }

    /**
     * check serverError and take appropriate action.
     * <ul>
     * <li>InternalServerError: close connection immediately</li>
     * <li>TooManyRequest: received error count is more than maxNumberOfRejectedRequestPerConnection in
     * #rejectedRequestResetTimeSec</li>
     * </ul>
     *
     * @param error
     * @param errMsg
     */
    private void checkServerError(ServerError error, String errMsg) {
        if (ServerError.ServiceNotReady.equals(error)) {
            log.warn().attr("error", errMsg)
                    .log("Close connection because received internal-server error");
            ctx.close();
        } else if (ServerError.TooManyRequests.equals(error)) {
            incrementRejectsAndMaybeClose();
        }
    }

    private void incrementRejectsAndMaybeClose() {
        long rejectedRequests = NUMBER_OF_REJECTED_REQUESTS_UPDATER.getAndIncrement(this);
        if (rejectedRequests == 0) {
            // schedule timer
            ctx.executor().schedule(() -> NUMBER_OF_REJECTED_REQUESTS_UPDATER.set(ClientCnx.this, 0),
                                    rejectedRequestResetTimeSec, TimeUnit.SECONDS);
        } else if (rejectedRequests >= maxNumberOfRejectedRequestPerConnection) {
            log.error().attr("received", NUMBER_OF_REJECTED_REQUESTS_UPDATER.get(ClientCnx.this))
                    .attr("rejectedRequestResetTimeSec", rejectedRequestResetTimeSec)
                    .log("Close connection because received rejected request in seconds");
            ctx.close();
        }
    }

    void registerConsumer(final long consumerId, final ConsumerImpl<?> consumer) {
        consumers.put(consumerId, consumer);
    }

    void registerProducer(final long producerId, final ProducerImpl<?> producer) {
        producers.put(producerId, producer);
    }

    void registerTransactionMetaStoreHandler(final long transactionMetaStoreId,
                                             final TransactionMetaStoreHandler handler) {
        transactionMetaStoreHandlers.put(transactionMetaStoreId, handler);
    }

    void removeTransactionMetaStoreHandler(final long transactionMetaStoreId,
                                           final TransactionMetaStoreHandler handler) {
        transactionMetaStoreHandlers.remove(transactionMetaStoreId, handler);
    }

    void registerTopicListWatcher(final long watcherId, final TopicListWatcher watcher) {
        topicListWatchers.put(watcherId, watcher);

    }

    public void registerTransactionBufferHandler(final TransactionBufferHandler handler) {
        transactionBufferHandler = handler;
    }

    void removeProducer(final long producerId) {
        producers.remove(producerId);
    }

    void removeConsumer(final long consumerId) {
        consumers.remove(consumerId);
    }

    void removeTopicListWatcher(final long watcherId) {
        topicListWatchers.remove(watcherId);
    }

    void setTargetBroker(InetSocketAddress targetBrokerAddress) {
        this.proxyToTargetBrokerAddress = String.format("%s:%d", targetBrokerAddress.getHostString(),
                targetBrokerAddress.getPort());
    }

    void setProxyToAnyBroker() {
        this.proxyToTargetBrokerAddress = PROXY_TO_ANY_BROKER_URL;
    }

    /**
     * Whether this connection goes through a proxy. True for both a specific-broker proxy connection
     * (proxyToTargetBrokerAddress is a {@code host:port}) and an any-broker pairing
     * ({@link #PROXY_TO_ANY_BROKER_URL}, the empty string); only a direct, non-proxied connection
     * leaves it null. Hence the null check rather than a comparison against the any-broker sentinel.
     */
    public boolean isProxied() {
        return proxyToTargetBrokerAddress != null;
    }

     void setRemoteHostName(String remoteHostName) {
        this.remoteHostName = remoteHostName;
    }

    private String buildError(long requestId, String errorMsg) {
        return new StringBuilder().append("{\"errorMsg\":\"").append(errorMsg)
            .append("\",\"reqId\":").append(requestId)
            .append(", \"remote\":\"").append(remoteAddress)
            .append("\", \"local\":\"").append(localAddress)
            .append("\"}").toString();
    }

    public static PulsarClientException getPulsarClientException(ServerError error, String errorMsg) {
        switch (error) {
        case AuthenticationError:
            return new PulsarClientException.AuthenticationException(errorMsg);
        case AuthorizationError:
            return new PulsarClientException.AuthorizationException(errorMsg);
        case ProducerBusy:
            return new PulsarClientException.ProducerBusyException(errorMsg);
        case ConsumerBusy:
            return new PulsarClientException.ConsumerBusyException(errorMsg);
        case InvalidTopicName:
            return new PulsarClientException.InvalidTopicNameException(errorMsg);
        case MetadataError:
            return new PulsarClientException.BrokerMetadataException(errorMsg);
        case PersistenceError:
            return new PulsarClientException.BrokerPersistenceException(errorMsg);
        case ServiceNotReady:
            return new PulsarClientException.ServiceNotReadyException(errorMsg);
        case TooManyRequests:
            return new PulsarClientException.TooManyRequestsException(errorMsg);
        case ProducerBlockedQuotaExceededError:
            return new PulsarClientException.ProducerBlockedQuotaExceededError(errorMsg);
        case ProducerBlockedQuotaExceededException:
            return new PulsarClientException.ProducerBlockedQuotaExceededException(errorMsg);
        case TopicTerminatedError:
            return new PulsarClientException.TopicTerminatedException(errorMsg);
        case IncompatibleSchema:
            return new PulsarClientException.IncompatibleSchemaException(errorMsg);
        case TopicNotFound:
            return new PulsarClientException.TopicDoesNotExistException(errorMsg);
        case SubscriptionNotFound:
            return new PulsarClientException.SubscriptionNotFoundException(errorMsg);
        case ConsumerAssignError:
            return new PulsarClientException.ConsumerAssignException(errorMsg);
        case NotAllowedError:
            return new PulsarClientException.NotAllowedException(errorMsg);
        case TransactionConflict:
            return new PulsarClientException.TransactionConflictException(errorMsg);
        case ProducerFenced:
            return new PulsarClientException.ProducerFencedException(errorMsg);
        case UnknownError:
        default:
            return new PulsarClientException(errorMsg);
        }
    }

    public static ServerError revertClientExToErrorCode(PulsarClientException ex) {
        if (ex instanceof PulsarClientException.AuthenticationException) {
            return ServerError.AuthenticationError;
        } else if (ex instanceof PulsarClientException.AuthorizationException) {
            return ServerError.AuthorizationError;
        } else if (ex instanceof PulsarClientException.ProducerBusyException) {
            return ServerError.ProducerBusy;
        } else if (ex instanceof PulsarClientException.ConsumerBusyException) {
            return ServerError.ConsumerBusy;
        } else if (ex instanceof PulsarClientException.InvalidTopicNameException) {
            return ServerError.InvalidTopicName;
        } else if (ex instanceof PulsarClientException.BrokerMetadataException) {
            return ServerError.MetadataError;
        } else if (ex instanceof PulsarClientException.BrokerPersistenceException) {
            return ServerError.PersistenceError;
        } else if (ex instanceof PulsarClientException.TooManyRequestsException) {
            return ServerError.TooManyRequests;
        } else if (ex instanceof PulsarClientException.LookupException) {
            return ServerError.ServiceNotReady;
        } else if (ex instanceof PulsarClientException.ProducerBlockedQuotaExceededError) {
            return ServerError.ProducerBlockedQuotaExceededError;
        } else if (ex instanceof PulsarClientException.ProducerBlockedQuotaExceededException) {
            return ServerError.ProducerBlockedQuotaExceededException;
        } else if (ex instanceof PulsarClientException.TopicTerminatedException) {
            return ServerError.TopicTerminatedError;
        } else if (ex instanceof PulsarClientException.IncompatibleSchemaException) {
            return ServerError.IncompatibleSchema;
        } else if (ex instanceof PulsarClientException.TopicDoesNotExistException) {
            return ServerError.TopicNotFound;
        } else if (ex instanceof PulsarClientException.SubscriptionNotFoundException) {
            return ServerError.SubscriptionNotFound;
        } else if (ex instanceof PulsarClientException.ConsumerAssignException) {
            return ServerError.ConsumerAssignError;
        } else if (ex instanceof PulsarClientException.NotAllowedException) {
            return ServerError.NotAllowedError;
        } else if (ex instanceof PulsarClientException.TransactionConflictException) {
            return ServerError.TransactionConflict;
        } else if (ex instanceof PulsarClientException.ProducerFencedException) {
            return ServerError.ProducerFenced;
        }
        return ServerError.UnknownError;
    }

    public void close() {
       if (ctx != null) {
           ctx.close();
       }
    }

    protected void closeWithException(Throwable e) {
       if (ctx != null) {
           connectionFuture.completeExceptionally(e);
           ctx.close();
       }
    }

    private void checkRequestTimeout() {
        while (!requestTimeoutQueue.isEmpty()) {
            RequestTime request = requestTimeoutQueue.peek();
            if (request == null || !request.isTimedOut(operationTimeoutMs)) {
                // if there is no request that is timed out then exit the loop
                break;
            }
            if (!requestTimeoutQueue.remove(request)) {
                // the request has been removed by another thread
                continue;
            }
            TimedCompletableFuture<?> requestFuture = pendingRequests.get(request.requestId);
            if (requestFuture != null && !requestFuture.hasGotResponse()) {
                boolean removed = removePendingRequest(request.requestId, requestFuture);
                if (removed) {
                    String timeoutMessage = request.requestType.getDescription() + " timeout";
                    if (requestFuture.completeExceptionally(new TimeoutException(timeoutMessage))) {
                        if (request.requestType == RequestType.Lookup) {
                            incrementRejectsAndMaybeClose();
                        }
                        log.warn().attr("requestType", request.requestType.getDescription())
                                .attr("durationMs", operationTimeoutMs)
                                .attr("requestId", request.requestId)
                                .log("Request timed out");
                    }
                }
            }
        }
    }

    /**
     * Check client connection is now free. This method will not change the state to idle.
     * @return true if the connection is eligible.
     */
    public boolean idleCheck() {
        synchronized (lookupLock) {
            if (!pendingRequests.isEmpty() || (waitingLookupRequests != null && !waitingLookupRequests.isEmpty())) {
                return false;
            }
        }
        if (!consumers.isEmpty()) {
            return false;
        }
        if (!producers.isEmpty()) {
            return false;
        }
        if (!transactionMetaStoreHandlers.isEmpty()) {
            return false;
        }
        if (!topicListWatchers.isEmpty()) {
            return false;
        }
        if (!dagWatchSessions.isEmpty()) {
            return false;
        }
        if (!scalableConsumerSessions.isEmpty()) {
            return false;
        }
        if (!scalableTopicsWatchers.isEmpty()) {
            return false;
        }
        if (!tcAssignmentsWatchers.isEmpty()) {
            return false;
        }
        return true;
    }
}
