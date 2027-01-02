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
package org.apache.pulsar.broker.service;

import static com.google.common.base.Preconditions.checkArgument;
import static jakarta.ws.rs.core.Response.Status.INTERNAL_SERVER_ERROR;
import static jakarta.ws.rs.core.Response.Status.NOT_FOUND;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.pulsar.broker.admin.AdminResource.getTopicNotFoundErrorMessage;
import static org.apache.pulsar.broker.admin.impl.PersistentTopicsBase.unsafeGetPartitionedTopicMetadataAsync;
import static org.apache.pulsar.broker.lookup.TopicLookupBase.lookupTopicWithoutAuthorizationAsync;
import static org.apache.pulsar.broker.service.ServerCnxThrottleTracker.ThrottleType;
import static org.apache.pulsar.broker.service.persistent.PersistentTopic.getMigratedClusterUrlAsync;
import static org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage.ignoreUnrecoverableBKException;
import static org.apache.pulsar.common.api.proto.ProtocolVersion.v5;
import static org.apache.pulsar.common.naming.Constants.WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.apache.pulsar.common.protocol.Commands.newLookupErrorResponse;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;
import com.google.common.util.concurrent.RateLimiter;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.ChannelPromise;
import io.netty.handler.codec.haproxy.HAProxyMessage;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.ScheduledFuture;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;
import javax.naming.AuthenticationException;
import javax.net.ssl.SSLSession;
import lombok.Getter;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.authentication.AuthenticationDataAnonymous;
import org.apache.pulsar.broker.authentication.AuthenticationDataForwarded;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSubscription;
import org.apache.pulsar.broker.authentication.AuthenticationProvider;
import org.apache.pulsar.broker.authentication.AuthenticationState;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.intercept.BrokerInterceptors;
import org.apache.pulsar.broker.limiter.ConnectionController;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServerMetadataException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionNotFoundException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicNotFoundException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.scalable.ConsumerAssignment;
import org.apache.pulsar.broker.service.scalable.ConsumerSession;
import org.apache.pulsar.broker.service.scalable.DagWatchSession;
import org.apache.pulsar.broker.service.scalable.NotControllerLeaderException;
import org.apache.pulsar.broker.service.scalable.ScalableTopicMetrics;
import org.apache.pulsar.broker.service.scalable.ScalableTopicMetrics.RequestType;
import org.apache.pulsar.broker.service.scalable.ScalableTopicService;
import org.apache.pulsar.broker.service.scalable.ScalableTopicsWatcherSession;
import org.apache.pulsar.broker.service.schema.SchemaRegistryService;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5.TcAssignmentsSnapshot;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.schema.SchemaInfoUtil;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.AuthData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAddPartitionToTxn;
import org.apache.pulsar.common.api.proto.CommandAddSubscriptionToTxn;
import org.apache.pulsar.common.api.proto.CommandAuthResponse;
import org.apache.pulsar.common.api.proto.CommandCloseConsumer;
import org.apache.pulsar.common.api.proto.CommandCloseProducer;
import org.apache.pulsar.common.api.proto.CommandConnect;
import org.apache.pulsar.common.api.proto.CommandConsumerStats;
import org.apache.pulsar.common.api.proto.CommandConsumerStatsResponse;
import org.apache.pulsar.common.api.proto.CommandEndTxn;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnPartition;
import org.apache.pulsar.common.api.proto.CommandEndTxnOnSubscription;
import org.apache.pulsar.common.api.proto.CommandFlow;
import org.apache.pulsar.common.api.proto.CommandGetLastMessageId;
import org.apache.pulsar.common.api.proto.CommandGetOrCreateSchema;
import org.apache.pulsar.common.api.proto.CommandGetSchema;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandLookupTopic;
import org.apache.pulsar.common.api.proto.CommandNewTxn;
import org.apache.pulsar.common.api.proto.CommandPartitionedTopicMetadata;
import org.apache.pulsar.common.api.proto.CommandProducer;
import org.apache.pulsar.common.api.proto.CommandRedeliverUnacknowledgedMessages;
import org.apache.pulsar.common.api.proto.CommandScalableTopicClose;
import org.apache.pulsar.common.api.proto.CommandScalableTopicLookup;
import org.apache.pulsar.common.api.proto.CommandScalableTopicSubscribe;
import org.apache.pulsar.common.api.proto.CommandScalableTopicUnsubscribe;
import org.apache.pulsar.common.api.proto.CommandSeek;
import org.apache.pulsar.common.api.proto.CommandSend;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CommandTcClientConnectRequest;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.CommandUnsubscribe;
import org.apache.pulsar.common.api.proto.CommandWatchScalableTopics;
import org.apache.pulsar.common.api.proto.CommandWatchScalableTopicsClose;
import org.apache.pulsar.common.api.proto.CommandWatchTcAssignments;
import org.apache.pulsar.common.api.proto.CommandWatchTcAssignmentsClose;
import org.apache.pulsar.common.api.proto.CommandWatchTopicList;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListClose;
import org.apache.pulsar.common.api.proto.FeatureFlags;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ScalableConsumerAssignment;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.api.proto.Schema;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.configuration.anonymizer.DefaultAuthenticationRoleLoggingAnonymizer;
import org.apache.pulsar.common.intercept.InterceptException;
import org.apache.pulsar.common.lookup.data.LookupData;
import org.apache.pulsar.common.naming.Metadata;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.CommandUtils;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.PulsarHandler;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.sasl.SaslConstants;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterUtil;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.StringInterner;
import org.apache.pulsar.common.util.collections.ConcurrentLongHashMap;
import org.apache.pulsar.common.util.netty.NettyChannelUtil;
import org.apache.pulsar.common.util.netty.NettyFutureUtil;
import org.apache.pulsar.common.util.netty.PulsarFlowControlHandler;
import org.apache.pulsar.functions.utils.Exceptions;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.exceptions.CoordinatorException;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStore;
import org.apache.pulsar.utils.TimedSingleThreadRateLimiter;

/**
 * Channel handler for the Pulsar broker.
 * <p>
 * Please see {@link org.apache.pulsar.common.protocol.PulsarDecoder} javadoc for important details about handle* method
 * parameter instance lifecycle.
 */
public class ServerCnx extends PulsarHandler implements TransportCnx {

    private static final Logger LOG = Logger.get(ServerCnx.class);
    private Logger log = LOG;

    // Shared by all connections, since the same warning applies to every connection of a proxy
    @SuppressWarnings("UnstableApiUsage")
    private static final RateLimiter FORWARDED_AUTH_DATA_WARN_LIMITER = RateLimiter.create(1.0 / 60);

    private static final Logger PAUSE_RECEIVING_LOG = Logger.get(ServerCnx.class.getName() + ".pauseReceiving");
    private final BrokerService service;
    private final ServiceConfiguration conf;
    private final SchemaRegistryService schemaService;
    private final String listenerName;
    private boolean defaultBinding;
    private final Map<Long, Long> recentlyClosedProducers;
    private final ConcurrentLongHashMap<CompletableFuture<Producer>> producers;
    /** Producers under creation (including WaitForExclusive while not yet completed on this connection). */
    private final ConcurrentLongHashMap<Producer> producersUnderCreation;
    private final ConcurrentLongHashMap<CompletableFuture<Consumer>> consumers;
    // Confined to the channel event loop. A consumer notification can itself trigger a write.
    private boolean notifyingConsumersWritable;
    private boolean consumerWritableNotificationScheduled;
    private final boolean scalableTopicsEnabled;
    private final TopicListService topicListService;
    private final BrokerInterceptor brokerInterceptor;
    private State state;
    private volatile boolean isActive = true;
    private String authRole = null;
    private volatile AuthenticationDataSource authenticationData;
    private AuthenticationProvider authenticationProvider;
    private AuthenticationState authState;
    // In case of proxy, if the authentication credentials are forwardable,
    // it will hold the credentials of the original client
    private AuthenticationState originalAuthState;
    private volatile AuthenticationDataSource originalAuthData;
    // Keep temporarily in order to verify after verifying proxy's authData
    private AuthData originalAuthDataCopy;
    // When authenticateOriginalAuthData is disabled, holds the state of the auth data that the proxy forwarded, if the
    // broker was able to validate it. It is only used to track and refresh the client's credentials: the role and the
    // auth data used for authorization don't come from it.
    private AuthenticationState forwardedAuthState;
    private String forwardedAuthMethod;
    private String forwardedAuthRole;
    private boolean forwardedAuthRefreshInProgress = false;
    private boolean pendingAuthChallengeResponse = false;
    private ScheduledFuture<?> authRefreshTask;
    private final DefaultAuthenticationRoleLoggingAnonymizer authenticationRoleLoggingAnonymizer;

    // Max number of pending requests per connections. If multiple producers are sharing the same connection the flow
    // control done by a single producer might not be enough to prevent write spikes on the broker.
    private final int maxPendingSendRequests;
    private final int resumeReadsThreshold;
    private int pendingSendRequest = 0;
    private final String replicatorPrefix;
    private String clientVersion = null;
    private String proxyVersion = null;
    private String clientSourceAddressAndPort;
    private int nonPersistentPendingMessages = 0;
    private final int maxNonPersistentPendingMessages;
    private String originalPrincipal = null;
    private final boolean schemaValidationEnforced;
    private String authMethod = "none";
    private final int maxMessageSize;
    private boolean readyForReads;
    private RequestFrameMemoryController requestMemory;
    private PulsarFlowControlHandler requestFlowControl;

    private boolean encryptionRequireOnProducer;

    @Getter
    private FeatureFlags features;

    private PulsarCommandSender commandSender;
    private final ConnectionController connectionController;

    private static final KeySharedMeta emptyKeySharedMeta = new KeySharedMeta()
            .setKeySharedMode(KeySharedMode.AUTO_SPLIT);

    private final long connectionLivenessCheckTimeoutMillis;
    private final boolean pauseReceivingRequestsIfUnwritable;
    private final TimedSingleThreadRateLimiter requestRateLimiter;
    private final int pauseReceivingCooldownMilliSeconds;
    private boolean pausedDueToRateLimitation = false;
    private AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;

    // Tracks and limits number of bytes pending to be published from a single specific IO thread.
    static final class PendingBytesPerThreadTracker {
        private static final FastThreadLocal<PendingBytesPerThreadTracker> pendingBytesPerThread =
                new FastThreadLocal<>() {
                    @Override
                    protected PendingBytesPerThreadTracker initialValue() throws Exception {
                        return new PendingBytesPerThreadTracker();
                    }
                };

        private long pendingBytes;
        private boolean limitExceeded;

        public static PendingBytesPerThreadTracker getInstance() {
            return pendingBytesPerThread.get();
        }

        public void incrementPublishBytes(long bytes, long maxPendingBytesPerThread) {
            pendingBytes += bytes;
            // when the limit is exceeded we throttle all connections that are sharing the same thread
            if (maxPendingBytesPerThread > 0 && pendingBytes > maxPendingBytesPerThread
                    && !limitExceeded) {
                limitExceeded = true;
                cnxsPerThread.get().forEach(this::applyTo);
            }
        }

        public void decrementPublishBytes(long bytes, long resumeThresholdPendingBytesPerThread) {
            pendingBytes -= bytes;
            // when the limit has been exceeded, and we are below the resume threshold
            // we resume all connections sharing the same thread
            if (limitExceeded && pendingBytes <= resumeThresholdPendingBytesPerThread) {
                limitExceeded = false;
                cnxsPerThread.get().forEach(this::applyTo);
            }
        }

        void applyTo(ServerCnx cnx) {
            // Resuming a channel can deliver a buffered publish inline and cross the limit again mid-sweep.
            if (limitExceeded) {
                cnx.throttleTracker.markThrottled(ThrottleType.IOThreadMaxPendingPublishBytesExceeded);
            } else {
                cnx.throttleTracker.unmarkThrottled(ThrottleType.IOThreadMaxPendingPublishBytesExceeded);
            }
        }
    }


    // A set of connections tied to the current thread
    private static final FastThreadLocal<Set<ServerCnx>> cnxsPerThread = new FastThreadLocal<>() {
        @Override
        protected Set<ServerCnx> initialValue() throws Exception {
            return Collections.newSetFromMap(new IdentityHashMap<>());
        }
    };

    enum State {
        Start, Connected, Failed, Connecting
    }

    @Getter
    private final ServerCnxThrottleTracker throttleTracker;

    public ServerCnx(PulsarService pulsar) {
        this(pulsar, null);
    }

    public ServerCnx(PulsarService pulsar, String listenerName) {
        // pulsar.getBrokerService() can sometimes be null in unit tests when using mocks
        // the null check is a workaround for #13620
        super(pulsar.getBrokerService() != null ? pulsar.getBrokerService().getKeepAliveIntervalSeconds() : 0,
                TimeUnit.SECONDS);
        this.pauseReceivingRequestsIfUnwritable =
                pulsar.getConfig().isPulsarChannelPauseReceivingRequestsIfUnwritable();
        this.requestRateLimiter = new TimedSingleThreadRateLimiter(
                pulsar.getConfig().getPulsarChannelPauseReceivingCooldownRateLimitPermits(),
                pulsar.getConfig().getPulsarChannelPauseReceivingCooldownRateLimitPeriodMs(),
                TimeUnit.MILLISECONDS);
        this.pauseReceivingCooldownMilliSeconds =
                pulsar.getConfig().getPulsarChannelPauseReceivingCooldownMs();
        this.service = pulsar.getBrokerService();
        this.schemaService = pulsar.getSchemaRegistryService();
        this.listenerName = listenerName;
        this.state = State.Start;
        this.conf = pulsar.getConfiguration();

        this.connectionLivenessCheckTimeoutMillis = conf.getConnectionLivenessCheckTimeoutMillis();

        // This maps are not heavily contended since most accesses are within the cnx thread
        this.producers = ConcurrentLongHashMap.<CompletableFuture<Producer>>newBuilder()
                .expectedItems(8)
                .concurrencyLevel(1)
                .build();
        this.producersUnderCreation = ConcurrentLongHashMap.<Producer>newBuilder()
                .expectedItems(8)
                .concurrencyLevel(1)
                .build();
        this.consumers = ConcurrentLongHashMap.<CompletableFuture<Consumer>>newBuilder()
                .expectedItems(8)
                .concurrencyLevel(1)
                .build();
        this.recentlyClosedProducers = new ConcurrentHashMap<>();
        this.replicatorPrefix = conf.getReplicatorPrefix();
        this.maxNonPersistentPendingMessages = conf.getMaxConcurrentNonPersistentMessagePerConnection();
        this.schemaValidationEnforced = conf.isSchemaValidationEnforced();
        this.maxMessageSize = conf.getMaxMessageSize();
        this.maxPendingSendRequests = conf.getMaxPendingPublishRequestsPerConnection();
        this.resumeReadsThreshold = maxPendingSendRequests / 2;
        this.encryptionRequireOnProducer = conf.isEncryptionRequireOnProducer();
        this.connectionController = new ConnectionController.DefaultConnectionController(
                conf.getBrokerMaxConnections(),
                conf.getBrokerMaxConnectionsPerIp());
        this.maxTopicListInFlightLimiter = pulsar.getBrokerService().getMaxTopicListInFlightLimiter();
        this.scalableTopicsEnabled = conf.isScalableTopicsEnabled();
        this.topicListService = new TopicListService(pulsar, this);
        this.brokerInterceptor = this.service != null ? this.service.getInterceptor() : null;
        this.throttleTracker = new ServerCnxThrottleTracker(this);
        this.authenticationRoleLoggingAnonymizer = new DefaultAuthenticationRoleLoggingAnonymizer(
                conf.getAuthenticationRoleLoggingAnonymizer());
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        super.channelActive(ctx);
        this.log = LOG.with()
                .attr("localAddress", ctx.channel().localAddress())
                .attr("remoteAddress", ctx.channel().remoteAddress())
                .build();
        ConnectionController.State state = connectionController.increaseConnection(remoteAddress);
        if (!state.equals(ConnectionController.State.OK)) {
            final ByteBuf msg = Commands.newError(-1, ServerError.NotAllowedError,
                    state.equals(ConnectionController.State.REACH_MAX_CONNECTION)
                            ? "Reached the maximum number of connections"
                            : "Reached the maximum number of connections on address" + remoteAddress);
            NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
            return;
        }
        // Connection information is logged after a successful Connect command is processed.
        log.debug("New connection");
        this.ctx = ctx;
        this.commandSender =
                new PulsarCommandSenderImpl(brokerInterceptor, this, this.service.getMaxTopicListInFlightLimiter());
        this.service.getPulsarStats().recordConnectionCreate();
        cnxsPerThread.get().add(this);
        PendingBytesPerThreadTracker.getInstance().applyTo(this);
        service.getPulsar().runWhenReadyForIncomingRequests(() -> {
            if (ctx.executor().inEventLoop()) {
                brokerReady();
            } else {
                ctx.executor().execute(this::brokerReady);
            }
        });
    }

    private void brokerReady() {
        readyForReads = true;
        updateReadPermission();
    }

    PulsarFlowControlHandler configureRequestMemory(RequestFrameMemoryController controller) {
        requestMemory = controller;
        requestFlowControl = new PulsarFlowControlHandler(this::canDeliver);
        return requestFlowControl;
    }

    static void requestMemoryChanged(RequestFrameMemoryController controller) {
        if (!controller.isClosed()) {
            cnxsPerThread.get().forEach(cnx -> {
                if (cnx.requestMemory == controller) {
                    cnx.updateReadPermission();
                }
            });
        }
    }

    private boolean canDeliver() {
        return readyForReads && isActive && ctx.channel().isActive() && !throttleTracker.hasThrottled()
                && (requestMemory == null || !requestMemory.isClosed());
    }

    void updateReadPermission() {
        if (ctx == null || !isActive || !ctx.channel().isActive()) {
            return;
        }
        ctx.channel().config().setAutoRead(canDeliver() && (requestMemory == null || !requestMemory.isThrottled()));
        if (requestFlowControl != null) {
            requestFlowControl.requestDrain();
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        super.channelInactive(ctx);
        connectionController.decreaseConnection(ctx.channel().remoteAddress());
        isActive = false;
        // Claim only requests that have not handed their first response to the writer. Sent responses remain
        // owned by their write promises, even if a successful write's listener has not been notified yet.
        scalableResponseRequests.forEach((key, request) -> {
            if (scalableResponseRequests.remove(key, request)) {
                request.failure();
            }
        });
        log.info("Closed connection");
        if (brokerInterceptor != null) {
            brokerInterceptor.onConnectionClosed(this);
        }

        cnxsPerThread.get().remove(this);
        if (authRefreshTask != null) {
            authRefreshTask.cancel(false);
        }

        // Connection is gone, close the producers immediately
        producers.forEach((producerId, producerFuture) -> {
            // prevent race conditions in completing producers
            if (!producerFuture.isDone()) {
                // Read before completing: whenComplete drops producersUnderCreation on the same thread.
                Producer pending = producersUnderCreation.get(producerId);
                if (producerFuture.completeExceptionally(new IllegalStateException("Connection closed."))) {
                    // Only dequeue a producer still waiting for exclusive access. If admission is already in flight
                    // (e.g. the topic epoch write), its completion path sees the inactive connection and cleans up;
                    // closing here would make that cleanup a no-op and leave a stale exclusive owner.
                    if (pending != null && pending.getTopic() instanceof AbstractTopic abstractTopic) {
                        abstractTopic.removeWaitingExclusiveProducer(pending,
                                new IllegalStateException("Producer connection closed while waiting for exclusive "
                                        + "access"));
                    }
                    return;
                }
            }
            if (producerFuture.isDone() && !producerFuture.isCompletedExceptionally()) {
                producerFuture.getNow(null).closeNow(true);
            }
        });

        consumers.forEach((__, consumerFuture) -> {
            // prevent race conditions in completing consumers
            if (!consumerFuture.isDone()
                    && consumerFuture.completeExceptionally(new IllegalStateException("Connection closed."))) {
                return;
            }
            if (consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
                Consumer consumer = consumerFuture.getNow(null);
                try {
                    consumer.close();
                } catch (BrokerServiceException e) {
                    log.warn().attr("consumer", consumer).exceptionMessage(e)
                            .log("Consumer was already closed");
                }
            }
        });
        this.topicListService.inactivate();

        // Close any outstanding scalable-topic DAG watch sessions held by this connection.
        dagWatchSessions.values().forEach(session -> {
            try {
                session.close();
            } catch (Exception e) {
                log.warn().exceptionMessage(e).log("Error closing DAG watch session on connection close");
            }
        });
        dagWatchSessions.clear();

        // Same for namespace-wide scalable-topic watchers.
        scalableTopicsWatchers.values().forEach(session -> {
            try {
                session.close();
            } catch (Exception e) {
                log.warn().exceptionMessage(e)
                        .log("Error closing scalable-topics watcher on connection close");
            }
        });
        scalableTopicsWatchers.clear();

        // Same for transaction-coordinator assignment watchers.
        tcAssignmentWatchers.values().forEach(this::closeQuietly);
        tcAssignmentWatchers.clear();

        // Notify the scalable-topic controller that this connection's scalable consumers
        // have dropped. The controller marks them disconnected and starts the grace-period
        // timer; if they reconnect in time, their assignment is preserved. The report names
        // this connection, so the controller can ignore it for a consumer that has already
        // registered again on another one.
        if (!scalableConsumerRegistrations.isEmpty()) {
            var scalableTopicService = service.getScalableTopicService();
            if (scalableTopicService != null) {
                scalableConsumerRegistrations.values().forEach(ref ->
                        // Chained on the registration outcome: a registration still in flight
                        // when the connection dies creates its session only afterwards, and
                        // the disconnect report must not race ahead of it (it would no-op on
                        // a not-yet-existing session and never arm the grace timer).
                        ref.registration().whenComplete((__, ___) -> {
                            try {
                                scalableTopicService.onConsumerDisconnect(
                                        ref.topicName(), ref.subscription(), ref.consumerName(), this);
                            } catch (Exception e) {
                                log.warn().attr("consumerName", ref.consumerName())
                                        .exceptionMessage(e)
                                        .log("Error notifying scalable controller of consumer "
                                                + "disconnect");
                            }
                        }));
            }
            scalableConsumerRegistrations.clear();
        }

        this.service.getPulsarStats().recordConnectionClose();

        // complete possible pending connection check future
        if (connectionCheckInProgress != null && !connectionCheckInProgress.isDone()) {
            connectionCheckInProgress.complete(Optional.of(false));
        }
    }

    private void checkPauseReceivingRequestsAfterResumeRateLimit(BaseCommand cmd) {
        if (!pauseReceivingRequestsIfUnwritable
                || pauseReceivingCooldownMilliSeconds <= 0 || cmd.getType() == BaseCommand.Type.PONG
                || cmd.getType() == BaseCommand.Type.PING) {
            return;
        }
        final ChannelOutboundBuffer outboundBuffer =
                ctx.channel().unsafe().outboundBuffer();
        if (outboundBuffer != null) {
            PAUSE_RECEIVING_LOG.debug()
                    .attr("type", cmd.getType())
                    .attr("totalPendingWriteBytes",
                            outboundBuffer.totalPendingWriteBytes())
                    .attr("isWritable", ctx.channel().isWritable())
                    .log("Start to handle request");
        } else {
            PAUSE_RECEIVING_LOG.debug()
                    .attr("type", cmd.getType())
                    .attr("isWritable", ctx.channel().isWritable())
                    .log("Start to handle request");
        }
        // "requestRateLimiter" will return the permits that you acquired if it is not opening(has been called
        // "timingOpen(duration)").
        if (requestRateLimiter.acquire(1) == 0 && !pausedDueToRateLimitation) {
            log.warn("Reached rate limitation");
            // Stop receiving requests.
            pausedDueToRateLimitation = true;
            getThrottleTracker().markThrottled(ThrottleType.ConnectionPauseReceivingCooldownRateLimit);
            // Resume after 1 second.
            ctx.channel().eventLoop().schedule(() -> {
                if (pausedDueToRateLimitation) {
                    log.info("Resuming connection after rate limitation");
                    getThrottleTracker().unmarkThrottled(ThrottleType.ConnectionPauseReceivingCooldownRateLimit);
                    pausedDueToRateLimitation = false;
                }
            }, requestRateLimiter.getPeriodAtMs(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) throws Exception {
        if (pauseReceivingRequestsIfUnwritable && ctx.channel().isWritable()) {
            log.info("Channel is writable, turning on auto-read");
            getThrottleTracker().unmarkThrottled(ThrottleType.ConnectionOutboundBufferFull);
            requestRateLimiter.timingOpen(pauseReceivingCooldownMilliSeconds, TimeUnit.MILLISECONDS);
        } else if (pauseReceivingRequestsIfUnwritable && !ctx.channel().isWritable()) {
            final ChannelOutboundBuffer outboundBuffer =
                    ctx.channel().unsafe().outboundBuffer();
            if (outboundBuffer != null) {
                PAUSE_RECEIVING_LOG.debug()
                        .attr("cnx", this)
                        .attr("totalPendingWriteBytes",
                                outboundBuffer.totalPendingWriteBytes())
                        .log("Not writable, turn off channel"
                                + " auto-read");
            } else {
                PAUSE_RECEIVING_LOG.debug()
                        .attr("cnx", this)
                        .log("Not writable, turn off channel"
                                + " auto-read");
            }
            getThrottleTracker().markThrottled(ThrottleType.ConnectionOutboundBufferFull);
        }
        notifyConsumersOnWritable(ctx);
        ctx.fireChannelWritabilityChanged();
    }

    private void notifyConsumersOnWritable(ChannelHandlerContext ctx) {
        if (!ctx.channel().isWritable() || consumers.isEmpty() || consumerWritableNotificationScheduled) {
            return;
        }
        if (notifyingConsumersWritable) {
            // A write/flush in a notification can fire another writable event synchronously.
            // Preserve that wakeup without recursively notifying consumers or queuing a task per event.
            consumerWritableNotificationScheduled = true;
            return;
        }
        notifyingConsumersWritable = true;
        try {
            consumers.forEach((id, future) -> {
                if (future.isDone() && !future.isCompletedExceptionally()) {
                    Consumer consumer = future.getNow(null);
                    // Concurrent writes can make the channel unwritable during this iteration.
                    if (consumer != null && ctx.channel().isWritable()) {
                        consumer.notifyChannelWritable();
                    }
                }
            });
        } finally {
            notifyingConsumersWritable = false;
            if (consumerWritableNotificationScheduled) {
                ctx.executor().execute(() -> {
                    consumerWritableNotificationScheduled = false;
                    notifyConsumersOnWritable(ctx);
                });
            }
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        if (state != State.Failed) {
            // No need to report stack trace for known exceptions that happen in disconnections
            log.warn()
                    .attr("cause", ClientCnx.isKnownException(cause)
                            ? cause.toString()
                            : ExceptionUtils.getStackTrace(cause))
                    .log("Got exception");
            state = State.Failed;
            log.debug()
                    .attr("state", State.Failed.name())
                    .log("Connect state changed");
        } else {
            // At default info level, suppress all subsequent exceptions that are thrown when the connection has already
            // failed
            log.debug()
                    .attr("cause", ClientCnx.isKnownException(cause)
                            ? cause.toString()
                            : ExceptionUtils.getStackTrace(cause))
                    .log("Got exception");
        }
        ctx.close();
        if (cause instanceof OutOfMemoryError oomException) {
            // Netty throws this error past the allocator, for example when a buffer fails to grow
            PulsarByteBufAllocator.notifyOutOfMemory(oomException);
        }
    }

    // ////
    // // Incoming commands handling
    // ////

    private CompletableFuture<Boolean> isTopicOperationAllowed(TopicName topicName, TopicOperation operation,
                    AuthenticationDataSource authDataSource, AuthenticationDataSource originalAuthDataSource) {
        if (!service.isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> result = service.getAuthorizationService().allowTopicOperationAsync(
                topicName, operation, originalPrincipal, authRole,
                originalAuthDataSource != null ? originalAuthDataSource : authDataSource, authDataSource);
        result.thenAccept(isAuthorized -> {
            if (!isAuthorized) {
                log.warn()
                        .attr("authRole", authenticationRoleLoggingAnonymizer.anonymize(authRole))
                        .attr("originalPrincipal", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal))
                        .attr("operation", operation)
                        .attr("topic", topicName)
                        .log("Role or OriginalRole is not authorized to perform operation on topic");
            }
        });
        return result;
    }

    private CompletableFuture<Boolean> isTopicOperationAllowed(TopicName topicName, String subscriptionName,
                                                               TopicOperation operation) {
        if (service.isAuthorizationEnabled()) {
            AuthenticationDataSource authDataSource =
                    new AuthenticationDataSubscription(authenticationData, subscriptionName);
            AuthenticationDataSource originalAuthDataSource = null;
            if (originalAuthData != null) {
                originalAuthDataSource = new AuthenticationDataSubscription(originalAuthData, subscriptionName);
            }
            return isTopicOperationAllowed(topicName, operation, authDataSource, originalAuthDataSource);
        } else {
            return CompletableFuture.completedFuture(true);
        }
    }

    /**
     * Whether a topic that does not exist may be created for this client: the auto topic creation settings allow it
     * and, when it would be created from nothing, the authorization provider lets this client trigger it. The
     * provider is not consulted for a topic the broker re-materializes from existing metadata, such as a partition
     * of an existing partitioned topic, see {@link BrokerService#isAllowAutoTopicCreationAsync}.
     */
    public CompletableFuture<Boolean> isAllowAutoTopicCreationAsync(TopicName topicName) {
        return service.isAllowAutoTopicCreationAsync(topicName, newTopicCheck(topicName));
    }

    /**
     * Whether the authorization provider lets this client trigger the creation of a new topic.
     */
    private Supplier<CompletableFuture<Boolean>> newTopicCheck(TopicName topicName) {
        if (!service.isAuthorizationEnabled()) {
            return () -> CompletableFuture.completedFuture(true);
        }
        // The identity of the client when the request arrived, as the check may run later on another thread.
        String role = authRole;
        String originalRole = originalPrincipal;
        AuthenticationDataSource authData = authenticationData;
        AuthenticationDataSource originalData = originalAuthData != null ? originalAuthData : authData;
        return () -> service.getAuthorizationService()
                .allowTopicAutoCreationAsync(topicName, originalRole, role, originalData, authData)
                .thenApply(isAllowed -> {
                    if (!isAllowed) {
                        log.debug()
                                .attr("topic", topicName)
                                .attr("role", role)
                                .attr("originalPrincipal", originalRole)
                                .log("The authorization provider refused to auto-create the topic");
                    }
                    return isAllowed;
                });
    }

    /**
     * Loads the topic and, when it does not exist and {@code createIfMissing} is set, creates it if
     * {@link #isAllowAutoTopicCreationAsync} allows it, see {@link BrokerService#getTopicCreatingIfAllowed}.
     */
    private CompletableFuture<Optional<Topic>> getTopic(TopicName topicName, boolean createIfMissing) {
        return createIfMissing
                ? service.getTopicCreatingIfAllowed(topicName, newTopicCheck(topicName))
                : service.getTopic(topicName.toString(), false);
    }

    void setDefaultBinding(boolean defaultBinding) {
        this.defaultBinding = defaultBinding;
    }

    @Override
    protected void handleLookup(CommandLookupTopic lookup) {
        checkArgument(state == State.Connected);

        final long requestId = lookup.getRequestId();
        final boolean authoritative = lookup.isAuthoritative();

        final String advertisedListenerName;
        if (lookup.hasAdvertisedListenerName() && StringUtils.isNotBlank(lookup.getAdvertisedListenerName())) {
            advertisedListenerName = lookup.getAdvertisedListenerName();
        } else if (defaultBinding) {
            // Connections accepted on the legacy port bindings must look up older brokers that publish only
            // their default URLs; explicit bindAddresses sockets stay strict.
            advertisedListenerName = null;
        } else {
            advertisedListenerName = listenerName;
        }
        log.debug()
                .attr("topic", lookup.getTopic())
                .attr("requestId", requestId)
                .attr("advertisedListenerName",
                        StringUtils.isNotBlank(advertisedListenerName) ? advertisedListenerName : "(none)")
                .log("Received Lookup request");

        TopicName topicName = validateTopicName(lookup.getTopic(), requestId, lookup);
        if (topicName == null) {
            return;
        }

        if (!this.service.getPulsar().isRunning()) {
            log.debug()
                    .attr("topic", topicName)
                    .attr("state", service.getPulsar().getState())
                    .log("Failed lookup topic due to pulsar service is not ready");
            writeAndFlush(newLookupErrorResponse(ServerError.ServiceNotReady,
                    "Failed due to pulsar service is not ready", requestId));
            return;
        }

        final Semaphore lookupSemaphore = service.getLookupRequestSemaphore();
        if (!lookupSemaphore.tryAcquire()) {
            log.debug()
                    .attr("topic", topicName)
                    .log("Failed lookup due to too many lookup-requests");
            writeAndFlush(newLookupErrorResponse(ServerError.TooManyRequests,
                    "Failed due to too many pending lookup requests", requestId));
            return;
        }

        final Map<String, String> properties;
        if (lookup.getPropertiesCount() > 0) {
            properties = new HashMap<>();
            for (int i = 0; i < lookup.getPropertiesCount(); i++) {
                final var keyValue = lookup.getPropertyAt(i);
                properties.put(keyValue.getKey(), keyValue.getValue());
            }
        } else {
            properties = Collections.emptyMap();
        }
        authorizeTopicLookup(topicName, requestId)
                .thenCompose(failureResponse -> failureResponse != null
                        ? CompletableFuture.completedFuture(failureResponse)
                        : lookupTopicWithoutAuthorizationAsync(service.pulsar(), topicName, authoritative, requestId,
                                advertisedListenerName, properties))
                .whenComplete((lookupResponse, ex) -> {
                    try {
                        if (ex == null) {
                            writeAndFlush(lookupResponse);
                        } else {
                            log.warn().attr("topic", topicName).exception(ex).log("Lookup failed with error");
                            writeAndFlush(newLookupErrorResponse(ServerError.ServiceNotReady,
                                    ex.getMessage(), requestId));
                        }
                    } finally {
                        lookupSemaphore.release();
                    }
                });
    }

    /**
     * Checks LOOKUP permission and completes with a failure response, or a {@code null} result if allowed.
     */
    private CompletableFuture<ByteBuf> authorizeTopicLookup(TopicName topicName, long requestId) {
        return FutureUtil.supplySafely(
                () -> isTopicOperationAllowed(topicName, TopicOperation.LOOKUP, authenticationData, originalAuthData))
                .handle((allowed, ex) -> {
                    if (ex != null) {
                        logAuthException(remoteAddress, "lookup", getPrincipal(), Optional.of(topicName), ex);
                        return newLookupErrorResponse(ServerError.AuthorizationError,
                                "Exception occurred while trying to authorize lookup", requestId);
                    }
                    if (!allowed) {
                        String msg = "Client is not authorized to Lookup";
                        log.warn().attr("principal", getPrincipal()).attr("topic", topicName).log(msg);
                        return newLookupErrorResponse(ServerError.AuthorizationError, msg, requestId);
                    }
                    return null;
                });
    }

    private void writeAndFlush(ByteBuf cmd) {
        NettyChannelUtil.writeAndFlushWithVoidPromise(ctx, cmd);
    }

    // --- Scalable topic lookup ---

    private final ConcurrentHashMap<Long,
            DagWatchSession> dagWatchSessions =
            new ConcurrentHashMap<>();

    @Override
    protected void handleCommandScalableTopicLookup(
            CommandScalableTopicLookup commandScalableTopicLookup) {
        checkArgument(state == State.Connected);
        var request = service.getScalableTopicMetrics().startRequest(RequestType.LOOKUP);

        final long sessionId = commandScalableTopicLookup.getSessionId();
        final String topicStr = commandScalableTopicLookup.getTopic();
        // Capture now: the command object is recycled once this handler returns, before the
        // async authorization continuation that builds the session runs.
        final boolean createIfMissing = commandScalableTopicLookup.isCreateIfMissing();

        log.debug().attr("topic", topicStr).attr("sessionId", sessionId)
                .log("Received ScalableTopicLookup");

        if (!scalableTopicsEnabled) {
            request.failure();
            ctx.writeAndFlush(Commands.newScalableTopicError(sessionId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker"));
            return;
        }

        final TopicName topicName;
        try {
            topicName = TopicName.get(topicStr);
        } catch (Exception e) {
            log.warn().attr("topic", topicStr).log("Invalid topic name in ScalableTopicLookup");
            request.failure();
            ctx.close();
            return;
        }

        // Scalable topics do not support non-persistent storage. Reject early with a
        // clear error rather than failing later in segment infrastructure.
        if (topicName.getDomain() == TopicDomain.non_persistent) {
            request.failure();
            ctx.writeAndFlush(Commands.newScalableTopicError(sessionId, ServerError.NotAllowedError,
                    "Scalable topics do not support non-persistent:// topics"));
            return;
        }

        if (!this.service.getPulsar().isRunning()) {
            log.warn("ScalableTopicLookup rejected: broker not ready");
            request.failure();
            ctx.close();
            return;
        }

        ScalableTopicResources resources = service.getPulsar().getPulsarResources()
                .getScalableTopicResources();
        if (resources == null) {
            log.warn("ScalableTopicLookup rejected: scalable topic resources not available");
            request.failure();
            ctx.close();
            return;
        }

        isTopicOperationAllowed(topicName, TopicOperation.LOOKUP, authenticationData, originalAuthData)
                .thenAccept(isAuthorized -> {
                    if (!isAuthorized) {
                        final String msg = "Client is not authorized to ScalableTopicLookup";
                        log.warn()
                                .attr("principal", getPrincipal())
                                .attr("topic", topicName)
                                .log(msg);
                        request.failure();
                        ctx.writeAndFlush(Commands.newScalableTopicError(sessionId,
                                ServerError.AuthorizationError, msg));
                        return;
                    }
                    // Create a DagWatchSession that will send the initial layout and watch for changes
                    var session = new DagWatchSession(
                            sessionId, topicName, this, resources, service, createIfMissing, request);
                    // Account for the map-owned watch without changing replacement/cleanup behavior.
                    var previous = dagWatchSessions.put(sessionId, session);
                    if (previous != null) {
                        previous.stopMetricsTracking();
                    }
                    if (!isActive) {
                        session.stopMetricsTracking();
                        request.failure();
                    }

                    session.start()
                            .thenAcceptAsync(session::pushInitialResponse, ctx.executor())
                            .exceptionally(ex -> {
                                Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                                log.warn().attr("topic", topicName).exception(cause)
                                        .log("ScalableTopicLookup failed");
                                var removed = dagWatchSessions.remove(sessionId);
                                if (removed != null) {
                                    removed.stopMetricsTracking();
                                }
                                session.close();
                                request.failure();
                                ctx.executor().execute(() ->
                                    ctx.writeAndFlush(Commands.newScalableTopicError(sessionId,
                                            ServerError.TopicNotFound, cause.getMessage()))
                                );
                                return null;
                            });
                })
                .exceptionally(ex -> {
                    logAuthException(remoteAddress, "scalable-topic-lookup", getPrincipal(),
                            Optional.of(topicName), ex);
                    request.failure();
                    ctx.writeAndFlush(Commands.newScalableTopicError(sessionId,
                            ServerError.AuthorizationError,
                            "Exception occurred while trying to authorize ScalableTopicLookup"));
                    return null;
                });
    }

    // --- Scalable topics namespace watcher ---

    private final ConcurrentHashMap<Long,
            ScalableTopicsWatcherSession>
            scalableTopicsWatchers = new ConcurrentHashMap<>();

    // --- Transaction-coordinator assignment watchers ---
    private final ConcurrentHashMap<Long, TcAssignmentWatchSession> tcAssignmentWatchers = new ConcurrentHashMap<>();
    // Delay before re-pushing a TC-assignment snapshot that was incomplete (a partition mid-election)
    // or that failed to build, so the client converges without waiting for an external trigger.
    private static final long TC_ASSIGNMENTS_REPUSH_DELAY_MS = 1000L;

    private enum TcAssignmentWatchState {
        /** No snapshot is being built. A repush may be scheduled. */
        IDLE,
        /** A snapshot is being built, and no change was notified since it started. */
        BUILDING,
        /** A change was notified while a snapshot was being built: build again rather than send it. */
        REBUILD_PENDING,
        /** The watch was closed or replaced: nothing is built or sent anymore. */
        CLOSED
    }

    /** Build and repush state is confined to this connection's event loop. */
    private final class TcAssignmentWatchSession implements AutoCloseable {
        private final long watchId;
        private final TransactionCoordinatorV5 coordinator;
        private AutoCloseable listener;
        private TcAssignmentWatchState state = TcAssignmentWatchState.IDLE;
        private ScheduledFuture<?> repush;

        private TcAssignmentWatchSession(long watchId, TransactionCoordinatorV5 coordinator) {
            this.watchId = watchId;
            this.coordinator = coordinator;
        }

        @Override
        public void close() {
            state = TcAssignmentWatchState.CLOSED;
            if (repush != null) {
                repush.cancel(false);
                repush = null;
            }
            closeQuietly(listener);
        }
    }

    @Override
    protected void handleCommandWatchScalableTopics(
            CommandWatchScalableTopics cmd) {
        checkArgument(state == State.Connected);
        var request = service.getScalableTopicMetrics().startRequest(RequestType.WATCH_TOPICS);

        final long watchId = cmd.getWatchId();
        final String namespaceStr = cmd.getNamespace();
        log.debug().attr("namespace", namespaceStr).attr("watchId", watchId)
                .log("Received WatchScalableTopics");

        if (!scalableTopicsEnabled) {
            request.failure();
            ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                    ServerError.NotAllowedError, "Scalable topics are disabled on this broker"));
            return;
        }

        final NamespaceName namespaceName;
        try {
            namespaceName = NamespaceName.get(namespaceStr);
        } catch (Exception e) {
            log.warn().attr("namespace", namespaceStr).log("Invalid namespace in WatchScalableTopics");
            request.failure();
            ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                    ServerError.InvalidTopicName, "Invalid namespace: " + namespaceStr));
            return;
        }

        final java.util.Map<String, String> propertyFilters = new java.util.HashMap<>();
        for (int i = 0; i < cmd.getPropertyFiltersCount(); i++) {
            var kv = cmd.getPropertyFilterAt(i);
            propertyFilters.put(kv.getKey(), kv.getValue());
        }
        final String clientHash = cmd.hasCurrentHash() ? cmd.getCurrentHash() : null;

        if (!this.service.getPulsar().isRunning()) {
            log.warn("WatchScalableTopics rejected: broker not ready");
            request.failure();
            ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                    ServerError.ServiceNotReady, "Broker not ready"));
            return;
        }

        ScalableTopicResources resources =
                service.getPulsar().getPulsarResources().getScalableTopicResources();
        if (resources == null) {
            log.warn("WatchScalableTopics rejected: scalable topic resources not available");
            request.failure();
            ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                    ServerError.ServiceNotReady, "Scalable topic resources not available"));
            return;
        }

        isNamespaceOperationAllowed(namespaceName, NamespaceOperation.GET_TOPICS)
                .thenAccept(isAuthorized -> {
                    if (!isAuthorized) {
                        final String msg = "Client is not authorized to WatchScalableTopics";
                        log.warn().attr("principal", getPrincipal()).attr("namespace", namespaceName)
                                .log(msg);
                        request.failure();
                        ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                                ServerError.AuthorizationError, msg));
                        return;
                    }
                    var session = new ScalableTopicsWatcherSession(watchId, namespaceName, propertyFilters,
                                    clientHash, this, resources, service.getPulsar().getExecutor(),
                                    service.getScalableTopicMetrics(), request);
                    // Account for the map-owned watch without changing replacement/cleanup behavior.
                    var previous = scalableTopicsWatchers.put(watchId, session);
                    if (previous != null) {
                        previous.stopMetricsTracking();
                    }
                    if (!isActive) {
                        session.stopMetricsTracking();
                        request.failure();
                    }

                    session.start().exceptionally(ex -> {
                        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                        log.warn().attr("namespace", namespaceName).exception(cause)
                                .log("WatchScalableTopics failed");
                        var removed = scalableTopicsWatchers.remove(watchId);
                        if (removed != null) {
                            removed.stopMetricsTracking();
                        }
                        request.failure();
                        session.close();
                        ctx.executor().execute(() -> ctx.writeAndFlush(
                                Commands.newWatchScalableTopicsError(watchId,
                                        ServerError.UnknownError, cause.getMessage())));
                        return null;
                    });
                })
                .exceptionally(ex -> {
                    logNamespaceNameAuthException(remoteAddress, "watch-scalable-topics",
                            getPrincipal(), Optional.of(namespaceName), ex);
                    request.failure();
                    ctx.writeAndFlush(Commands.newWatchScalableTopicsError(watchId,
                            ServerError.AuthorizationError,
                            "Exception occurred while authorizing WatchScalableTopics"));
                    return null;
                });
    }

    @Override
    protected void handleCommandWatchScalableTopicsClose(
            CommandWatchScalableTopicsClose cmd) {
        // Same idempotent-close semantics as DAG watch / consumer close: per-cnx
        // session, originating subscribe was authorized at create time, no per-call
        // authz needed. Unknown watchId is a no-op.
        checkArgument(state == State.Connected);
        long watchId = cmd.getWatchId();
        log.debug().attr("watchId", watchId).log("Received WatchScalableTopicsClose");
        if (!scalableTopicsEnabled) {
            writeAndFlush(Commands.newWatchScalableTopicsError(watchId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker"));
            return;
        }

        var session = scalableTopicsWatchers.remove(watchId);
        if (session != null) {
            session.close();
        }
    }

    // --- Transaction-coordinator assignment watch ---

    @Override
    protected void handleCommandWatchTcAssignments(CommandWatchTcAssignments cmd) {
        checkArgument(state == State.Connected);
        final long watchId = cmd.getWatchId();
        log.debug().attr("watchId", watchId).log("Received WatchTcAssignments");

        if (!scalableTopicsEnabled
                || !service.getPulsar().getConfig().isTransactionCoordinatorScalableTopicsEnabled()) {
            ctx.writeAndFlush(Commands.newWatchTcAssignmentsError(watchId, ServerError.NotAllowedError,
                    "Scalable-topics transaction coordinator is disabled on this broker"));
            return;
        }
        TransactionCoordinatorV5 tc = service.getPulsar().getTransactionCoordinatorV5();
        if (tc == null) {
            ctx.writeAndFlush(Commands.newWatchTcAssignmentsError(watchId, ServerError.ServiceNotReady,
                    "Transaction coordinator not ready"));
            return;
        }
        // Register a listener that re-pushes the full snapshot on any leadership change, then send
        // the initial snapshot. Authz: this is broker-internal coordination, not a per-topic op, so
        // an authenticated connection is sufficient (same trust model as TC_CLIENT_CONNECT).
        TcAssignmentWatchSession session = new TcAssignmentWatchSession(watchId, tc);
        session.listener = tc.registerAssignmentChangeListener(
                () -> ctx.executor().execute(() -> sendTcAssignmentsSnapshot(session)));
        TcAssignmentWatchSession prev = tcAssignmentWatchers.put(watchId, session);
        closeQuietly(prev);
        sendTcAssignmentsSnapshot(session);
    }

    private void sendTcAssignmentsSnapshot(TcAssignmentWatchSession session) {
        switch (session.state) {
            case IDLE -> buildTcAssignmentsSnapshot(session);
            // The build in progress may have read the assignments before this change: build again once it completes
            case BUILDING -> session.state = TcAssignmentWatchState.REBUILD_PENDING;
            case REBUILD_PENDING, CLOSED -> { }
        }
    }

    private void buildTcAssignmentsSnapshot(TcAssignmentWatchSession session) {
        if (session.repush != null) {
            session.repush.cancel(false);
            session.repush = null;
        }
        session.state = TcAssignmentWatchState.BUILDING;
        // A synchronous failure completes the build like an asynchronous one: it can't leave the watch BUILDING
        FutureUtil.supplySafely(session.coordinator::buildAssignmentsSnapshot).whenComplete((snapshot, error) ->
                ctx.executor().execute(() -> tcAssignmentsSnapshotBuilt(session, snapshot, error)));
    }

    private void tcAssignmentsSnapshotBuilt(TcAssignmentWatchSession session, TcAssignmentsSnapshot snapshot,
                                            Throwable error) {
        switch (session.state) {
            case CLOSED -> {
                return;
            }
            case REBUILD_PENDING -> {
                // A leadership change invalidated this build. Coalesce the notifications into one fresh build
                // instead of publishing an older full routing map.
                buildTcAssignmentsSnapshot(session);
                return;
            }
            default -> session.state = TcAssignmentWatchState.IDLE;
        }
        if (error != null) {
            log.warn().attr("watchId", session.watchId).exception(error)
                    .log("Failed to build TC-assignments snapshot; retrying shortly");
            scheduleTcAssignmentsRepush(session);
            return;
        }
        Map<Integer, String[]> leaders = new HashMap<>();
        snapshot.assignments().forEach((partition, leader) -> leaders.put(partition,
                new String[] {leader.brokerServiceUrl(), leader.brokerServiceUrlTls()}));
        ctx.writeAndFlush(Commands.newWatchTcAssignmentsSnapshot(
                session.watchId, snapshot.partitionCount(), leaders));
        // If some partition is still mid-election, the snapshot is incomplete. Schedule a single
        // delayed re-push so the client doesn't stay parked on a missing partition waiting for a
        // leadership change that may never come (the cache repopulating fires no TC listener).
        if (!snapshot.isComplete()) {
            scheduleTcAssignmentsRepush(session);
        }
    }

    private void scheduleTcAssignmentsRepush(TcAssignmentWatchSession session) {
        session.repush = ctx.executor().schedule(() -> {
            session.repush = null;
            sendTcAssignmentsSnapshot(session);
        }, TC_ASSIGNMENTS_REPUSH_DELAY_MS, TimeUnit.MILLISECONDS);
    }

    @Override
    protected void handleCommandWatchTcAssignmentsClose(CommandWatchTcAssignmentsClose cmd) {
        checkArgument(state == State.Connected);
        long watchId = cmd.getWatchId();
        log.debug().attr("watchId", watchId).log("Received WatchTcAssignmentsClose");
        if (!scalableTopicsEnabled) {
            writeAndFlush(Commands.newWatchTcAssignmentsError(watchId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker"));
            return;
        }

        closeQuietly(tcAssignmentWatchers.remove(watchId));
    }

    private void closeQuietly(AutoCloseable handle) {
        if (handle == null) {
            return;
        }
        try {
            handle.close();
        } catch (Exception e) {
            log.warn().exceptionMessage(e).log("Error closing TC-assignment watcher");
        }
    }

    @Override
    protected void handleCommandScalableTopicClose(
            CommandScalableTopicClose commandScalableTopicClose) {
        // No per-call authorization: the session is keyed in this connection's
        // dagWatchSessions map (per-ServerCnx), authentication is enforced at connect,
        // and the originating ScalableTopicLookup was authorized when the session was
        // created. A close for an unknown sessionId is an idempotent no-op. Same
        // pattern as handleCloseProducer / handleCloseConsumer.
        checkArgument(state == State.Connected);

        final long sessionId = commandScalableTopicClose.getSessionId();
        if (!scalableTopicsEnabled) {
            writeAndFlush(Commands.newScalableTopicError(sessionId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker"));
            return;
        }

        log.debug().attr("sessionId", sessionId).log("Received ScalableTopicClose");

        var session = dagWatchSessions.remove(sessionId);
        if (session != null) {
            session.close();
        }
    }

    // --- Scalable consumer registrations ---

    /**
     * Tracks the scalable-topic consumer registrations held by this connection, so that
     * when the TCP connection drops we can notify the owning {@link
     * org.apache.pulsar.broker.service.scalable.ScalableTopicController} of every
     * disconnected consumer in bulk. Keyed by the protocol-level {@code consumerId}.
     */
    private final java.util.concurrent.ConcurrentHashMap<Long, ScalableConsumerRegistrationRef>
            scalableConsumerRegistrations = new java.util.concurrent.ConcurrentHashMap<>();

    /** Set once the connection is closed to make its scalable consumers subscribe again. */
    private final AtomicBoolean closedForScalableConsumers = new AtomicBoolean();

    /**
     * A scalable-topic consumer registration made on this connection. {@code answered} records
     * whether the response to its subscribe, {@code requestId}, was written; see
     * {@link #sendScalableConsumerAssignment}.
     */
    private record ScalableConsumerRegistrationRef(
            TopicName topicName,
            String subscription,
            String consumerName,
            CompletableFuture<?> registration,
            long requestId,
            AtomicBoolean answered) {}

    private record ScalableRequestKey(RequestType type, long requestId) {}

    private final ConcurrentHashMap<ScalableRequestKey, ScalableTopicMetrics.Request> scalableResponseRequests =
            new ConcurrentHashMap<>();

    private void trackScalableResponse(RequestType type, long requestId) {
        PulsarCommandSender sender = getCommandSender();
        // Do not invent a write-completion result for custom senders or subclasses that can override the
        // existing void methods. Their original dispatch stays intact; observation requires the native writer.
        if (sender == null || sender.getClass() != PulsarCommandSenderImpl.class) {
            return;
        }
        var request = service.getScalableTopicMetrics().startRequest(type);
        if (!isActive) {
            request.failure();
            return;
        }
        scalableResponseRequests.put(new ScalableRequestKey(type, requestId), request);
    }

    /** Observe the first response without changing serialization, interception, ordering or failure forwarding. */
    void writeScalableTopicResponse(ChannelHandlerContext writeContext, ByteBuf response,
                                   RequestType type, long requestId, boolean operationSuccess) {
        var request = scalableResponseRequests.isEmpty() ? null
                : scalableResponseRequests.remove(new ScalableRequestKey(type, requestId));
        if (request == null) {
            NettyChannelUtil.writeAndFlushWithVoidPromise(writeContext, response);
            return;
        }
        try {
            // unvoid() retains the original void promise's exception forwarding. A fresh promise would not.
            ChannelPromise promise = writeContext.voidPromise().unvoid();
            promise.addListener(future -> {
                if (operationSuccess && future.isSuccess()) {
                    request.success();
                } else {
                    request.failure();
                }
            });
            writeContext.writeAndFlush(response, promise);
        } catch (RuntimeException e) {
            request.failure();
            throw e;
        }
    }

    @Override
    protected void handleCommandScalableTopicSubscribe(
            CommandScalableTopicSubscribe
                    commandScalableTopicSubscribe) {
        checkArgument(state == State.Connected);
        trackScalableResponse(RequestType.SUBSCRIBE, commandScalableTopicSubscribe.getRequestId());

        final long requestId = commandScalableTopicSubscribe.getRequestId();
        final String topicStr = commandScalableTopicSubscribe.getTopic();
        final String subscription = commandScalableTopicSubscribe.getSubscription();
        final String consumerName = commandScalableTopicSubscribe.getConsumerName();
        final long consumerId = commandScalableTopicSubscribe.getConsumerId();
        final ScalableConsumerType consumerType =
                commandScalableTopicSubscribe.getConsumerType();

        log.debug().attr("topic", topicStr).attr("subscription", subscription)
                .attr("consumerName", consumerName).attr("requestId", requestId)
                .log("Received ScalableTopicSubscribe");

        if (!scalableTopicsEnabled) {
            getCommandSender().sendScalableTopicSubscribeError(requestId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker");
            return;
        }

        final TopicName topicName;
        try {
            topicName = TopicName.get(topicStr);
        } catch (Exception e) {
            getCommandSender().sendScalableTopicSubscribeError(requestId,
                    ServerError.InvalidTopicName, "Invalid topic name: " + topicStr);
            return;
        }

        var scalableTopicService = service.getScalableTopicService();
        if (scalableTopicService == null) {
            getCommandSender().sendScalableTopicSubscribeError(requestId,
                    ServerError.ServiceNotReady, "Scalable topic service not available");
            return;
        }

        isTopicOperationAllowed(topicName, subscription, TopicOperation.CONSUME)
                .thenAccept(isAuthorized -> {
                    if (!isAuthorized) {
                        final String msg = "Client is not authorized to ScalableTopicSubscribe";
                        log.warn()
                                .attr("principal", getPrincipal())
                                .attr("topic", topicName)
                                .attr("subscription", subscription)
                                .log(msg);
                        getCommandSender().sendScalableTopicSubscribeError(requestId,
                                ServerError.AuthorizationError, msg);
                        return;
                    }
                    // Lookup accepts aliases, but controller registration requires the resolved parent.
                    if (topicName.getDomain() != TopicDomain.topic) {
                        getCommandSender().sendScalableTopicSubscribeError(requestId,
                                ServerError.InvalidTopicName,
                                "ScalableTopicSubscribe requires the resolved topic:// name from ScalableTopicLookup");
                        return;
                    }
                    // Record the registration BEFORE starting it, carrying its future: an
                    // unsubscribe (or the channelInactive sweep) arriving mid-registration
                    // chains behind it instead of silently missing it. The client's subscribe
                    // can time out while the broker-side registration is still in flight, so
                    // this ordering must not depend on how long the client was able to wait;
                    // and the subscribe can be answered before registerScalableConsumer even
                    // returns (see sendScalableConsumerAssignment).
                    var registration = new CompletableFuture<ConsumerAssignment>();
                    var ref = new ScalableConsumerRegistrationRef(topicName, subscription,
                            consumerName, registration, requestId, new AtomicBoolean());
                    scalableConsumerRegistrations.put(consumerId, ref);
                    FutureUtil.completeAfter(registration, FutureUtil.supplySafely(() ->
                            registerScalableConsumer(scalableTopicService, topicName, subscription,
                                    consumerName, consumerId, consumerType)));
                    registration.whenCompleteAsync((assignment, ex) -> {
                        // Normally answered already, by the push of the consumer's assignment
                        // the coordinator makes while registering it.
                        boolean unanswered = ref.answered().compareAndSet(false, true);
                        if (ex != null) {
                            Throwable cause = FutureUtil.unwrapCompletionException(ex);
                            log.warn().attr("topic", topicName).attr("subscription", subscription)
                                    .attr("consumerName", consumerName).attr("answered", !unanswered)
                                    .exception(cause).log("ScalableTopicSubscribe failed");
                            if (unanswered) {
                                // Nothing was registered: drop the ref so unsubscribes and the
                                // disconnect sweep have nothing to report for it.
                                scalableConsumerRegistrations.remove(consumerId, ref);
                                // ServiceNotReady says that another attempt can succeed: the leader moved, or
                                // isn't serving yet.
                                getCommandSender().sendScalableTopicSubscribeError(requestId,
                                        cause instanceof NotControllerLeaderException
                                                ? ServerError.ServiceNotReady : ServerError.UnknownError,
                                        cause.getMessage());
                            }
                            // Otherwise the coordinator registered the consumer and answered the
                            // subscribe before the failure: keep the ref, so the consumer's
                            // unsubscribe and the disconnect sweep still reach the coordinator.
                            return;
                        }
                        if (unanswered) {
                            getCommandSender().sendScalableTopicSubscribeResponse(requestId,
                                    ConsumerSession.toProto(assignment));
                        }
                    }, ctx.executor());
                })
                .exceptionally(ex -> {
                    logAuthException(remoteAddress, "scalable-topic-subscribe", getPrincipal(),
                            Optional.of(topicName), ex);
                    getCommandSender().sendScalableTopicSubscribeError(requestId,
                            ServerError.AuthorizationError,
                            "Exception occurred while trying to authorize ScalableTopicSubscribe");
                    return null;
                });
    }

    /**
     * Register a scalable-topic consumer with the controller leader. Tests override it to hold
     * the registration, as this connection sees it, while other members of the subscription
     * register.
     */
    @VisibleForTesting
    protected CompletableFuture<ConsumerAssignment> registerScalableConsumer(
            ScalableTopicService scalableTopicService, TopicName topicName, String subscription,
            String consumerName, long consumerId, ScalableConsumerType consumerType) {
        return scalableTopicService.registerConsumer(topicName, subscription, consumerName,
                consumerId, consumerType, this);
    }

    /**
     * {@inheritDoc}
     *
     * <p>The coordinator pushes a registering consumer its assignment while holding its monitor,
     * as part of the registration (of a new session and of a reconnect), so answering the
     * subscribe with that push orders the response with every later push. Answering only when the
     * registration future completes would let a rebalance pushed in between, by another member
     * registering, reach the client first: both carry the same layout epoch, so the client would
     * apply the older response last and keep it until the next rebalance.
     */
    @Override
    public void sendScalableConsumerAssignment(long consumerId, ScalableConsumerAssignment assignment) {
        ScalableConsumerRegistrationRef ref = scalableConsumerRegistrations.get(consumerId);
        if (ref != null && ref.answered().compareAndSet(false, true)) {
            getCommandSender().sendScalableTopicSubscribeResponse(ref.requestId(), assignment);
        } else {
            getCommandSender().sendScalableTopicAssignmentUpdate(consumerId, assignment);
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>The protocol has no command to close a single scalable consumer session, so this closes the
     * connection: the client subscribes all its scalable consumer sessions again, with the controller
     * leader it looks up, and reconnects its producers and consumers. Once for all the sessions of
     * the connection: the channel stays active until the close runs on its event loop.
     */
    @Override
    public void closeScalableConsumerSession(long consumerId) {
        if (ctx.channel().isActive() && closedForScalableConsumers.compareAndSet(false, true)) {
            log.info().attr("consumerId", consumerId)
                    .log("Closing the connection of a scalable consumer to make it subscribe again");
            ctx.close();
        }
    }

    @Override
    protected void handleCommandScalableTopicUnsubscribe(
            CommandScalableTopicUnsubscribe commandScalableTopicUnsubscribe) {
        checkArgument(state == State.Connected);
        trackScalableResponse(RequestType.UNSUBSCRIBE, commandScalableTopicUnsubscribe.getRequestId());
        final long requestId = commandScalableTopicUnsubscribe.getRequestId();
        final long consumerId = commandScalableTopicUnsubscribe.getConsumerId();
        if (!scalableTopicsEnabled) {
            writeScalableTopicResponse(ctx, Commands.newError(requestId, ServerError.NotAllowedError,
                    "Scalable topics are disabled on this broker"), RequestType.UNSUBSCRIBE, requestId, false);
            return;
        }

        // The lookup is scoped to this connection's own registrations, so a client can only
        // unregister sessions it created here — no further authorization is needed.
        ScalableConsumerRegistrationRef ref = scalableConsumerRegistrations.get(consumerId);
        var scalableTopicService = service.getScalableTopicService();
        if (ref == null || scalableTopicService == null) {
            // Unknown or already swept by a disconnect: idempotent success.
            getCommandSender().sendSuccessResponse(requestId);
            return;
        }
        log.debug().attr("topic", ref.topicName()).attr("subscription", ref.subscription())
                .attr("consumerName", ref.consumerName()).attr("requestId", requestId)
                .log("Received ScalableTopicUnsubscribe");
        // Ordered behind the (possibly still in-flight) registration; a failed registration
        // has nothing to unregister and the idempotent unregister below tolerates that.
        ref.registration().handle((__, ___) -> (Void) null)
                .thenCompose(__ -> scalableTopicService.unregisterConsumer(
                        ref.topicName(), ref.subscription(), ref.consumerName(), consumerId, this))
                .whenCompleteAsync((__, ex) -> {
                    if (ex != null) {
                        // Keep the ref: the channelInactive sweep can still report the
                        // disconnect, so the grace-period fallback stays alive for a
                        // registration the explicit unregister failed to delete.
                        Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                        log.warn().attr("consumerName", ref.consumerName()).exceptionMessage(cause)
                                .log("ScalableTopicUnsubscribe failed");
                        getCommandSender().sendErrorResponse(requestId, ServerError.UnknownError,
                                cause.getMessage());
                        return;
                    }
                    // Removed only on success; a channelInactive racing the unregister just
                    // re-reports an already-removed session, which the coordinator ignores.
                    scalableConsumerRegistrations.remove(consumerId, ref);
                    getCommandSender().sendSuccessResponse(requestId);
                }, ctx.executor());
    }

    @Override
    protected void handlePartitionMetadataRequest(CommandPartitionedTopicMetadata partitionMetadataParam) {
        checkArgument(state == State.Connected);

        // Make a copy since the command is handled asynchronously
        CommandPartitionedTopicMetadata partitionMetadata =
                new CommandPartitionedTopicMetadata().copyFrom(partitionMetadataParam);

        final long requestId = partitionMetadata.getRequestId();
        // Measured up to the response for the request duration metric.
        final long startedAtNanos = System.nanoTime();
        log.debug()
                .attr("topic", partitionMetadata.getTopic())
                .attr("requestId", requestId)
                .log("Received PartitionMetadataLookup from for");

        TopicName topicName = validateTopicName(partitionMetadata.getTopic(), requestId, partitionMetadata);
        if (topicName == null) {
            recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.InvalidTopicName);
            return;
        }

        if (!this.service.getPulsar().isRunning()) {
            log.debug()
                    .attr("topic", partitionMetadata.getTopic())
                    .attr("requestId", requestId)
                    .attr("state", service.getPulsar().getState())
                    .log("Failed PartitionMetadataLookup due to pulsar service is not ready");
            recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.ServiceNotReady);
            writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.ServiceNotReady,
                    "Failed due to pulsar service is not ready", requestId));
            return;
        }

        final Semaphore lookupSemaphore = service.getLookupRequestSemaphore();
        if (lookupSemaphore.tryAcquire()) {
            FutureUtil.supplySafely(() -> isTopicOperationAllowed(topicName, TopicOperation.LOOKUP,
                    authenticationData, originalAuthData)).handle((isAuthorized, ex) -> {
                if (ex != null) {
                    logAuthException(remoteAddress, "partition-metadata", getPrincipal(), Optional.of(topicName), ex);
                    Throwable actEx = FutureUtil.unwrapCompletionException(ex);
                    if (actEx instanceof WebApplicationException restException
                            && restException.getResponse().getStatus() == NOT_FOUND.getStatusCode()) {
                        recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.TopicNotFound);
                        writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.TopicNotFound,
                                "Tenant or namespace or topic does not exist: " + topicName.getNamespace(), requestId));
                    } else {
                        recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.AuthorizationError);
                        writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.AuthorizationError,
                                "Exception occurred while trying to authorize get Partition Metadata", requestId));
                    }
                    return false;
                }
                if (!isAuthorized) {
                    final String msg = "Client is not authorized to Get Partition Metadata";
                    log.warn()
                            .attr("principal", getPrincipal())
                            .attr("topic", topicName)
                            .log(msg);
                    recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.AuthorizationError);
                    writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.AuthorizationError,
                            msg, requestId));
                }
                return isAuthorized;
            }).thenCompose(isAuthorized -> {
                if (!isAuthorized) {
                    return CompletableFuture.completedFuture(null);
                }
                return lookupPartitionMetadata(topicName, requestId, startedAtNanos,
                        partitionMetadata.isMetadataAutoCreationEnabled());
            }).whenComplete((ignored, ex) -> {
                // All branches, including their response handling and cleanup, finish before releasing the permit.
                lookupSemaphore.release();
                if (ex != null) {
                    // Stage-specific failures have already been handled. Do not attempt another response here.
                    log.error()
                            .attr("topic", topicName)
                            .attr("requestId", requestId)
                            .exception(FutureUtil.unwrapCompletionException(ex))
                            .log("Failed to process partition metadata request");
                }
            });
        } else {
            log.debug()
                    .attr("topic", topicName)
                    .log("Failed Partition-Metadata lookup due to too many lookup-requests");
            recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.TooManyRequests);
            commandSender.sendPartitionMetadataResponse(ServerError.TooManyRequests,
                    "Failed due to too many pending lookup requests", requestId);
        }
    }

    private void recordPartitionedMetadataRequestSuccess(long startedAtNanos) {
        service.getPulsarStats().recordPartitionedMetadataRequestDuration(System.nanoTime() - startedAtNanos);
    }

    private void recordPartitionedMetadataRequestFailure(long startedAtNanos, ServerError error) {
        service.getPulsarStats().recordPartitionedMetadataRequestFailure(System.nanoTime() - startedAtNanos, error);
    }

    private CompletableFuture<Void> lookupPartitionMetadata(TopicName topicName, long requestId,
                                                             long startedAtNanos,
                                                             boolean metadataAutoCreationEnabled) {
        if (!metadataAutoCreationEnabled) {
            return lookupExistingTopicMetadata(topicName, requestId, startedAtNanos);
        }
        // The authorization provider is only consulted later, if the topic turns out not to exist.
        return FutureUtil.supplySafely(() -> getBrokerService().isAllowAutoTopicCreationAsync(topicName))
                .<CompletableFuture<Void>>handle((brokerAllowAutoCreate, ex) -> {
                    if (ex != null) {
                        sendPartitionMetadataLookupError(topicName, requestId, startedAtNanos, ex);
                        return CompletableFuture.completedFuture(null);
                    }
                    if (brokerAllowAutoCreate) {
                        return lookupOrCreatePartitionMetadata(topicName, requestId, startedAtNanos);
                    }
                    return lookupExistingTopicMetadata(topicName, requestId, startedAtNanos);
                }).thenCompose(future -> future);
    }

    private CompletableFuture<Void> lookupExistingTopicMetadata(TopicName topicName, long requestId,
                                                                long startedAtNanos) {
        return FutureUtil.supplySafely(() -> getBrokerService().getPulsar().getNamespaceService()
                .checkTopicExistsAsync(topicName)).handle((topicExistsInfo, ex) -> {
            if (ex != null) {
                sendPartitionMetadataLookupError(topicName, requestId, startedAtNanos, ex);
                return null;
            }
            try {
                if (!topicExistsInfo.isExists()) {
                    recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.TopicNotFound);
                    writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.TopicNotFound,
                            getTopicNotFoundErrorMessage(topicName.toString()), requestId));
                } else if (topicExistsInfo.getTopicType().equals(TopicType.PARTITIONED)) {
                    recordPartitionedMetadataRequestSuccess(startedAtNanos);
                    commandSender.sendPartitionMetadataResponse(topicExistsInfo.getPartitions(), requestId);
                } else {
                    recordPartitionedMetadataRequestSuccess(startedAtNanos);
                    commandSender.sendPartitionMetadataResponse(0, requestId);
                }
            } finally {
                topicExistsInfo.recycle();
            }
            return null;
        });
    }

    private void sendPartitionMetadataLookupError(TopicName topicName, long requestId, long startedAtNanos,
                                                  Throwable ex) {
        Throwable actEx = FutureUtil.unwrapCompletionException(ex);
        if (actEx instanceof WebApplicationException restException
                && restException.getResponse().getStatus() == NOT_FOUND.getStatusCode()) {
            log.warn()
                    .attr("topic", topicName)
                    .exceptionMessage(actEx)
                    .log("Failed to get partition metadata for nonexistent resource");
        } else {
            log.error()
                    .attr("topic", topicName)
                    .exception(ex)
                    .log("Failed to get partition metadata");
        }
        recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.MetadataError);
        writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.MetadataError,
                "Failed to get partition metadata", requestId));
    }

    private CompletableFuture<Void> lookupOrCreatePartitionMetadata(TopicName topicName, long requestId,
                                                                    long startedAtNanos) {
        Supplier<CompletableFuture<Boolean>> newTopicCheck = newTopicCheck(topicName);
        AtomicBoolean creationRefused = new AtomicBoolean();
        AtomicBoolean creationCheckFailed = new AtomicBoolean();
        return FutureUtil.supplySafely(() ->
                        unsafeGetPartitionedTopicMetadataAsync(getBrokerService().pulsar(), topicName,
                                () -> FutureUtil.supplySafely(newTopicCheck).whenComplete((isAllowed, checkEx) -> {
                                    if (checkEx != null) {
                                        creationCheckFailed.set(true);
                                    } else {
                                        creationRefused.set(!isAllowed);
                                    }
                                })))
                .handle((metadata, ex) -> {
                    if (ex == null) {
                        if (creationRefused.get()) {
                            // The topic does not exist and this client may not create it, as when the auto topic
                            // creation settings forbid it.
                            recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.TopicNotFound);
                            writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.TopicNotFound,
                                    getTopicNotFoundErrorMessage(topicName.toString()), requestId));
                        } else {
                            recordPartitionedMetadataRequestSuccess(startedAtNanos);
                            commandSender.sendPartitionMetadataResponse(metadata.partitions, requestId);
                        }
                        return null;
                    }
                    Throwable actEx = FutureUtil.unwrapCompletionException(ex);
                    if (creationCheckFailed.get()) {
                        // As when checking a topic operation fails.
                        logAuthException(remoteAddress, "partition-metadata", getPrincipal(), Optional.of(topicName),
                                actEx);
                        recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.AuthorizationError);
                        commandSender.sendPartitionMetadataResponse(ServerError.AuthorizationError,
                                "Exception occurred while checking whether the client may auto-create the topic",
                                requestId);
                        return null;
                    }
                    if (actEx instanceof PulsarClientException) {
                        log.warn()
                                .attr("role", getRole())
                                .attr("topic", topicName)
                                .exceptionMessage(actEx)
                                .log("Failed to authorize on topic");
                        recordPartitionedMetadataRequestFailure(startedAtNanos, ServerError.AuthorizationError);
                        commandSender.sendPartitionMetadataResponse(ServerError.AuthorizationError,
                                actEx.getMessage(), requestId);
                        return null;
                    }
                    ServerError error = ServerError.ServiceNotReady;
                    if (actEx instanceof MetadataStoreException) {
                        error = ServerError.MetadataError;
                    } else if (actEx instanceof IllegalArgumentException) {
                        // The settings forbid the topic that auto-creation would create, as with a default number of
                        // partitions over maxNumPartitionsPerPartitionedTopic: a retry would get the same answer
                        error = ServerError.NotAllowedError;
                    } else if (actEx instanceof RestException restException) {
                        int responseCode = restException.getResponse().getStatus();
                        if (responseCode == NOT_FOUND.getStatusCode()) {
                            error = ServerError.TopicNotFound;
                        } else if (responseCode < INTERNAL_SERVER_ERROR.getStatusCode()) {
                            error = ServerError.MetadataError;
                        }
                    }
                    if (error == ServerError.TopicNotFound) {
                        log.info()
                                .attr("topic", topicName)
                                .exceptionMessage(actEx)
                                .log("Trying to get Partitioned Metadata for nonexistent resource");
                    } else {
                        log.warn()
                                .attr("topic", topicName)
                                .exception(actEx)
                                .log("Failed to get Partitioned Metadata");
                    }
                    recordPartitionedMetadataRequestFailure(startedAtNanos, error);
                    commandSender.sendPartitionMetadataResponse(error, actEx.getMessage(), requestId);
                    return null;
                });
    }

    @Override
    protected void handleConsumerStats(CommandConsumerStats commandConsumerStats) {
        checkArgument(state == State.Connected);
        log.debug("Received CommandConsumerStats call");

        final long requestId = commandConsumerStats.getRequestId();
        final long consumerId = commandConsumerStats.getConsumerId();
        CompletableFuture<Consumer> consumerFuture = consumers.get(consumerId);
        Consumer consumer = consumerFuture.getNow(null);
        ByteBuf msg = null;

        if (consumer == null) {
            log.error()
                    .attr("requestId", requestId)
                    .attr("consumerId", consumerId)
                    .log("Failed to get consumer-stats response - Consumer not found");
            msg = Commands.newConsumerStatsResponse(ServerError.ConsumerNotFound,
                    "Consumer " + consumerId + " not found", requestId);
        } else {
            log.debug()
                    .attr("requestId", requestId)
                    .attr("consumer", consumer)
                    .log("CommandConsumerStats");
            msg = createConsumerStatsResponse(consumer, requestId);
        }

        writeAndFlush(msg);
    }

    ByteBuf createConsumerStatsResponse(Consumer consumer, long requestId) {
        Subscription subscription = consumer.getSubscription();

        BaseCommand cmd = Commands.newConsumerStatsResponseCommand(ServerError.UnknownError, null, requestId);
        CommandConsumerStatsResponse response = cmd.getConsumerStatsResponse();
        consumer.populateStatsResponse(response);
        response.clearErrorCode()
                .setMsgBacklog(subscription.getNumberOfEntriesInBacklog(false))
                .setMsgRateExpired(subscription.getExpiredMessageRate())
                .setType(subscription.getTypeString());

        return Commands.serializeWithSize(cmd);
    }

    // complete the connect and sent newConnected command
    private void completeConnect(int clientProtoVersion, String clientVersion) {
        if (service.isAuthenticationEnabled()) {
            if (service.isAuthorizationEnabled()) {
                if (!service.getAuthorizationService()
                    .isValidOriginalPrincipal(authRole, originalPrincipal, remoteAddress, false)) {
                    state = State.Failed;
                    service.getPulsarStats().recordConnectionCreateFail();
                    final ByteBuf msg = Commands.newError(-1, ServerError.AuthorizationError, "Invalid roles.");
                    NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
                    return;
                }
                if (proxyVersion != null && !service.getAuthorizationService().isProxyRole(authRole)) {
                    // Only allow proxyVersion to be set when connecting with a proxy
                    state = State.Failed;
                    service.getPulsarStats().recordConnectionCreateFail();
                    final ByteBuf msg = Commands.newError(-1, ServerError.AuthorizationError,
                            "Must not set proxyVersion without connecting as a ProxyRole.");
                    NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
                    return;
                }
            }
            maybeScheduleAuthenticationCredentialsRefresh();
        }
        writeAndFlush(Commands.newConnected(clientProtoVersion, maxMessageSize,
                conf.isEnableBrokerTopicListWatcher(),
                scalableTopicsEnabled,
                scalableTopicsEnabled
                        && service.getPulsar().getConfig().isTransactionCoordinatorScalableTopicsEnabled()));
        state = State.Connected;
        service.getPulsarStats().recordConnectionCreateSuccess();
        log.debug()
                .attr("state", State.Connected.name())
                .log("connect state change to");
        setRemoteEndpointProtocolVersion(clientProtoVersion);
        if (isNotBlank(clientVersion)) {
            this.clientVersion = StringInterner.intern(clientVersion);
        }
        if (!service.isAuthenticationEnabled()) {
            log.info()
                    .attr("clientVersion", clientVersion)
                    .attr("clientProtoVersion", clientProtoVersion)
                    .attr("proxyVersion", proxyVersion)
                    .log("connected");
        } else if (originalPrincipal != null) {
            log.info()
                    .attr("authRole", authenticationRoleLoggingAnonymizer.anonymize(authRole))
                    .attr("originalAuthRole", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal))
                    .attr("authMethod", authMethod)
                    .attr("clientVersion", clientVersion)
                    .attr("clientProtoVersion", clientProtoVersion)
                    .attr("proxyVersion", proxyVersion)
                    .log("connected with original auth role");
        } else {
            log.info()
                    .attr("authRole", authenticationRoleLoggingAnonymizer.anonymize(authRole))
                    .attr("authMethod", authMethod)
                    .attr("clientVersion", clientVersion)
                    .attr("clientProtoVersion", clientProtoVersion)
                    .attr("proxyVersion", proxyVersion)
                    .log("connected");
        }
        if (brokerInterceptor != null) {
            brokerInterceptor.onConnectionCreated(this);
        }
    }

    // According to auth result, send Connected, AuthChallenge, or Error command.
    private void doAuthentication(AuthData clientData,
                                  boolean useOriginalAuthState,
                                  int clientProtocolVersion,
                                  final String clientVersion) {
        // The original auth state can only be set on subsequent auth attempts (and only
        // in presence of a proxy and if the proxy is forwarding the credentials).
        // In this case, the re-validation needs to be done against the original client
        // credentials.
        AuthenticationState authState = useOriginalAuthState ? originalAuthState : this.authState;
        String authRole = useOriginalAuthState ? originalPrincipal : this.authRole;
        log.debug()
                .attr("useOriginalAuthState", useOriginalAuthState)
                .attr("authRole", authRole)
                .log("Authenticate using original auth state");
        authState
                .authenticateAsync(clientData)
                .whenCompleteAsync((authChallenge, throwable) -> {
                    if (throwable == null) {
                        authChallengeSuccessCallback(authChallenge, useOriginalAuthState, authRole,
                                clientProtocolVersion, clientVersion);
                    } else {
                        authenticationFailed(throwable);
                    }
                }, ctx.executor());
    }

    public void authChallengeSuccessCallback(AuthData authChallenge,
                                             boolean useOriginalAuthState,
                                             String authRole,
                                             int clientProtocolVersion,
                                             String clientVersion) {
        try {
            if (authChallenge == null) {
                // Authentication has completed. It was either:
                // 1. the 1st time the authentication process was done, in which case we'll send
                //    a `CommandConnected` response
                // 2. an authentication refresh, in which case we need to refresh authenticationData
                AuthenticationState authState = useOriginalAuthState ? originalAuthState : this.authState;
                String newAuthRole = authState.getAuthRole();
                AuthenticationDataSource newAuthDataSource = authState.getAuthDataSource();

                if (state != State.Connected) {
                    // Set the auth data and auth role
                    if (!useOriginalAuthState) {
                        this.authRole = newAuthRole;
                        this.authenticationData = newAuthDataSource;
                    }
                    // First time authentication is done
                    if (originalAuthState != null) {
                        // We only set originalAuthState when we are going to use it.
                        authenticateOriginalData(clientProtocolVersion, clientVersion);
                    } else {
                        completeConnect(clientProtocolVersion, clientVersion);
                        maybeTrackForwardedAuthData();
                    }
                } else {
                    // Refresh the auth data
                    if (!useOriginalAuthState) {
                        this.authenticationData = newAuthDataSource;
                    } else {
                        this.originalAuthData = newAuthDataSource;
                    }
                    // If the connection was already ready, it means we're doing a refresh
                    if (!StringUtils.isEmpty(authRole)) {
                        if (!authRole.equals(newAuthRole)) {
                            log.warn()
                                    .attr("expectedAuthRole", authRole)
                                    .attr("newAuthRole", newAuthRole)
                                    .log("Principal cannot change during an authentication refresh");
                            ctx.close();
                        } else {
                            log.info()
                                    .attr("authRole", authRole)
                                    .log("Refreshed authentication credentials for role");
                        }
                    }
                }
            } else {
                // auth not complete, continue auth with client side.
                ctx.writeAndFlush(Commands.newAuthChallenge(authMethod, authChallenge, clientProtocolVersion));
                log.debug()
                        .attr("authMethod", authMethod)
                        .log("Authentication in progress client by method.");
            }
        } catch (Exception | AssertionError e) {
            authenticationFailed(e);
        }
    }

    private void authenticateOriginalData(int clientProtoVersion, String clientVersion) {
        originalAuthState
                .authenticateAsync(originalAuthDataCopy)
                .whenCompleteAsync((authChallenge, throwable) -> {
                    if (throwable != null) {
                        authenticationFailed(throwable);
                    } else if (authChallenge != null) {
                        // The protocol does not yet handle an auth challenge here.
                        // See https://github.com/apache/pulsar/issues/19291.
                        authenticationFailed(new AuthenticationException("Failed to authenticate original auth data "
                                + "due to unsupported authChallenge."));
                    } else {
                        try {
                            // No need to retain these bytes anymore
                            originalAuthDataCopy = null;
                            originalAuthData = originalAuthState.getAuthDataSource();
                            originalPrincipal = originalAuthState.getAuthRole();
                            log.debug()
                                    .attr("originalPrincipal", originalPrincipal)
                                    .log("Authenticated original role (forwarded from proxy)");
                            completeConnect(clientProtoVersion, clientVersion);
                        } catch (Exception | AssertionError e) {
                            authenticationFailed(e);
                        }
                    }
                }, ctx.executor());
    }

    /**
     * Start tracking the expiration of the auth data that the proxy forwarded when the broker takes the original
     * principal from the proxy. The connection is kept when the broker isn't able to validate the auth data, since
     * disabling authenticateOriginalAuthData is supported for that purpose.
     */
    private void maybeTrackForwardedAuthData() {
        assert ctx.executor().inEventLoop();
        AuthData forwardedAuthData = originalAuthDataCopy;
        originalAuthDataCopy = null;
        if (state != State.Connected || forwardedAuthData == null) {
            return;
        }
        try {
            AuthenticationProvider provider = getBrokerService().getAuthenticationService()
                    .getAuthenticationProvider(forwardedAuthMethod);
            if (provider == null) {
                throw new AuthenticationException("No authentication provider for the auth method");
            }
            AuthenticationState newAuthState =
                    provider.newAuthState(forwardedAuthData, remoteAddress, getSslSession());
            newAuthState.authenticateAsync(forwardedAuthData).whenCompleteAsync((authChallenge, throwable) -> {
                if (throwable != null) {
                    logForwardedAuthDataNotTracked(throwable);
                } else if (authChallenge != null) {
                    logForwardedAuthDataNotTracked(new AuthenticationException("Unsupported authChallenge"));
                } else {
                    try {
                        forwardedAuthRole = newAuthState.getAuthRole();
                        forwardedAuthState = newAuthState;
                    } catch (Exception e) {
                        logForwardedAuthDataNotTracked(e);
                    }
                }
            }, ctx.executor());
        } catch (Exception e) {
            logForwardedAuthDataNotTracked(e);
        }
    }

    private void logForwardedAuthDataNotTracked(Throwable t) {
        if (FORWARDED_AUTH_DATA_WARN_LIMITER.tryAcquire()) {
            log.warn()
                    .attr("forwardedAuthMethod", forwardedAuthMethod)
                    .exceptionMessage(FutureUtil.unwrapCompletionException(t))
                    .log("Unable to track the expiration of the auth data forwarded by the proxy. Check the broker's"
                            + " authentication providers and the proxy's forwardAuthorizationCredentials setting");
        }
    }

    private void refreshForwardedAuthData(AuthData clientData) {
        if (!pendingAuthChallengeResponse || forwardedAuthRefreshInProgress) {
            log.debug("Ignoring auth response that doesn't match a pending auth challenge");
            return;
        }
        // The challenge stays pending until the validation completes, so that refreshes don't overlap and a validation
        // that takes longer than the refresh check interval is handled like a missing response
        forwardedAuthRefreshInProgress = true;
        forwardedAuthState.authenticateAsync(clientData).whenCompleteAsync((authChallenge, throwable) -> {
            forwardedAuthRefreshInProgress = false;
            pendingAuthChallengeResponse = false;
            if (throwable != null) {
                authenticationFailed(throwable);
                return;
            }
            if (authChallenge != null) {
                authenticationFailed(new AuthenticationException("Failed to refresh forwarded auth data "
                        + "due to unsupported authChallenge."));
                return;
            }
            try {
                if (!Objects.equals(forwardedAuthRole, forwardedAuthState.getAuthRole())) {
                    log.warn("Principal cannot change during an authentication refresh");
                    ctx.close();
                } else {
                    log.info()
                            .attr("originalPrincipal", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal))
                            .log("Refreshed forwarded authentication credentials");
                }
            } catch (Exception e) {
                authenticationFailed(e);
            }
        }, ctx.executor());
    }

    private SSLSession getSslSession() {
        ChannelHandler sslHandler = ctx.channel().pipeline().get(PulsarChannelInitializer.TLS_HANDLER);
        return sslHandler != null ? ((SslHandler) sslHandler).engine().getSession() : null;
    }

    // Handle authentication and authentication refresh failures. Must be called from event loop.
    private void authenticationFailed(Throwable t) {
        String operation;
        if (state == State.Connecting) {
            service.getPulsarStats().recordConnectionCreateFail();
            operation = "connect";
        } else {
            operation = "authentication-refresh";
        }
        state = State.Failed;
        logAuthException(remoteAddress, operation, getPrincipal(), Optional.empty(), t);
        final ByteBuf msg = Commands.newError(-1, ServerError.AuthenticationError, "Failed to authenticate");
        NettyChannelUtil.writeAndFlushWithClosePromise(ctx, msg);
    }

    /**
     * Method to initialize the {@link #authRefreshTask} task.
     */
    private void maybeScheduleAuthenticationCredentialsRefresh() {
        assert ctx.executor().inEventLoop();
        assert authRefreshTask == null;
        if (authState == null) {
            // Authentication is disabled or there's no local state to refresh
            return;
        }
        authRefreshTask = ctx.executor().scheduleAtFixedRate(this::refreshAuthenticationCredentials,
                service.getPulsar().getConfig().getAuthenticationRefreshCheckSeconds(),
                service.getPulsar().getConfig().getAuthenticationRefreshCheckSeconds(),
                TimeUnit.SECONDS);
    }

    private void refreshAuthenticationCredentials() {
        assert ctx.executor().inEventLoop();
        AuthenticationState authState = this.originalAuthState != null ? originalAuthState : this.authState;
        if (getState() == State.Failed) {
            // Happens when an exception is thrown that causes this connection to close.
            return;
        } else if (!authState.isExpired()) {
            if (forwardedAuthState == null || !forwardedAuthState.isExpired()) {
                // Credentials are still valid. Nothing to do at this point
                return;
            }
            // The proxy's credentials are still valid, but the client's credentials have to be refreshed
            authState = forwardedAuthState;
        } else if (originalPrincipal != null && originalAuthState == null) {
            // This case is only checked when the authState is expired because we've reached a point where
            // authentication needs to be refreshed, but the protocol does not support it unless the proxy forwards
            // the originalAuthData.
            log.info("Cannot revalidate user credential when using proxy and not forwarding the credentials, "
                    + "closing connection");
            ctx.close();
            return;
        }

        if (!supportsAuthenticationRefresh()) {
            log.warn("Closing connection because client doesn't support auth credentials refresh");
            ctx.close();
            return;
        }

        if (pendingAuthChallengeResponse) {
            log.warn("Closing connection after timeout on refreshing auth credentials");
            ctx.close();
            return;
        }

        log.info()
                .attr("originalPrincipal", originalPrincipal)
                .attr("authRole", this.authRole)
                .log("Refreshing authentication credentials for originalPrincipal and authRole");
        try {
            AuthData brokerData = authState.refreshAuthentication();

            String challengeAuthMethod = authState == forwardedAuthState ? forwardedAuthMethod : authMethod;
            writeAndFlush(Commands.newAuthChallenge(challengeAuthMethod, brokerData,
                    getRemoteEndpointProtocolVersion()));
            log.debug()
                    .attr("authMethod", challengeAuthMethod)
                    .log("Sent auth challenge to client to refresh credentials");

            pendingAuthChallengeResponse = true;

        } catch (AuthenticationException e) {
            log.warn().exceptionMessage(e)
                    .log("Failed to refresh authentication");
            ctx.close();
        }
    }

    private static final byte[] emptyArray = new byte[0];

    @Override
    @SuppressWarnings("deprecation")
    protected void handleConnect(CommandConnect connect) {
        checkArgument(state == State.Start);

        log.debug()
                .attr("isAuthenticationEnabled", service.isAuthenticationEnabled())
                .attr("hasOriginalPrincipal", connect.hasOriginalPrincipal())
                .attr("originalPrincipal", connect.hasOriginalPrincipal() ? connect.getOriginalPrincipal() : null)
                .log("Received CONNECT");

        if (!this.service.getPulsar().isRunning()) {
            log.debug()
                    .attr("state", service.getPulsar().getState())
                    .log("Failed CONNECT due to pulsar service is not ready");
            writeAndFlush(
                    Commands.newError(
                            -1,
                            ServerError.ServiceNotReady,
                            "Failed due to pulsar service is not ready")
            );
            close();
            return;
        }

        String clientVersion = connect.getClientVersion();
        int clientProtocolVersion = connect.getProtocolVersion();
        features = new FeatureFlags();
        if (connect.hasFeatureFlags()) {
            features.copyFrom(connect.getFeatureFlags());
        }

        if (connect.hasProxyVersion()) {
            proxyVersion = connect.getProxyVersion();
        }

        if (!service.isAuthenticationEnabled()) {
            completeConnect(clientProtocolVersion, clientVersion);
            return;
        }

        // Go to Connecting state now because auth can be async.
        state = State.Connecting;

        try {
            byte[] authData = connect.hasAuthData() ? connect.getAuthData() : emptyArray;
            AuthData clientData = AuthData.of(authData);
            // init authentication
            if (connect.hasAuthMethodName()) {
                authMethod = connect.getAuthMethodName();
            } else if (connect.hasAuthMethod()) {
                // Legacy client is passing enum
                authMethod = connect.getAuthMethod().name().substring(10).toLowerCase();
            } else {
                authMethod = "none";
            }

            authenticationProvider = getBrokerService()
                .getAuthenticationService()
                .getAuthenticationProvider(authMethod);

            // Not find provider named authMethod. Most used for tests.
            // In AuthenticationDisabled, it will set authMethod "none".
            if (authenticationProvider == null) {
                authRole = getBrokerService().getAuthenticationService().getAnonymousUserRole()
                    .orElseThrow(() ->
                        new AuthenticationException("No anonymous role, and no authentication provider configured"));
                completeConnect(clientProtocolVersion, clientVersion);
                return;
            }
            // init authState and other var
            SSLSession sslSession = getSslSession();

            authState = authenticationProvider.newAuthState(clientData, remoteAddress, sslSession);

            log.debug().attr("role", () -> (authState != null && authState.isComplete())
                    ? authState.getAuthRole() : "authentication incomplete or null")
                    .log("Authenticate role");

            if (connect.hasOriginalPrincipal() && service.getPulsar().getConfig().isAuthenticateOriginalAuthData()
                    && !WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE.equals(connect.getOriginalPrincipal())) {
                // Flow:
                // 1. Initialize original authentication.
                // 2. Authenticate the proxy's authentication data.
                // 3. Authenticate the original authentication data.
                String originalAuthMethod;
                if (connect.hasOriginalAuthMethod()) {
                    originalAuthMethod = connect.getOriginalAuthMethod();
                } else {
                    originalAuthMethod = "none";
                }

                AuthenticationProvider originalAuthenticationProvider = getBrokerService()
                        .getAuthenticationService()
                        .getAuthenticationProvider(originalAuthMethod);

                /**
                 * When both the broker and the proxy are configured with anonymousUserRole
                 * if the client does not configure an authentication method
                 * the proxy side will set the value of anonymousUserRole to clientAuthRole when it creates a connection
                 * and the value of clientAuthMethod will be none.
                 * The broker uses that role for the original principal while authenticating the proxy separately.
                 */
                if (originalAuthenticationProvider == null) {
                    originalPrincipal = getBrokerService().getAuthenticationService().getAnonymousUserRole()
                            .orElseThrow(() ->
                                    new AuthenticationException("No anonymous role, and can't find "
                                            + "AuthenticationProvider for original role using auth method "
                                            + "[" + originalAuthMethod + "] is not available"));
                    originalAuthData = AuthenticationDataAnonymous.INSTANCE;
                } else {
                    originalAuthDataCopy = AuthData.of(connect.getOriginalAuthData().getBytes());
                    originalAuthState = originalAuthenticationProvider.newAuthState(
                            originalAuthDataCopy,
                            remoteAddress,
                            sslSession);
                }
            } else if (connect.hasOriginalPrincipal()) {
                originalPrincipal = connect.getOriginalPrincipal();
                if (!WEBSOCKET_DUMMY_ORIGINAL_PRINCIPLE.equals(originalPrincipal)) {
                    originalAuthData = AuthenticationDataForwarded.INSTANCE;
                    forwardedAuthMethod = connect.hasOriginalAuthMethod() ? connect.getOriginalAuthMethod() : "none";
                    // There's nothing to track for TLS, where the auth data is empty, and for SASL, where the auth
                    // data is a part of the handshake with the proxy
                    if (connect.hasOriginalAuthData() && !connect.getOriginalAuthData().isEmpty()
                            && !SaslConstants.AUTH_METHOD_NAME.equals(forwardedAuthMethod)) {
                        originalAuthDataCopy = AuthData.of(connect.getOriginalAuthData().getBytes());
                    }
                }

                log.debug()
                        .attr("originalPrincipal", originalPrincipal)
                        .log("Setting original role (forwarded from proxy)");
            }

            doAuthentication(clientData, false, clientProtocolVersion, clientVersion);
        } catch (Exception e) {
            authenticationFailed(e);
        }
    }

    @Override
    protected void handleAuthResponse(CommandAuthResponse authResponse) {
        checkArgument(authResponse.hasResponse());
        checkArgument(authResponse.getResponse().hasAuthData() && authResponse.getResponse().hasAuthMethodName());

        log.debug()
                .attr("authMethodName", authResponse.getResponse().getAuthMethodName())
                .log("Received AuthResponse from, auth method");

        try {
            AuthData clientData = AuthData.of(authResponse.getResponse().getAuthData());
            if (forwardedAuthState != null) {
                refreshForwardedAuthData(clientData);
                return;
            }
            pendingAuthChallengeResponse = false;
            doAuthentication(clientData, originalAuthState != null, authResponse.getProtocolVersion(),
                    authResponse.hasClientVersion() ? authResponse.getClientVersion() : EMPTY);
        } catch (Exception e) {
            authenticationFailed(e);
        }
    }

    @Override
    protected void handleSubscribe(final CommandSubscribe subscribe) {
        checkArgument(state == State.Connected);
        final long requestId = subscribe.getRequestId();
        final long consumerId = subscribe.getConsumerId();
        TopicName topicName = validateTopicName(subscribe.getTopic(), requestId, subscribe);
        if (topicName == null) {
            return;
        }

        log.debug()
                .attr("authRole", authenticationRoleLoggingAnonymizer.anonymize(authRole))
                .attr("originalAuthRole", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal))
                .log("Handle subscribe command");

        final String subscriptionName = subscribe.getSubscription();
        final SubType subType = subscribe.getSubType();
        final String consumerName = subscribe.hasConsumerName() ? subscribe.getConsumerName() : "";
        final boolean isDurable = subscribe.isDurable();
        final MessageIdImpl startMessageId = subscribe.hasStartMessageId() ? new BatchMessageIdImpl(
                subscribe.getStartMessageId().getLedgerId(), subscribe.getStartMessageId().getEntryId(),
                subscribe.getStartMessageId().getPartition(), subscribe.getStartMessageId().getBatchIndex())
                : null;
        final int priorityLevel = subscribe.hasPriorityLevel() ? subscribe.getPriorityLevel() : 0;
        final boolean readCompacted = subscribe.hasReadCompacted() && subscribe.isReadCompacted();
        final Map<String, String> metadata = CommandUtils.metadataFromCommand(subscribe);
        final String consumerInstanceId = subscribe.hasConsumerInstanceId() ? subscribe.getConsumerInstanceId() : null;
        final InitialPosition initialPosition = subscribe.getInitialPosition();
        final long startMessageRollbackDurationSec = subscribe.hasStartMessageRollbackDurationSec()
                ? subscribe.getStartMessageRollbackDurationSec()
                : -1;
        final SchemaData schema = subscribe.hasSchema() ? getSchema(subscribe.getSchema()) : null;
        final Boolean isReplicated =
                subscribe.hasReplicateSubscriptionState() ? subscribe.isReplicateSubscriptionState() : null;
        final boolean forceTopicCreation = subscribe.isForceTopicCreation();
        final KeySharedMeta keySharedMeta = subscribe.hasKeySharedMeta()
              ? new KeySharedMeta().copyFrom(subscribe.getKeySharedMeta())
              : emptyKeySharedMeta;
        final long consumerEpoch = subscribe.hasConsumerEpoch() ? subscribe.getConsumerEpoch() : DEFAULT_CONSUMER_EPOCH;
        final Optional<Map<String, String>> subscriptionProperties = SubscriptionOption.getPropertiesMap(
                subscribe.getSubscriptionPropertiesList());

        log.debug()
                .attr("topic", topicName)
                .attr("subscription", subscriptionName)
                .attr("schema", schema == null ? "absent" : "present")
                .log("Subscribe request received");

        CompletableFuture<Boolean> isAuthorizedFuture = isTopicOperationAllowed(
                topicName,
                subscriptionName,
                TopicOperation.CONSUME
        );

        // Make sure the consumer future is put into the consumers map first to avoid the same consumer
        // epoch using different consumer futures, and only remove the consumer future from the map
        // if subscribe failed .
        CompletableFuture<Consumer> consumerFuture = new CompletableFuture<>();
        CompletableFuture<Consumer> existingConsumerFuture =
                consumers.putIfAbsent(consumerId, consumerFuture);
        isAuthorizedFuture.thenApplyAsync(isAuthorized -> {
            if (isAuthorized) {
                log.debug()
                        .attr("principal", getPrincipal())
                        .log("Client is authorized to subscribe with role");

                log.info()
                        .attr("cnx", this.toString())
                        .attr("topic", topicName)
                        .attr("subscription", subscriptionName)
                        .attr("consumerId", consumerId)
                        .attr("principal", getPrincipal())
                        .log("Subscribing on topic");
                try {
                    if (consumerInstanceId != null) {
                        checkArgument(consumerInstanceId.length() <= Commands.MAX_CONSUMER_INSTANCE_ID_LENGTH,
                                "Consumer instance ID has a max size of %s characters",
                                Commands.MAX_CONSUMER_INSTANCE_ID_LENGTH);
                    }
                    Metadata.validateMetadata(metadata,
                            service.getPulsar().getConfiguration().getMaxConsumerMetadataSize());
                } catch (IllegalArgumentException iae) {
                    final String msg = iae.getMessage();
                    consumers.remove(consumerId, consumerFuture);
                    commandSender.sendErrorResponse(requestId, ServerError.MetadataError, msg);
                    return null;
                }

                if (existingConsumerFuture != null) {
                    if (!existingConsumerFuture.isDone()){
                        // There was an early request to create a consumer with same consumerId. This can happen
                        // when
                        // client timeout is lower the broker timeouts. We need to wait until the previous
                        // consumer
                        // creation request either complete or fails.
                        log.warn()
                                .attr("topic", topicName)
                                .attr("subscription", subscriptionName)
                                .attr("consumerId", consumerId)
                                .log("Consumer with id is already present on the connection," + "consumerId");
                        commandSender.sendErrorResponse(requestId, ServerError.ServiceNotReady,
                                "Consumer is already present on the connection");
                    } else if (existingConsumerFuture.isCompletedExceptionally()){
                        log.warn()
                                .attr("topic", topicName)
                                .attr("subscription", subscriptionName)
                                .attr("consumerId", consumerId)
                                .log("A failed consumer with id is already present on the connection," + "consumerId");
                        ServerError error = getErrorCodeWithErrorLog(existingConsumerFuture, true,
                                String.format("A failed consumer with id is already present on the connection."
                                                + " consumerId: %s, remoteAddress: %s, subscription: %s",
                                        consumerId, remoteAddress, subscriptionName));
                        /**
                         * This future may was failed due to the client closed a in-progress subscribing.
                         * See {@link #handleCloseConsumer(CommandCloseConsumer)}
                         * Do not remove the failed future at current line, it will be removed after the progress of
                         * the previous subscribing is done.
                         * Before the previous subscribing is done, the new subscribe request will always fail.
                         * This mechanism is in order to prevent more complex logic to handle the race conditions.
                         */
                        commandSender.sendErrorResponse(requestId, error,
                                "Consumer that failed is already present on the connection");
                    } else {
                        // A client re-subscribes only after clearing its receiver queue, so the messages already
                        // dispatched to the existing consumer would stay unacked on it. Close it so that they are
                        // redelivered, and let the client retry with a fresh consumer.
                        Consumer consumer = existingConsumerFuture.getNow(null);
                        log.warn()
                                .attr("consumerId", consumerId)
                                .attr("consumer", consumer)
                                .log("Consumer with the same id is already created, closing it");
                        try {
                            consumer.close();
                        } catch (BrokerServiceException e) {
                            log.warn()
                                    .attr("consumer", consumer)
                                    .exceptionMessage(e)
                                    .log("Error closing the existing consumer with the same id");
                        }
                        consumers.remove(consumerId, existingConsumerFuture);
                        commandSender.sendErrorResponse(requestId, ServerError.ServiceNotReady,
                                "Consumer with the same id was already present on the connection");
                    }
                    return null;
                }

                getTopic(topicName, forceTopicCreation)
                        .thenCompose(optTopic -> {
                            if (!optTopic.isPresent()) {
                                return FutureUtil
                                        .failedFuture(new TopicNotFoundException(
                                                "Topic " + topicName + " does not exist"));
                            }
                            final Topic topic = optTopic.get();
                            // Check max consumer limitation to avoid unnecessary ops wasting resources. For example:
                            // the new consumer reached max producer limitation, but pulsar did schema check first,
                            // it would waste CPU.
                            if (((AbstractTopic) topic).isConsumersExceededOnTopic()) {
                                log.warn()
                                        .attr("topic", topic)
                                        .log("Attempting to add consumer to topic which reached max"
                                                + "consumers limit");
                                Throwable t =
                                        new ConsumerBusyException("Topic reached max consumers limit");
                                return FutureUtil.failedFuture(t);
                            }
                            return service.isAllowAutoSubscriptionCreationAsync(topicName)
                                    .thenCompose(isAllowedAutoSubscriptionCreation -> {
                                        boolean subscriptionExists =
                                                topic.getSubscriptions().containsKey(subscriptionName);
                                        // If subscription is as "a/b". The url of HTTP API that defined as
                                        // "{tenant}/{namespace}/{topic}/{subscription}" will be like below:
                                        // "public/default/tp/a/b", then the broker will assume it is a topic that
                                        // using the old rule "{tenant}/{cluster}/{namespace}/{topic}/{subscription}".
                                        // So denied to create a subscription that contains "/".
                                        if (getBrokerService().pulsar().getConfig().isStrictlyVerifySubscriptionName()
                                                && !subscriptionExists
                                                && !NamedEntity.isAllowed(subscriptionName)) {
                                            return FutureUtil.failedFuture(
                                                new BrokerServiceException.NamingException(
                                                 "Please let the subscription only contains '/w(a-zA-Z_0-9)' or '_',"
                                                 + " the current value is " + subscriptionName));
                                        }

                                        boolean rejectSubscriptionIfDoesNotExist = isDurable
                                                && !isAllowedAutoSubscriptionCreation
                                                && !subscriptionExists
                                                && topic.isPersistent();

                                        if (rejectSubscriptionIfDoesNotExist) {
                                            return FutureUtil
                                                    .failedFuture(
                                                            new SubscriptionNotFoundException(
                                                                    "Subscription does not exist"));
                                        }

                                        SubscriptionOption option = SubscriptionOption.builder().cnx(ServerCnx.this)
                                                .subscriptionName(subscriptionName)
                                                .consumerId(consumerId).subType(subType)
                                                .priorityLevel(priorityLevel)
                                                .consumerName(consumerName).consumerInstanceId(consumerInstanceId)
                                                .isDurable(isDurable)
                                                .startMessageId(startMessageId).metadata(metadata)
                                                .readCompacted(readCompacted)
                                                .initialPosition(initialPosition)
                                                .startMessageRollbackDurationSec(startMessageRollbackDurationSec)
                                                .replicatedSubscriptionStateArg(isReplicated)
                                                .keySharedMeta(keySharedMeta)
                                                .subscriptionProperties(subscriptionProperties)
                                                .consumerEpoch(consumerEpoch)
                                                .schemaType(schema == null ? null : schema.getType())
                                                .build();
                                        if (schema != null && schema.getType() != SchemaType.AUTO_CONSUME) {
                                            return ignoreUnrecoverableBKException
                                                    (topic.addSchemaIfIdleOrCheckCompatible(schema))
                                                    .thenCompose(v -> topic.subscribe(option));
                                        } else {
                                            return topic.subscribe(option);
                                        }
                                    });
                        })
                        .thenComposeAsync(consumer -> consumer.checkAndApplyTopicMigrationAsync()
                                .thenAcceptAsync(migrated -> {
                            if (migrated) {
                                log.info()
                                        .attr("consumerId", consumerId)
                                        .attr("subscription", subscriptionName)
                                        .attr("topic", topicName)
                                        .log("Disconnecting consumer on migrated subscription on topic");
                                consumers.remove(consumerId, consumerFuture);
                                return;
                            }

                            if (consumerFuture.complete(consumer)) {
                                log.info()
                                        .attr("topic", topicName)
                                        .attr("subscription", subscriptionName)
                                        .log("Created subscription on topic");
                                commandSender.sendSuccessResponse(requestId);
                                scheduleConsumerCreatedInterceptor(consumer, metadata);
                            } else {
                                // The consumer future was completed before by a close command
                                try {
                                    consumer.close();
                                    log.info()
                                            .attr("consumer", consumer)
                                            .log("Cleared consumer created after timeout on client side");
                                } catch (BrokerServiceException e) {
                                    log.warn()
                                            .attr("consumer", consumer)
                                            .exceptionMessage(e)
                                            .log("Error closing consumer created after timeout on client side");
                                }
                                consumers.remove(consumerId, consumerFuture);
                            }

                        }, ctx.executor()), ctx.executor())
                        .exceptionallyAsync(exception -> {
                            if (exception.getCause() instanceof ConsumerBusyException) {
                                log.debug()
                                        .attr("topic", topicName)
                                        .attr("subscription", subscriptionName)
                                        .exceptionMessage(exception.getCause())
                                        .log("Failed to create consumer because exclusive consumer "
                                                + "is already connected");
                            } else if (exception.getCause() instanceof BrokerServiceException.TopicMigratedException) {
                                getMigratedClusterUrlAsync(service.getPulsar(), topicName.toString())
                                        .handleAsync((clusterUrl, lookupError) -> {
                                            if (lookupError != null) {
                                                logMigrationUrlLookupFailure("subscribe", topicName, requestId,
                                                        "consumerId", consumerId, lookupError);
                                                clusterUrl = Optional.empty();
                                            }
                                            redirectOrFailMigratedConsumer(requestId, consumerId, subscriptionName,
                                                    topicName, consumerFuture, exception, clusterUrl);
                                            return null;
                                        }, ctx.executor());
                                return null;
                            } else if (exception.getCause() instanceof BrokerServiceException) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .attr("subscription", subscriptionName)
                                        .attr("consumerId", consumerId)
                                        .exceptionMessage(exception.getCause())
                                        .log("Failed to create consumer");
                            } else {
                                log.warn()
                                        .attr("topic", topicName)
                                        .attr("subscription", subscriptionName)
                                        .attr("consumerId", consumerId)
                                        .exceptionMessage(exception.getCause())
                                        .exception(exception)
                                        .log("Failed to create consumer");
                            }

                            // If client timed out, the future would have been completed by subsequent close.
                            // Send error back to client, only if not completed already.
                            if (consumerFuture.completeExceptionally(exception)) {
                                commandSender.sendErrorResponse(requestId,
                                        BrokerServiceException.getClientErrorCode(exception.getCause()),
                                        exception.getCause().getMessage());
                            }
                            consumers.remove(consumerId, consumerFuture);

                            return null;

                        }, ctx.executor());
            } else {
                String msg = "Client is not authorized to subscribe";
                log.warn()
                        .attr("principal", getPrincipal())
                        .log(msg);
                consumers.remove(consumerId, consumerFuture);
                writeAndFlush(Commands.newError(requestId, ServerError.AuthorizationError, msg));
            }
            return null;
        }, ctx.executor()).exceptionallyAsync(ex -> {
            logAuthException(remoteAddress, "subscribe", getPrincipal(), Optional.of(topicName), ex);
            consumers.remove(consumerId, consumerFuture);
            commandSender.sendErrorResponse(requestId, ServerError.AuthorizationError, ex.getMessage());
            return null;
        }, ctx.executor());
    }

    private void logMigrationUrlLookupFailure(String operation, TopicName topic, long requestId,
            String resourceIdKey, long resourceId, Throwable lookupError) {
        log.warn()
                .attr("operation", operation)
                .attr("topic", topic)
                .attr("requestId", requestId)
                .attr(resourceIdKey, resourceId)
                .attr("errorType", lookupError.getClass().getName())
                .exceptionMessage(lookupError)
                .log("Failed to look up migration URL for client redirect");
    }

    private void redirectOrFailMigratedConsumer(long requestId, long consumerId, String subscriptionName,
            TopicName topicName, CompletableFuture<Consumer> consumerFuture, Throwable exception,
            Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent()) {
            log.info()
                    .attr("topic", topicName)
                    .attr("consumerId", consumerId)
                    .attr("subscription", subscriptionName)
                    .exceptionMessage(exception.getCause())
                    .log("Redirect migrated consumer");
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Consumer, consumerId,
                    clusterURL.get().getBrokerServiceUrl(),
                    clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info()
                        .attr("topic", topicName)
                        .attr("consumerId", consumerId)
                        .log("Consumer client doesn't support topic migration handling");
            }
            consumers.remove(consumerId, consumerFuture);
            closeConsumer(consumerId, Optional.empty());
        } else {
            // If client timed out, the future would have been completed by subsequent close.
            // Send error back to client, only if not completed already.
            if (consumerFuture.completeExceptionally(exception)) {
                commandSender.sendErrorResponse(requestId,
                        BrokerServiceException.getClientErrorCode(exception.getCause()),
                        exception.getCause().getMessage());
            }
            consumers.remove(consumerId, consumerFuture);
        }
    }

    private void redirectOrFailMigratedProducer(long requestId, long producerId, String producerName,
            TopicName topicName, CompletableFuture<Producer> producerFuture, Throwable exception,
            Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent()) {
            log.info()
                    .attr("topic", topicName)
                    .attr("producerId", producerId)
                    .attr("producerName", producerName)
                    .exceptionMessage(exception.getCause())
                    .log("redirect migrated producer to topic: " + "producerId=, producerName");
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Producer, producerId,
                    clusterURL.get().getBrokerServiceUrl(), clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info()
                        .attr("topic", topicName)
                        .attr("producerId", producerId)
                        .log("client doesn't support topic migration handling");
            }
            producers.remove(producerId, producerFuture);
            closeProducer(producerId, -1L, Optional.empty());
        } else {
            if (producerFuture.completeExceptionally(exception)) {
                sendProducerErrorResponse(requestId,
                        BrokerServiceException.getClientErrorCode(exception.getCause()),
                        exception.getCause().getMessage());
            }
            producers.remove(producerId, producerFuture);
        }
    }

    private void redirectOrFailMigratedProducerInQueue(long requestId, long producerId, String producerName,
            TopicName topicName, Topic topic, Producer producer, CompletableFuture<Producer> producerFuture,
            Throwable ex, Optional<ClusterUrl> clusterURL) {
        if (clusterURL.isPresent() && topic.shouldProducerMigrate()) {
            log.info()
                    .attr("topic", topicName)
                    .attr("producerId", producerId)
                    .attr("producerName", producerName)
                    .exceptionMessage(ex.getCause())
                    .log("redirect migrated producer to topic: " + "producerId=, producerName");
            boolean msgSent = commandSender.sendTopicMigrated(ResourceType.Producer, producerId,
                    clusterURL.get().getBrokerServiceUrl(), clusterURL.get().getBrokerServiceUrlTls());
            if (!msgSent) {
                log.info()
                        .attr("topic", topic)
                        .attr("producerId", producerId)
                        .log("client doesn't support topic migration handling");
            }
            // closeProducer(producer) waits for the create response, and this producer gets none
            closeProducer(producer, Optional.empty());
        } else {
            if (clusterURL.isPresent()) {
                log.info()
                        .attr("topic", topicName)
                        .attr("producerId", producerId)
                        .attr("producerName", producerName)
                        .exceptionMessage(ex.getCause())
                        .log("Topic is migrated but replication backlog exist: " + "producerId =, producerName");
            }
            producer.closeNow(true);
            if (producerFuture.completeExceptionally(ex)) {
                sendProducerErrorResponse(requestId,
                        BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            }
        }
    }

    private SchemaData getSchema(Schema protocolSchema) {
        return SchemaData.builder()
            .data(protocolSchema.getSchemaData())
            .isDeleted(false)
            .timestamp(System.currentTimeMillis())
            .user(Strings.nullToEmpty(originalPrincipal))
            .type(Commands.getSchemaType(protocolSchema.getType()))
            .props(protocolSchema.getPropertiesList().stream().collect(
                Collectors.toMap(
                    KeyValue::getKey,
                    KeyValue::getValue
                )
            )).build();
    }

    private void sendProducerErrorResponse(long requestId, ServerError error, String message) {
        service.getPulsarStats().recordProducerCreateFailure(error);
        commandSender.sendErrorResponse(requestId, error, message);
    }

    @Override
    protected void handleProducer(final CommandProducer cmdProducer) {
        checkArgument(state == State.Connected);
        final long producerId = cmdProducer.getProducerId();
        final long requestId = cmdProducer.getRequestId();
        // Use producer name provided by client if present
        final String producerName = cmdProducer.hasProducerName() ? cmdProducer.getProducerName()
                : service.generateUniqueProducerName();
        final long epoch = cmdProducer.getEpoch();
        final boolean userProvidedProducerName = cmdProducer.isUserProvidedProducerName();
        final boolean isEncrypted = cmdProducer.isEncrypted();
        final Map<String, String> metadata = CommandUtils.metadataFromCommand(cmdProducer);
        final SchemaData schema = cmdProducer.hasSchema() ? getSchema(cmdProducer.getSchema()) : null;
        final boolean isAutoProduceBytes = cmdProducer.isAutoProduceBytes();

        final ProducerAccessMode producerAccessMode = cmdProducer.getProducerAccessMode();
        final Optional<Long> topicEpoch = cmdProducer.hasTopicEpoch()
                ? Optional.of(cmdProducer.getTopicEpoch()) : Optional.empty();
        final boolean isTxnEnabled = cmdProducer.isTxnEnabled();
        final String initialSubscriptionName =
                cmdProducer.hasInitialSubscriptionName() ? cmdProducer.getInitialSubscriptionName() : null;
        final boolean supportsPartialProducer = supportsPartialProducer();

        final TopicName topicName = validateTopicName(cmdProducer.getTopic(), requestId, cmdProducer);
        if (topicName == null) {
            service.getPulsarStats().recordProducerCreateFailure(ServerError.InvalidTopicName);
            return;
        }

        CompletableFuture<Boolean> isAuthorizedFuture = isTopicOperationAllowed(
                topicName, TopicOperation.PRODUCE, authenticationData, originalAuthData
        );

        if (!Strings.isNullOrEmpty(initialSubscriptionName)) {
            isAuthorizedFuture =
                    isAuthorizedFuture.thenCombine(
                            isTopicOperationAllowed(topicName, initialSubscriptionName, TopicOperation.SUBSCRIBE),
                            (canProduce, canSubscribe) -> canProduce && canSubscribe);
        }

        isAuthorizedFuture.thenApplyAsync(isAuthorized -> {
            if (!isAuthorized) {
                String msg = "Client is not authorized to Produce";
                log.warn()
                        .attr("principal", getPrincipal())
                        .log(msg);
                service.getPulsarStats().recordProducerCreateFailure(ServerError.AuthorizationError);
                writeAndFlush(Commands.newError(requestId, ServerError.AuthorizationError, msg));
                return null;
            }

            log.debug()
                    .attr("principal", getPrincipal())
                    .log("Client is authorized to Produce");
            CompletableFuture<Producer> producerFuture = new CompletableFuture<>();
            CompletableFuture<Producer> existingProducerFuture = producers.putIfAbsent(producerId, producerFuture);

            if (existingProducerFuture != null) {
                if (!existingProducerFuture.isDone()) {
                    // There was an early request to create a producer with same producerId.
                    // This can happen when client timeout is lower than the broker timeouts.
                    // We need to wait until the previous producer creation request
                    // either complete or fails.
                    log.warn()
                            .attr("topic", topicName)
                            .attr("producerId", producerId)
                            .log("Producer with id is already present on the connection, producerId");
                    sendProducerErrorResponse(requestId, ServerError.ServiceNotReady,
                            "Producer is already present on the connection");
                } else if (existingProducerFuture.isCompletedExceptionally()) {
                    // remove producer with producerId as it's already completed with exception
                    log.warn()
                            .attr("topic", topicName)
                            .attr("producerId", producerId)
                            .log("Producer with id is failed to register present on the connection, producerId");
                    ServerError error = getErrorCode(existingProducerFuture);
                    producers.remove(producerId, existingProducerFuture);
                    sendProducerErrorResponse(requestId, error,
                            "Producer is already failed to register present on the connection");
                } else {
                    Producer producer = existingProducerFuture.getNow(null);
                    log.info()
                            .attr("topic", topicName)
                            .attr("producerId", producerId)
                            .attr("producer", producer)
                            .log("Producer with the same id is already created:" + "producerId=, producer");
                    commandSender.sendProducerSuccessResponse(requestId, producer.getProducerName(),
                            producer.getSchemaVersion());
                }
                return null;
            }

            log.debug()
                    .attr("topic", topicName)
                    .attr("producerId", producerId)
                    .attr("producerName", producerName)
                    .attr("schema", schema == null ? "absent" : "present")
                    .log("Creating producer");

            getTopic(topicName, true).thenApply(Optional::get).thenComposeAsync((Topic topic) -> {
                // Check max producer limitation to avoid unnecessary ops wasting resources. For example: the new
                // producer reached max producer limitation, but pulsar did schema check first, it would waste CPU
                if (((AbstractTopic) topic).isProducersExceeded(producerName)) {
                    log.warn()
                            .attr("topic", topic)
                            .log("Attempting to add producer to topic which reached max producers limit");
                    String errorMsg = "Topic '" + topicName.toString() + "' reached max producers limit";
                    Throwable t = new BrokerServiceException.ProducerBusyException(errorMsg);
                    return CompletableFuture.failedFuture(t);
                }

                // Before creating producer, check if backlog quota exceeded
                // on topic for size based limit and time based limit
                CompletableFuture<Void> backlogQuotaCheckFuture = CompletableFuture.allOf(
                        topic.checkBacklogQuotaExceeded(producerName, BacklogQuotaType.destination_storage),
                        topic.checkBacklogQuotaExceeded(producerName, BacklogQuotaType.message_age));

                backlogQuotaCheckFuture.thenRunAsync(() -> {
                    // Check whether the producer will publish encrypted messages or not
                    if ((topic.isEncryptionRequired() || encryptionRequireOnProducer)
                            && !isEncrypted
                            && !SystemTopicNames.isSystemTopic(topicName)) {
                        String msg = String.format("Encryption is required in %s", topicName);
                        log.warn().attr("msg", msg).log("");
                        if (producerFuture.completeExceptionally(new ServerMetadataException(msg))) {
                            sendProducerErrorResponse(requestId, ServerError.MetadataError, msg);
                        }
                        producers.remove(producerId, producerFuture);
                        return;
                    }

                    disableTcpNoDelayIfNeeded(topicName.toString(), producerName);
                    boolean isReplicatorProducer = Producer.isRemoteOrShadow(producerName,
                            getBrokerService().getPulsar().getConfig().getReplicatorPrefix());
                    CompletableFuture<SchemaRegistrationResult> schemaRegistrationFuture =
                            tryAddSchema(topic, schema, isReplicatorProducer, isAutoProduceBytes);

                    schemaRegistrationFuture.exceptionallyAsync(exception -> {
                        if (producerFuture.completeExceptionally(exception)) {
                            String message = exception.getMessage();
                            if (exception.getCause() != null) {
                                message += (" caused by " + exception.getCause());
                            }
                            sendProducerErrorResponse(requestId,
                                    BrokerServiceException.getClientErrorCode(exception),
                                    message);
                        }

                        var cause = FutureUtil.unwrapCompletionException(exception);
                        if (cause instanceof IncompatibleSchemaException) {
                            // ignore it
                        } else if (cause instanceof InvalidSchemaDataException) {
                            log.warn()
                                    .attr("topic", topicName)
                                    .attr("producerId", producerId)
                                    .log("Try add schema failed due to invalid schema data, "
                                            + "remote address, topic, producerId");
                        } else {
                            log.error()
                                    .attr("topic", topicName)
                                    .attr("producerId", producerId)
                                    .exception(exception)
                                    .log("Try add schema failed, remote address, topic, producerId");
                        }
                        producers.remove(producerId, producerFuture);
                        return null;
                    }, ctx.executor());

                    schemaRegistrationFuture.thenAcceptAsync(schemaRegistrationResult -> {
                        CompletionStage<Subscription> createInitSubFuture;
                        if (!Strings.isNullOrEmpty(initialSubscriptionName)
                                && topic.isPersistent()
                                && !topic.getSubscriptions().containsKey(initialSubscriptionName)) {
                            createInitSubFuture = service.isAllowAutoSubscriptionCreationAsync(topicName)
                                    .thenCompose(isAllowAutoSubscriptionCreation -> {
                                        if (!isAllowAutoSubscriptionCreation) {
                                            return CompletableFuture.failedFuture(
                                                    new BrokerServiceException.NotAllowedException(
                                                            "Could not create the initial subscription due to the "
                                                                    + "auto subscription creation is not allowed."));
                                        }
                                        return topic.createSubscription(initialSubscriptionName,
                                                InitialPosition.Earliest, false, null);
                                    });
                        } else {
                            createInitSubFuture = CompletableFuture.completedFuture(null);
                        }

                        createInitSubFuture.whenCompleteAsync((sub, ex) -> {
                            if (ex != null) {
                                final Throwable rc = FutureUtil.unwrapCompletionException(ex);
                                if (rc instanceof BrokerServiceException.NotAllowedException) {
                                    log.warn()
                                            .exceptionMessage(rc)
                                            .attr("initialSubscriptionName", initialSubscriptionName)
                                            .attr("topic", topicName)
                                            .log("Failed to create initial subscription");
                                    if (producerFuture.completeExceptionally(rc)) {
                                        sendProducerErrorResponse(requestId,
                                                ServerError.NotAllowedError, rc.getMessage());
                                    }
                                    producers.remove(producerId, producerFuture);
                                    return;
                                }
                                String msg =
                                        "Failed to create the initial subscription: " + ex.getCause().getMessage();
                                log.warn()
                                        .attr("msg", msg)
                                        .attr("initialSubscriptionName", initialSubscriptionName)
                                        .attr("topic", topicName)
                                        .log("Failed to create initial subscription");
                                if (producerFuture.completeExceptionally(ex)) {
                                    sendProducerErrorResponse(requestId,
                                            BrokerServiceException.getClientErrorCode(ex), msg);
                                }
                                producers.remove(producerId, producerFuture);
                                return;
                            }

                            buildProducerAndAddTopic(topic, producerId, producerName, requestId, isEncrypted,
                                    metadata, schemaRegistrationResult.schemaVersion(), epoch,
                                    userProvidedProducerName, topicName,
                                    producerAccessMode, topicEpoch, supportsPartialProducer, isAutoProduceBytes,
                                    schema == null && schemaRegistrationResult.topicHasSchema(),
                                    producerFuture);
                        }, ctx.executor());
                    }, ctx.executor());
                }, ctx.executor());
                return backlogQuotaCheckFuture;
            }, ctx.executor()).exceptionallyAsync(exception -> {
                Throwable cause = exception.getCause();
                if (cause instanceof BrokerServiceException.TopicBacklogQuotaExceededException) {
                    BrokerServiceException.TopicBacklogQuotaExceededException tbqe =
                            (BrokerServiceException.TopicBacklogQuotaExceededException) cause;
                    IllegalStateException illegalStateException = new IllegalStateException(tbqe);
                    BacklogQuota.RetentionPolicy retentionPolicy = tbqe.getRetentionPolicy();
                    if (producerFuture.completeExceptionally(illegalStateException)) {
                        if (retentionPolicy == BacklogQuota.RetentionPolicy.producer_request_hold) {
                            sendProducerErrorResponse(requestId,
                                    ServerError.ProducerBlockedQuotaExceededError,
                                    illegalStateException.getMessage());
                        } else if (retentionPolicy == BacklogQuota.RetentionPolicy.producer_exception) {
                            sendProducerErrorResponse(requestId,
                                    ServerError.ProducerBlockedQuotaExceededException,
                                    illegalStateException.getMessage());
                        }
                    }
                    producers.remove(producerId, producerFuture);
                    return null;
                } else if (cause instanceof BrokerServiceException.TopicMigratedException migrationException) {
                    getMigratedClusterUrlAsync(service.getPulsar(), topicName.toString())
                            .handleAsync((clusterUrl, lookupError) -> {
                                if (lookupError != null) {
                                    logMigrationUrlLookupFailure("createProducer", topicName, requestId,
                                            "producerId", producerId, lookupError);
                                    clusterUrl = Optional.empty();
                                } else if (clusterUrl.isEmpty()) {
                                    log.error()
                                            .attr("operation", "createProducer")
                                            .attr("topic", topicName)
                                            .attr("requestId", requestId)
                                            .attr("producerId", producerId)
                                            .exceptionMessage(migrationException)
                                            .log("No migration URL available for producer redirect");
                                }
                                redirectOrFailMigratedProducer(requestId, producerId, producerName, topicName,
                                        producerFuture, exception, clusterUrl);
                                return null;
                            }, ctx.executor());
                    return null;
                }

                // Do not print stack traces for expected exceptions
                if (cause instanceof NoSuchElementException) {
                    cause = new TopicNotFoundException(String.format("Topic not found %s", topicName.toString()));
                    log.warn()
                            .attr("topic", topicName)
                            .attr("producerId", producerId)
                            .log("Failed to load topic, producerId=: Topic not found");
                } else if (!Exceptions.areExceptionsPresentInChain(cause,
                        ServiceUnitNotReadyException.class, ManagedLedgerException.class,
                        BrokerServiceException.ProducerBusyException.class)) {
                    log.error()
                            .attr("topic", topicName)
                            .attr("producerId", producerId)
                            .exception(exception)
                            .log("Failed to create topic, producerId");
                }

                // If client timed out, the future would have been completed
                // by subsequent close. Send error back to
                // client, only if not completed already.
                if (producerFuture.completeExceptionally(exception)) {
                    sendProducerErrorResponse(requestId,
                            BrokerServiceException.getClientErrorCode(cause), cause.getMessage());
                }
                producers.remove(producerId, producerFuture);
                return null;
            }, ctx.executor());
            return null;
        }, ctx.executor()).exceptionallyAsync(ex -> {
            logAuthException(remoteAddress, "producer", getPrincipal(), Optional.of(topicName), ex);
            sendProducerErrorResponse(requestId, ServerError.AuthorizationError, ex.getMessage());
            return null;
        }, ctx.executor());
    }

    private void buildProducerAndAddTopic(Topic topic, long producerId, String producerName, long requestId,
                             boolean isEncrypted, Map<String, String> metadata, SchemaVersion schemaVersion, long epoch,
                             boolean userProvidedProducerName, TopicName topicName,
                             ProducerAccessMode producerAccessMode,
                             Optional<Long> topicEpoch, boolean supportsPartialProducer, boolean isAutoProduceBytes,
                             boolean requiresSchemaVersion,
                             CompletableFuture<Producer> producerFuture){
        if (producerFuture.isCompletedExceptionally()) {
            log.info()
                    .attr("producerId", producerId)
                    .attr("producerName", producerName)
                    .log("Skipped producer creation after timeout on client side");
            producers.remove(producerId, producerFuture);
            return;
        }

        CompletableFuture<Void> producerQueuedFuture = new CompletableFuture<>();
        Producer producer = new Producer(topic, ServerCnx.this, producerId, producerName,
                getPrincipal(), isEncrypted, metadata, schemaVersion, epoch,
                userProvidedProducerName, producerAccessMode, topicEpoch, supportsPartialProducer,
                isAutoProduceBytes, requiresSchemaVersion);
        producersUnderCreation.put(producerId, producer);
        producerFuture.whenComplete((__, ___) -> producersUnderCreation.remove(producerId, producer));

        topic.addProducer(producer, producerQueuedFuture).thenAcceptAsync(newTopicEpoch -> {
            if (isActive()) {
                producer.refreshPublishTraceRule();
                if (producerFuture.complete(producer)) {
                    log.info()
                            .attr("producer", producer)
                            .attr("principal", getPrincipal())
                            .log("Created new producer");
                    commandSender.sendProducerSuccessResponse(requestId, producerName,
                            producer.getLastSequenceId(), producer.getSchemaVersion(),
                            newTopicEpoch, true /* producer is ready now */);
                    scheduleProducerCreatedInterceptor(producer, metadata);
                    return;
                } else {
                    // The producer's future was completed before by
                    // a close command
                    producer.closeNow(true);
                    log.info()
                            .attr("producer", producer)
                            .log("Cleared producer created after" + "timeout on client side");
                }
            } else {
                producer.closeNow(true);
                log.info()
                        .attr("producer", producer)
                        .log("Cleared producer created after connection was closed");
                producerFuture.completeExceptionally(
                        new IllegalStateException(
                                "Producer created after connection was closed"));
            }

            producers.remove(producerId, producerFuture);
        }, ctx.executor()).exceptionallyAsync(ex -> {
            Throwable cause = ex.getCause();
            if (cause instanceof BrokerServiceException.TopicMigratedException) {
                getMigratedClusterUrlAsync(service.getPulsar(), topic.getName())
                        .handleAsync((clusterUrl, lookupError) -> {
                            if (lookupError != null) {
                                logMigrationUrlLookupFailure("addProducer", topicName, requestId,
                                        "producerId", producerId, lookupError);
                                clusterUrl = Optional.empty();
                            } else if (clusterUrl.isEmpty()) {
                                log.warn()
                                        .attr("operation", "addProducer")
                                        .attr("topic", topicName)
                                        .attr("requestId", requestId)
                                        .attr("producerId", producerId)
                                        .exceptionMessage(cause)
                                        .log("No migration URL available for producer redirect");
                            }
                            redirectOrFailMigratedProducerInQueue(requestId, producerId, producerName, topicName,
                                    topic, producer, producerFuture, ex, clusterUrl);
                            return null;
                        }, ctx.executor());
                return null;
            } else if (cause instanceof BrokerServiceException.ProducerFencedException) {
                log.debug()
                        .attr("topic", topicName)
                        .attr("producerId", producerId)
                        .exceptionMessage(cause)
                        .log("Failed to add producer to topic: producerId");
            } else {
                log.warn()
                        .attr("topic", topicName)
                        .attr("producerId", producerId)
                        .exceptionMessage(cause)
                        .log("Failed to add producer to topic: producerId");
            }

            producer.closeNow(true);
            if (producerFuture.completeExceptionally(ex)) {
                sendProducerErrorResponse(requestId,
                        BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            }
            return null;
        }, ctx.executor());

        producerQueuedFuture.thenRunAsync(() -> {
            // If the producer is queued waiting, we will get an immediate notification
            // that we need to pass to client
            if (isActive()) {
                log.info()
                        .attr("producer", producer)
                        .log("Producer is waiting in queue");
                commandSender.sendProducerSuccessResponse(requestId, producerName,
                        producer.getLastSequenceId(), producer.getSchemaVersion(),
                        Optional.empty(), false/* producer is not ready now */);
                // WaitForExclusive: producerCreated is emitted when the producer becomes ready, not while queued.
            }
        }, ctx.executor());
    }
    @Override
    protected void handleSend(CommandSend send, ByteBuf headersAndPayload) {
        checkArgument(state == State.Connected);

        CompletableFuture<Producer> producerFuture = producers.get(send.getProducerId());

        if (producerFuture == null || !producerFuture.isDone() || producerFuture.isCompletedExceptionally()) {
            if (recentlyClosedProducers.containsKey(send.getProducerId())) {
                log.debug()
                        .attr("producerId", send.getProducerId())
                        .log("Received message, but the producer was recently closed :. Ignoring message.");
                // We expect these messages because we recently closed the producer. Do not close the connection.
                return;
            }
            log.warn()
                    .attr("producerId", send.getProducerId())
                    .log("Received message, but the producer is not ready :. Closing the connection.");
            close();
            return;
        }

        Producer producer = producerFuture.getNow(null);
        printSendCommandDebug(send, headersAndPayload);

        // New messages are silently ignored during topic transfer. Note that the transferring flag is only set when the
        // Extensible Load Manager is enabled.
        if (producer.getTopic().isTransferring()) {
            var pulsar = getBrokerService().pulsar();
            var ignoredMsgCount = send.getNumMessages();
            var ignoredSendMsgTotalCount = ExtensibleLoadManagerImpl.get(pulsar).getIgnoredSendMsgCount().
                    addAndGet(ignoredMsgCount);
            log.debug()
                    .attr("ignoredMsgCount", ignoredMsgCount)
                    .attr("producerId", send.getProducerId())
                    .attr("name", producer.getTopic().getName())
                    .attr("ignoredSendMsgTotalCount", ignoredSendMsgTotalCount)
                    .log("Ignoring messages from:: to fenced topic: while transferring."
                            + "Total ignored message count:.");
            return;
        }

        if (producer.isNonPersistentTopic()) {
            // avoid processing non-persist message if reached max concurrent-message limit
            if (nonPersistentPendingMessages > maxNonPersistentPendingMessages) {
                final long producerId = send.getProducerId();
                final long sequenceId = send.getSequenceId();
                final long highestSequenceId = send.getHighestSequenceId();
                service.getTopicOrderedExecutor().executeOrdered(producer.getTopic().getName(), () -> {
                    commandSender.sendSendReceiptResponse(producerId, sequenceId, highestSequenceId, -1, -1);
                });
                producer.recordMessageDrop(send.getNumMessages());
                return;
            } else {
                nonPersistentPendingMessages++;
            }
        }

        increasePendingSendRequestsAndPublishBytes(headersAndPayload.readableBytes());

        if (send.hasTxnidMostBits() && send.hasTxnidLeastBits()) {
            TxnID txnID = new TxnID(send.getTxnidMostBits(), send.getTxnidLeastBits());
            producer.publishTxnMessage(txnID, producer.getProducerId(), send.getSequenceId(),
                    send.getHighestSequenceId(), headersAndPayload, send.getNumMessages(), send.isIsChunk(),
                    send.isMarker());
            return;
        }

        // This position is only used for shadow replicator
        Position position = send.hasMessageId()
                ? PositionFactory.create(send.getMessageId().getLedgerId(), send.getMessageId().getEntryId()) : null;

        // Persist the message
        if (send.hasHighestSequenceId() && send.getSequenceId() <= send.getHighestSequenceId()) {
            producer.publishMessage(send.getProducerId(), send.getSequenceId(), send.getHighestSequenceId(),
                    headersAndPayload, send.getNumMessages(), send.isIsChunk(), send.isMarker(), position);
        } else {
            producer.publishMessage(send.getProducerId(), send.getSequenceId(), headersAndPayload,
                    send.getNumMessages(), send.isIsChunk(), send.isMarker(), position);
        }
    }

    private void printSendCommandDebug(CommandSend send, ByteBuf headersAndPayload) {
        log.debug(e -> {
            headersAndPayload.markReaderIndex();
            MessageMetadata msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
            headersAndPayload.resetReaderIndex();
            e.attr("producerId", send.getProducerId())
                    .attr("sendSequenceId", send.getSequenceId())
                    .attr("producerName", msgMetadata.getProducerName())
                    .attr("metadataSequenceId", msgMetadata.getSequenceId())
                    .attr("readableBytes", headersAndPayload.readableBytes())
                    .attr("partitionKey", msgMetadata.hasPartitionKey() ? msgMetadata.getPartitionKey() : null)
                    .attr("orderingKey", msgMetadata.hasOrderingKey() ? msgMetadata.getOrderingKey() : null)
                    .attr("uncompressedSize", msgMetadata.getUncompressedSize())
                    .log("Received send message request");
        });
    }

    @Override
    protected void handleAck(CommandAck ack) {
        checkArgument(state == State.Connected);
        CompletableFuture<Consumer> consumerFuture = consumers.get(ack.getConsumerId());
        final boolean hasRequestId = ack.hasRequestId();
        final long requestId = hasRequestId ? ack.getRequestId() : 0;
        final long consumerId = ack.getConsumerId();
        // It is necessary to make a copy of the CommandAck instance for the interceptor.
        final CommandAck copyOfAckForInterceptor = brokerInterceptor != null ? new CommandAck().copyFrom(ack) : null;

        if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
            Consumer consumer = consumerFuture.getNow(null);
            Subscription subscription = consumer.getSubscription();
            // Message acks are rejected during topic transfer. Note that the transferring flag is only set when
            // the Extensible Load Manager is enabled.
            if (subscription.getTopic().isTransferring()) {
                var pulsar = getBrokerService().getPulsar();
                var ignoredAckCount = ack.getMessageIdsCount();
                var ignoredAckTotalCount = ExtensibleLoadManagerImpl.get(pulsar).getIgnoredAckCount().
                        addAndGet(ignoredAckCount);
                log.debug()
                        .attr("subscription", subscription)
                        .attr("consumerId", consumerId)
                        .attr("ignoredAckCount", ignoredAckCount)
                        .attr("ignoredAckTotalCount", ignoredAckTotalCount)
                        .log("Ignoring message acks during topic transfer. Total ignored ack count");
                if (hasRequestId) {
                    writeAndFlush(Commands.newAckResponse(requestId, ServerError.ServiceNotReady,
                            "The topic is being transferred", consumerId));
                }
                return;
            }
            consumer.messageAcked(ack, hasRequestId).thenRun(() -> {
                if (hasRequestId) {
                    writeAndFlush(Commands.newAckResponse(
                            requestId, null, null, consumerId));
                }
                if (brokerInterceptor != null) {
                    try {
                        brokerInterceptor.messageAcked(this, consumer, copyOfAckForInterceptor);
                    } catch (Throwable t) {
                        log.error().exception(t).log("Exception occur when intercept message acked.");
                    }
                }
            }).exceptionally(e -> {
                if (hasRequestId) {
                    writeAndFlush(Commands.newAckResponse(requestId,
                            BrokerServiceException.getClientErrorCode(e),
                            e.getMessage(), consumerId));
                }
                return null;
            });
        } else {
            log.debug()
                    .attr("consumerId", ack.getConsumerId())
                    .attr("messageIdsCount", ack.getMessageIdsCount())
                    .log("Consumer future is not complete (not complete or error), discarding received command ack");
            if (hasRequestId) {
                writeAndFlush(Commands.newAckResponse(requestId, ServerError.ConsumerNotFound,
                        "The consumer is not connected", consumerId));
            }
        }
    }

    @Override
    protected void handleFlow(CommandFlow flow) {
        checkArgument(state == State.Connected);
        log.debug()
                .attr("consumerId", flow.getConsumerId())
                .attr("messagePermits", flow.getMessagePermits())
                .log("Received flow from consumer permits");

        CompletableFuture<Consumer> consumerFuture = consumers.get(flow.getConsumerId());

        if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
            Consumer consumer = consumerFuture.getNow(null);
            if (consumer != null) {
                consumer.flowPermits(flow.getMessagePermits());
            } else {
                log.info()
                        .attr("consumerId", flow.getConsumerId())
                        .log("Couldn't find consumer");
            }
        }
    }

    @Override
    protected void handleRedeliverUnacknowledged(CommandRedeliverUnacknowledgedMessages redeliver) {
        checkArgument(state == State.Connected);
        log.debug()
                .attr("consumerId", redeliver.getConsumerId())
                .attr("consumerEpoch", redeliver.hasConsumerEpoch() ? redeliver.getConsumerEpoch() : null)
                .log("redeliverUnacknowledged from consumer");

        CompletableFuture<Consumer> consumerFuture = consumers.get(redeliver.getConsumerId());

        if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
            Consumer consumer = consumerFuture.getNow(null);
            if (redeliver.getMessageIdsCount() > 0 && Subscription.isIndividualAckMode(consumer.subType())) {
                consumer.redeliverUnacknowledgedMessages(redeliver.getMessageIdsList());
            } else {
                if (redeliver.hasConsumerEpoch()) {
                    consumer.redeliverUnacknowledgedMessages(redeliver.getConsumerEpoch());
                } else {
                    consumer.redeliverUnacknowledgedMessages(DEFAULT_CONSUMER_EPOCH);
                }
            }
        }
    }

    @Override
    protected void handleUnsubscribe(CommandUnsubscribe unsubscribe) {
        checkArgument(state == State.Connected);

        CompletableFuture<Consumer> consumerFuture = consumers.get(unsubscribe.getConsumerId());

        if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
            consumerFuture.getNow(null).doUnsubscribe(unsubscribe.getRequestId(), unsubscribe.isForce());
        } else {
            commandSender.sendErrorResponse(unsubscribe.getRequestId(), ServerError.MetadataError,
                    "Consumer not found");
        }
    }

    @Override
    protected void handleSeek(CommandSeek seek) {
        checkArgument(state == State.Connected);
        final long requestId = seek.getRequestId();
        CompletableFuture<Consumer> consumerFuture = consumers.get(seek.getConsumerId());

        if (!seek.hasMessageId() && !seek.hasMessagePublishTime()) {
            commandSender.sendErrorResponse(requestId, ServerError.MetadataError,
                    "Message id and message publish time were not present");
            return;
        }

        boolean consumerCreated = consumerFuture != null
                && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally();

        if (consumerCreated && seek.hasMessageId()) {
            Consumer consumer = consumerFuture.getNow(null);
            Subscription subscription = consumer.getSubscription();
            MessageIdData msgIdData = seek.getMessageId();

            long[] ackSet = null;
            if (msgIdData.getAckSetsCount() > 0) {
                ackSet = new long[msgIdData.getAckSetsCount()];
                for (int i = 0; i < ackSet.length; i++) {
                    ackSet[i] = msgIdData.getAckSetAt(i);
                }
            }

            Position position = AckSetStateUtil.createPositionWithAckSet(msgIdData.getLedgerId(),
                    msgIdData.getEntryId(), ackSet);


            subscription.resetCursor(position).thenRun(() -> {
                log.info()
                        .attr("topic", subscription.getTopic().getName())
                        .attr("subscription", subscription.getName())
                        .attr("position", position)
                        .log("Reset subscription to message id");
                commandSender.sendSuccessResponse(requestId);
            }).exceptionally(ex -> {
                log.warn()
                        .attr("subscription", subscription)
                        .exception(ex)
                        .log("Failed to reset subscription");
                commandSender.sendErrorResponse(requestId, ServerError.UnknownError,
                        "Error when resetting subscription: " + ex.getCause().getMessage());
                return null;
            });
        } else if (consumerCreated && seek.hasMessagePublishTime()){
            Consumer consumer = consumerFuture.getNow(null);
            Subscription subscription = consumer.getSubscription();
            long timestamp = seek.getMessagePublishTime();

            subscription.resetCursor(timestamp).thenRun(() -> {
                log.info()
                        .attr("topic", subscription.getTopic().getName())
                        .attr("subscription", subscription.getName())
                        .attr("timestamp", timestamp)
                        .log("Reset subscription to publish time");
                commandSender.sendSuccessResponse(requestId);
            }).exceptionally(ex -> {
                log.warn()
                        .attr("subscription", subscription)
                        .exception(ex)
                        .log("Failed to reset subscription");
                commandSender.sendErrorResponse(requestId, ServerError.UnknownError,
                        "Reset subscription to publish time error: " + ex.getCause().getMessage());
                return null;
            });
        } else {
            commandSender.sendErrorResponse(requestId, ServerError.MetadataError, "Consumer not found");
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ServerCnx other = (ServerCnx) o;
        return Objects.equals(ctx().channel().id(), other.ctx().channel().id());
    }

    @Override
    public int hashCode() {
        return Objects.hash(ctx().channel().id());
    }

    @Override
    protected void handleCloseProducer(CommandCloseProducer closeProducer) {
        checkArgument(state == State.Connected);

        final long producerId = closeProducer.getProducerId();
        final long requestId = closeProducer.getRequestId();

        CompletableFuture<Producer> producerFuture = producers.get(producerId);
        if (producerFuture == null) {
            log.info()
                    .attr("producerId", producerId)
                    .log("Producer was not registered on the connection");
            writeAndFlush(Commands.newSuccess(requestId));
            return;
        }

        if (!producerFuture.isDone() && producerFuture
                .completeExceptionally(new IllegalStateException("Closed producer before creation was complete"))) {
            // We have received a request to close the producer before it was actually completed, we have marked the
            // producer future as failed and we can tell the client the close operation was successful.
            log.info()
                    .attr("producerId", producerId)
                    .log("Closed producer before its creation was completed. producerId");
            commandSender.sendSuccessResponse(requestId);
            producers.remove(producerId, producerFuture);
            return;
        } else if (producerFuture.isCompletedExceptionally()) {
            log.info()
                    .attr("producerId", producerId)
                    .log("Closed producer that already failed to be created. producerId");
            commandSender.sendSuccessResponse(requestId);
            producers.remove(producerId, producerFuture);
            return;
        }

        // Proceed with normal close, the producer
        Producer producer = producerFuture.getNow(null);
        log.info()
                .attr("topic", producer.getTopic())
                .attr("producerName", producer.getProducerName())
                .attr("producerId", producerId)
                .log("Closing producer on cnx. producerId");

        producer.close(true).thenAcceptAsync(v -> {
            log.info()
                    .attr("topic", producer.getTopic())
                    .attr("producerName", producer.getProducerName())
                    .attr("producerId", producerId)
                    .log("Closed producer on cnx. producerId");
            commandSender.sendSuccessResponse(requestId);
            producers.remove(producerId, producerFuture);
        }, ctx.executor());
    }

    @Override
    protected void handleCloseConsumer(CommandCloseConsumer closeConsumer) {
        checkArgument(state == State.Connected);
        log.info()
                .attr("consumerId", closeConsumer.getConsumerId())
                .log("Closing consumer: consumerId");

        long requestId = closeConsumer.getRequestId();
        long consumerId = closeConsumer.getConsumerId();

        CompletableFuture<Consumer> consumerFuture = consumers.get(consumerId);
        if (consumerFuture == null) {
            log.info()
                    .attr("consumerId", consumerId)
                    .log("Consumer was not registered on the connection");
            writeAndFlush(Commands.newSuccess(requestId));
            return;
        }

        if (!consumerFuture.isDone() && consumerFuture
                .completeExceptionally(new IllegalStateException("Closed consumer before creation was complete"))) {
            // We have received a request to close the consumer before it was actually completed, we have marked the
            // consumer future as failed and we can tell the client the close operation was successful. When the actual
            // create operation will complete, the new consumer will be discarded.
            log.info()
                    .attr("consumerId", consumerId)
                    .log("Closed consumer before its creation was completed. consumerId");
            commandSender.sendSuccessResponse(requestId);
            return;
        }

        if (consumerFuture.isCompletedExceptionally()) {
            log.info()
                    .attr("consumerId", consumerId)
                    .log("Closed consumer that already failed to be created. consumerId");
            commandSender.sendSuccessResponse(requestId);
            return;
        }

        // Proceed with normal consumer close
        Consumer consumer = consumerFuture.getNow(null);
        try {
            consumer.close();
            consumers.remove(consumerId, consumerFuture);
            commandSender.sendSuccessResponse(requestId);
            log.info()
                    .attr("consumerId", consumerId)
                    .log("Closed consumer, consumerId");
        } catch (BrokerServiceException e) {
            log.warn()
                    .attr("consumer", consumer)
                    .exception(e)
                    .log("[{]] Error closing consumer");
            commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(e), e.getMessage());
        }
    }

    @Override
    protected void handleGetLastMessageId(CommandGetLastMessageId getLastMessageId) {
        checkArgument(state == State.Connected);

        // Capture command fields up front: the decoder reuses the command object for the next frame,
        // so it must not be read from the async continuations below.
        final long requestId = getLastMessageId.getRequestId();
        CompletableFuture<Consumer> consumerFuture = consumers.get(getLastMessageId.getConsumerId());

        if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
            Consumer consumer = consumerFuture.getNow(null);

            Topic topic = consumer.getSubscription().getTopic();
            CompletableFuture<Void> transactionBufferRecoverFuture = topic.checkIfTransactionBufferRecoverCompletely();
            transactionBufferRecoverFuture
                 .thenCompose(__ -> topic.getLastDispatchablePosition())
                 .thenApply(lastPosition -> {
                     int partitionIndex = TopicName.getPartitionIndex(topic.getName());

                     Position markDeletePosition = PositionFactory.EARLIEST;
                     if (consumer.getSubscription() instanceof PersistentSubscription) {
                         markDeletePosition = ((PersistentSubscription) consumer.getSubscription()).getCursor()
                                 .getMarkDeletedPosition();
                     }

                     getLargestBatchIndexWhenPossible(
                             topic,
                             lastPosition,
                             markDeletePosition,
                             partitionIndex,
                             requestId,
                             consumer.getSubscription().getName(),
                             consumer.readCompacted());
                    return null;
                 }).exceptionally(e -> {
                     log.warn()
                             .attr("topic", topic.getName())
                             .attr("subscription", consumer.getSubscription().getName())
                             .exception(e)
                             .log("Failed to get last message id");
                     String errorMessage = transactionBufferRecoverFuture.isCompletedExceptionally()
                             ? "Failed to recover Transaction Buffer."
                             : "Failed to get last message id: "
                                     + FutureUtil.unwrapCompletionException(e).getMessage();
                     writeAndFlush(Commands.newError(requestId, ServerError.UnknownError, errorMessage));
                     return null;
                 });
        } else {
            writeAndFlush(Commands.newError(requestId,
                    ServerError.MetadataError, "Consumer not found"));
        }
    }

    private void getLargestBatchIndexWhenPossible(
            Topic topic,
            Position lastPosition,
            Position markDeletePosition,
            int partitionIndex,
            long requestId,
            String subscriptionName,
            boolean readCompacted) {

        PersistentTopic persistentTopic = (PersistentTopic) topic;
        ManagedLedger ml = persistentTopic.getManagedLedger();

        // If it's not pointing to a valid entry, respond messageId of the current position.
        // If the compaction cursor reach the end of the topic, respond messageId from compacted ledger
        CompletableFuture<Position> compactionHorizonFuture = readCompacted
                ? persistentTopic.getTopicCompactionService().getLastCompactedPosition() :
                CompletableFuture.completedFuture(null);

        compactionHorizonFuture.whenComplete((compactionHorizon, ex) -> {
            if (ex != null) {
                log.error().exception(ex).log("Failed to get compactionHorizon.");
                writeAndFlush(Commands.newError(requestId, ServerError.MetadataError, ex.getMessage()));
                return;
            }


            if (lastPosition.getEntryId() == -1 || !ml.getLedgersInfo().containsKey(lastPosition.getLedgerId())) {
                // there is no entry in the original topic
                if (compactionHorizon != null) {
                    // if readCompacted is true, we need to read the last entry from compacted topic
                    handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex,
                            markDeletePosition);
                } else {
                    // if readCompacted is false, we need to return MessageId.earliest
                    writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, -1, -1, partitionIndex, -1,
                            markDeletePosition.getLedgerId(), markDeletePosition.getEntryId()));
                }
                return;
            }

            if (compactionHorizon != null && lastPosition.compareTo(compactionHorizon) <= 0) {
                handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex,
                        markDeletePosition);
                return;
            }

            // For a valid position, we read the entry out and parse the batch size from its metadata.
            CompletableFuture<Entry> entryFuture = new CompletableFuture<>();
            ml.asyncReadEntry(lastPosition, new AsyncCallbacks.ReadEntryCallback() {
                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    entryFuture.complete(entry);
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    entryFuture.completeExceptionally(exception);
                }

                @Override
                public String toString() {
                    return String.format("ServerCnx [%s] get largest batch index when possible",
                            ServerCnx.this.toString());
                }
            }, null);

            CompletableFuture<Integer> batchSizeFuture =
                    entryFuture.thenApply(ServerCnx::parseBatchSizeAndReleaseEntry);

            batchSizeFuture.whenComplete((batchSize, e) -> {
                if (e != null) {
                    if (e.getCause() instanceof ManagedLedgerException.NonRecoverableLedgerException
                            && readCompacted) {
                        handleLastMessageIdFromCompactionService(persistentTopic, requestId, partitionIndex,
                                markDeletePosition);
                    } else {
                        writeAndFlush(Commands.newError(
                                requestId, ServerError.MetadataError,
                                "Failed to get batch size for entry " + e.getMessage()));
                    }
                } else {
                    int largestBatchIndex = batchSize > 0 ? batchSize - 1 : -1;

                    log.debug()
                            .attr("topic", topic.getName())
                            .attr("subscription", subscriptionName)
                            .attr("lastPosition", lastPosition)
                            .attr("partitionIndex", partitionIndex)
                            .log("Get LastMessageId partitionIndex");

                    writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, lastPosition.getLedgerId(),
                            lastPosition.getEntryId(), partitionIndex, largestBatchIndex,
                            markDeletePosition.getLedgerId(), markDeletePosition.getEntryId()));
                }
            });
        });
    }

    @VisibleForTesting
    static int parseBatchSizeAndReleaseEntry(Entry entry) {
        try {
            MessageMetadata metadata = entry.getMessageMetadata();
            if (metadata == null) {
                metadata = Commands.parseMessageMetadata(entry.getDataBuffer());
            }
            int batchSize = metadata.getNumMessagesInBatch();
            return metadata.hasNumMessagesInBatch() ? batchSize : -1;
        } finally {
            entry.release();
        }
    }

    private void handleLastMessageIdFromCompactionService(PersistentTopic persistentTopic, long requestId,
                                                          int partitionIndex, Position markDeletePosition) {
        persistentTopic.getTopicCompactionService().getLastMessagePosition().thenAccept(position ->
                writeAndFlush(Commands.newGetLastMessageIdResponse(requestId, position.ledgerId(), position.entryId(),
                        partitionIndex, position.batchIndex(), markDeletePosition.getLedgerId(),
                        markDeletePosition.getEntryId()))
        ).exceptionally(ex -> {
            writeAndFlush(Commands.newError(
                    requestId, ServerError.MetadataError,
                    "Failed to read last entry of the compacted Ledger "
                            + ex.getCause().getMessage()));
            return null;
        });
    }

    private CompletableFuture<Boolean> isNamespaceOperationAllowed(NamespaceName namespaceName,
                                                                   NamespaceOperation operation) {
        if (!service.isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> isProxyAuthorizedFuture;
        if (originalPrincipal != null) {
            isProxyAuthorizedFuture = service.getAuthorizationService().allowNamespaceOperationAsync(
                    namespaceName, operation, originalPrincipal, originalAuthData);
        } else {
            isProxyAuthorizedFuture = CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> isAuthorizedFuture = service.getAuthorizationService().allowNamespaceOperationAsync(
                namespaceName, operation, authRole, authenticationData);
        return isProxyAuthorizedFuture.thenCombine(isAuthorizedFuture, (isProxyAuthorized, isAuthorized) -> {
            if (!isProxyAuthorized) {
                log.warn()
                        .attr("originalPrincipal", authenticationRoleLoggingAnonymizer.anonymize(originalPrincipal))
                        .attr("operation", operation)
                        .attr("namespace", namespaceName)
                        .log("OriginalRole is not authorized to perform operation on namespace");
            }
            if (!isAuthorized) {
                log.warn()
                        .attr("authRole", authenticationRoleLoggingAnonymizer.anonymize(authRole))
                        .attr("operation", operation)
                        .attr("namespace", namespaceName)
                        .log("Role is not authorized to perform operation on namespace");
            }
            return isProxyAuthorized && isAuthorized;
        });
    }

    @Override
    protected void handleGetTopicsOfNamespace(CommandGetTopicsOfNamespace commandGetTopicsOfNamespace) {
        checkArgument(state == State.Connected);
        final long requestId = commandGetTopicsOfNamespace.getRequestId();
        final String namespace = commandGetTopicsOfNamespace.getNamespace();
        final CommandGetTopicsOfNamespace.Mode mode = commandGetTopicsOfNamespace.getMode();
        final Optional<String> topicsPattern = Optional.ofNullable(commandGetTopicsOfNamespace.hasTopicsPattern()
                ? commandGetTopicsOfNamespace.getTopicsPattern() : null);
        final Optional<String> topicsHash = Optional.ofNullable(commandGetTopicsOfNamespace.hasTopicsHash()
                ? commandGetTopicsOfNamespace.getTopicsHash() : null);
        final NamespaceName namespaceName = NamespaceName.get(namespace);
        final Map<String, String> properties = new HashMap<>();
        for (KeyValue keyValue : commandGetTopicsOfNamespace.getPropertiesList()) {
            properties.put(keyValue.getKey(), keyValue.getValue());
        }

        final Semaphore lookupSemaphore = service.getLookupRequestSemaphore();
        if (lookupSemaphore.tryAcquire()) {
            isNamespaceOperationAllowed(namespaceName, NamespaceOperation.GET_TOPICS).thenApply(isAuthorized -> {
                if (isAuthorized) {
                    internalHandleGetTopicsOfNamespace(namespace, namespaceName, requestId, mode, topicsPattern,
                            topicsHash, properties, lookupSemaphore);
                } else {
                    final String msg = "Client is not authorized to GetTopicsOfNamespace";
                    log.warn()
                            .attr("principal", getPrincipal())
                            .attr("namespace", namespaceName)
                            .log(msg);
                    commandSender.sendErrorResponse(requestId, ServerError.AuthorizationError, msg);
                    lookupSemaphore.release();
                }
                return null;
            }).exceptionally(ex -> {
                logNamespaceNameAuthException(remoteAddress, "GetTopicsOfNamespace", getPrincipal(),
                        Optional.of(namespaceName), ex);
                final String msg = "Exception occurred while trying to authorize GetTopicsOfNamespace";
                commandSender.sendErrorResponse(requestId, ServerError.AuthorizationError, msg);
                lookupSemaphore.release();
                return null;
            });
        } else {
            log.debug()
                    .attr("namespace", namespaceName)
                    .log("Failed GetTopicsOfNamespace lookup due to too many lookup-requests");
            commandSender.sendErrorResponse(requestId, ServerError.TooManyRequests,
                    "Failed due to too many pending lookup requests");
        }
    }

    private CompletableFuture<Optional<Policies>> getNamespacePoliciesAsync(NamespaceName namespaceName) {
        PulsarResources pulsarResources = getBrokerService().pulsar().getPulsarResources();
        NamespaceResources namespaceResources =
                pulsarResources != null ? pulsarResources.getNamespaceResources() : null;
        if (namespaceResources == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        CompletableFuture<Optional<Policies>> future = namespaceResources.getPoliciesAsync(namespaceName);
        return future != null ? future : CompletableFuture.completedFuture(Optional.empty());
    }

    private void internalHandleGetTopicsOfNamespace(String namespace, NamespaceName namespaceName, long requestId,
                                                    CommandGetTopicsOfNamespace.Mode mode,
                                                    Optional<String> topicsPattern, Optional<String> topicsHash,
                                                    Map<String, String> properties,
                                                    Semaphore lookupSemaphore) {
        CompletableFuture<Optional<Policies>> policiesFuture = topicsPattern.isPresent()
                ? getNamespacePoliciesAsync(namespaceName)
                : CompletableFuture.completedFuture(Optional.empty());
        policiesFuture.whenComplete((policiesOpt, policyEx) -> {
            if (policyEx != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(policyEx);
                log.warn()
                        .attr("namespace", namespace)
                        .attr("requestId", requestId)
                        .exception(cause)
                        .log("Error GetTopicsOfNamespace: failed to read namespace policies");
                if (ctx().channel().isActive()) {
                    commandSender.sendErrorResponse(requestId,
                            BrokerServiceException.getClientErrorCode(new ServerMetadataException(cause)),
                            cause.getMessage());
                }
                lookupSemaphore.release();
                return;
            }
            if (!ctx().channel().isActive()) {
                lookupSemaphore.release();
                return;
            }
            boolean effectiveEvaluation = policiesOpt
                    .map(p -> p.enableBrokerSideSubscriptionPatternEvaluation)
                    .orElseGet(conf::isEnableBrokerSideSubscriptionPatternEvaluation);
            int effectiveMaxLength = policiesOpt
                    .map(p -> p.subscriptionPatternMaxLength)
                    .orElseGet(conf::getSubscriptionPatternMaxLength);

            // Validate the pattern before the topic list is read, so that an invalid pattern is answered with the
            // non-retriable InvalidTopicName and not with the retriable MetadataError of the failure branch below.
            // The compiled pattern is not kept: a request that waits for memory permits must not retain it, it is
            // fetched from the cache again when the topics are filtered.
            final boolean filterByPattern = effectiveEvaluation && topicsPattern.isPresent()
                    && topicsPattern.get().length() <= effectiveMaxLength;
            if (filterByPattern) {
                try {
                    service.getTopicsPatternCache().get(topicsPattern.get(),
                            conf.getTopicsPatternRegexImplementation());
                } catch (Exception e) {
                    log.warn()
                            .attr("namespace", namespace)
                            .attr("requestId", requestId)
                            .attr("topicsPattern", topicsPattern.get())
                            .exception(e)
                            .log("Error GetTopicsOfNamespace: invalid pattern");
                    commandSender.sendErrorResponse(requestId, ServerError.InvalidTopicName,
                            "Invalid topics pattern: " + e.getMessage());
                    lookupSemaphore.release();
                    return;
                }
            }

            BooleanSupplier isPermitRequestCancelled = () -> !ctx().channel().isActive();
            TopicListSizeResultCache.ResultHolder listSizeHolder = service.getTopicListSizeResultCache()
                    .getTopicListSize(namespaceName.toString(), mode, properties);
            listSizeHolder.getSizeAsync().thenAccept(initialSize -> {
                maxTopicListInFlightLimiter.withAcquiredPermits(initialSize,
                        AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY, isPermitRequestCancelled, initialPermits -> {
                            return getBrokerService().pulsar().getNamespaceService()
                                    .getListOfUserTopicsByProperties(namespaceName, mode, properties)
                                    .thenCompose(topics -> {
                                        long actualSize = TopicListMemoryLimiter.estimateTopicListSize(topics);
                                        listSizeHolder.updateSize(actualSize);
                                        return maxTopicListInFlightLimiter.withUpdatedPermits(initialPermits,
                                                actualSize, isPermitRequestCancelled, permits -> {
                                                    boolean filterTopics = false;
                                                    // filter system topic
                                                    List<String> filteredTopics = topics;

                                                    if (effectiveEvaluation && topicsPattern.isPresent()) {
                                                        if (filterByPattern) {
                                                            filterTopics = true;
                                                            TopicsPattern.RegexImplementation regexImpl =
                                                                    conf.getTopicsPatternRegexImplementation();
                                                            filteredTopics = TopicList.filterTopics(filteredTopics,
                                                                    service.getTopicsPatternCache().get(
                                                                            topicsPattern.get(), regexImpl));
                                                        } else {
                                                            log.info()
                                                                    .attr("get", topicsPattern.get())
                                                                    .attr("maxSubscriptionPatternLength",
                                                                            effectiveMaxLength)
                                                                    .log("Subscription pattern provided was longer "
                                                                            + "than maximum.");
                                                        }
                                                    }
                                                    String hash = TopicList.calculateHash(filteredTopics);
                                                    boolean hashUnchanged =
                                                            topicsHash.isPresent() && topicsHash.get().equals(hash);
                                                    if (hashUnchanged) {
                                                        filteredTopics = Collections.emptyList();
                                                    }
                                                    log.debug()
                                                            .attr("namespace", namespace)
                                                            .attr("requestId", requestId)
                                                            .attr("size", topics.size())
                                                            .log("Received CommandGetTopicsOfNamespace for namespace "
                                                                    + "[// by, size");
                                                    return commandSender.sendGetTopicsOfNamespaceResponse(
                                                            filteredTopics, hash, filterTopics, !hashUnchanged,
                                                            requestId, ex -> {
                                                                if (!isTopicListRequestCancelled(ex,
                                                                        "Failed to acquire direct memory permits for "
                                                                                + "GetTopicsOfNamespace")) {
                                                                    sendTopicListPermitsErrorResponse(requestId, ex,
                                                                            true, "direct",
                                                                            "Cannot acquire permits for direct memory");
                                                                }
                                                                return CompletableFuture.completedFuture(null);
                                                            });
                                                }, t -> {
                                                    if (!isTopicListRequestCancelled(t,
                                                            "Failed to acquire heap memory permits for "
                                                                    + "GetTopicsOfNamespace")) {
                                                        sendTopicListPermitsErrorResponse(requestId, t, true,
                                                                "heap", "Failed due to heap memory limit exceeded");
                                                    }
                                                    return CompletableFuture.completedFuture(null);
                                                });
                                    }).whenComplete((__, ___) -> {
                                        lookupSemaphore.release();
                                    }).exceptionally(ex -> {
                                        listSizeHolder.resetIfInitializing();
                                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                        if (cause instanceof PatternSyntaxException
                                                || cause instanceof com.google.re2j.PatternSyntaxException) {
                                            commandSender.sendErrorResponse(requestId, ServerError.InvalidTopicName,
                                                    "Invalid topics pattern: " + cause.getMessage());
                                            return null;
                                        }
                                        log.warn()
                                                .attr("namespace", namespace)
                                                .attr("requestId", requestId)
                                                .log("Error GetTopicsOfNamespace for namespace [// by");
                                        commandSender.sendErrorResponse(requestId,
                                                BrokerServiceException.getClientErrorCode(
                                                        new ServerMetadataException(ex)),
                                                ex.getMessage());
                                        return null;
                                    });
                        }, t -> {
                            listSizeHolder.resetIfInitializing();
                            if (!isTopicListRequestCancelled(t,
                                    "Failed to acquire initial heap memory permits for GetTopicsOfNamespace")) {
                                sendTopicListPermitsErrorResponse(requestId, t, listSizeHolder.isMeasured(), "heap",
                                        "Failed due to heap memory limit exceeded");
                            }
                            lookupSemaphore.release();
                            return CompletableFuture.completedFuture(null);
                        });
            });
        });
    }

    /**
     * Responds to a GetTopicsOfNamespace request that couldn't acquire topic list memory permits. A topic list that
     * has been measured to be larger than the limit gets a non-retriable error, since a retry fails the same way
     * until the list is measured again. A permit timeout or a full queue, or an estimate larger than the limit for
     * a topic list that hasn't been measured, gets {@link ServerError#TooManyRequests}, which the client retries.
     */
    private void sendTopicListPermitsErrorResponse(long requestId, Throwable t, boolean topicListMeasured,
                                                   String memoryType, String tooManyRequestsMessage) {
        if (topicListMeasured && AsyncDualMemoryLimiterUtil.isPermitAcquireLimitExceeded(t)) {
            commandSender.sendErrorResponse(requestId, ServerError.NotAllowedError,
                    "Failed since the topic list is larger than the topic list " + memoryType + " memory limit");
        } else {
            commandSender.sendErrorResponse(requestId, ServerError.TooManyRequests, tooManyRequestsMessage);
        }
    }

    /**
     * Logs a failure to acquire topic list memory permits. A request that was cancelled, because the connection
     * was closed, is logged at debug level, since there is no client to respond to.
     *
     * @return true if the request was cancelled and no error response should be sent
     */
    private boolean isTopicListRequestCancelled(Throwable t, String failureMessage) {
        if (AsyncDualMemoryLimiterUtil.isPermitAcquireCancelled(t)) {
            log.debug()
                    .attr("remoteAddress", remoteAddress)
                    .log("GetTopicsOfNamespace was cancelled since the connection was closed");
            return true;
        }
        log.warn()
                .exceptionMessage(t)
                .log(failureMessage);
        return false;
    }


    @Override
    protected void handleGetSchema(CommandGetSchema commandGetSchema) {
        checkArgument(state == State.Connected);
        if (commandGetSchema.hasSchemaVersion()) {
            log.debug()
                    .attr("schemaVersion", new String(commandGetSchema.getSchemaVersion()))
                    .attr("topic", commandGetSchema.getTopic())
                    .attr("requestId", commandGetSchema.getRequestId())
                    .log("Received CommandGetSchema");
        } else {
            log.debug()
                    .attr("topic", commandGetSchema.getTopic())
                    .attr("requestId", commandGetSchema.getRequestId())
                    .log("Received CommandGetSchema");
        }

        long requestId = commandGetSchema.getRequestId();
        SchemaVersion schemaVersion = SchemaVersion.Latest;
        if (commandGetSchema.hasSchemaVersion()) {
            if (commandGetSchema.getSchemaVersion().length == 0) {
                commandSender.sendGetSchemaErrorResponse(requestId, ServerError.IncompatibleSchema,
                        "Empty schema version");
                return;
            }
            schemaVersion = schemaService.versionFromBytes(commandGetSchema.getSchemaVersion());
        }

        final String topic = commandGetSchema.getTopic();
        final TopicName topicName;
        final String schemaName;
        try {
            topicName = TopicName.get(topic);
            schemaName = topicName.getSchemaName();
        } catch (Throwable t) {
            commandSender.sendGetSchemaErrorResponse(requestId, ServerError.InvalidTopicName, t.getMessage());
            return;
        }
        final SchemaVersion requestedVersion = schemaVersion;

        // Producers, consumers and readers fetch the schema of a topic they have looked up, so LOOKUP is a
        // permission every legitimate caller already holds.
        isTopicOperationAllowed(topicName, TopicOperation.LOOKUP, authenticationData, originalAuthData)
                .thenCompose(isAuthorized -> {
                    if (!isAuthorized) {
                        commandSender.sendGetSchemaErrorResponse(requestId, ServerError.AuthorizationError,
                                "Client is not authorized to get the schema of " + topic);
                        return CompletableFuture.completedFuture(null);
                    }
                    return schemaService.getSchema(schemaName, requestedVersion).thenAccept(schemaAndMetadata -> {
                        if (schemaAndMetadata == null) {
                            commandSender.sendGetSchemaErrorResponse(requestId, ServerError.TopicNotFound,
                                    String.format("Topic not found or no-schema %s", topic));
                        } else {
                            commandSender.sendGetSchemaResponse(requestId,
                                    SchemaInfoUtil.newSchemaInfo(schemaName, schemaAndMetadata.schema),
                                    schemaAndMetadata.version);
                        }
                    });
                }).exceptionally(ex -> {
                    commandSender.sendGetSchemaErrorResponse(requestId, ServerError.UnknownError, ex.getMessage());
                    return null;
                });
    }

    @Override
    protected void handleGetOrCreateSchema(CommandGetOrCreateSchema commandGetOrCreateSchema) {
        checkArgument(state == State.Connected);
        log.debug("Received CommandGetOrCreateSchema call");
        long requestId = commandGetOrCreateSchema.getRequestId();
        final String topicName = commandGetOrCreateSchema.getTopic();
        final TopicName parsedTopicName;
        try {
            parsedTopicName = TopicName.get(topicName);
        } catch (Throwable t) {
            commandSender.sendGetOrCreateSchemaErrorResponse(requestId, ServerError.InvalidTopicName,
                    t.getMessage());
            return;
        }
        SchemaData schemaData = getSchema(commandGetOrCreateSchema.getSchema());
        SchemaData schema = schemaData.getType() == SchemaType.NONE ? null : schemaData;
        // Read the producer name now: the decoder reuses the command object after this method returns.
        boolean isReplicatorProducer = commandGetOrCreateSchema.hasProducerName()
                && Producer.isRemoteOrShadow(commandGetOrCreateSchema.getProducerName(),
                        getBrokerService().getPulsar().getConfig().getReplicatorPrefix());
        // Adding a schema version changes what the topic's producers may send, so it takes PRODUCE, as the
        // REST schema upload does.
        CompletableFuture<Optional<Topic>> topicFuture =
                isTopicOperationAllowed(parsedTopicName, TopicOperation.PRODUCE, authenticationData, originalAuthData)
                        .thenCompose(isAuthorized -> {
                            if (!isAuthorized) {
                                return CompletableFuture.failedFuture(new BrokerServiceException.NotAuthorizedException(
                                        "Client is not authorized to add a schema to " + topicName));
                            }
                            return service.getTopicIfExists(topicName);
                        });
        topicFuture.thenAccept(topicOpt -> {
            if (topicOpt.isPresent()) {
                Topic topic = topicOpt.get();
                CompletableFuture<SchemaRegistrationResult> schemaRegistrationFuture =
                        tryAddSchema(topic, schema, isReplicatorProducer, false);
                schemaRegistrationFuture.exceptionally(ex -> {
                    ServerError errorCode = BrokerServiceException.getClientErrorCode(ex);
                    String message = ex.getMessage();
                    if (ex.getCause() != null) {
                        message += (" caused by " + ex.getCause());
                    }
                    commandSender.sendGetOrCreateSchemaErrorResponse(requestId, errorCode, message);
                    return null;
                }).thenAccept(schemaRegistrationResult -> {
                    commandSender.sendGetOrCreateSchemaResponse(requestId,
                            schemaRegistrationResult.schemaVersion());
                });
            } else {
                commandSender.sendGetOrCreateSchemaErrorResponse(requestId, ServerError.TopicNotFound,
                        String.format("Topic not found %s", topicName));
            }
        }).exceptionally(ex -> {
            ServerError errorCode = BrokerServiceException.getClientErrorCode(ex);
            commandSender.sendGetOrCreateSchemaErrorResponse(requestId, errorCode, ex.getMessage());
            return null;
        });
    }

    @Override
    protected void handleTcClientConnectRequest(CommandTcClientConnectRequest command) {
        checkArgument(state == State.Connected);
        final long requestId = command.getRequestId();
        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(command.getTcId());
        log.debug()
                .attr("requestId", requestId)
                .attr("tcId", tcId)
                .log("Receive tc client connect request to transaction meta store from.");

        if (!checkTransactionEnableAndSendError(requestId)) {
            return;
        }

        if (command.isScalable()) {
            if (!isScalableTcAvailable()) {
                commandSender.sendTcClientConnectResponse(requestId, ServerError.NotAllowedError,
                        "Scalable-topics transaction coordinator is not enabled on this broker");
                return;
            }
            service.pulsar().getTransactionCoordinatorV5().handleClientConnect(tcId)
                    .whenComplete((__, e) -> {
                        if (e == null) {
                            commandSender.sendTcClientConnectResponse(requestId);
                        } else {
                            log.error().attr("requestId", requestId).attr("tcId", tcId).exception(e)
                                    .log("v5 TC client connect failed");
                            commandSender.sendTcClientConnectResponse(requestId,
                                    BrokerServiceException.getClientErrorCode(e), e.getMessage());
                        }
                    });
            return;
        }

        TransactionMetadataStoreService transactionMetadataStoreService =
                service.pulsar().getTransactionMetadataStoreService();

        transactionMetadataStoreService.handleTcClientConnect(tcId).thenAccept(connection -> {
            log.debug()
                    .attr("requestId", requestId)
                    .attr("tcId", tcId)
                    .log("Handle tc client connect request to transaction meta store from success.");
            commandSender.sendTcClientConnectResponse(requestId);
        }).exceptionally(e -> {
            log.error()
                    .attr("requestId", requestId)
                    .attr("tcId", tcId)
                    .log("Handle tc client connect request to transaction meta store from fail.");
            commandSender.sendTcClientConnectResponse(requestId,
                    BrokerServiceException.getClientErrorCode(e), e.getMessage());
            return null;
        });
    }

    private boolean checkTransactionEnableAndSendError(long requestId) {
        if (!service.getPulsar().getConfig().isTransactionCoordinatorEnabled()) {
            BrokerServiceException.NotAllowedException ex =
                    new BrokerServiceException.NotAllowedException(
                            "Transactions are not enabled.");
            commandSender.sendErrorResponse(requestId, BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
            return false;
        } else {
            return true;
        }
    }
    /**
     * @return true if the scalable-topics (PIP-473) transaction coordinator is enabled and ready on
     *     this broker. Transaction commands carrying {@code scalable=true} route to it; commands
     *     without the flag always go to the legacy coordinator, so v4 and v5 clients coexist.
     */
    private boolean isScalableTcAvailable() {
        return scalableTopicsEnabled && service.getPulsar().getConfig().isTransactionCoordinatorScalableTopicsEnabled()
                && service.getPulsar().getTransactionCoordinatorV5() != null;
    }

    private Throwable handleTxnException(Throwable ex, String op, long requestId) {
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (cause instanceof CoordinatorException.CoordinatorNotFoundException) {
            log.debug().attr("op", op).log("The Coordinator was not found for the request");
            return cause;
        }
        if (cause instanceof ManagedLedgerException.ManagedLedgerFencedException) {
            log.debug()
                    .attr("op", op)
                    .log("Throw a CoordinatorNotFoundException to client "
                            + "with the message got from a ManagedLedgerFencedException for the request");
            return new CoordinatorException.CoordinatorNotFoundException(cause.getMessage());

        }
        log.error()
                .attr("op", op)
                .attr("requestId", requestId)
                .exception(cause)
                .log("Send response error for request.");
        return cause;
    }
    @Override
    protected void handleNewTxn(CommandNewTxn command) {
        checkArgument(state == State.Connected);
        final long requestId = command.getRequestId();
        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(command.getTcId());
        log.debug()
                .attr("requestId", requestId)
                .attr("tcId", tcId)
                .log("Receive new txn request to transaction meta store from.");

        if (!checkTransactionEnableAndSendError(requestId)) {
            return;
        }

        if (command.isScalable()) {
            if (!isScalableTcAvailable()) {
                commandSender.sendNewTxnErrorResponse(requestId, tcId.getId(), ServerError.NotAllowedError,
                        "Scalable-topics transaction coordinator is not enabled on this broker");
                return;
            }
            final String v5Owner = getPrincipal();
            // txn_ttl_millis is already in milliseconds (the client sends unit.toMillis(...)); the v5
            // coordinator's newTransaction takes milliseconds too, so pass it through unchanged.
            service.pulsar().getTransactionCoordinatorV5()
                    .newTransaction(tcId, command.getTxnTtlMillis(), v5Owner)
                    .whenComplete((txnId, e) -> {
                        if (e == null) {
                            commandSender.sendNewTxnResponse(requestId, txnId, tcId.getId());
                        } else {
                            Throwable cause = handleTxnException(e, BaseCommand.Type.NEW_TXN.name(), requestId);
                            commandSender.sendNewTxnErrorResponse(requestId, tcId.getId(),
                                    BrokerServiceException.getClientErrorCode(cause), cause.getMessage());
                        }
                    });
            return;
        }

        TransactionMetadataStoreService transactionMetadataStoreService =
                service.pulsar().getTransactionMetadataStoreService();
        final String owner = getPrincipal();
        transactionMetadataStoreService.newTransaction(tcId, command.getTxnTtlMillis(), owner)
            .whenComplete(((txnID, ex) -> {
                if (ex == null) {
                    log.debug()
                            .attr("txnID", txnID)
                            .attr("requestId", requestId)
                            .log("Send response for new txn request");
                    commandSender.sendNewTxnResponse(requestId, txnID, tcId.getId());
                } else {
                    if (ex instanceof CoordinatorException.ReachMaxActiveTxnException) {
                        // if new txn throw ReachMaxActiveTxnException, don't return any response to client,
                        // otherwise client will retry, it will wast o lot of resources
                        // link https://github.com/apache/pulsar/issues/15133
                        log.warn()
                                .attr("tcId", tcId.getId())
                                .attr("requestId", requestId)
                                .exception(ex)
                                .log("New txn op reached max active transactions");
                        // do-nothing
                    } else {
                        ex = handleTxnException(ex, BaseCommand.Type.NEW_TXN.name(), requestId);

                        commandSender.sendNewTxnErrorResponse(requestId, tcId.getId(),
                                BrokerServiceException.getClientErrorCode(ex), ex.getMessage());
                        transactionMetadataStoreService.handleOpFail(ex, tcId);
                    }
                }
            }));
    }

    @Override
    protected void handleAddPartitionToTxn(CommandAddPartitionToTxn command) {
        checkArgument(state == State.Connected);
        final TxnID txnID = new TxnID(command.getTxnidMostBits(), command.getTxnidLeastBits());
        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(command.getTxnidMostBits());
        final long requestId = command.getRequestId();
        final List<String> partitionsList = command.getPartitionsList();
        partitionsList.forEach(partition ->
                log.debug()
                        .attr("requestId", requestId)
                        .attr("txnID", txnID)
                        .attr("partition", partition)
                        .log("Receive add published partition to txn request " + "from with txnId, topic"));

        if (!checkTransactionEnableAndSendError(requestId)) {
            return;
        }

        if (command.isScalable()) {
            if (!isScalableTcAvailable()) {
                writeAndFlush(Commands.newAddPartitionToTxnResponse(requestId, txnID.getLeastSigBits(),
                        txnID.getMostSigBits(), ServerError.NotAllowedError,
                        "Scalable-topics transaction coordinator is not enabled on this broker"));
                return;
            }
            // v5: TC doesn't need pre-registration — participants advertise themselves by writing
            // /txn/op records when they actually apply ops. Still verify ownership before acking,
            // matching the legacy authorization surface.
            verifyTxnOwnership(txnID, true)
                    .thenCompose(isOwner -> isOwner ? CompletableFuture.<Void>completedFuture(null)
                            : failedFutureTxnNotOwned(txnID))
                    .whenComplete((v, ex) -> {
                        if (ex == null) {
                            writeAndFlush(Commands.newAddPartitionToTxnResponse(requestId,
                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                        } else {
                            Throwable cause = handleTxnException(ex,
                                    BaseCommand.Type.ADD_PARTITION_TO_TXN.name(), requestId);
                            writeAndFlush(Commands.newAddPartitionToTxnResponse(requestId,
                                    txnID.getLeastSigBits(), txnID.getMostSigBits(),
                                    BrokerServiceException.getClientErrorCode(cause), cause.getMessage()));
                        }
                    });
            return;
        }

        TransactionMetadataStoreService transactionMetadataStoreService =
                service.pulsar().getTransactionMetadataStoreService();
        verifyTxnOwnership(txnID, false)
                .thenCompose(isOwner -> {
                    if (!isOwner) {
                        return failedFutureTxnNotOwned(txnID);
                    }
                    return checkTxnPartitionsAuthorized(partitionsList);
                })
                .thenCompose(__ -> transactionMetadataStoreService
                        .addProducedPartitionToTxn(txnID, partitionsList))
                .whenComplete((v, ex) -> {
                    if (ex == null) {
                        log.debug()
                                .attr("requestId", requestId)
                                .log("Send response success for add published partition to txn request");
                        writeAndFlush(Commands.newAddPartitionToTxnResponse(requestId,
                                txnID.getLeastSigBits(), txnID.getMostSigBits()));
                    } else {
                        ex = handleTxnException(ex, BaseCommand.Type.ADD_PARTITION_TO_TXN.name(), requestId);

                        writeAndFlush(Commands.newAddPartitionToTxnResponse(requestId,
                                txnID.getLeastSigBits(),
                                txnID.getMostSigBits(),
                                BrokerServiceException.getClientErrorCode(ex),
                                ex.getMessage()));
                        transactionMetadataStoreService.handleOpFail(ex, tcId);
                    }
                });
    }

    /**
     * The transaction coordinator ends a transaction on its registered partitions with its own identity, so a
     * client may only register partitions it could produce to.
     */
    private CompletableFuture<Void> checkTxnPartitionsAuthorized(List<String> partitions) {
        List<CompletableFuture<Void>> checks = new ArrayList<>(partitions.size());
        for (String partition : partitions) {
            checks.add(checkTxnParticipantAuthorized(partition, null, TopicOperation.PRODUCE));
        }
        return FutureUtil.waitForAll(checks);
    }

    /**
     * The transaction coordinator ends a transaction on its registered subscriptions with its own identity, so a
     * client may only register subscriptions it could consume from.
     */
    private CompletableFuture<Void> checkTxnSubscriptionsAuthorized(
            List<org.apache.pulsar.common.api.proto.Subscription> subscriptions) {
        List<CompletableFuture<Void>> checks = new ArrayList<>(subscriptions.size());
        for (org.apache.pulsar.common.api.proto.Subscription subscription : subscriptions) {
            checks.add(checkTxnParticipantAuthorized(subscription.getTopic(), subscription.getSubscription(),
                    TopicOperation.CONSUME));
        }
        return FutureUtil.waitForAll(checks);
    }

    private CompletableFuture<Void> checkTxnParticipantAuthorized(String topic, String subscription,
                                                                  TopicOperation operation) {
        if (!service.isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(null);
        }
        final TopicName topicName;
        try {
            topicName = TopicName.get(topic);
        } catch (IllegalArgumentException e) {
            return CompletableFuture.failedFuture(new BrokerServiceException.NotAllowedException(
                    "Invalid topic name " + topic + ": " + e.getMessage()));
        }
        CompletableFuture<Boolean> isAuthorized = subscription == null
                ? isTopicOperationAllowed(topicName, operation, authenticationData, originalAuthData)
                : isTopicOperationAllowed(topicName, subscription, operation);
        return isAuthorized.thenCompose(authorized -> authorized
                ? CompletableFuture.<Void>completedFuture(null)
                : CompletableFuture.failedFuture(new BrokerServiceException.NotAuthorizedException(
                        "Client is not authorized to " + operation + " on " + topic)));
    }

    private CompletableFuture<Void> failedFutureTxnNotOwned(TxnID txnID) {
        String msg = String.format(
                "Client (%s) is neither the owner of the transaction %s nor a super user",
                authenticationRoleLoggingAnonymizer.anonymize(getPrincipal()), txnID
        );
        log.warn().attr("msg", msg).log("");
        return CompletableFuture.failedFuture(new CoordinatorException.TransactionNotFoundException(msg));
    }

    private CompletableFuture<Void> failedFutureTxnTcNotAllowed(TxnID txnID) {
        String msg = String.format(
                "TC client (%s) is not a super user, and is not allowed to operate on transaction %s",
                getPrincipal(), txnID
        );
        log.warn().attr("msg", msg).log("");
        return CompletableFuture.failedFuture(new CoordinatorException.TransactionNotFoundException(msg));
    }

    @Override
    protected void handleEndTxn(CommandEndTxn command) {
        checkArgument(state == State.Connected);
        final long requestId = command.getRequestId();
        final int txnAction = command.getTxnAction().getValue();
        TxnID txnID = new TxnID(command.getTxnidMostBits(), command.getTxnidLeastBits());
        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(command.getTxnidMostBits());

        if (!checkTransactionEnableAndSendError(requestId)) {
            return;
        }

        if (command.isScalable()) {
            if (!isScalableTcAvailable()) {
                commandSender.sendEndTxnErrorResponse(requestId, txnID, ServerError.NotAllowedError,
                        "Scalable-topics transaction coordinator is not enabled on this broker");
                return;
            }
            verifyTxnOwnership(txnID, true)
                    .thenCompose(isOwner -> {
                        if (!isOwner) {
                            return failedFutureTxnNotOwned(txnID);
                        }
                        return service.pulsar().getTransactionCoordinatorV5()
                                .endTransaction(txnID, txnAction);
                    })
                    .whenComplete((__, e) -> {
                        if (e == null) {
                            commandSender.sendEndTxnResponse(requestId, txnID, txnAction);
                        } else {
                            Throwable cause = handleTxnException(e, BaseCommand.Type.END_TXN.name(), requestId);
                            commandSender.sendEndTxnErrorResponse(requestId, txnID,
                                    BrokerServiceException.getClientErrorCode(cause), cause.getMessage());
                        }
                    });
            return;
        }

        TransactionMetadataStoreService transactionMetadataStoreService =
                service.pulsar().getTransactionMetadataStoreService();

        verifyTxnOwnership(txnID, false)
                .thenCompose(isOwner -> {
                    if (!isOwner) {
                        return failedFutureTxnNotOwned(txnID);
                    }
                    return transactionMetadataStoreService.endTransaction(txnID, txnAction, false);
                })
                .whenComplete((v, ex) -> {
                    if (ex == null) {
                        commandSender.sendEndTxnResponse(requestId, txnID, txnAction);
                    } else {
                        ex = handleTxnException(ex, BaseCommand.Type.END_TXN.name(), requestId);
                        commandSender.sendEndTxnErrorResponse(requestId, txnID,
                                BrokerServiceException.getClientErrorCode(ex), ex.getMessage());

                        transactionMetadataStoreService.handleOpFail(ex, tcId);
                    }
                });
    }

    private CompletableFuture<Boolean> isSuperUser() {
        assert ctx.executor().inEventLoop();
        if (service.isAuthenticationEnabled() && service.isAuthorizationEnabled()) {
            CompletableFuture<Boolean> isAuthRoleAuthorized = service.getAuthorizationService().isSuperUser(
                    authRole, authenticationData);
            if (originalPrincipal != null) {
                CompletableFuture<Boolean> isOriginalPrincipalAuthorized = service.getAuthorizationService()
                        .isSuperUser(originalPrincipal,
                                originalAuthData != null ? originalAuthData : authenticationData);
                return isOriginalPrincipalAuthorized.thenCombine(isAuthRoleAuthorized,
                        (originalPrincipal, authRole) -> originalPrincipal && authRole);
            } else {
                return isAuthRoleAuthorized;
            }
        } else {
            return CompletableFuture.completedFuture(true);
        }
    }

    private CompletableFuture<Boolean> verifyTxnOwnership(TxnID txnID, boolean scalable) {
        assert ctx.executor().inEventLoop();
        CompletableFuture<Boolean> ownerCheck = scalable
                ? service.pulsar().getTransactionCoordinatorV5()
                        .verifyTxnOwnership(txnID, getPrincipal())
                : service.pulsar().getTransactionMetadataStoreService()
                        .verifyTxnOwnership(txnID, getPrincipal());
        return ownerCheck
                .thenComposeAsync(isOwner -> {
                    if (isOwner) {
                        return CompletableFuture.completedFuture(true);
                    }
                    if (service.isAuthenticationEnabled() && service.isAuthorizationEnabled()) {
                        return isSuperUser();
                    } else {
                        return CompletableFuture.completedFuture(false);
                    }
                }, ctx.executor());
    }

    @Override
    protected void handleEndTxnOnPartition(CommandEndTxnOnPartition command) {
        checkArgument(state == State.Connected);
        final long requestId = command.getRequestId();
        final String topic = command.getTopic();
        final int txnAction = command.getTxnAction().getValue();
        final TxnID txnID = new TxnID(command.getTxnidMostBits(), command.getTxnidLeastBits());
        final long lowWaterMark = command.getTxnidLeastBitsOfLowWatermark();

        log.debug()
                .attr("topic", topic)
                .attr("txnID", txnID)
                .attr("txnAction", txnAction)
                .log("handleEndTxnOnPartition");
        TopicName topicName = TopicName.get(topic);
        CompletableFuture<Optional<Topic>> topicFuture = service.getTopicIfExists(topicName.toString());
        topicFuture.thenAcceptAsync(optionalTopic -> {
            if (optionalTopic.isPresent()) {
                // we only accept superuser because this endpoint is reserved for tc to broker communication
                isSuperUser()
                        .thenCompose(isOwner -> {
                            if (!isOwner) {
                                return failedFutureTxnTcNotAllowed(txnID);
                            }
                            return optionalTopic.get().endTxn(txnID, txnAction, lowWaterMark);
                        })
                        .whenComplete((ignored, throwable) -> {
                            if (throwable != null) {
                                throwable = FutureUtil.unwrapCompletionException(throwable);
                                log.error()
                                        .attr("topic", topic)
                                        .attr("txnID", txnID)
                                        .attr("txnAction", TxnAction.valueOf(txnAction))
                                        .exception(throwable)
                                        .log("handleEndTxnOnPartition fail");
                                ServerError serverError = BrokerServiceException.getClientErrorCode(throwable);
                                if (serverError == ServerError.UnknownError && throwable instanceof TimeoutException) {
                                    serverError = ServerError.ServiceNotReady;
                                }
                                writeAndFlush(Commands.newEndTxnOnPartitionResponse(
                                        requestId, serverError,
                                        throwable.getMessage(),
                                        txnID.getLeastSigBits(), txnID.getMostSigBits()));
                                return;
                            }
                            writeAndFlush(Commands.newEndTxnOnPartitionResponse(requestId,
                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                        });
            } else {
                getBrokerService().getManagedLedgerFactoryForTopic(topicName)
                        .thenCompose(managedLedgerFactory -> {
                            return managedLedgerFactory.asyncExists(topicName.getPersistenceNamingEncoding())
                                    .thenAccept((b) -> {
                                        if (b) {
                                            log.error()
                                                    .attr("topic", topic)
                                                    .attr("txnID", txnID)
                                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                                    .log("handleEndTxnOnPartition fail ! The topic does not exist in "
                                                            + "broker");
                                            writeAndFlush(Commands.newEndTxnOnPartitionResponse(requestId,
                                                    ServerError.ServiceNotReady,
                                                    "The topic " + topic + " does not exist in broker.",
                                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                                        } else {
                                            log.warn()
                                                    .attr("topic", topic)
                                                    .attr("txnID", txnID)
                                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                                    .log("handleEndTxnOnPartition: topic not created");
                                            writeAndFlush(Commands.newEndTxnOnPartitionResponse(requestId,
                                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                                        }
                                    });
                        }).exceptionally(e -> {
                            log.error()
                                    .attr("topic", topic)
                                    .attr("txnID", txnID)
                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                    .log("handleEndTxnOnPartition fail");
                            writeAndFlush(Commands.newEndTxnOnPartitionResponse(
                                    requestId, ServerError.ServiceNotReady,
                                    e.getMessage(), txnID.getLeastSigBits(), txnID.getMostSigBits()));
                            return null;

                        });
            }
        }, ctx.executor()).exceptionally(e -> {
            log.error()
                    .attr("topic", topic)
                    .attr("txnID", txnID)
                    .attr("txnAction", TxnAction.valueOf(txnAction))
                    .log("handleEndTxnOnPartition fail");
            writeAndFlush(Commands.newEndTxnOnPartitionResponse(
                    requestId, ServerError.ServiceNotReady,
                    e.getMessage(), txnID.getLeastSigBits(), txnID.getMostSigBits()));
            return null;
        });
    }

    @Override
    protected void handleEndTxnOnSubscription(CommandEndTxnOnSubscription command) {
        checkArgument(state == State.Connected);
        final long requestId = command.getRequestId();
        final long txnidMostBits = command.getTxnidMostBits();
        final long txnidLeastBits = command.getTxnidLeastBits();
        final String topic = command.getSubscription().getTopic();
        final String subName = command.getSubscription().getSubscription();
        final int txnAction = command.getTxnAction().getValue();
        final TxnID txnID = new TxnID(txnidMostBits, txnidLeastBits);
        final long lowWaterMark = command.getTxnidLeastBitsOfLowWatermark();

        log.debug()
                .attr("topic", topic)
                .attr("subscription", subName)
                .attr("txnID", new TxnID(txnidMostBits, txnidLeastBits))
                .attr("txnAction", txnAction)
                .log("handleEndTxnOnSubscription");

        TopicName topicName = TopicName.get(topic);
        CompletableFuture<Optional<Topic>> topicFuture = service.getTopicIfExists(topicName.toString());
        topicFuture.thenAcceptAsync(optionalTopic -> {
            if (optionalTopic.isPresent()) {
                Subscription subscription = optionalTopic.get().getSubscription(subName);
                if (subscription == null) {
                    log.warn()
                            .attr("topic", optionalTopic.get().getName())
                            .attr("subscription", subName)
                            .attr("txnID", txnID)
                            .attr("txnAction", TxnAction.valueOf(txnAction))
                            .log("handleEndTxnOnSubscription fail! topic subscription does not exist");
                    writeAndFlush(
                            Commands.newEndTxnOnSubscriptionResponse(requestId, txnidLeastBits, txnidMostBits));
                    return;
                }
                // we only accept super user because this endpoint is reserved for tc to broker communication
                isSuperUser()
                        .thenCompose(isOwner -> {
                            if (!isOwner) {
                                return failedFutureTxnTcNotAllowed(txnID);
                            }
                            return subscription.endTxn(txnidMostBits, txnidLeastBits, txnAction, lowWaterMark);
                        }).whenComplete((ignored, e) -> {
                            if (e != null) {
                                e = FutureUtil.unwrapCompletionException(e);
                                log.error()
                                        .attr("topic", topic)
                                        .attr("subscription", subName)
                                        .attr("txnID", txnID)
                                        .attr("txnAction", TxnAction.valueOf(txnAction))
                                        .log("handleEndTxnOnSubscription failed");
                                writeAndFlush(Commands.newEndTxnOnSubscriptionResponse(
                                        requestId, txnidLeastBits, txnidMostBits,
                                        BrokerServiceException.getClientErrorCode(e),
                                        "Handle end txn on subscription failed: " + e.getMessage()));
                                return;
                            }
                            writeAndFlush(
                                    Commands.newEndTxnOnSubscriptionResponse(requestId, txnidLeastBits, txnidMostBits));
                        });
            } else {
                getBrokerService().getManagedLedgerFactoryForTopic(topicName)
                        .thenCompose(managedLedgerFactory -> {
                            return managedLedgerFactory.asyncExists(topicName.getPersistenceNamingEncoding())
                                    .thenAccept((b) -> {
                                        if (b) {
                                            log.error()
                                                    .attr("topic", topic)
                                                    .attr("subscription", subName)
                                                    .attr("txnID", txnID)
                                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                                    .log("handleEndTxnOnSubscription failed: "
                                                            + "the topic does not exist in broker");
                                            writeAndFlush(Commands.newEndTxnOnSubscriptionResponse(
                                                    requestId, txnID.getLeastSigBits(), txnID.getMostSigBits(),
                                                    ServerError.ServiceNotReady,
                                                    "The topic " + topic + " does not exist in broker."));
                                        } else {
                                            log.warn()
                                                    .attr("topic", topic)
                                                    .attr("subscription", subName)
                                                    .attr("txnID", txnID)
                                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                                    .log("handleEndTxnOnSubscription failed: "
                                                            + "the topic has not been created");
                                            writeAndFlush(Commands.newEndTxnOnSubscriptionResponse(requestId,
                                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                                        }
                                    });
                        }).exceptionally(e -> {
                            log.error()
                                    .attr("topic", topic)
                                    .attr("subscription", subName)
                                    .attr("txnID", txnID)
                                    .attr("txnAction", TxnAction.valueOf(txnAction))
                                    .log("handleEndTxnOnSubscription failed");
                            writeAndFlush(Commands.newEndTxnOnSubscriptionResponse(
                                    requestId, txnID.getLeastSigBits(), txnID.getMostSigBits(),
                                    ServerError.ServiceNotReady, e.getMessage()));
                            return null;
                        });
            }
        }, ctx.executor()).exceptionally(e -> {
            log.error()
                    .attr("topic", topic)
                    .attr("subscription", subName)
                    .attr("txnID", txnID)
                    .attr("txnAction", TxnAction.valueOf(txnAction))
                    .log("handleEndTxnOnSubscription failed");
            writeAndFlush(Commands.newEndTxnOnSubscriptionResponse(
                    requestId, txnidLeastBits, txnidMostBits,
                    ServerError.ServiceNotReady,
                    "Handle end txn on subscription failed: " + e.getMessage()));
            return null;
        });
    }

    private CompletableFuture<SchemaRegistrationResult> tryAddSchema(Topic topic, SchemaData schema,
                                                                      boolean isReplicatorProducer,
                                                                      boolean isAutoProduceBytes) {
        if (schema != null) {
            return topic.addSchema(schema, isReplicatorProducer)
                    .thenApply(schemaVersion -> new SchemaRegistrationResult(schemaVersion, true));
        } else {
            return topic.hasSchema().thenCompose((hasSchema) -> {
                log.debug()
                        .attr("topic", topic.getName())
                        .attr("hasSchema", hasSchema)
                        .log("configured with schema");
                CompletableFuture<SchemaRegistrationResult> result = new CompletableFuture<>();
                if (hasSchema && !isAutoProduceBytes
                        && (schemaValidationEnforced || topic.getSchemaValidationEnforced())) {
                    result.completeExceptionally(new IncompatibleSchemaException(
                            "Producers cannot connect or send message without a schema to topics with a schema"
                         + "when SchemaValidationEnforced is enabled"));
                } else {
                    result.complete(new SchemaRegistrationResult(SchemaVersion.Empty, hasSchema));
                }
                return result;
            });
        }
    }

    private record SchemaRegistrationResult(SchemaVersion schemaVersion, boolean topicHasSchema) {}

    @Override
    protected void handleAddSubscriptionToTxn(CommandAddSubscriptionToTxn command) {
        checkArgument(state == State.Connected);
        final TxnID txnID = new TxnID(command.getTxnidMostBits(), command.getTxnidLeastBits());
        final long requestId = command.getRequestId();
        final List<org.apache.pulsar.common.api.proto.Subscription> subscriptionsList = new ArrayList<>();
        for (org.apache.pulsar.common.api.proto.Subscription sub : command.getSubscriptionsList()) {
            subscriptionsList.add(new org.apache.pulsar.common.api.proto.Subscription().copyFrom(sub));
        }
        log.debug()
                .attr("requestId", requestId)
                .attr("txnID", txnID)
                .log("Receive add published partition to txn request from with txnId");

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(command.getTxnidMostBits());

        if (!checkTransactionEnableAndSendError(requestId)) {
            return;
        }

        if (command.isScalable()) {
            if (!isScalableTcAvailable()) {
                writeAndFlush(Commands.newAddSubscriptionToTxnResponse(requestId, txnID.getLeastSigBits(),
                        txnID.getMostSigBits(), ServerError.NotAllowedError,
                        "Scalable-topics transaction coordinator is not enabled on this broker"));
                return;
            }
            // v5: TC doesn't need pre-registration — participants advertise themselves by writing
            // /txn/op records when they actually apply ops. Still verify ownership before acking,
            // matching the legacy authorization surface.
            verifyTxnOwnership(txnID, true)
                    .thenCompose(isOwner -> isOwner ? CompletableFuture.<Void>completedFuture(null)
                            : failedFutureTxnNotOwned(txnID))
                    .whenComplete((v, ex) -> {
                        if (ex == null) {
                            writeAndFlush(Commands.newAddSubscriptionToTxnResponse(requestId,
                                    txnID.getLeastSigBits(), txnID.getMostSigBits()));
                        } else {
                            Throwable cause = handleTxnException(ex,
                                    BaseCommand.Type.ADD_SUBSCRIPTION_TO_TXN.name(), requestId);
                            writeAndFlush(Commands.newAddSubscriptionToTxnResponse(requestId,
                                    txnID.getLeastSigBits(), txnID.getMostSigBits(),
                                    BrokerServiceException.getClientErrorCode(cause), cause.getMessage()));
                        }
                    });
            return;
        }

        TransactionMetadataStoreService transactionMetadataStoreService =
                service.pulsar().getTransactionMetadataStoreService();

        verifyTxnOwnership(txnID, false)
                .thenCompose(isOwner -> {
                    if (!isOwner) {
                        return failedFutureTxnNotOwned(txnID);
                    }
                    return checkTxnSubscriptionsAuthorized(subscriptionsList);
                })
                .thenCompose(__ -> transactionMetadataStoreService.addAckedPartitionToTxn(txnID,
                        MLTransactionMetadataStore.subscriptionToTxnSubscription(subscriptionsList)))
                .whenComplete((v, ex) -> {
                    if (ex == null) {
                        log.debug()
                                .attr("requestId", requestId)
                                .log("Send response success for add published partition to txn request");
                        writeAndFlush(Commands.newAddSubscriptionToTxnResponse(requestId,
                                txnID.getLeastSigBits(), txnID.getMostSigBits()));
                    } else {
                        ex = handleTxnException(ex, BaseCommand.Type.ADD_SUBSCRIPTION_TO_TXN.name(), requestId);
                        writeAndFlush(
                                Commands.newAddSubscriptionToTxnResponse(requestId, txnID.getLeastSigBits(),
                                txnID.getMostSigBits(), BrokerServiceException.getClientErrorCode(ex),
                                ex.getMessage()));
                        transactionMetadataStoreService.handleOpFail(ex, tcId);
                    }
                });
    }

    @Override
    protected void handleCommandWatchTopicList(CommandWatchTopicList commandWatchTopicListParam) {
        checkArgument(state == State.Connected);

        // make a copy since command is handled asynchronously
        CommandWatchTopicList commandWatchTopicList = new CommandWatchTopicList().copyFrom(commandWatchTopicListParam);

        final long requestId = commandWatchTopicList.getRequestId();
        final long watcherId = commandWatchTopicList.getWatcherId();
        final NamespaceName namespaceName = NamespaceName.get(commandWatchTopicList.getNamespace());

        final Semaphore lookupSemaphore = service.getLookupRequestSemaphore();
        if (lookupSemaphore.tryAcquire()) {
            TopicListService.WatchTopicListRequest request = topicListService.beginWatchTopicListRequest(watcherId);
            CompletableFuture<Boolean> authorizationFuture = FutureUtil.supplySafely(
                    () -> isNamespaceOperationAllowed(namespaceName, NamespaceOperation.GET_TOPICS));
            authorizationFuture.thenApply(isAuthorized -> {
                if (isAuthorized) {
                    String topicsPatternString = commandWatchTopicList.hasTopicsPattern()
                            ? commandWatchTopicList.getTopicsPattern() : TopicList.ALL_TOPICS_PATTERN;
                    String topicsHash = commandWatchTopicList.hasTopicsHash()
                            ? commandWatchTopicList.getTopicsHash() : null;
                    topicListService.handleWatchTopicList(namespaceName, watcherId, requestId, topicsPatternString,
                            conf.getTopicsPatternRegexImplementation(), topicsHash, lookupSemaphore, request);
                } else {
                    final String msg = "Proxy Client is not authorized to watchTopicList";
                    log.warn()
                            .attr("principal", getPrincipal())
                            .attr("namespace", namespaceName)
                            .log(msg);
                    topicListService.failWatchTopicListRequest(request, new IllegalStateException(msg));
                    commandSender.sendErrorResponse(requestId, ServerError.AuthorizationError, msg);
                    lookupSemaphore.release();
                }
                return null;
            }).exceptionally(ex -> {
                logNamespaceNameAuthException(remoteAddress, "watchTopicList", getPrincipal(),
                        Optional.of(namespaceName), ex);
                final String msg = "Exception occurred while trying to handle command WatchTopicList";
                topicListService.failWatchTopicListRequest(request, ex);
                commandSender.sendErrorResponse(requestId, ServerError.AuthorizationError, msg);
                lookupSemaphore.release();
                return null;
            });
        } else {
            log.debug()
                    .attr("namespace", namespaceName)
                    .log("Failed WatchTopicList due to too many lookup-requests");
            commandSender.sendErrorResponse(requestId, ServerError.TooManyRequests,
                    "Failed due to too many pending lookup requests");
        }
    }

    @Override
    protected void handleCommandWatchTopicListClose(CommandWatchTopicListClose commandWatchTopicListClose) {
        checkArgument(state == State.Connected);
        topicListService.handleWatchTopicListClose(commandWatchTopicListClose);
    }

    @Override
    protected boolean isHandshakeCompleted() {
        return state == State.Connected;
    }

    public ChannelHandlerContext ctx() {
        return ctx;
    }

    @Override
    protected void interceptCommand(BaseCommand command) throws InterceptException {
        if (brokerInterceptor != null) {
            try {
                brokerInterceptor.onPulsarCommand(command, this);
            } catch (InterceptException e) {
                if (command.getType() == BaseCommand.Type.PRODUCER) {
                    ServerError error = ServerError.valueOf(e.getErrorCode());
                    service.getPulsarStats().recordProducerCreateFailure(
                            error == null ? ServerError.UnknownError : error);
                } else if (command.getType() == BaseCommand.Type.PARTITIONED_METADATA) {
                    // The request was rejected before it was processed, so it has no duration to record.
                    ServerError error = ServerError.valueOf(e.getErrorCode());
                    service.getPulsarStats().recordPartitionedMetadataRequestRejection(
                            error == null ? ServerError.UnknownError : error);
                }
                throw e;
            }
        }
    }

    @Override
    public void closeProducer(Producer producer) {
        CompletableFuture<Producer> producerFuture = producers.get(producer.getProducerId());
        if (producerFuture != null && !producerFuture.isDone()) {
            // The create request has no answer yet. A client that receives the close command first ignores that
            // answer, and reconnects without the topic epoch of the answer.
            producerFuture.whenCompleteAsync((created, ex) -> {
                if (created == producer) {
                    closeProducer(producer);
                }
            }, ctx.executor());
            return;
        }
        // removes producer-connection from map and send close command to producer
        safelyRemoveProducer(producer);
        closeProducer(producer.getProducerId(), producer.getEpoch(), Optional.empty());
    }

    @Override
    public void closeProducer(Producer producer, Optional<BrokerLookupData> assignedBrokerLookupData) {
        // removes producer-connection from map and send close command to producer
        safelyRemoveProducer(producer);
        closeProducer(producer.getProducerId(), producer.getEpoch(), assignedBrokerLookupData);
    }

    private LookupData getLookupData(BrokerLookupData lookupData) {
        LookupOptions.LookupOptionsBuilder builder = LookupOptions.builder();
        if (StringUtils.isNotBlank((listenerName))) {
            builder.advertisedListenerName(listenerName);
        }
        try {
            return lookupData.toLookupResult(builder.build()).getLookupData();
        } catch (PulsarServerException e) {
            log.error().exception(e).log("Failed to get lookup data");
            throw new RuntimeException(e);
        }
    }

    private void closeProducer(long producerId, long epoch, Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (getRemoteEndpointProtocolVersion() >= v5.getValue()) {
            assignedBrokerLookupData.ifPresentOrElse(lookup -> {
                        LookupData lookupData = getLookupData(lookup);
                        writeAndFlush(Commands.newCloseProducer(producerId, -1L,
                                lookupData.getBrokerUrl(),
                                lookupData.getBrokerUrlTls()));
                    },
                    () -> writeAndFlush(Commands.newCloseProducer(producerId, -1L)));

            // The client does not necessarily know that the producer is closed, but the connection is still
            // active, and there could be messages in flight already. We want to ignore these messages for a time
            // because they are expected. Once the interval has passed, the client should have received the
            // CloseProducer command and should not send any additional messages until it sends a create Producer
            // command.
            recentlyClosedProducers.put(producerId, epoch);
            ctx.executor().schedule(() -> {
                recentlyClosedProducers.remove(producerId, epoch);
            }, service.getKeepAliveIntervalSeconds(), TimeUnit.SECONDS);
        } else {
            close();
        }

    }

    @Override
    public void closeConsumer(Consumer consumer, Optional<BrokerLookupData> assignedBrokerLookupData) {
        // removes consumer-connection from map and send close command to consumer
        safelyRemoveConsumer(consumer);
        closeConsumer(consumer.consumerId(), assignedBrokerLookupData);
    }

    private void closeConsumer(long consumerId, Optional<BrokerLookupData> assignedBrokerLookupData) {
        if (getRemoteEndpointProtocolVersion() >= v5.getValue()) {
            assignedBrokerLookupData.ifPresentOrElse(lookup -> {
                        LookupData lookupData = getLookupData(lookup);
                        writeCloseConsumerAndCloseConnectionOnFailure(Commands.newCloseConsumer(consumerId, -1L,
                                lookupData.getBrokerUrl(),
                                lookupData.getBrokerUrlTls()), consumerId);
                    },
                    () -> writeCloseConsumerAndCloseConnectionOnFailure(
                            Commands.newCloseConsumer(consumerId, -1L, null, null), consumerId));
        } else {
            close();
        }
    }

    private void writeCloseConsumerAndCloseConnectionOnFailure(ByteBuf cmd, long consumerId) {
        ctx.writeAndFlush(cmd).addListener(future -> {
            if (!future.isSuccess()) {
                log.warn()
                        .attr("consumerId", consumerId)
                        .exception(future.cause())
                        .log("Forcing connection to close since cannot send close consumer command");
                close();
            }
        });
    }

    /**
     * It closes the connection with client which triggers {@code channelInactive()} which clears all producers and
     * consumers from connection-map.
     */
    protected void close() {
        if (ctx != null) {
            ctx.close();
        }
    }

    @Override
    public SocketAddress clientAddress() {
        return remoteAddress;
    }

    @Override
    public void removedConsumer(Consumer consumer) {
        safelyRemoveConsumer(consumer);
    }

    /**
     * Fires {@code consumerCreated} on the connection event loop, at most once per {@link Consumer}; skipped if the
     * consumer already closed. A close that arrives meanwhile is delivered once the callback returns.
     */
    private void scheduleConsumerCreatedInterceptor(Consumer consumer, Map<String, String> metadata) {
        if (brokerInterceptor == null || !consumer.startBrokerInterceptorCreate()) {
            return;
        }
        runOnEventLoop(() -> runConsumerCreatedInterceptor(consumer, metadata));
    }

    /**
     * Runs the task inline when already on the connection event loop, so a created callback is not ordered after
     * work queued behind it (dispatch, acks); otherwise queues it there.
     */
    private void runOnEventLoop(Runnable task) {
        // Same event loop that execute() queues on
        if (ctx().channel().eventLoop().inEventLoop()) {
            task.run();
        } else {
            executeOrRunInline(task);
        }
    }

    private void runConsumerCreatedInterceptor(Consumer consumer, Map<String, String> metadata) {
        try {
            brokerInterceptor.consumerCreated(this, consumer, metadata);
            // BrokerInterceptors marks each successful index itself; a lone interceptor uses index 0
            if (!(brokerInterceptor instanceof BrokerInterceptors)) {
                consumer.markBrokerInterceptorCreatedNotified(0);
            }
        } catch (Throwable t) {
            log.error().exception(t).log("Exception occur when intercept consumer created.");
        } finally {
            if (consumer.finishBrokerInterceptorCreate()) {
                notifyConsumerClosed(consumer);
            }
        }
    }

    /**
     * Fires {@code producerCreated} on the connection event loop when the producer is ready to publish (including
     * WaitForExclusive after promotion), at most once per {@link Producer}; skipped if the producer already closed.
     * A close that arrives meanwhile is delivered once the callback returns.
     */
    private void scheduleProducerCreatedInterceptor(Producer producer, Map<String, String> metadata) {
        if (brokerInterceptor == null || !producer.startBrokerInterceptorCreate()) {
            return;
        }
        runOnEventLoop(() -> runProducerCreatedInterceptor(producer, metadata));
    }

    private void runProducerCreatedInterceptor(Producer producer, Map<String, String> metadata) {
        try {
            brokerInterceptor.producerCreated(this, producer, metadata);
            // BrokerInterceptors marks each successful index itself; a lone interceptor uses index 0
            if (!(brokerInterceptor instanceof BrokerInterceptors)) {
                producer.markBrokerInterceptorCreatedNotified(0);
            }
        } catch (Throwable t) {
            log.error().exception(t).log("Exception occur when intercept producer created.");
        } finally {
            if (producer.finishBrokerInterceptorCreate()) {
                notifyProducerClosed(producer);
            }
        }
    }

    @Override
    public void scheduleNotifyConsumerClosed(Consumer consumer) {
        // Skip the task entirely without interceptors: closes are frequent (e.g. mass disconnects on unload)
        if (brokerInterceptor != null) {
            TransportCnx.super.scheduleNotifyConsumerClosed(consumer);
        }
    }

    @Override
    public void scheduleNotifyProducerClosed(Producer producer) {
        if (brokerInterceptor != null) {
            TransportCnx.super.scheduleNotifyProducerClosed(producer);
        }
    }

    /**
     * Delivers {@code consumerClosed} on the connection event loop, once, and only if {@code consumerCreated}
     * succeeded for at least one interceptor. {@link BrokerInterceptors} pairs close per successful index.
     */
    @Override
    public void notifyConsumerClosed(Consumer consumer) {
        if (brokerInterceptor == null || !consumer.claimBrokerInterceptorClose()) {
            return;
        }
        try {
            brokerInterceptor.consumerClosed(this, consumer, consumer.getMetadata());
        } catch (Throwable t) {
            log.error().exception(t).log("Exception occur when intercept consumer closed.");
        }
    }

    @Override
    public void removedProducer(Producer producer) {
        safelyRemoveProducer(producer);
    }

    /**
     * Delivers {@code producerClosed} on the connection event loop, once, and only if {@code producerCreated}
     * succeeded for at least one interceptor. {@link BrokerInterceptors} pairs close per successful index.
     */
    @Override
    public void notifyProducerClosed(Producer producer) {
        if (brokerInterceptor == null || !producer.claimBrokerInterceptorClose()) {
            return;
        }
        try {
            brokerInterceptor.producerClosed(this, producer, producer.getMetadata());
        } catch (Throwable t) {
            log.error().exception(t).log("Exception occur when intercept producer closed.");
        }
    }

    private void safelyRemoveProducer(Producer producer) {
        long producerId = producer.getProducerId();
        log.debug()
                .attr("producerId", producerId)
                .attr("producer", producer)
                .log("Removed producer");
        CompletableFuture<Producer> future = producers.get(producerId);
        if (future != null) {
            future.whenCompleteAsync((producer2, exception) -> {
                    if (exception != null || producer2 == producer) {
                        producers.remove(producerId, future);
                    }
                }, ctx.executor());
        }
    }

    private void safelyRemoveConsumer(Consumer consumer) {
        long consumerId = consumer.consumerId();
        log.debug()
                .attr("consumerId", consumerId)
                .attr("consumer", consumer)
                .log("Removed consumer");
        CompletableFuture<Consumer> future = consumers.get(consumerId);
        if (future != null) {
            future.whenCompleteAsync((consumer2, exception) -> {
                    if (exception != null || consumer2 == consumer) {
                        consumers.remove(consumerId, future);
                    }
                }, ctx.executor());
        }
    }

    @Override
    public boolean isActive() {
        return isActive;
    }

    @Override
    public boolean isWritable() {
        return ctx.channel().isWritable();
    }

    // handle throttling based on pending send requests in the same connection
    // or the pending publish bytes
    private void increasePendingSendRequestsAndPublishBytes(int msgSize) {
        if (++pendingSendRequest == maxPendingSendRequests) {
            throttleTracker.markThrottled(ThrottleType.ConnectionMaxPendingPublishRequestsExceeded);
        }
        PendingBytesPerThreadTracker.getInstance().incrementPublishBytes(msgSize, maxPendingBytesPerThread());
    }

    // maxMessagePublishBufferSizeInMB is a dynamic config, so the limit is read when it is used instead of being
    // cached when the connection is created. A portion of the max-pending bytes is assigned to each IO thread.
    private long maxPendingBytesPerThread() {
        return conf.getMaxMessagePublishBufferSizeInMB() * 1024L * 1024L / conf.getNumIOThreads();
    }

    private long resumeThresholdPendingBytesPerThread() {
        long maxPendingBytesPerThread = maxPendingBytesPerThread();
        // A limit that was disabled (<= 0) while the IO thread was throttled must resume the connections.
        return maxPendingBytesPerThread > 0 ? maxPendingBytesPerThread / 2 : Long.MAX_VALUE;
    }


    /**
     * Increase the throttling metric for the topic when a producer is throttled.
     */
    void increasePublishLimitedTimesForTopics() {
        producers.forEach((key, producerFuture) -> {
            if (producerFuture != null && producerFuture.isDone()) {
                Producer p = producerFuture.getNow(null);
                if (p != null && p.getTopic() != null) {
                    p.getTopic().increasePublishLimitedTimes();
                }
            }
        });
    }

    @Override
    public void completedSendOperation(boolean isNonPersistentTopic, int msgSize) {
        PendingBytesPerThreadTracker.getInstance()
                .decrementPublishBytes(msgSize, resumeThresholdPendingBytesPerThread());

        if (--pendingSendRequest == resumeReadsThreshold) {
            throttleTracker.unmarkThrottled(ThrottleType.ConnectionMaxPendingPublishRequestsExceeded);
        }

        if (isNonPersistentTopic) {
            nonPersistentPendingMessages--;
        }
    }

    private <T> ServerError getErrorCode(CompletableFuture<T> future) {
        return getErrorCodeWithErrorLog(future, false, null);
    }

    private <T> ServerError getErrorCodeWithErrorLog(CompletableFuture<T> future, boolean logIfError,
                                                     String errorMessageIfLog) {
        ServerError error = ServerError.UnknownError;
        try {
            future.getNow(null);
        } catch (Exception e) {
            if (e.getCause() instanceof BrokerServiceException) {
                error = BrokerServiceException.getClientErrorCode(e.getCause());
            }
            if (logIfError){
                String finalErrorMessage = StringUtils.isNotBlank(errorMessageIfLog)
                        ? errorMessageIfLog : "Unknown Error";
                log.error().exception(e).log(finalErrorMessage);
            }
        }
        return error;
    }

    private void disableTcpNoDelayIfNeeded(String topic, String producerName) {
        if (producerName != null && producerName.startsWith(replicatorPrefix)) {
            // Re-enable nagle algorithm on connections used for replication purposes
            try {
                if (ctx.channel().config().getOption(ChannelOption.TCP_NODELAY)) {
                    ctx.channel().config().setOption(ChannelOption.TCP_NODELAY, false);
                }
            } catch (Throwable t) {
                log.warn()
                        .attr("topic", topic)
                        .attr("producerName", producerName)
                        .log("Failed to remove TCP no-delay property on client cnx");
            }
        }
    }

    private TopicName validateTopicName(String topic, long requestId, Object requestCommand) {
        try {
            TopicName topicName = TopicName.get(topic);
            if (!scalableTopicsEnabled && (topicName.isScalable() || topicName.isSegment())) {
                throw new IllegalArgumentException("Scalable topics are disabled on this broker");
            }
            return topicName;
        } catch (Throwable t) {
            log.debug()
                    .attr("topic", topic)
                    .exception(t)
                    .log("Failed to parse topic name ''");

            if (requestCommand instanceof CommandLookupTopic) {
                writeAndFlush(Commands.newLookupErrorResponse(ServerError.InvalidTopicName,
                        "Invalid topic name: " + t.getMessage(), requestId));
            } else if (requestCommand instanceof CommandPartitionedTopicMetadata) {
                writeAndFlush(Commands.newPartitionMetadataResponse(ServerError.InvalidTopicName,
                        "Invalid topic name: " + t.getMessage(), requestId));
            } else {
                writeAndFlush(Commands.newError(requestId, ServerError.InvalidTopicName,
                        "Invalid topic name: " + t.getMessage()));
            }

            return null;
        }
    }

    public ByteBufPair newMessageAndIntercept(long consumerId, long ledgerId, long entryId, int partition,
            int redeliveryCount, ByteBuf metadataAndPayload, long[] ackSet, String topic, long epoch) {
        BaseCommand command = Commands.newMessageCommand(consumerId, ledgerId, entryId, partition, redeliveryCount,
                ackSet, epoch);
        ByteBufPair res = Commands.serializeCommandMessageWithSize(command, metadataAndPayload);
        try {
            interceptMessage(command, consumerId, ledgerId, entryId, metadataAndPayload);
        } catch (Throwable t) {
            // The caller still owns the payload until this method returns.
            res.getFirst().release();
            throw t;
        }
        return res;
    }

    /**
     * As {@link #newMessageAndIntercept}, but writes the message command and a copy of the metadata and payload into
     * {@code out}, which leaves the reference count of {@code metadataAndPayload} unchanged.
     */
    public void writeMessageAndIntercept(ByteBuf out, long consumerId, long ledgerId, long entryId, int partition,
            int redeliveryCount, ByteBuf metadataAndPayload, long[] ackSet, long epoch) {
        BaseCommand command = Commands.newMessageCommand(consumerId, ledgerId, entryId, partition, redeliveryCount,
                ackSet, epoch);
        int payloadSize = metadataAndPayload.readableBytes();
        // serialize the command before the interceptors, as newMessageAndIntercept does: the command is a thread-local
        // one, which an interceptor can reuse, for example by sending a message with a producer
        Commands.serializeCommandMessageHeaderWithSize(command, payloadSize, out);
        // copy the metadata and payload after them, so that the copy has what an interceptor changed in them, as the
        // buffer written by reference has
        interceptMessage(command, consumerId, ledgerId, entryId, metadataAndPayload);
        Commands.copyMetadataAndPayload(metadataAndPayload, payloadSize, out);
    }

    private void interceptMessage(BaseCommand command, long consumerId, long ledgerId, long entryId,
                                  ByteBuf metadataAndPayload) {
        if (brokerInterceptor != null) {
            try {
                brokerInterceptor.onPulsarCommand(command, this);
                CompletableFuture<Consumer> consumerFuture = consumers.get(consumerId);
                if (consumerFuture != null && consumerFuture.isDone() && !consumerFuture.isCompletedExceptionally()) {
                    Consumer consumer = consumerFuture.getNow(null);
                    brokerInterceptor.messageDispatched(this, consumer, ledgerId, entryId, metadataAndPayload);
                }
            } catch (Exception e) {
                log.error().exception(e).log("Exception occur when intercept messages.");
            }
        }
    }
    /**
     * Helper method for testability.
     *
     * @return the connection state
     */
    public State getState() {
        return state;
    }

    public SocketAddress getRemoteAddress() {
        return remoteAddress;
    }

    /**
     * Demo: [id: 0x2561bcd1, L:/10.0.136.103:6650 ! R:/240.240.0.5:58038] [SR:/240.240.0.5:58038].
     * L: local Address.
     * R: remote address.
     * SR: source remote address. It is the source address when enabled "haProxyProtocolEnabled".
     */
    @Override
    public String toString() {
        ChannelHandlerContext ctx = ctx();
        // ctx.channel(): 96.
        // clientSourceAddress: 5 + 46(ipv6).
        // state: 19.
        // Len = 166.
        StringBuilder buf = new StringBuilder(166);
        Channel channel = ctx == null ? null : ctx.channel();
        if (ctx == null) {
            buf.append("[ctx: null]");
        } else if (channel == null) {
            buf.append("[channel: null]");
        } else {
            buf.append(channel.toString());
        }
        String clientSourceAddr = clientSourceAddress();
        buf.append(" [SR:").append(clientSourceAddr == null ? "-" : clientSourceAddr)
                .append(", state:").append(state).append("]");
        return buf.toString();
    }

    @Override
    public BrokerService getBrokerService() {
        return service;
    }

    public String getRole() {
        return authRole;
    }

    @Override
    public Promise<Void> newPromise() {
        return ctx.newPromise();
    }

    @Override
    public HAProxyMessage getHAProxyMessage() {
        return proxyMessage;
    }

    @Override
    public boolean hasHAProxyMessage() {
        return proxyMessage != null;
    }

    boolean hasConsumer(long consumerId) {
        return consumers.containsKey(consumerId);
    }

    @Override
    public boolean isBatchMessageCompatibleVersion() {
        return getRemoteEndpointProtocolVersion() >= ProtocolVersion.v4.getValue();
    }

    boolean supportsAuthenticationRefresh() {
        return features != null && features.isSupportsAuthRefresh();
    }


    boolean supportBrokerMetadata() {
        return features != null && features.isSupportsBrokerEntryMetadata();
    }

    boolean supportsPartialProducer() {
        return features != null && features.isSupportsPartialProducer();
    }

    @Override
    public String getClientVersion() {
        return clientVersion;
    }

    @Override
    public String getProxyVersion() {
        return proxyVersion;
    }

    @Override
    public boolean isPreciseDispatcherFlowControl() {
        return conf.isPreciseDispatcherFlowControl();
    }

    public AuthenticationState getAuthState() {
        return authState;
    }

    @Override
    public AuthenticationDataSource getAuthenticationData() {
        return originalAuthData != null ? originalAuthData : authenticationData;
    }

    public String getPrincipal() {
        return originalPrincipal != null ? originalPrincipal : authRole;
    }

    public AuthenticationProvider getAuthenticationProvider() {
        return authenticationProvider;
    }

    @Override
    public String getAuthRole() {
        return authRole;
    }

    public String getAuthMethod() {
        return authMethod;
    }

    public ConcurrentLongHashMap<CompletableFuture<Consumer>> getConsumers() {
        return consumers;
    }

    public ConcurrentLongHashMap<CompletableFuture<Producer>> getProducers() {
        return producers;
    }

    @Override
    public PulsarCommandSender getCommandSender() {
        return commandSender;
    }

    @Override
    public void execute(Runnable runnable) {
        ctx().channel().eventLoop().execute(runnable);
    }

    @Override
    public String clientSourceAddress() {
        AuthenticationDataSource authenticationDataSource = this.getAuthData();
        if (proxyMessage != null) {
            return proxyMessage.sourceAddress();
        } else if (remoteAddress instanceof InetSocketAddress) {
            InetSocketAddress inetAddress = (InetSocketAddress) remoteAddress;
            return inetAddress.getAddress().getHostAddress();
        } else {
            return null;
        }
    }

    @Override
    public String clientSourceAddressAndPort() {
        if (clientSourceAddressAndPort == null) {
            if (hasHAProxyMessage()) {
                clientSourceAddressAndPort =
                        getHAProxyMessage().sourceAddress() + ":" + getHAProxyMessage().sourcePort();
            } else {
                clientSourceAddressAndPort = clientAddress().toString();
            }
        }
        return clientSourceAddressAndPort;
    }

    CompletableFuture<Optional<Boolean>> connectionCheckInProgress;

    @Override
    public CompletableFuture<Optional<Boolean>> checkConnectionLiveness() {
        if (!isActive()) {
            return CompletableFuture.completedFuture(Optional.of(false));
        }
        if (connectionLivenessCheckTimeoutMillis > 0) {
            return NettyFutureUtil.toCompletableFuture(ctx.executor().submit(() -> {
                if (!isActive()) {
                    return CompletableFuture.completedFuture(Optional.of(false));
                }
                if (connectionCheckInProgress != null) {
                    return connectionCheckInProgress;
                } else {
                    final CompletableFuture<Optional<Boolean>> finalConnectionCheckInProgress =
                            new CompletableFuture<>();
                    connectionCheckInProgress = finalConnectionCheckInProgress;
                    ctx.executor().schedule(() -> {
                        if (!isActive()) {
                            finalConnectionCheckInProgress.complete(Optional.of(false));
                            return;
                        }
                        if (finalConnectionCheckInProgress.isDone()) {
                            return;
                        }
                        if (finalConnectionCheckInProgress == connectionCheckInProgress) {
                            /**
                             * {@link #connectionCheckInProgress} will be completed when
                             * {@link #channelInactive(ChannelHandlerContext)} event occurs, so skip set it here.
                             */
                            log.warn("Connection check timed out, closing connection");
                            ctx.close();
                        } else {
                            log.error("Reached unexpected code block, completing connection check");
                            finalConnectionCheckInProgress.complete(Optional.of(true));
                        }
                    }, connectionLivenessCheckTimeoutMillis, TimeUnit.MILLISECONDS);
                    sendPing();
                    return finalConnectionCheckInProgress;
                }
            })).thenCompose(java.util.function.Function.identity());
        } else {
            // check is disabled
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }

    @Override
    protected void messageReceived(BaseCommand cmd) {
        checkPauseReceivingRequestsAfterResumeRateLimit(cmd);
        super.messageReceived(cmd);
        if (connectionCheckInProgress != null && !connectionCheckInProgress.isDone()) {
            connectionCheckInProgress.complete(Optional.of(true));
            connectionCheckInProgress = null;
        }
    }

    private static void logAuthException(SocketAddress remoteAddress, String operation,
                                         String principal, Optional<TopicName> topic, Throwable ex) {
        String topicString = topic.map(t -> ", topic=" + t.toString()).orElse("");
        Throwable actEx = FutureUtil.unwrapCompletionException(ex);
        if (actEx instanceof AuthenticationException) {
            LOG.info()
                    .attr("remoteAddress", remoteAddress)
                    .attr("operation", operation)
                    .attr("principal", principal)
                    .attr("topicString", topicString)
                    .exceptionMessage(actEx)
                    .log("Failed to authenticate");
            return;
        } else if (actEx instanceof WebApplicationException restException){
            // Do not print error log if users tries to access a not found resource.
            if (restException.getResponse().getStatus() == Response.Status.NOT_FOUND.getStatusCode()) {
                LOG.info()
                        .attr("remoteAddress", remoteAddress)
                        .attr("operation", operation)
                        .attr("principal", principal)
                        .attr("topicString", topicString)
                        .exceptionMessage(actEx)
                        .log("Trying to authenticate for a topic which under a namespace not exists");
                return;
            }
        }
        LOG.error()
                .attr("remoteAddress", remoteAddress)
                .attr("operation", operation)
                .attr("principal", principal)
                .attr("topicString", topicString)
                .exception(ex)
                .log("Error trying to authenticate");
    }

    private static void logNamespaceNameAuthException(SocketAddress remoteAddress, String operation,
                                         String principal, Optional<NamespaceName> namespaceName, Throwable ex) {
        String namespaceNameString = namespaceName.map(t -> ", namespace=" + t.toString()).orElse("");
        if (ex instanceof AuthenticationException) {
            LOG.info()
                    .attr("remoteAddress", remoteAddress)
                    .attr("operation", operation)
                    .attr("principal", principal)
                    .attr("namespaceNameString", namespaceNameString)
                    .exceptionMessage(ex)
                    .log("Failed to authenticate");
        } else {
            LOG.error()
                    .attr("remoteAddress", remoteAddress)
                    .attr("operation", operation)
                    .attr("principal", principal)
                    .attr("namespaceNameString", namespaceNameString)
                    .exception(ex)
                    .log("Error trying to authenticate");
        }
    }

    public boolean hasProducers() {
        return !producers.isEmpty();
    }

    @VisibleForTesting
    protected String getOriginalPrincipal() {
        return originalPrincipal;
    }

    @VisibleForTesting
    protected AuthenticationDataSource getAuthData() {
        return authenticationData;
    }

    @VisibleForTesting
    protected AuthenticationDataSource getOriginalAuthData() {
        return originalAuthData;
    }

    @VisibleForTesting
    protected AuthenticationState getOriginalAuthState() {
        return originalAuthState;
    }

    @VisibleForTesting
    protected void setAuthRole(String authRole) {
        this.authRole = authRole;
    }

    @VisibleForTesting
    void setAuthState(AuthenticationState authState) {
        this.authState = authState;
    }
}
