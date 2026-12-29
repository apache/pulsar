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

package org.apache.pulsar.proxy.server;

import static java.util.Objects.requireNonNull;
import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Sets;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.AdaptiveRecvByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.socket.ServerSocketChannel;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.ssl.SslContext;
import io.netty.resolver.dns.DnsAddressResolverGroup;
import io.netty.resolver.dns.DnsNameResolverBuilder;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.Future;
import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.pulsar.broker.ServiceConfigurationUtils;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.limiter.ConnectionController;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsServlet;
import org.apache.pulsar.broker.stats.prometheus.PrometheusRawMetricsProvider;
import org.apache.pulsar.broker.tls.TlsFactorySupport;
import org.apache.pulsar.broker.topiclistlimit.TopicListMemoryLimiter;
import org.apache.pulsar.broker.topiclistlimit.TopicListSizeResultCache;
import org.apache.pulsar.broker.web.plugin.servlet.AdditionalServlets;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.impl.auth.v5.BinaryAuthenticationDriver;
import org.apache.pulsar.client.impl.auth.v5.V5AuthenticationLoader;
import org.apache.pulsar.client.impl.auth.v5.V5BinaryAuthenticationDriver;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.tls.ClientTlsFactorySupport;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterImpl;
import org.apache.pulsar.common.semaphore.AsyncSemaphore;
import org.apache.pulsar.common.tls.impl.TlsContextAcquisition;
import org.apache.pulsar.common.tls.impl.TlsSynthesisSpec;
import org.apache.pulsar.common.util.netty.DnsResolverUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.proxy.extensions.ProxyExtensions;
import org.apache.pulsar.proxy.stats.PulsarProxyOpenTelemetry;
import org.apache.pulsar.proxy.stats.TopicStats;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsFactoryInitContext;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPurpose;

/**
 * Pulsar proxy service.
 */
@CustomLog
public class ProxyService implements Closeable {

    private final ProxyConfiguration proxyConfig;
    private final Authentication proxyClientAuthentication;
    // PIP-478: lazily built from proxyClientAuthentication; see getProxyClientAuthenticationDriver().
    // Volatile because that getter reads it without holding the monitor.
    private volatile BinaryAuthenticationDriver proxyClientAuthenticationDriver;
    @Getter
    private final DnsAddressResolverGroup dnsAddressResolverGroup;
    @Getter
    private final BrokerProxyValidator brokerProxyValidator;
    private String serviceUrl;
    private String serviceUrlTls;
    private final AuthenticationService authenticationService;
    private AuthorizationService authorizationService;
    private MetadataStoreExtended localMetadataStore;
    private MetadataStoreExtended configMetadataStore;
    private PulsarResources pulsarResources;
    @Getter
    private ProxyExtensions proxyExtensions = null;

    private final EventLoopGroup acceptorGroup;
    private final EventLoopGroup workerGroup;
    private final List<EventLoopGroup> extensionsWorkerGroups = new ArrayList<>();

    private Channel listenChannel;
    private Channel listenChannelTls;

    private final DefaultThreadFactory acceptorThreadFactory = new DefaultThreadFactory("pulsar-proxy-acceptor");
    private final DefaultThreadFactory workersThreadFactory = new DefaultThreadFactory("pulsar-proxy-io");

    private BrokerDiscoveryProvider discoveryProvider;

    protected final AtomicReference<Semaphore> lookupRequestSemaphore;

    @Getter
    protected int proxyLogLevel;

    @Getter
    protected boolean proxyZeroCopyModeEnabled;

    private final ScheduledExecutorService statsExecutor;
    private ScheduledExecutorService sslContextRefresher;
    // PIP-478: the TLS front-end channel initializer that may own a PulsarTlsFactory (closed on shutdown),
    // and the shared broker-client (proxy->broker) TLS. DirectProxyHandler reads the volatile SslContext
    // without blocking the event loop; the subscription delivers rotation.
    private ServiceChannelInitializer tlsServiceChannelInitializer;
    private volatile PulsarTlsFactory brokerClientTlsFactory;
    private TlsHandle<SslContext> brokerClientTlsSubscription;
    private volatile SslContext brokerClientSslContext;
    // PIP-478: the shared client TLS factory serving the CLIENT_DEFAULT purpose for the proxy's binary
    // lookup ConnectionPool (ProxyConnection stashes it on each self-built ClientConfigurationData). The
    // proxy->broker lookup transport is a normal Pulsar client, whose PulsarChannelInitializer requests
    // CLIENT_DEFAULT — the BROKER_CLIENT-purpose brokerClientTlsFactory above cannot serve it, so this is a
    // second factory built from the same broker-client tls* material. Closed with the ProxyService.
    private volatile PulsarTlsFactory lookupClientTlsFactory;

    // Nothing in the proxy exports exemplars, so its metrics skip the sampling that 1.x metrics do by default.
    static final Gauge ACTIVE_CONNECTIONS = Gauge.builder()
            .name("pulsar_proxy_active_connections")
            .help("Number of connections currently active in the proxy")
            .withoutExemplars()
            .register();

    static final Counter NEW_CONNECTIONS = Counter.builder()
            .name("pulsar_proxy_new_connections")
            .help("Counter of connections being opened in the proxy")
            .withoutExemplars()
            .register();

    static final Counter REJECTED_CONNECTIONS = Counter.builder()
            .name("pulsar_proxy_rejected_connections")
            .help("Counter for connections rejected due to throttling")
            .withoutExemplars()
            .register();

    static final Counter OPS_COUNTER = Counter.builder()
            .name("pulsar_proxy_binary_ops")
            .help("Counter of proxy operations")
            .withoutExemplars()
            .register();

    static final Counter BYTES_COUNTER = Counter.builder()
            .name("pulsar_proxy_binary_bytes")
            .help("Counter of proxy bytes")
            .withoutExemplars()
            .register();

    @Getter
    private final Set<ProxyConnection> clientCnxs;
    @Getter
    private final Map<String, TopicStats> topicStats;
    @Getter
    private AdditionalServlets proxyAdditionalServlets;

    private PrometheusMetricsServlet metricsServlet;
    private List<PrometheusRawMetricsProvider> pendingMetricsProviders;
    @Getter
    private final PulsarProxyOpenTelemetry openTelemetry;

    @Getter
    private final ConnectionController connectionController;

    @Getter
    private final AsyncDualMemoryLimiterImpl maxTopicListInFlightLimiter;

    @Getter
    private final TopicListSizeResultCache topicListSizeResultCache;

    private boolean gracefulShutdown = true;

    @SuppressWarnings("deprecation")
    public ProxyService(ProxyConfiguration proxyConfig,
                        AuthenticationService authenticationService,
                        Authentication proxyClientAuthentication) throws Exception {
        this(proxyConfig, authenticationService, proxyClientAuthentication, 60, TimeUnit.SECONDS);
    }

    @VisibleForTesting
    ProxyService(ProxyConfiguration proxyConfig,
                 AuthenticationService authenticationService,
                 Authentication proxyClientAuthentication,
                 long statsUpdateInterval,
                 TimeUnit statsUpdateIntervalUnit) throws Exception {
        requireNonNull(proxyConfig);
        this.proxyConfig = proxyConfig;
        this.clientCnxs = Sets.newConcurrentHashSet();
        this.topicStats = new ConcurrentHashMap<>();

        this.lookupRequestSemaphore = new AtomicReference<>(
                new Semaphore(proxyConfig.getMaxConcurrentLookupRequests(), false));

        if (proxyConfig.getProxyLogLevel().isPresent()) {
            proxyLogLevel = proxyConfig.getProxyLogLevel().get();
        } else {
            proxyLogLevel = 0;
        }
        this.acceptorGroup = EventLoopUtil.newEventLoopGroup(proxyConfig.getNumAcceptorThreads(),
                false, acceptorThreadFactory);
        this.workerGroup = EventLoopUtil.newEventLoopGroup(proxyConfig.getNumIOThreads(),
                false, workersThreadFactory);
        this.authenticationService = authenticationService;

        DnsNameResolverBuilder dnsNameResolverBuilder = new DnsNameResolverBuilder()
                .datagramChannelType(EventLoopUtil.getDatagramChannelClass(workerGroup))
                .socketChannelType(EventLoopUtil.getClientSocketChannelClass(workerGroup), true);
        DnsResolverUtil.applyJdkDnsCacheSettings(dnsNameResolverBuilder);

        dnsAddressResolverGroup = new DnsAddressResolverGroup(dnsNameResolverBuilder);

        brokerProxyValidator = new BrokerProxyValidator(dnsAddressResolverGroup.getResolver(workerGroup.next()),
                proxyConfig.getBrokerProxyAllowedHostNames(),
                proxyConfig.getBrokerProxyAllowedIPAddresses(),
                proxyConfig.getBrokerProxyAllowedTargetPorts());

        // Initialize the message protocol handlers
        proxyExtensions = ProxyExtensions.load(proxyConfig);
        proxyExtensions.initialize(proxyConfig);

        statsExecutor = Executors
                .newSingleThreadScheduledExecutor(new DefaultThreadFactory("proxy-stats-executor"));
        // scheduleAtFixedRate cancels all later runs if a run throws, so the task must not propagate exceptions
        statsExecutor.scheduleAtFixedRate(catchingAndLoggingThrowables(this::updateStats),
                statsUpdateInterval, statsUpdateInterval, statsUpdateIntervalUnit);
        this.proxyAdditionalServlets = AdditionalServlets.load(proxyConfig);
        this.proxyClientAuthentication = proxyClientAuthentication;
        this.connectionController = new ConnectionController.DefaultConnectionController(
                proxyConfig.getMaxConcurrentInboundConnections(),
                proxyConfig.getMaxConcurrentInboundConnectionsPerIp());

        this.openTelemetry = new PulsarProxyOpenTelemetry(proxyConfig);

        // Initialize topic list memory limiter
        this.maxTopicListInFlightLimiter = new TopicListMemoryLimiter(
                PrometheusRegistry.defaultRegistry, "pulsar_proxy_", openTelemetry.getMeter(),
                proxyConfig.getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L,
                proxyConfig.getMaxTopicListInFlightHeapMemSizePermitsAcquireQueueSize(),
                proxyConfig.getMaxTopicListInFlightHeapMemSizePermitsAcquireTimeoutMillis(),
                proxyConfig.getMaxTopicListInFlightDirectMemSizeMB() * 1024L * 1024L,
                proxyConfig.getMaxTopicListInFlightDirectMemSizePermitsAcquireQueueSize(),
                proxyConfig.getMaxTopicListInFlightDirectMemSizePermitsAcquireTimeoutMillis());
        AsyncSemaphore topicListHeapLimiter =
                maxTopicListInFlightLimiter.getLimiter(AsyncDualMemoryLimiter.LimitType.HEAP_MEMORY);
        this.topicListSizeResultCache = new TopicListSizeResultCache(
                proxyConfig.getMaxTopicListInFlightHeapMemSizeMB() * 1024L * 1024L,
                () -> topicListHeapLimiter.getQueueSize() == 0 && topicListHeapLimiter.getAcquiredPermits() == 0);
    }

    public void start() throws Exception {
        if (proxyConfig.isAuthorizationEnabled() && !proxyConfig.isAuthenticationEnabled()) {
            throw new IllegalStateException("Invalid proxy configuration. Authentication must be enabled with "
                    + "authenticationEnabled=true when authorization is enabled with authorizationEnabled=true.");
        }
        if (proxyConfig.getServicePortTls().isPresent() || proxyConfig.getWebServicePortTls().isPresent()) {
            proxyConfig.logTlsClientAuthMode("proxy");
        }

        // Check an overridden timeout before handleConnect can report it as an authentication failure.
        ClientConfigurationData lookupClientConf = null;
        if (proxyConfig.isTlsEnabledWithBroker()
                || proxyConfig.getProperties().containsKey("brokerClient_operationTimeoutMs")) {
            lookupClientConf = ProxyConnection.createClientConfiguration(this);
        }

        if (!isBlank(proxyConfig.getMetadataStoreUrl()) && !isBlank(proxyConfig.getConfigurationMetadataStoreUrl())) {
            localMetadataStore = createLocalMetadataStore();
            configMetadataStore = createConfigurationMetadataStore();
            pulsarResources = new PulsarResources(localMetadataStore, configMetadataStore);
            discoveryProvider = new BrokerDiscoveryProvider(this.proxyConfig, pulsarResources);
            authorizationService = new AuthorizationService(PulsarConfigurationLoader.convertFrom(proxyConfig),
                    pulsarResources, authenticationService);
        }

        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.option(ChannelOption.SO_REUSEADDR, true);
        bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
        bootstrap.group(acceptorGroup, workerGroup);
        bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
        bootstrap.childOption(ChannelOption.RECVBUF_ALLOCATOR,
                new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));

        Class<? extends ServerSocketChannel> serverSocketChannelClass =
                EventLoopUtil.getServerSocketChannelClass(workerGroup);
        bootstrap.channel(serverSocketChannelClass);
        EventLoopUtil.enableTriggeredMode(bootstrap);

        if (proxyConfig.isProxyZeroCopyModeEnabled()
                && EpollServerSocketChannel.class.isAssignableFrom(serverSocketChannelClass)) {
            proxyZeroCopyModeEnabled = true;
        }

        // Build the broker-client TLS before binding any listener: a connection accepted while these
        // were still being constructed would read a null brokerClientSslContext in DirectProxyHandler,
        // or a null lookup factory from ProxyConnection.createClientConfiguration. Under PIP-337 no such
        // window existed because DirectProxyHandler built its factory lazily per remote host.
        // PIP-478: for the proxy->broker binary path, build one shared PulsarTlsFactory serving the
        // BROKER_CLIENT purpose and subscribe to a volatile SslContext that DirectProxyHandler reads without
        // blocking the event loop (rotation delivered by the subscription). This uses the subscribing overload
        // rather than the client one-shot form on purpose: the proxy is a long-lived server holding outbound
        // connections, and blocking createInstance().get() on the Netty event loop per connection is not
        // acceptable. The endpoint hint is moot for the default file-based factory, which ignores it.
        if (proxyConfig.isTlsEnabledWithBroker()) {
            this.brokerClientTlsFactory = TlsFactorySupport.createFactory(
                    proxyConfig.getBrokerClientTlsFactoryClassName(), null,
                    () -> ProxyTlsFactories.brokerClientFactory(proxyConfig, proxyClientAuthentication));
            TlsFactoryInitContext initContext = TlsFactorySupport.initContext(
                    TlsFactorySupport.parseFactoryConfig(proxyConfig.getBrokerClientTlsFactoryConfig()),
                    statsExecutor, statsExecutor, openTelemetry.getOpenTelemetry());
            TlsFactorySupport.initializeBlocking(this.brokerClientTlsFactory, initContext);
            this.brokerClientTlsSubscription = TlsContextAcquisition.acquireNettyContext(
                            this.brokerClientTlsFactory, TlsPurpose.BROKER_CLIENT,
                            TlsSynthesisSpec.client(proxyConfig.isTlsHostnameVerificationEnabled()),
                            ctx -> this.brokerClientSslContext = ctx)
                    .get()
                    .orElseThrow(() -> new IllegalStateException(
                            "TLS factory supplied no Netty SslContext for purpose " + TlsPurpose.BROKER_CLIENT));

            // PIP-478: the proxy's binary lookup ConnectionPool uses a normal Pulsar client transport, whose
            // PulsarChannelInitializer requests a CLIENT_DEFAULT SslContext from the factory stashed on its
            // ClientConfigurationData. ProxyConnection builds that config per connection but does not run the
            // PulsarClientImpl setup that resolves the client factory, so build one shared CLIENT_DEFAULT
            // factory here (from the same broker-client tls* material, initialized off the event loop) and let
            // ProxyConnection stash it on each config. Built from a representative config; the factory itself is
            // still null at this point, so resolveClientTlsFactory takes the default (non-adopted) path.
            // serviceUrl / serviceUrlTls are still null here — they need the actual bound port, which is why
            // they are computed after the binds below. That is fine: this representative config is read only
            // for its tls* fields (see createClientConfiguration's javadoc), and ClientTlsFactorySupport never
            // looks at the service URL. Do not start depending on the URL here without moving this back.
            // brokerClientPurpose=true: this lookup transport reuses tlsFactoryClassName to carry the
            // brokerClientTlsFactoryClassName selection, so a custom by-name factory is wrapped to resolve the
            // transport's CLIENT_DEFAULT request under the fixed BROKER_CLIENT purpose (matches the direct path
            // above, which requests BROKER_CLIENT).
            this.lookupClientTlsFactory = ClientTlsFactorySupport.resolveClientTlsFactory(
                    lookupClientConf, statsExecutor, statsExecutor, openTelemetry.getOpenTelemetry(), true);
        }

        bootstrap.childHandler(new ServiceChannelInitializer(this, proxyConfig, false, null));
        // Bind and start to accept incoming connections.
        if (proxyConfig.getServicePort().isPresent()) {
            try {
                listenChannel = bootstrap.bind(proxyConfig.getBindAddress(),
                        proxyConfig.getServicePort().get()).sync().channel();
                log.info()
                        .attr("localAddress", listenChannel.localAddress())
                        .log("Started Pulsar Proxy at");
            } catch (Exception e) {
                throw new IOException("Failed to bind Pulsar Proxy on port " + proxyConfig.getServicePort().get(), e);
            }
        }

        if (proxyConfig.getServicePortTls().isPresent()) {
            this.sslContextRefresher = Executors
                    .newSingleThreadScheduledExecutor(
                            new DefaultThreadFactory("proxy-ssl-context-refresher"));
            ServerBootstrap tlsBootstrap = bootstrap.clone();
            this.tlsServiceChannelInitializer = new ServiceChannelInitializer(this, proxyConfig, true,
                    sslContextRefresher);
            tlsBootstrap.childHandler(this.tlsServiceChannelInitializer);
            listenChannelTls = tlsBootstrap.bind(proxyConfig.getBindAddress(),
                    proxyConfig.getServicePortTls().get()).sync().channel();
            log.info()
                    .attr("localAddress", listenChannelTls.localAddress())
                    .log("Started Pulsar TLS Proxy on");
        }

        final String hostname =
                ServiceConfigurationUtils.getDefaultOrConfiguredAddress(proxyConfig.getAdvertisedAddress());

        if (proxyConfig.getServicePort().isPresent()) {
            this.serviceUrl = String.format("pulsar://%s:%d/", hostname, getListenPort().get());
        } else {
            this.serviceUrl = null;
        }

        if (proxyConfig.getServicePortTls().isPresent()) {
            this.serviceUrlTls = String.format("pulsar+ssl://%s:%d/", hostname, getListenPortTls().get());
        } else {
            this.serviceUrlTls = null;
        }

        createMetricsServlet();

        // Initialize the message protocol handlers.
        // start the protocol handlers only after the broker is ready,
        // so that the protocol handlers can access broker service properly.
        this.proxyExtensions.start(this);
        Map<String, Map<InetSocketAddress, ChannelInitializer<SocketChannel>>> protocolHandlerChannelInitializers =
                this.proxyExtensions.newChannelInitializers();
        startProxyExtensions(protocolHandlerChannelInitializers, bootstrap);
    }

    private synchronized void createMetricsServlet() {
        this.metricsServlet =
                new PrometheusMetricsServlet(proxyConfig.getMetricsServletTimeoutMs(), proxyConfig.getClusterName());
        if (pendingMetricsProviders != null) {
            pendingMetricsProviders.forEach(provider -> metricsServlet.addRawMetricsProvider(provider));
            this.pendingMetricsProviders = null;
        }
    }

    // This call is used for starting additional protocol handlers
    public void startProxyExtensions(Map<String, Map<InetSocketAddress,
            ChannelInitializer<SocketChannel>>> protocolHandlers, ServerBootstrap serverBootstrap) {

        protocolHandlers.forEach((extensionName, initializers) -> {
            initializers.forEach((address, initializer) -> {
                try {
                    startProxyExtension(extensionName, address, initializer, serverBootstrap);
                } catch (IOException e) {
                    log.error()
                            .exceptionMessage(e)
                            .exception(e.getCause())
                            .log("Failed to start proxy extension");
                    throw new RuntimeException(e.getMessage(), e.getCause());
                }
            });
        });
    }

    private void startProxyExtension(String extensionName,
                                     SocketAddress address,
                                     ChannelInitializer<SocketChannel> initializer,
                                     ServerBootstrap serverBootstrap) throws IOException {
        ServerBootstrap bootstrap;
        boolean useSeparateThreadPool = proxyConfig.isUseSeparateThreadPoolForProxyExtensions();
        if (useSeparateThreadPool) {
            bootstrap = new ServerBootstrap();
            bootstrap.option(ChannelOption.SO_REUSEADDR, true);
            bootstrap.childOption(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);
            bootstrap.childOption(ChannelOption.TCP_NODELAY, true);
            bootstrap.childOption(ChannelOption.RECVBUF_ALLOCATOR,
                    new AdaptiveRecvByteBufAllocator(1024, 16 * 1024, 1 * 1024 * 1024));

            EventLoopUtil.enableTriggeredMode(bootstrap);
            DefaultThreadFactory defaultThreadFactory = new DefaultThreadFactory("pulsar-ext-" + extensionName);
            EventLoopGroup dedicatedWorkerGroup =
                    EventLoopUtil.newEventLoopGroup(proxyConfig.getNumIOThreads(), false, defaultThreadFactory);
            extensionsWorkerGroups.add(dedicatedWorkerGroup);
            bootstrap.channel(EventLoopUtil.getServerSocketChannelClass(dedicatedWorkerGroup));
            bootstrap.group(this.acceptorGroup, dedicatedWorkerGroup);
        } else {
            bootstrap = serverBootstrap.clone();
        }
        bootstrap.childHandler(initializer);
        try {
            bootstrap.bind(address).sync();
        } catch (Exception e) {
            throw new IOException("Failed to bind extension `" + extensionName + "` on " + address, e);
        }
        log.info()
                .attr("extensionName", extensionName)
                .attr("address", address)
                .log("Successfully bound extension");
    }

    private void updateStats() {
        this.clientCnxs.forEach(cnx -> {
            // read once: the connection's event loop may clear the handler concurrently
            DirectProxyHandler directProxyHandler = cnx.getDirectProxyHandler();
            if (directProxyHandler != null) {
                directProxyHandler.getInboundChannelRequestsRate().calculateRate();
            }
        });
        this.topicStats.forEach((topic, stats) -> {
            stats.calculate();
        });
    }

    public BrokerDiscoveryProvider getDiscoveryProvider() {
        return discoveryProvider;
    }

    public void close() throws IOException {
        if (listenChannel != null) {
            try {
                listenChannel.close().sync();
            } catch (InterruptedException e) {
                log.info("Shutdown of listenChannel interrupted");
                Thread.currentThread().interrupt();
            }
        }

        if (listenChannelTls != null) {
            try {
                listenChannelTls.close().sync();
            } catch (InterruptedException e) {
                log.info("Shutdown of listenChannelTls interrupted");
                Thread.currentThread().interrupt();
            }
        }

        // Don't accept any new connections
        try {
            shutdownEventLoop(acceptorGroup).sync();
        } catch (InterruptedException e) {
            log.info("Shutdown of acceptorGroup interrupted");
            Thread.currentThread().interrupt();
        }

        // No listener accepts connections any more, the extensions' included (they are on the acceptor group too).
        // Close the extensions before what they may still use while closing: the open connections, the discovery
        // provider, the metadata stores and the event loops.
        if (proxyExtensions != null) {
            proxyExtensions.close();
            proxyExtensions = null;
        }

        closeAllConnections();

        dnsAddressResolverGroup.close();

        maxTopicListInFlightLimiter.close();

        if (discoveryProvider != null) {
            discoveryProvider.close();
        }

        if (this.sslContextRefresher != null) {
            this.sslContextRefresher.shutdownNow();
        }

        if (statsExecutor != null) {
            statsExecutor.shutdownNow();
        }

        if (proxyAdditionalServlets != null) {
            proxyAdditionalServlets.close();
            proxyAdditionalServlets = null;
        }

        if (openTelemetry != null) {
            openTelemetry.close();
        }
        resetMetricsServlet();

        if (pulsarResources != null) {
            pulsarResources.close();
        }
        if (localMetadataStore != null) {
            try {
                localMetadataStore.close();
            } catch (Exception e) {
                throw new IOException(e);
            }
        }
        if (configMetadataStore != null) {
            try {
                configMetadataStore.close();
            } catch (Exception e) {
                throw new IOException(e);
            }
        }
        try {
            shutdownEventLoop(workerGroup).sync();
        } catch (InterruptedException e) {
            log.info("Shutdown of workerGroup interrupted");
            Thread.currentThread().interrupt();
        }
        for (EventLoopGroup group : extensionsWorkerGroups) {
            try {
                shutdownEventLoop(group).sync();
            } catch (InterruptedException e) {
                log.info()
                        .attr("group", group)
                        .log("Shutdown of interrupted");
                Thread.currentThread().interrupt();
            }
        }

        // PIP-478: dispose the new-SPI TLS resources (front-end subscription + shared broker-client
        // factory) ONLY AFTER the worker and extension event loops are fully quiesced. Those loops run the
        // proxy's inbound TLS handshakes (ServiceChannelInitializer) and outbound broker-connects
        // (DirectProxyHandler), both of which build handlers from these factory-owned Netty contexts. Freeing
        // the contexts while a loop can still start a connection would run newHandler on a released native
        // OpenSSL context (use-after-free) — mirror the broker's loops-before-initializer-close ordering.
        if (this.tlsServiceChannelInitializer != null) {
            this.tlsServiceChannelInitializer.close();
            this.tlsServiceChannelInitializer = null;
        }
        if (this.brokerClientTlsSubscription != null) {
            this.brokerClientTlsSubscription.dispose();
            this.brokerClientTlsSubscription = null;
        }
        if (this.brokerClientTlsFactory != null) {
            this.brokerClientTlsFactory.close();
            this.brokerClientTlsFactory = null;
        }
        if (this.lookupClientTlsFactory != null) {
            this.lookupClientTlsFactory.close();
            this.lookupClientTlsFactory = null;
        }

        log.info("ProxyService closed.");
    }

    private void closeAllConnections() {
        try {
            workerGroup.submit(() -> {
                // Close all the connections
                if (!clientCnxs.isEmpty()) {
                    log.info()
                            .attr("size", clientCnxs.size())
                            .log("Closing proxy connections, including connections to brokers");
                    for (ProxyConnection clientCnx : clientCnxs) {
                        clientCnx.ctx().close();
                    }
                } else {
                    log.info("No proxy connections to close");
                }
            }).sync();
        } catch (InterruptedException e) {
            log.info("Closing of connections interrupted");
            Thread.currentThread().interrupt();
        }
    }

    private synchronized void resetMetricsServlet() {
        metricsServlet = null;
    }

    public String getServiceUrl() {
        return serviceUrl;
    }

    public String getServiceUrlTls() {
        return serviceUrlTls;
    }

    public ProxyConfiguration getConfiguration() {
        return proxyConfig;
    }

    /**
     * PIP-478: the current proxy&rarr;broker (BROKER_CLIENT) Netty {@link SslContext} when the new TLS SPI is
     * selected for broker-client TLS, or {@code null} when the legacy PIP-337 path is used. Read by
     * {@code DirectProxyHandler} to build the outbound SslHandler without blocking the event loop.
     *
     * @return the shared broker-client SslContext, or {@code null} on the legacy path
     */
    public SslContext getBrokerClientSslContext() {
        return brokerClientSslContext;
    }

    /**
     * The shared CLIENT_DEFAULT TLS factory for the proxy's binary lookup ConnectionPool (PIP-478).
     * {@code null} when TLS with the broker is disabled, and transiently {@code null} while it is being
     * built at startup (the factory is resolved from a representative {@code ClientConfigurationData}).
     *
     * @return the lookup client TLS factory, or {@code null}
     */
    public PulsarTlsFactory getLookupClientTlsFactory() {
        return lookupClientTlsFactory;
    }

    public AuthenticationService getAuthenticationService() {
        return authenticationService;
    }

    public AuthorizationService getAuthorizationService() {
        return authorizationService;
    }

    public Semaphore getLookupRequestSemaphore() {
        return lookupRequestSemaphore.get();
    }

    public EventLoopGroup getWorkerGroup() {
        return workerGroup;
    }

    public Optional<Integer> getListenPort() {
        if (listenChannel != null) {
            return Optional.of(((InetSocketAddress) listenChannel.localAddress()).getPort());
        } else {
            return Optional.empty();
        }
    }

    public Optional<Integer> getListenPortTls() {
        if (listenChannelTls != null) {
            return Optional.of(((InetSocketAddress) listenChannelTls.localAddress()).getPort());
        } else {
            return Optional.empty();
        }
    }

    public MetadataStoreExtended createLocalMetadataStore() throws MetadataStoreException {
        return PulsarResources.createLocalMetadataStore(proxyConfig.getMetadataStoreUrl(),
                proxyConfig.getMetadataStoreSessionTimeoutMillis(),
                proxyConfig.isMetadataStoreAllowReadOnlyOperations());
    }

    public MetadataStoreExtended createConfigurationMetadataStore() throws MetadataStoreException {
        return PulsarResources.createConfigMetadataStore(proxyConfig.getConfigurationMetadataStoreUrl(),
                proxyConfig.getMetadataStoreSessionTimeoutMillis(),
                proxyConfig.isMetadataStoreAllowReadOnlyOperations());
    }

    public Authentication getProxyClientAuthenticationPlugin() {
        return this.proxyClientAuthentication;
    }

    /**
     * The v5 driver the proxy's broker connections authenticate through (PIP-478).
     *
     * <p>The proxy owns one started v4 plugin for all of its broker connections, so it owns one driver:
     * every {@code DirectProxyHandler} opens its own exchange against it, and the exchange is what carries
     * per-connection conversation state. Built from the <em>started</em> plugin, because {@link ProxyService}
     * starts and closes that instance itself — the bridge must not run that lifecycle a second time.
     *
     * <p>No {@code ClientAuthenticationServices} are bound: the proxy is not a {@code PulsarClient} and has
     * no client-owned executor to lend. Credential work therefore lands on the framework's shared blocking
     * pool, which is the case {@code V5AuthContexts} documents for exactly this caller — the alternative,
     * running it inline, is the Netty event loop.
     *
     * <p>Read on every backend connection's {@code channelActive}, so the hit path is lock-free and only a
     * miss takes the monitor — as {@code ClientCnx.resolveAuthDriver} does, and for the same reason: this
     * monitor is the {@link ProxyService} one, shared with the metrics-servlet accessors, and a connection
     * being set up should not have to queue behind unrelated machinery.
     *
     * @return the shared binary authentication driver
     */
    public BinaryAuthenticationDriver getProxyClientAuthenticationDriver() {
        BinaryAuthenticationDriver resolved = proxyClientAuthenticationDriver;
        if (resolved != null) {
            return resolved;
        }
        synchronized (this) {
            if (proxyClientAuthenticationDriver == null) {
                proxyClientAuthenticationDriver = new V5BinaryAuthenticationDriver(
                        V5AuthenticationLoader.forStartedV4Plugin(proxyClientAuthentication));
            }
            return proxyClientAuthenticationDriver;
        }
    }

    public synchronized PrometheusMetricsServlet getMetricsServlet() {
        return metricsServlet;
    }

    public synchronized void addPrometheusRawMetricsProvider(PrometheusRawMetricsProvider metricsProvider) {
        if (metricsServlet == null) {
            if (pendingMetricsProviders == null) {
                pendingMetricsProviders = new LinkedList<>();
            }
            pendingMetricsProviders.add(metricsProvider);
        } else {
            this.metricsServlet.addRawMetricsProvider(metricsProvider);
        }
    }

    protected LookupProxyHandler newLookupProxyHandler(ProxyConnection proxyConnection) {
        return new LookupProxyHandler(this, proxyConnection);
    }

    // Shutdown the event loop.
    // If graceful is true, will wait for the current requests to be completed, up to 15 seconds. As in the broker,
    // the quiet period is 1 ms, not Netty's default 2 s that every close would wait out: the listen channels and the
    // connections are already closed by then. Not 0, which can end an event loop that is running tasks without the
    // pass that closes its channels.
    // Graceful shutdown can be disabled by setting the gracefulShutdown flag to false. This is used in tests
    // to speed up the shutdown process.
    private Future<?> shutdownEventLoop(EventLoopGroup eventLoop) {
        if (gracefulShutdown) {
            return eventLoop.shutdownGracefully(1, 15_000, TimeUnit.MILLISECONDS);
        } else {
            return eventLoop.shutdownGracefully(0, 0, TimeUnit.SECONDS);
        }
    }

    public boolean isGracefulShutdown() {
        return gracefulShutdown;
    }

    public void setGracefulShutdown(boolean gracefulShutdown) {
        this.gracefulShutdown = gracefulShutdown;
    }

    public void setProxyLogLevel(int proxyLogLevel) {
        this.proxyLogLevel = proxyLogLevel;
        // clear the topic stats when proxy log level is changed to < 2
        // this is a way to avoid the proxy consuming too much memory when there are a lot of topics and log level
        // has been temporarily set to 2
        if (proxyLogLevel < 2) {
            topicStats.clear();
        }
    }
}
