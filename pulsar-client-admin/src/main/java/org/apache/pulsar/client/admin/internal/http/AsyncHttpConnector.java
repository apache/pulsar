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
package org.apache.pulsar.client.admin.internal.http;

import static org.asynchttpclient.util.HttpConstants.Methods.GET;
import static org.asynchttpclient.util.HttpConstants.Methods.HEAD;
import static org.asynchttpclient.util.HttpConstants.Methods.OPTIONS;
import static org.asynchttpclient.util.HttpConstants.ResponseStatusCodes.FOUND_302;
import static org.asynchttpclient.util.HttpConstants.ResponseStatusCodes.MOVED_PERMANENTLY_301;
import static org.asynchttpclient.util.HttpConstants.ResponseStatusCodes.PERMANENT_REDIRECT_308;
import static org.asynchttpclient.util.HttpConstants.ResponseStatusCodes.SEE_OTHER_303;
import static org.asynchttpclient.util.HttpConstants.ResponseStatusCodes.TEMPORARY_REDIRECT_307;
import static org.asynchttpclient.util.MiscUtils.isNonEmpty;
import com.google.common.annotations.VisibleForTesting;
import com.spotify.futures.ConcurrencyReducer;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.EventLoopGroup;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.ssl.SslContext;
import io.netty.resolver.NameResolver;
import io.netty.util.concurrent.DefaultThreadFactory;
import jakarta.ws.rs.ProcessingException;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response.Status;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import javax.net.ssl.SSLEngine;
import lombok.CustomLog;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.client.api.v5.auth.HttpAuthHeaders;
import org.apache.pulsar.client.impl.PulsarClientSharedResourcesImpl;
import org.apache.pulsar.client.impl.PulsarServiceNameResolver;
import org.apache.pulsar.client.impl.ServiceNameResolver;
import org.apache.pulsar.client.impl.auth.v5.HttpChallengeTransport;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.tls.ClientTlsFactorySupport;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.tls.impl.TlsContextAcquisition;
import org.apache.pulsar.common.tls.impl.TlsSynthesisSpec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.DnsResolverUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPurpose;
import org.asynchttpclient.AsyncCompletionHandlerBase;
import org.asynchttpclient.AsyncHandler;
import org.asynchttpclient.AsyncHttpClient;
import org.asynchttpclient.AsyncHttpClientConfig;
import org.asynchttpclient.BoundRequestBuilder;
import org.asynchttpclient.DefaultAsyncHttpClient;
import org.asynchttpclient.DefaultAsyncHttpClientConfig;
import org.asynchttpclient.ListenableFuture;
import org.asynchttpclient.Realm;
import org.asynchttpclient.Request;
import org.asynchttpclient.Response;
import org.asynchttpclient.SslEngineFactory;
import org.asynchttpclient.channel.DefaultKeepAliveStrategy;
import org.asynchttpclient.proxy.ProxyServer;
import org.asynchttpclient.proxy.ProxyType;
import org.asynchttpclient.uri.Uri;
import org.glassfish.jersey.client.ClientRequest;
import org.glassfish.jersey.client.ClientResponse;
import org.glassfish.jersey.client.spi.AsyncConnectorCallback;
import org.glassfish.jersey.client.spi.Connector;

/**
 * Customized Jersey client connector with multi-host support.
 */
@CustomLog
public class AsyncHttpConnector implements Connector, AsyncHttpRequestExecutor {
    /** Jersey request property for operations whose caller must resolve an uncertain outcome before retrying. */
    public static final String DISABLE_RETRIES = AsyncHttpConnector.class.getName() + ".disableRetries";

    private static final TimeoutException REQUEST_TIMEOUT_EXCEPTION =
            FutureUtil.createTimeoutException("Request timeout", AsyncHttpConnector.class, "retryOrTimeout(...)");
    private static final int DEFAULT_MAX_QUEUE_SIZE_PER_HOST = 10000;
    // Marks a request future that completed before its redirect hop was created; see executeRequest.
    private static final CompletableFuture<Response> REDIRECT_ABANDONED = new CompletableFuture<>();
    @Getter
    private final AsyncHttpClient httpClient;
    private final Duration requestTimeout;
    private final int maxRetries;
    private final ServiceNameResolver serviceNameResolver;
    private final ScheduledExecutorService delayer = Executors.newScheduledThreadPool(1,
            new DefaultThreadFactory("delayer"));
    private final boolean acceptGzipCompression;
    @Getter
    private final NameResolver<InetAddress> nameResolver;
    private final EventLoopGroup eventLoopGroup;
    private final boolean createdEventLoopGroup;
    private final int maxConnectionsPerHost;
    private final Map<String, ConcurrencyReducer<Response>> concurrencyReducers = new ConcurrentHashMap<>();
    // PIP-478 (new TLS path): the PulsarTlsFactory this connector reads, carried with the responsibility for
    // closing it — owned when this connector resolved it, borrowed when AsyncHttpConnectorProvider supplied
    // the one it shares across a PulsarAdmin's connectors. The subscription to the CLIENT_DEFAULT SslContext
    // (whose callback refreshes the volatile below on rotation) is this connector's own either way.
    private TlsFactoryOwnership tlsFactoryOwnership = TlsFactoryOwnership.none();
    private TlsHandle<SslContext> tlsFactorySubscription;
    private volatile SslContext tlsFactorySslContext;
    private final TlsFactoryOwnership suppliedTlsFactory;
    @Getter
    @Setter
    private boolean followRedirects = true;
    // Built here, not by PulsarAdminImpl: the AsyncHttpClient and the name resolver it has to be paired
    // with are both this connector's, and one shared instance is enough since the transport is stateless.
    @Getter
    private final HttpChallengeTransport challengeTransport = new AhcChallengeTransport();

    public AsyncHttpConnector(ClientConfigurationData conf, int autoCertRefreshTimeSeconds,
                              boolean acceptGzipCompression) {
        this(conf, autoCertRefreshTimeSeconds, acceptGzipCompression, TlsFactoryOwnership.none());
    }

    AsyncHttpConnector(ClientConfigurationData conf, int autoCertRefreshTimeSeconds,
                       boolean acceptGzipCompression, TlsFactoryOwnership suppliedTlsFactory) {
        this(conf.getConnectionTimeoutMs(), conf.getReadTimeoutMs(), conf.getRequestTimeoutMs(),
                autoCertRefreshTimeSeconds, conf, acceptGzipCompression, null, suppliedTlsFactory);
    }

    public AsyncHttpConnector(int connectTimeoutMs, int readTimeoutMs,
                              int requestTimeoutMs,
                              int autoCertRefreshTimeSeconds, ClientConfigurationData conf,
                              boolean acceptGzipCompression,
                              PulsarClientSharedResourcesImpl sharedResources) {
        this(connectTimeoutMs, readTimeoutMs, requestTimeoutMs, autoCertRefreshTimeSeconds, conf,
                acceptGzipCompression, sharedResources, TlsFactoryOwnership.none());
    }

    /**
     * @param suppliedTlsFactory a factory somebody else owns, to borrow instead of resolving one — normally
     *                           {@link AsyncHttpConnectorProvider}'s per-admin factory. Pass
     *                           {@link TlsFactoryOwnership#none()} to resolve, and own, one from {@code conf}
     */
    @SneakyThrows
    AsyncHttpConnector(int connectTimeoutMs, int readTimeoutMs,
                       int requestTimeoutMs,
                       int autoCertRefreshTimeSeconds, ClientConfigurationData conf,
                       boolean acceptGzipCompression,
                       PulsarClientSharedResourcesImpl sharedResources,
                       TlsFactoryOwnership suppliedTlsFactory) {
        this.suppliedTlsFactory = suppliedTlsFactory;
        this.maxConnectionsPerHost = conf.getConnectionsPerBroker();
        Validate.notEmpty(conf.getServiceUrl(), "Service URL is not provided");
        serviceNameResolver = new PulsarServiceNameResolver();
        String serviceUrl = conf.getServiceUrl();
        serviceNameResolver.updateServiceUrl(serviceUrl);
        this.acceptGzipCompression = acceptGzipCompression;
        SharedResourceHolder sharedResourceHolder =
                buildResourcesIfConfigured(sharedResources);
        this.nameResolver = sharedResourceHolder.getNameResolver();
        this.eventLoopGroup = sharedResourceHolder.getEventLoopGroup();
        this.createdEventLoopGroup = sharedResourceHolder.isCreateEventLoop();
        boolean initialized = false;
        try {
            AsyncHttpClientConfig asyncHttpClientConfig =
                    createAsyncHttpClientConfig(conf, connectTimeoutMs, readTimeoutMs, requestTimeoutMs,
                            autoCertRefreshTimeSeconds, sharedResources);
            httpClient = createAsyncHttpClient(asyncHttpClientConfig);
            initialized = true;
        } finally {
            if (!initialized) {
                // Ctor-throw cleanup: createAsyncHttpClientConfig may already have allocated the TLS
                // factory and its NON-daemon rotation executor (and, if we created it, the event loop group);
                // release them here since close() will not run on a half-constructed connector — otherwise the
                // non-daemon executor keeps the JVM alive.
                releasePartialResources();
            }
        }
        this.requestTimeout = requestTimeoutMs > 0 ? Duration.ofMillis(requestTimeoutMs) : null;
        this.maxRetries = httpClient.getConfig().getMaxRequestRetry();
    }

    /** Release resources that may have been allocated before a constructor failure. */
    private void releasePartialResources() {
        if (tlsFactorySubscription != null) {
            tlsFactorySubscription.dispose();
        }
        // Same ownership rule as close(): a borrowed factory belongs to the provider, which closes it even
        // when this connector's construction failed.
        tlsFactoryOwnership.close();
        if (createdEventLoopGroup && eventLoopGroup != null && !eventLoopGroup.isShutdown()) {
            eventLoopGroup.shutdownGracefully();
        }
    }

    private SharedResourceHolder buildResourcesIfConfigured(
            PulsarClientSharedResourcesImpl sharedResources) {
        EventLoopGroup eventLoopGroup = null;
        NameResolver<InetAddress> nameResolver = null;
        boolean createdEventLoopGroup = false;
        if (sharedResources != null && sharedResources.getDnsResolverGroup() != null) {
            if (sharedResources.getIoEventLoopGroup() != null) {
                eventLoopGroup = sharedResources.getIoEventLoopGroup();
            } else {
                // build an EventLoopGroup with default value
                eventLoopGroup = EventLoopUtil.newEventLoopGroup(
                        Runtime.getRuntime().availableProcessors(), false,
                        new ExecutorProvider.ExtendedThreadFactory("pulsar-admin-client-io",
                                Thread.currentThread().isDaemon()));
                createdEventLoopGroup = true;
            }
            nameResolver = DnsResolverUtil.adaptToNameResolver(
                    sharedResources.getDnsResolverGroup().createAddressResolver(eventLoopGroup));
        } else {
            return SharedResourceHolder.EMPTY;
        }
        return new SharedResourceHolder(nameResolver, eventLoopGroup, createdEventLoopGroup);
    }

    private AsyncHttpClientConfig createAsyncHttpClientConfig(ClientConfigurationData conf, int connectTimeoutMs,
                                                              int readTimeoutMs,
                                                              int requestTimeoutMs,
                                                              int autoCertRefreshTimeSeconds,
                                                              PulsarClientSharedResourcesImpl sharedResources)
            throws GeneralSecurityException, IOException {
        DefaultAsyncHttpClientConfig.Builder confBuilder = new DefaultAsyncHttpClientConfig.Builder();
        configureAsyncHttpClientConfig(conf, connectTimeoutMs,
                readTimeoutMs, requestTimeoutMs, confBuilder, sharedResources);
        if (conf.getServiceUrl().startsWith("https://")) {
            configureAsyncHttpClientWithTlsFactory(confBuilder, resolveNewTlsFactory(conf), conf);
        } else if (needsTlsFactory(conf)) {
            // Only the factory is resolved here: no SslEngineFactory is wired onto this connector, so the
            // admin transport itself stays plaintext (the same separation as
            // PulsarClientImpl.needsClientTlsFactory).
            resolveNewTlsFactory(conf);
        }
        AsyncHttpClientConfig asyncHttpClientConfig = confBuilder.build();
        return asyncHttpClientConfig;
    }

    private void configureAsyncHttpClientConfig(ClientConfigurationData conf, int connectTimeoutMs, int readTimeoutMs,
                                                int requestTimeoutMs,
                                                DefaultAsyncHttpClientConfig.Builder confBuilder,
                                                PulsarClientSharedResourcesImpl sharedResources) {
        // The connections per host are limited by the ConcurrencyReducer in executeRequest, which queues requests
        // without blocking a thread. Disable AsyncHttpClient's own limit, whatever its JVM-wide default: a connection
        // closed in the background, e.g. by the idle connection cleaner, keeps its permit until its event loop has
        // processed the close, while the ConcurrencyReducer starts the next request right away on the completing
        // thread, often that event loop. The request then fails for lack of a permit, or blocks the thread that would
        // free it.
        confBuilder.setMaxConnectionsPerHost(-1);
        if (conf.getConnectionMaxIdleSeconds() > 0) {
            confBuilder.setPooledConnectionIdleTimeout(Duration.ofSeconds(conf.getConnectionMaxIdleSeconds()));
        }
        if (sharedResources != null) {
            if (this.eventLoopGroup != null) {
                confBuilder.setEventLoopGroup(this.eventLoopGroup);
            }
            if (sharedResources.getTimer() != null) {
                confBuilder.setNettyTimer(sharedResources.getTimer());
            }
        }
        confBuilder.setCookieStore(null);
        confBuilder.setUseProxyProperties(true);
        confBuilder.setFollowRedirect(false);
        confBuilder.setRequestTimeout(Duration.ofMillis(conf.getRequestTimeoutMs()));
        confBuilder.setConnectTimeout(Duration.ofMillis(connectTimeoutMs));
        confBuilder.setReadTimeout(Duration.ofMillis(readTimeoutMs));
        confBuilder.setUserAgent(String.format("Pulsar-Java-v%s%s",
                PulsarVersion.getVersion(),
                (conf.getDescription() == null ? "" : ("-" + conf.getDescription()))
        ));
        confBuilder.setRequestTimeout(Duration.ofMillis(requestTimeoutMs));
        confBuilder.setIoThreadsCount(conf.getNumIoThreads());
        confBuilder.setKeepAliveStrategy(new DefaultKeepAliveStrategy() {
            @Override
            public boolean keepAlive(InetSocketAddress remoteAddress, Request ahcRequest,
                                     HttpRequest request, HttpResponse response) {
                // Close connection upon a server error or per HTTP spec
                return (response.status().code() / 100 != 5)
                        && super.keepAlive(remoteAddress, ahcRequest, request, response);
            }
        });
        // This flag only governs AsyncHttpClient's default engine factory; the https path installs its own
        // SslEngineFactory with hostname verification baked into the factory-built Netty context (see
        // configureAsyncHttpClientWithTlsFactory).
        confBuilder.setDisableHttpsEndpointIdentificationAlgorithm(!conf.isTlsHostnameVerificationEnable());
        configureSocks5ProxyIfNeeded(confBuilder, conf);
    }

    protected AsyncHttpClient createAsyncHttpClient(AsyncHttpClientConfig asyncHttpClientConfig) {
        return new DefaultAsyncHttpClient(asyncHttpClientConfig);
    }

    /**
     * Checks that the raw path of a request URI has no "." or ".." segment. AsyncHttpClient resolves such
     * segments when it parses a URL, so the request would be sent to a different path than the one built
     * from its path parameters. The connector checks the requests of the Jersey client before the first attempt,
     * and the admin resources check the requests that they build directly with AsyncHttpClient.
     *
     * @param uri the request URI
     * @throws IllegalArgumentException if a segment of the raw path is "." or ".."
     */
    public static void validateRequestPath(URI uri) {
        String path = uri.getRawPath();
        if (path != null && path.indexOf('.') >= 0 && hasDotSegment(path)) {
            throw new IllegalArgumentException("Request path must not contain '.' or '..' segments: " + path);
        }
    }

    private static boolean hasDotSegment(String path) {
        int length = path.length();
        int start = 0;
        while (start <= length) {
            int end = path.indexOf('/', start);
            if (end < 0) {
                end = length;
            }
            int segmentLength = end - start;
            if ((segmentLength == 1 || segmentLength == 2) && path.charAt(start) == '.'
                    && path.charAt(end - 1) == '.') {
                return true;
            }
            start = end + 1;
        }
        return false;
    }

    /**
     * Resolve the new-SPI TLS factory for an https admin URL (the only path since the PIP-337 removal):
     * a {@link PulsarTlsFactory} adopted through the {@code tlsFactory} seam (the broker's admin-client
     * attach — see {@code PulsarService.getCreateAdminClientBuilder}), or the built-in file-based factory
     * composed from the {@code tls*} fields. A connector that resolves the factory itself owns it (and its
     * rotation executor) and releases both in {@link #close()}; one that borrows the provider's shared factory
     * does not. {@link TlsFactoryOwnership} carries which of the two applies.
     */
    /**
     * Whether this admin configuration needs a {@link PulsarTlsFactory} at all: the admin transport is HTTPS,
     * or the configuration describes a trust domain other than the transport — the {@code CLIENT_OAUTH2}
     * policy {@code PulsarAdminImpl} folds in from an OAuth2 plugin's IdP material — or a factory was adopted
     * onto the configuration and still has to be initialized and owned. Without the factory in that
     * second case the admin's framework HTTP client has nothing to resolve {@code CLIENT_OAUTH2} against and
     * falls back to platform-default trust, silently ignoring the plugin's {@code trustCertsFilePath}.
     *
     * <p>Shared with {@link AsyncHttpConnectorProvider}, which resolves the one factory per admin, so the
     * decision to allocate and the decision to use cannot drift apart.
     *
     * @param conf the admin client configuration
     * @return whether a TLS factory must be resolved
     */
    static boolean needsTlsFactory(ClientConfigurationData conf) {
        return conf.getServiceUrl() != null && conf.getServiceUrl().startsWith("https://")
                || conf.getTlsPolicyMap() != null && !conf.getTlsPolicyMap().isEmpty()
                // An adopted factory counts too: resolution is what initializes it and puts it under the
                // provider's ownership, so skipping it here would serve the framework HTTP client an
                // uninitialized factory that nothing ever closes. In-tree the broker's admin attach only
                // adopts on an https URL, so this arm is reachable only from out-of-tree code — but the
                // rule pip-478.md states covers adoption, and this is what makes the code match it.
                || conf.getTlsFactory() != null;
    }

    @SneakyThrows
    private PulsarTlsFactory resolveNewTlsFactory(ClientConfigurationData conf) {
        if (suppliedTlsFactory.isPresent()) {
            // A sibling connector on the same PulsarAdmin already resolved it. Resolving again would construct
            // and initialize a second instance of a by-name custom factory — the SPI says initialize is called
            // once — and, for a factory adopted from the broker's admin attach, would close the same instance
            // twice. This connector still takes its own subscription below; only the factory is shared.
            this.tlsFactoryOwnership = suppliedTlsFactory;
            return suppliedTlsFactory.factory();
        }
        // The factory needs a framework scheduler for material-rotation polling and an executor for blocking
        // material loading; a connector that resolves its own owns a small single-thread scheduled executor for
        // both (there is no shared client scheduler here, unlike the PulsarClientImpl funnel).
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
                new DefaultThreadFactory("pulsar-admin-tls-factory"));
        try {
            PulsarTlsFactory factory = ClientTlsFactorySupport.resolveClientTlsFactory(conf, executor,
                    executor, conf.authAndTlsTelemetry());
            this.tlsFactoryOwnership = TlsFactoryOwnership.owning(factory, executor);
            return factory;
        } catch (Throwable t) {
            executor.shutdownNow();
            throw t;
        }
    }

    /**
     * New PIP-478 HTTPS TLS setup: subscribe once to the {@link TlsPurpose#CLIENT_DEFAULT} Netty
     * {@code SslContext} — the callback refreshes a volatile on rotation — and back the AsyncHttpClient
     * {@link SslEngineFactory} with it, mirroring {@code org.apache.pulsar.client.impl.HttpClient} and the
     * framework {@code FrameworkHttpClientFactory}. Each connection's engine is built from the most recently
     * delivered (possibly rotated) context; hostname verification, insecure trust, ciphers and protocols are
     * baked into the factory-built context per the {@code TlsPolicy}, so the AsyncHttpClient
     * endpoint-identification / insecure-trust-manager flags are not applied on this path.
     *
     * <p>Acquisition goes through {@link TlsContextAcquisition} so a custom factory that supplies only the
     * JDK {@code SSLContext} is served a framework-synthesized Netty context carrying the client's
     * hostname-verification setting.
     */
    @SneakyThrows
    private void configureAsyncHttpClientWithTlsFactory(DefaultAsyncHttpClientConfig.Builder confBuilder,
                                                        PulsarTlsFactory factory, ClientConfigurationData conf) {
        this.tlsFactorySubscription = TlsContextAcquisition.acquireNettyContext(factory, TlsPurpose.CLIENT_DEFAULT,
                        TlsSynthesisSpec.client(conf.isTlsHostnameVerificationEnable()),
                        ctx -> this.tlsFactorySslContext = ctx)
                .get()
                .orElseThrow(() -> new IllegalStateException(
                        "Admin TLS factory supplied no Netty SslContext for purpose " + TlsPurpose.CLIENT_DEFAULT));
        confBuilder.setSslEngineFactory(new SslEngineFactory() {
            @Override
            public SSLEngine newSslEngine(AsyncHttpClientConfig ahcConfig, String peerHost, int peerPort) {
                // Client mode, SNI and baked-in hostname verification all come from the Netty context. Pin the
                // context across newEngine so a concurrent rotation cannot free the native OpenSSL context
                // mid-build (use-after-free guard).
                return TlsContextAcquisition.withPinnedContext(() -> tlsFactorySslContext,
                        ctx -> ctx.newEngine(ByteBufAllocator.DEFAULT, peerHost, peerPort));
            }
        });
        // Bound how long an established pooled HTTPS connection keeps pre-rotation material: new
        // connections pick up rotation via the SslEngineFactory above, but a pooled connection would otherwise
        // hold pre-rotation trust/cert indefinitely. Aligns with FrameworkHttpClientFactory.
        confBuilder.setConnectionTtl(Duration.ofMillis(TlsContextAcquisition.httpTlsRotationConnectionTtlMillis()));
    }

    /**
     * @return the resolved PIP-478 TLS factory when this connector is on the new TLS path, or {@code null} on
     *         the legacy PIP-337 path
     */
    @VisibleForTesting
    public PulsarTlsFactory getTlsFactory() {
        return tlsFactoryOwnership.factory();
    }

    /**
     * @return the AsyncHttpClient connection-TTL (millis) bounding how long a pooled HTTPS connection keeps
     *         pre-rotation TLS material on the new factory path (negative when unset, i.e. the plaintext path)
     */
    @VisibleForTesting
    public int getConnectionTtlMs() {
        return (int) httpClient.getConfig().getConnectionTtl().toMillis();
    }

    /**
     * A {@link HttpChallengeTransport} backed by this connector's AsyncHttpClient (PIP-478), the admin
     * counterpart of the one {@code HttpClient} gives the lookup path: the SASL warmup rounds are issued by
     * a client built from the admin's own {@code ClientConfigurationData} — the TLS factory the provider
     * shares between its connectors, the proxy and the timeouts — rather than by one the authentication
     * plugin builds for itself. Each round is a bodiless {@code GET} to the original URI, submitted through
     * {@link AsyncHttpConnector#executeRequest(Request)} so that it follows a redirect in front of the
     * broker the same way the admin request it precedes would: the client is built with
     * {@code setFollowRedirect(false)} and redirects are followed here instead.
     */
    private final class AhcChallengeTransport implements HttpChallengeTransport {
        @Override
        public CompletableFuture<Result> get(URI uri, HttpAuthHeaders requestHeaders, Duration timeout) {
            CompletableFuture<Result> resultFuture = new CompletableFuture<>();
            try {
                BoundRequestBuilder builder = httpClient.prepareGet(uri.toString())
                        .setHeader(HttpHeaders.ACCEPT, MediaType.APPLICATION_JSON);
                if (nameResolver != null) {
                    builder.setNameResolver(nameResolver);
                }
                requestHeaders.asMap().forEach((name, value) -> builder.addHeader(name, value));
                if (timeout != null && !timeout.isNegative() && !timeout.isZero()) {
                    builder.setRequestTimeout(timeout);
                }
                CompletableFuture<Response> requestFuture = executeRequest(builder.build());
                requestFuture.whenComplete((response, t) -> {
                    if (t != null) {
                        resultFuture.completeExceptionally(t);
                        return;
                    }
                    Map<String, String> headers = new LinkedHashMap<>();
                    response.getHeaders().forEach(entry -> headers.put(entry.getKey(), entry.getValue()));
                    resultFuture.complete(new Result(response.getStatusCode(), HttpAuthHeaders.of(headers)));
                });
                // The driver bounds the whole exchange with orTimeout, and the per-host reducer this now
                // queues behind only skips a job whose future was cancelled. Without this the caller sees the
                // authentication timeout while the obsolete round is still sent once a permit frees up.
                resultFuture.whenComplete((result, t) -> requestFuture.cancel(false));
            } catch (Throwable t) {
                resultFuture.completeExceptionally(t);
            }
            return resultFuture;
        }
    }

    @Override
    public ClientResponse apply(ClientRequest jerseyRequest) {
        CompletableFuture<ClientResponse> future = new CompletableFuture<>();
        apply(jerseyRequest, new AsyncConnectorCallback() {
            @Override
            public void response(ClientResponse response) {
                future.complete(response);
            }

            @Override
            public void failure(Throwable failure) {
                future.completeExceptionally(failure);
            }
        });
        try {
            return future.get();
        } catch (InterruptedException | ExecutionException e) {
            throw new ProcessingException(e.getCause());
        }
    }

    private URI replaceWithNew(InetSocketAddress address, URI uri) {
        String originalUri = uri.toString();
        String newUri = (originalUri.split(":")[0] + "://")
                + address.getHostString() + ":"
                + address.getPort()
                + uri.getRawPath();
        if (uri.getRawQuery() != null) {
            newUri += "?" + uri.getRawQuery();
        }
        return URI.create(newUri);
    }

    @Override
    public Future<?> apply(ClientRequest jerseyRequest, AsyncConnectorCallback callback) {
        CompletableFuture<Response> responseFuture = retryOrTimeOut(jerseyRequest);
        responseFuture.whenComplete(((response, throwable) -> {
            if (throwable != null) {
                callback.failure(throwable);
            } else {
                ClientResponse jerseyResponse =
                        new ClientResponse(Status.fromStatusCode(response.getStatusCode()), jerseyRequest);
                jerseyResponse.setStatusInfo(new jakarta.ws.rs.core.Response.StatusType() {
                    @Override
                    public int getStatusCode() {
                        return response.getStatusCode();
                    }

                    @Override
                    public Status.Family getFamily() {
                        return Status.Family.familyOf(response.getStatusCode());
                    }

                    @Override
                    public String getReasonPhrase() {
                        if (response.hasResponseBody()) {
                            return response.getResponseBody();
                        }
                        return response.getStatusText();
                    }
                });
                response.getHeaders().forEach(e -> jerseyResponse.header(e.getKey(), e.getValue()));
                if (response.hasResponseBody()) {
                    jerseyResponse.setEntityStream(response.getResponseBodyAsStream());
                }
                try {
                    callback.response(jerseyResponse);
                } catch (Exception ex) {
                    log.error().exception(ex).attr("response", jerseyResponse)
                            .log("Failed to handle the http response");
                }
            }
        }));
        return responseFuture;
    }

    private CompletableFuture<Response> retryOrTimeOut(ClientRequest request) {
        try {
            validateRequestPath(request.getUri());
        } catch (IllegalArgumentException e) {
            return FutureUtil.failedFuture(e);
        }
        final CompletableFuture<Response> resultFuture = new CompletableFuture<>();
        // The deadline and the timeout start before the first attempt, which can block this thread, e.g. to resolve
        // the host name. AsyncHttpClient times out each attempt after the same duration, on its own timer, which can
        // fire before ours: once the deadline has passed, a failed attempt is not retried
        final BooleanSupplier requestTimedOut;
        if (requestTimeout != null) {
            long deadlineNanos = nanoTime() + requestTimeout.toNanos();
            requestTimedOut = () -> nanoTime() - deadlineNanos >= 0;
            FutureUtil.addTimeoutHandling(resultFuture, requestTimeout, delayer, () -> REQUEST_TIMEOUT_EXCEPTION);
        } else {
            requestTimedOut = () -> false;
        }
        int retries = retriesDisabled(request) ? 0 : maxRetries;
        retryOperation(resultFuture, () -> oneShot(serviceNameResolver.resolveHost(), request), retries,
                requestTimedOut);
        return resultFuture;
    }

    /**
     * @return the current time of the clock that request deadlines are measured with, in nanoseconds
     */
    @VisibleForTesting
    long nanoTime() {
        return System.nanoTime();
    }

    // TODO: There are problems with this solution since AsyncHttpClient already contains logic to retry requests.
    // This solution doesn't contain backoff handling.
    private <T> void retryOperation(
            final CompletableFuture<T> resultFuture,
            final Supplier<CompletableFuture<T>> operation,
            final int retries,
            final BooleanSupplier requestTimedOut) {

        if (!resultFuture.isDone()) {
            final CompletableFuture<T> operationFuture = operation.get();

            operationFuture.whenComplete(
                    (t, throwable) -> {
                        if (throwable != null) {
                            throwable = FutureUtil.unwrapCompletionException(throwable);
                            if (throwable instanceof CancellationException) {
                                resultFuture.completeExceptionally(
                                        new RetryException("Operation future was cancelled.", throwable));
                            } else if (throwable instanceof MaxRedirectException) {
                                // don't retry on max redirect
                                resultFuture.completeExceptionally(throwable);
                            } else if (requestTimedOut.getAsBoolean()) {
                                log.debug().exception(throwable)
                                        .log("Request timeout has elapsed. Failing the operation instead of retrying");
                                resultFuture.completeExceptionally(REQUEST_TIMEOUT_EXCEPTION);
                            } else {
                                if (retries > 0) {
                                    log.debug().attr("remainingRetries", retries)
                                            .log("Retrying operation");
                                    retryOperation(
                                            resultFuture,
                                            operation,
                                            retries - 1,
                                            requestTimedOut);
                                } else {
                                    log.debug().exception(throwable)
                                            .log("Number of retries has been exhausted. Failing the operation");
                                    resultFuture.completeExceptionally(
                                            new RetryException("Could not complete the operation. Number of retries "
                                                    + "has been exhausted. Failed reason: " + throwable.getMessage(),
                                                    throwable));
                                }
                            }
                        } else {
                            resultFuture.complete(t);
                        }
                    });

            resultFuture.whenComplete(
                    (t, throwable) -> operationFuture.cancel(false));
        }
    }

    /**
     * Retry Exception.
     */
    public static class RetryException extends Exception {
        public RetryException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static class MaxRedirectException extends Exception {
        public MaxRedirectException(String msg) {
            super(msg, null, true, false);
        }
    }

    private static boolean retriesDisabled(ClientRequest request) {
        return Boolean.TRUE.equals(request.getProperty(DISABLE_RETRIES));
    }

    protected CompletableFuture<Response> oneShot(InetSocketAddress host, ClientRequest request) {
        Request preparedRequest;
        try {
            preparedRequest = prepareRequest(host, request);
        } catch (IOException e) {
            return FutureUtil.failedFuture(e);
        }
        if (retriesDisabled(request)) {
            // AsyncHttpClient also retries below Jersey. Its onRetry hook can veto a transport replay.
            return executeRequest(preparedRequest, () -> new AsyncCompletionHandlerBase() {
                @Override
                public void onRetry() {
                    throw new IllegalStateException("Transport retries disabled for this request");
                }
            });
        }
        return executeRequest(preparedRequest);
    }

    public CompletableFuture<Response> executeRequest(Request request) {
        return executeRequest(request, () -> new AsyncCompletionHandlerBase());
    }

    public CompletableFuture<Response> executeRequest(Request request,
                                                      Supplier<AsyncHandler<Response>> handlerSupplier) {
        return executeRequest(request, handlerSupplier, 0);
    }

    private CompletableFuture<Response> executeRequest(Request request,
                                                       Supplier<AsyncHandler<Response>> handlerSupplier,
                                                       int redirectCount) {
        int maxRedirects = httpClient.getConfig().getMaxRedirects();
        if (redirectCount > maxRedirects) {
            return FutureUtil.failedFuture(
                    new MaxRedirectException("Maximum redirect reached: " + maxRedirects + " uri:" + request.getUri()));
        }
        CompletableFuture<Response> responseFuture;
        if (maxConnectionsPerHost > 0) {
            String hostAndPort = request.getUri().getHost() + ":" + request.getUri().getPort();
            ConcurrencyReducer<Response> responseConcurrencyReducer = concurrencyReducers.computeIfAbsent(hostAndPort,
                    h -> ConcurrencyReducer.create(maxConnectionsPerHost, DEFAULT_MAX_QUEUE_SIZE_PER_HOST));
            responseFuture = responseConcurrencyReducer.add(() -> doExecuteRequest(request, handlerSupplier));
        } else {
            responseFuture = doExecuteRequest(request, handlerSupplier);
        }
        // Cancelling the composed future only reaches the first hop, which has already completed once a redirect
        // is being followed. The hop that follows is tracked here so that cancellation or a timeout reaches it as
        // well, including while it is still queued for its own host's permit. REDIRECT_ABANDONED marks a composed
        // future that completed first, so a hop created concurrently with that is cancelled as soon as it exists.
        AtomicReference<CompletableFuture<Response>> nextHop = new AtomicReference<>();
        CompletableFuture<Response> futureWithRedirect = responseFuture.thenCompose(response -> {
            if (followRedirects && isRedirectStatusCode(response.getStatusCode())) {
                CompletableFuture<Response> redirect =
                        executeRedirect(request, response, handlerSupplier, redirectCount);
                if (!nextHop.compareAndSet(null, redirect)) {
                    redirect.cancel(false);
                }
                return redirect;
            }
            return CompletableFuture.completedFuture(response);
        });
        futureWithRedirect.whenComplete((response, throwable) -> {
            // propagate cancellation or timeout to the original response future and to the redirect hop, if any
            responseFuture.cancel(false);
            CompletableFuture<Response> redirect = nextHop.getAndSet(REDIRECT_ABANDONED);
            if (redirect != null) {
                redirect.cancel(false);
            }
        });
        return futureWithRedirect;
    }

    private CompletableFuture<Response> executeRedirect(Request request, Response response,
                                                        Supplier<AsyncHandler<Response>> handlerSupplier,
                                                        int redirectCount) {
        String originalMethod = request.getMethod();
        int statusCode = response.getStatusCode();
        boolean switchToGet = !originalMethod.equals(GET)
                && !originalMethod.equals(OPTIONS) && !originalMethod.equals(HEAD) && (
                statusCode == MOVED_PERMANENTLY_301 || statusCode == SEE_OTHER_303 || statusCode == FOUND_302);
        boolean keepBody = statusCode == TEMPORARY_REDIRECT_307 || statusCode == PERMANENT_REDIRECT_308;
        String location = response.getHeader(HttpHeaders.LOCATION);
        Uri newUri = Uri.create(request.getUri(), location);
        BoundRequestBuilder builder = httpClient.prepareRequest(request);
        if (switchToGet) {
            builder.setMethod(GET);
        }
        if (this.nameResolver != null) {
            builder.setNameResolver(this.nameResolver);
        }
        builder.setUri(newUri);
        if (keepBody) {
            builder.setCharset(request.getCharset());
            if (isNonEmpty(request.getFormParams())) {
                builder.setFormParams(request.getFormParams());
            } else if (request.getStringData() != null) {
                builder.setBody(request.getStringData());
            } else if (request.getByteData() != null) {
                builder.setBody(request.getByteData());
            } else if (request.getByteBufferData() != null) {
                builder.setBody(request.getByteBufferData());
            } else if (request.getBodyGenerator() != null) {
                builder.setBody(request.getBodyGenerator());
            } else if (isNonEmpty(request.getBodyParts())) {
                builder.setBodyParts(request.getBodyParts());
            }
        } else {
            builder.resetFormParams();
            builder.resetNonMultipartData();
            builder.resetMultipartData();
            io.netty.handler.codec.http.HttpHeaders headers = new DefaultHttpHeaders();
            headers.add(request.getHeaders());
            headers.remove(HttpHeaders.CONTENT_LENGTH);
            headers.remove(HttpHeaders.CONTENT_TYPE);
            headers.remove(HttpHeaders.CONTENT_ENCODING);
            builder.setHeaders(headers);
        }
        return executeRequest(builder.build(), handlerSupplier, redirectCount + 1);
    }

    private static boolean isRedirectStatusCode(int statusCode) {
        return statusCode == MOVED_PERMANENTLY_301 || statusCode == FOUND_302 || statusCode == SEE_OTHER_303
                || statusCode == TEMPORARY_REDIRECT_307 || statusCode == PERMANENT_REDIRECT_308;
    }

    private CompletableFuture<Response> doExecuteRequest(Request request,
                                                         Supplier<AsyncHandler<Response>> handlerSupplier) {
        ListenableFuture<Response> responseFuture =
                httpClient.executeRequest(request, handlerSupplier.get());
        CompletableFuture<Response> completableFuture = responseFuture.toCompletableFuture();
        completableFuture.whenComplete((response, throwable) -> {
            throwable = FutureUtil.unwrapCompletionException(throwable);
            if (throwable instanceof CancellationException || throwable instanceof TimeoutException) {
                // abort the request if the future is cancelled or timed out
                responseFuture.abort(throwable);
            }
        });
        return completableFuture;
    }

    private Request prepareRequest(InetSocketAddress host, ClientRequest request) throws IOException {
        ClientRequest currentRequest = new ClientRequest(request);
        URI newUri = replaceWithNew(host, currentRequest.getUri());
        currentRequest.setUri(newUri);

        BoundRequestBuilder builder =
                httpClient.prepare(currentRequest.getMethod(), currentRequest.getUri().toString());

        if (this.nameResolver != null) {
            builder.setNameResolver(this.nameResolver);
        }
        if (currentRequest.hasEntity()) {
            ByteArrayOutputStream outStream = new ByteArrayOutputStream();
            currentRequest.setStreamProvider(contentLength -> outStream);
            currentRequest.writeEntity();
            builder.setBody(outStream.toByteArray());
        }

        currentRequest.getHeaders().forEach((key, headers) -> {
            if (!HttpHeaders.USER_AGENT.equals(key)) {
                builder.addHeader(key, headers);
            }
        });

        if (acceptGzipCompression) {
            builder.setHeader(HttpHeaders.ACCEPT_ENCODING, "gzip");
        }

        return builder.build();
    }

    @Override
    public String getName() {
        return "Pulsar-Admin";
    }

    /**
     * Configure SOCKS5 proxy for the underlying Netty-based async-http-client if
     * {@link ClientConfigurationData#getSocks5ProxyAddress()} is set. The configuration keys
     * (socks5ProxyAddress / socks5ProxyUsername / socks5ProxyPassword) are shared with the
     * pulsar-client module so that admin and client behave consistently.
     *
     * <p>async-http-client's {@link ProxyServer} with {@link ProxyType#SOCKS_V5} is backed by
     * Netty's {@code Socks5ProxyHandler}, which is injected into the channel pipeline when
     * establishing a new connection.
     */
    @VisibleForTesting
    static void configureSocks5ProxyIfNeeded(DefaultAsyncHttpClientConfig.Builder confBuilder,
                                             ClientConfigurationData conf) {
        if (conf == null) {
            return;
        }
        InetSocketAddress socks5Address = conf.getSocks5ProxyAddress();
        if (socks5Address == null) {
            return;
        }
        if (!conf.getSocks5ProxyScope().appliesToHttp()) {
            return;
        }
        ProxyServer.Builder proxyBuilder =
                new ProxyServer.Builder(socks5Address.getHostString(), socks5Address.getPort())
                        .setProxyType(ProxyType.SOCKS_V5);
        String socks5Username = conf.getSocks5ProxyUsername();
        if (StringUtils.isNotBlank(socks5Username)) {
            Realm realm = new Realm.Builder(socks5Username, conf.getSocks5ProxyPassword())
                    .setScheme(Realm.AuthScheme.BASIC)
                    .build();
            proxyBuilder.setRealm(realm);
        }
        confBuilder.setProxyServer(proxyBuilder.build());
        log.info().attr("proxy", socks5Address).log("Pulsar admin client is using SOCKS5 proxy");
    }

    @Override
    public void close() {
        try {
            httpClient.close();
            delayer.shutdownNow();
            // PIP-478 (new TLS path): release the CLIENT_DEFAULT subscription, close the factory and
            // stop its rotation executor (all no-ops when the admin URL is not https).
            if (tlsFactorySubscription != null) {
                tlsFactorySubscription.dispose();
            }
            // The subscription above is this connector's own either way; the handle knows whether the factory
            // and its executor are ours to release, so this is a no-op when they are borrowed.
            tlsFactoryOwnership.close();
            if (createdEventLoopGroup && eventLoopGroup != null && !eventLoopGroup.isShutdown()) {
                eventLoopGroup.shutdownGracefully();
            }
        } catch (IOException e) {
            log.warn().exception(e).log("Failed to close http client");
        }
    }

    @Data
    private static class SharedResourceHolder {
        static final SharedResourceHolder EMPTY = new SharedResourceHolder(null, null, false);

        final NameResolver<InetAddress> nameResolver;
        final EventLoopGroup eventLoopGroup;
        final boolean createEventLoop;

        SharedResourceHolder(NameResolver<InetAddress> nameResolver,
                             EventLoopGroup eventLoopGroup,
                             boolean createEventLoop) {
            this.nameResolver = nameResolver;
            this.eventLoopGroup = eventLoopGroup;
            this.createEventLoop = createEventLoop;
        }
    }

}
