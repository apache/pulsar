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

import static org.apache.pulsar.client.util.MathUtils.signSafeMod;
import static org.apache.pulsar.common.util.netty.ChannelFutures.toCompletableFuture;
import com.google.common.annotations.VisibleForTesting;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelException;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.resolver.AddressResolver;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.netty.util.concurrent.ScheduledFuture;
import io.opentelemetry.api.common.Attributes;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.Builder;
import lombok.CustomLog;
import lombok.NonNull;
import lombok.Value;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.InvalidServiceURL;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.apache.pulsar.tls.PulsarTlsFactory;

@CustomLog
public class ConnectionPool implements AutoCloseable {

    public static final int IDLE_DETECTION_INTERVAL_SECONDS_MIN = 15;

    protected final ConcurrentMap<Key, CompletableFuture<ClientCnx>> pool;

    // Every channel the pool has opened, including connections still being established or in the Pulsar handshake,
    // which the pool only holds as pending futures. Closed channels leave the group, and a channel added after close()
    // is closed right away.
    private final ChannelGroup channels = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);

    // Set by close(), after which getConnection() fails. The client shuts down its event loop after closing the pool,
    // and once that loop has terminated a new connection would never complete: the address resolver completes its
    // future through a task on the loop, which the loop rejects, and Netty drops the notification.
    private volatile boolean closed;

    private final Bootstrap bootstrap;
    private final PulsarChannelInitializer channelInitializerHandler;
    private final ClientConfigurationData clientConfig;
    private final EventLoopGroup eventLoopGroup;
    private final int maxConnectionsPerHosts;
    private final boolean isSniProxy;

    protected final AddressResolver<InetSocketAddress> addressResolver;
    private DnsResolverGroupImpl dnsResolverGroup;
    private final boolean shouldCloseDnsResolver;


    /** Maximum idle time, released if exceeded. **/
    @VisibleForTesting
    int connectionMaxIdleSeconds;
    /** How often to check for idle connections. **/
    private int idleDetectionIntervalSeconds;
    /** Do you want to automatically clean up unused connections. **/
    private boolean autoReleaseIdleConnectionsEnabled;
    /** Async release useless connections task. **/
    private ScheduledFuture<?> asyncReleaseUselessConnectionsTask;

    private final Counter connectionsTcpFailureCounter;
    private final Counter connectionsHandshakeFailureCounter;

    @Value
    private static class Key {
        InetSocketAddress logicalAddress;
        InetSocketAddress physicalAddress;
        int randomKey;
    }

    public ConnectionPool(InstrumentProvider instrumentProvider,
                          ClientConfigurationData conf, EventLoopGroup eventLoopGroup,
                          ScheduledExecutorService scheduledExecutorService) throws PulsarClientException {
        this(instrumentProvider, conf, eventLoopGroup, null, scheduledExecutorService);
    }

    public ConnectionPool(InstrumentProvider instrumentProvider,
                          ClientConfigurationData conf, EventLoopGroup eventLoopGroup,
                          Supplier<ClientCnx> clientCnxSupplier,
                          ScheduledExecutorService scheduledExecutorService) throws PulsarClientException {
        this(instrumentProvider, conf, eventLoopGroup, clientCnxSupplier, Optional.empty(),
                scheduledExecutorService);
    }

    @Builder(builderClassName = "ConnectionPoolBuilder")
    public ConnectionPool(@NonNull InstrumentProvider instrumentProvider,
                          @NonNull ClientConfigurationData conf, @NonNull EventLoopGroup eventLoopGroup,
                          Supplier<ClientCnx> clientCnxSupplier,
                          @NonNull Optional<Supplier<AddressResolver<InetSocketAddress>>> addressResolverSupplier,
                          ScheduledExecutorService scheduledExecutorService)
            throws PulsarClientException {
        if (clientCnxSupplier == null) {
            clientCnxSupplier = () -> new ClientCnx(instrumentProvider, conf, eventLoopGroup);
        }
        this.eventLoopGroup = eventLoopGroup;
        this.clientConfig = conf;
        this.maxConnectionsPerHosts = conf.getConnectionsPerBroker();
        boolean sniProxyExpected = clientConfig.getProxyProtocol() != null
                && StringUtils.isNotBlank(clientConfig.getProxyServiceUrl());
        this.isSniProxy = clientConfig.isUseTls() && sniProxyExpected;
        if (!this.isSniProxy && sniProxyExpected) {
            log.warn("Disabling SNI proxy because tls is not enabled");
        }

        pool = new ConcurrentHashMap<>();
        bootstrap = new Bootstrap();
        bootstrap.group(eventLoopGroup);
        bootstrap.channel(EventLoopUtil.getClientSocketChannelClass(eventLoopGroup));

        bootstrap.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, conf.getConnectionTimeoutMs());
        bootstrap.option(ChannelOption.TCP_NODELAY, conf.isUseTcpNoDelay());
        bootstrap.option(ChannelOption.ALLOCATOR, PulsarByteBufAllocator.DEFAULT);

        try {
            channelInitializerHandler = new PulsarChannelInitializer(conf, clientCnxSupplier,
                    scheduledExecutorService);
            bootstrap.handler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel ch) {
                    ch.pipeline().addLast(channelInitializerHandler);
                    // Added on the channel's event loop as it registers the channel, so that a channel added after
                    // close() is closed while the loop still runs. The caller of bootstrap.register() can resume
                    // after the loop has terminated, when the loop would reject the close.
                    channels.add(ch);
                }
            });
        } catch (Exception e) {
            log.error("Failed to create channel initializer");
            throw new PulsarClientException(e);
        }

        this.shouldCloseDnsResolver = !addressResolverSupplier.isPresent();
        this.addressResolver =
                addressResolverSupplier.orElseGet(() -> createAddressResolver(conf, eventLoopGroup)).get();
        // Auto release useless connections. see: https://github.com/apache/pulsar/issues/15516.
        this.connectionMaxIdleSeconds = conf.getConnectionMaxIdleSeconds();
        this.autoReleaseIdleConnectionsEnabled = connectionMaxIdleSeconds > 0;
        if (autoReleaseIdleConnectionsEnabled) {
            // Start async task for release useless connections.
            this.idleDetectionIntervalSeconds = connectionMaxIdleSeconds;
            if (this.idleDetectionIntervalSeconds < IDLE_DETECTION_INTERVAL_SECONDS_MIN){
                log.warn("Connection idle detect interval seconds default same as max idle seconds, but max idle"
                                + " seconds less than " + IDLE_DETECTION_INTERVAL_SECONDS_MIN + ", to avoid checking"
                                + " connection status too much, use default value : "
                                + IDLE_DETECTION_INTERVAL_SECONDS_MIN);
                this.idleDetectionIntervalSeconds = IDLE_DETECTION_INTERVAL_SECONDS_MIN;
            }
            asyncReleaseUselessConnectionsTask = eventLoopGroup.scheduleWithFixedDelay(() -> {
                try {
                    doMarkAndReleaseUselessConnections();
                } catch (Exception e) {
                    log.error().exception(e).log("Auto release useless connections failure.");
                }
            }, idleDetectionIntervalSeconds, idleDetectionIntervalSeconds, TimeUnit.SECONDS);
        }

        connectionsTcpFailureCounter =
                instrumentProvider.newCounter("pulsar.client.connection.failed", Unit.Connections,
                        "The number of failed connection attempts", null,
                        Attributes.builder().put("pulsar.failure.type", "tcp-failed").build());
        connectionsHandshakeFailureCounter = instrumentProvider.newCounter("pulsar.client.connection.failed",
                Unit.Connections, "The number of failed connection attempts", null,
                Attributes.builder().put("pulsar.failure.type", "handshake").build());
    }

    /**
     * Swap the client TLS factory that NEW connections build their {@code SslContext} from (PIP-478).
     * AutoClusterFailover rebuilds the factory from the updated {@link ClientConfigurationData} so per-target
     * trust roots / TLS identity reach connections established after the switch; existing connections keep
     * their factory.
     *
     * @param factory the rebuilt factory
     */
    void updateClientTlsFactory(PulsarTlsFactory factory) {
        channelInitializerHandler.setClientTlsFactory(factory);
    }

    @VisibleForTesting
    PulsarChannelInitializer getChannelInitializerHandler() {
        return channelInitializerHandler;
    }

    private Supplier<AddressResolver<InetSocketAddress>> createAddressResolver(ClientConfigurationData conf,
                                                                               EventLoopGroup eventLoopGroup) {
        if (dnsResolverGroup == null) {
            dnsResolverGroup = new DnsResolverGroupImpl(conf);
        }
        return () -> dnsResolverGroup.createAddressResolver(eventLoopGroup);
    }

    private static final Random random = new Random();

    /**
     * Connection key of the TC assignments watch. {@link #genRandomKeyToSelectCon()} only returns -1 or a value in
     * [0, connectionsPerBroker), so no producer, consumer or lookup shares this connection.
     */
    static final int TC_WATCH_CONNECTION_KEY = -2;

    public int genRandomKeyToSelectCon() {
        if (maxConnectionsPerHosts == 0) {
            return -1;
        }
        return signSafeMod(random.nextInt(), maxConnectionsPerHosts);
    }

    public CompletableFuture<ClientCnx> getConnection(final ServiceNameResolver serviceNameResolver) {
        InetSocketAddress address = serviceNameResolver.resolveHost();
        CompletableFuture<ClientCnx> clientCnxCompletableFuture = getConnection(address);
        clientCnxCompletableFuture.whenComplete(
                (__, throwable) -> serviceNameResolver.markHostAvailability(address, throwable == null));
        return clientCnxCompletableFuture;
    }

    public CompletableFuture<ClientCnx> getConnection(final InetSocketAddress address) {
        if (maxConnectionsPerHosts == 0) {
            return getConnection(address, address, -1);
        }
        return getConnection(address, address, signSafeMod(random.nextInt(), maxConnectionsPerHosts));
    }

    void closeAllConnections() {
        pool.values().forEach(future -> {
            if (future.isDone()) {
                if (!future.isCompletedExceptionally()) {
                    // Connection was already created successfully, the join will not throw any exception
                    future.join().close();
                } else {
                    // If the future already failed, there's nothing we have to do
                }
            } else {
                // The future is still pending: just register to make sure it gets closed if the operation will
                // succeed
                future.thenAccept(ClientCnx::close);
            }
        });
    }
            /**
     * Get a connection from the pool.
     * <p>
     * The connection can either be created or be coming from the pool itself.
     * <p>
     * When specifying multiple addresses, the logicalAddress is used as a tag for the broker, while the physicalAddress
     * is where the connection is actually happening.
     * <p>
     * These two addresses can be different when the client is forced to connect through a proxy layer. Essentially, the
     * pool is using the logical address as a way to decide whether to reuse a particular connection.
     *
     * @param logicalAddress
     *            the address to use as the broker tag
     * @param physicalAddress
     *            the real address where the TCP connection should be made
     * @return a future that will produce the ClientCnx object, failed with
     *         {@link PulsarClientException.AlreadyClosedException} once the pool is closed
     */
    public CompletableFuture<ClientCnx> getConnection(InetSocketAddress logicalAddress,
            InetSocketAddress physicalAddress, final int randomKey) {
        if (closed) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Connection pool already closed"));
        }
        if (maxConnectionsPerHosts == 0) {
            // Disable pooling
            return createConnection(new Key(logicalAddress, physicalAddress, -1));
        }
        Key key = new Key(logicalAddress, physicalAddress, randomKey);
        CompletableFuture<ClientCnx> completableFuture = pool.computeIfAbsent(key, k -> createConnection(key));
        if (completableFuture.isCompletedExceptionally()) {
            // we cannot cache a failed connection, so we remove it from the pool
            // there is a race condition in which
            // cleanupConnection is called before caching this result
            // and so the clean up fails
            pool.remove(key, completableFuture);
            return completableFuture;
        }

        return completableFuture.thenCompose(clientCnx -> {
            // If connection already release, create a new one.
            if (clientCnx.getIdleState().isReleased()) {
                pool.remove(key, completableFuture);
                return pool.computeIfAbsent(key, k -> createConnection(key));
            }
            // Try use exists connection.
            if (clientCnx.getIdleState().tryMarkUsingAndClearIdleTime()) {
                return CompletableFuture.completedFuture(clientCnx);
            } else {
                // If connection already release, create a new one.
                pool.remove(key, completableFuture);
                return pool.computeIfAbsent(key, k -> createConnection(key));
            }
        });
    }

    private CompletableFuture<ClientCnx> createConnection(Key key) {
            log.debug().attr("logicalAddress", key.logicalAddress)
                    .log("Connection was not found in cache for logical address");

        final CompletableFuture<ClientCnx> cnxFuture = new CompletableFuture<>();
        // Trigger async connect to broker
        createConnection(key.logicalAddress, key.physicalAddress).thenAccept(channel -> {
            log.info().attr("channel", channel).log("Connected to server");

            channel.closeFuture().addListener(v -> {
                // Remove connection from pool when it gets closed
                    log.debug().attr("pool", v).log("Removing closed connection from pool");
                pool.remove(key, cnxFuture);
            });

            // We are connected to broker, but need to wait until the connect/connected handshake is
            // complete
            final ClientCnx cnx = (ClientCnx) channel.pipeline().get("handler");
            if (!channel.isActive() || cnx == null) {
                    log.debug().attr("channel", channel)
                            .log("Connection was already closed by the time we got notified");
                cnxFuture.completeExceptionally(new ChannelException("Connection already closed"));
                return;
            }

            cnx.connectionFuture().thenRun(() -> {
                    log.debug().attr("channel", cnx.channel()).log("Connection handshake completed");
                cnxFuture.complete(cnx);
            }).exceptionally(exception -> {
                connectionsHandshakeFailureCounter.increment();
                log.warn().attr("channel", cnx.channel())
                        .exceptionMessage(exception)
                        .log("Connection handshake failed");
                cnxFuture.completeExceptionally(exception);
                // this cleanupConnection may happen before that the
                // CompletableFuture is cached into the "pool" map,
                // it is not enough to clean it here, we need to clean it
                // in the "pool" map when the CompletableFuture is cached
                pool.remove(key, cnxFuture);
                cnx.ctx().close();
                return null;
            });
        }).exceptionally(exception -> {
            connectionsTcpFailureCounter.increment();
            log.warn().attr("physicalAddress", key.physicalAddress)
                    .exceptionMessage(exception)
                    .log("Failed to open connection to");
            try {
                // Not on this thread: a connect that fails right away gets here inside the pool.computeIfAbsent()
                // that is adding the connection, where removing it would be a recursive update
                eventLoopGroup.execute(() -> {
                    pool.remove(key, cnxFuture);
                    cnxFuture.completeExceptionally(new PulsarClientException(exception));
                });
            } catch (RejectedExecutionException e) {
                // The event loop has terminated, as when the client shuts down. Fail the future here, but leave it
                // in the pool for the same reason: getConnection() drops a failed future it finds there.
                cnxFuture.completeExceptionally(new PulsarClientException(exception));
            }
            return null;
        });

        return cnxFuture;
    }

    /**
     * Resolve DNS asynchronously and attempt to connect to any IP address returned by DNS server.
     */
    private CompletableFuture<Channel> createConnection(InetSocketAddress logicalAddress,
                                                        InetSocketAddress unresolvedPhysicalAddress) {
        CompletableFuture<List<InetSocketAddress>> resolvedAddress;
        try {
            if (isSniProxy) {
                URI proxyURI = new URI(clientConfig.getProxyServiceUrl());
                resolvedAddress =
                        resolveName(InetSocketAddress.createUnresolved(proxyURI.getHost(), proxyURI.getPort()));
            } else {
                resolvedAddress = resolveName(unresolvedPhysicalAddress);
            }
            return resolvedAddress.thenCompose(
                    inetAddresses -> connectToResolvedAddresses(
                            logicalAddress,
                            unresolvedPhysicalAddress,
                            inetAddresses.iterator(),
                            isSniProxy ? unresolvedPhysicalAddress : null)
            );
        } catch (URISyntaxException e) {
            log.error().attr("url", clientConfig.getProxyServiceUrl()).exception(e).log("Invalid Proxy url");
            return FutureUtil
                    .failedFuture(new InvalidServiceURL("Invalid url " + clientConfig.getProxyServiceUrl(), e));
        }
    }

    /**
     * Try to connect to a sequence of IP addresses until a successful connection can be made, or fail if no
     * address is working.
     */
    private CompletableFuture<Channel> connectToResolvedAddresses(InetSocketAddress logicalAddress,
                                                                  InetSocketAddress unresolvedPhysicalAddress,
                                                                  Iterator<InetSocketAddress> resolvedPhysicalAddress,
                                                                  InetSocketAddress sniHost) {
        CompletableFuture<Channel> future = new CompletableFuture<>();

        // Successfully connected to server
        connectToAddress(logicalAddress, resolvedPhysicalAddress.next(), unresolvedPhysicalAddress, sniHost)
                .thenAccept(future::complete)
                .exceptionally(exception -> {
                    if (resolvedPhysicalAddress.hasNext()) {
                        // Try next IP address
                        connectToResolvedAddresses(logicalAddress, unresolvedPhysicalAddress,
                                resolvedPhysicalAddress, sniHost)
                                .thenAccept(future::complete)
                                .exceptionally(ex -> {
                                    // This is already unwinding the recursive call
                                    future.completeExceptionally(ex);
                                    return null;
                                });
                    } else {
                        // Failed to connect to any IP address
                        future.completeExceptionally(exception);
                    }
                    return null;
                });

        return future;
    }

    CompletableFuture<List<InetSocketAddress>> resolveName(InetSocketAddress unresolvedAddress) {
        CompletableFuture<List<InetSocketAddress>> future = new CompletableFuture<>();
        addressResolver.resolveAll(unresolvedAddress).addListener((Future<List<InetSocketAddress>> resolveFuture) -> {
            if (resolveFuture.isSuccess()) {
                future.complete(resolveFuture.get());
            } else {
                future.completeExceptionally(resolveFuture.cause());
            }
        });
        return future;
    }

    /**
     * Attempt to establish a TCP connection to an already resolved single IP address.
     */
    private CompletableFuture<Channel> connectToAddress(InetSocketAddress logicalAddress,
                                                        InetSocketAddress physicalAddress,
                                                        InetSocketAddress unresolvedPhysicalAddress,
                                                        InetSocketAddress sniHost) {
        if (clientConfig.isUseTls()) {
            return toCompletableFuture(bootstrap.register())
                    .thenCompose(channel -> channelInitializerHandler
                            .initTls(channel, sniHost != null ? sniHost : physicalAddress))
                    .thenCompose(channelInitializerHandler::initSocks5IfConfig)
                    .thenCompose(ch ->
                            channelInitializerHandler.initializeClientCnx(ch, logicalAddress,
                                    unresolvedPhysicalAddress))
                    .thenCompose(channel -> connectToPhysicalAddress(channel, physicalAddress));
        } else {
            return toCompletableFuture(bootstrap.register())
                    .thenCompose(channelInitializerHandler::initSocks5IfConfig)
                    .thenCompose(ch ->
                            channelInitializerHandler.initializeClientCnx(ch, logicalAddress,
                                    unresolvedPhysicalAddress))
                    .thenCompose(channel -> connectToPhysicalAddress(channel, physicalAddress));
        }
    }

    protected CompletableFuture<Channel> connectToPhysicalAddress(Channel channel, InetSocketAddress physicalAddress) {
        return toCompletableFuture(channel.connect(physicalAddress));
    }

    public void releaseConnection(ClientCnx cnx) {
        if (maxConnectionsPerHosts == 0) {
            //Disable pooling
            if (cnx.channel().isActive()) {
                    log.debug("close connection due to pooling disabled.");
                cnx.close();
            }
        }
    }

    @Override
    public void close() throws Exception {
        closed = true;
        closeAllConnections();
        // Also closes the connections that closeAllConnections() can only close once they are established
        channels.close();
        if (shouldCloseDnsResolver) {
            addressResolver.close();
        }
        if (dnsResolverGroup != null) {
            dnsResolverGroup.close();
        }
        if (asyncReleaseUselessConnectionsTask != null && !asyncReleaseUselessConnectionsTask.isCancelled()) {
            asyncReleaseUselessConnectionsTask.cancel(false);
        }
    }

    @VisibleForTesting
    int getPoolSize() {
        return pool.size();
    }

    public void doMarkAndReleaseUselessConnections(){
        if (!autoReleaseIdleConnectionsEnabled){
            return;
        }
        List<Runnable> releaseIdleConnectionTaskList = new ArrayList<>();
        for (Map.Entry<Key,  CompletableFuture<ClientCnx>> entry : pool.entrySet()) {
                CompletableFuture<ClientCnx> future = entry.getValue();
                // Ensure connection has been connected.
                if (!future.isDone()) {
                    continue;
                }
                if (future.isCompletedExceptionally()) {
                    continue;
                }
                final ClientCnx clientCnx = future.join();
                if (clientCnx == null) {
                    continue;
                }
                // Detect connection idle-stat.
                clientCnx.getIdleState().doIdleDetect(connectionMaxIdleSeconds);
                // Try release useless connection.
                if (clientCnx.getIdleState().isReleasing()) {
                    releaseIdleConnectionTaskList.add(() -> {
                        if (clientCnx.getIdleState().tryMarkReleasedAndCloseConnection()) {
                            pool.remove(entry.getKey(), future);
                        }
                    });
                }
            }
        // Do release idle connections.
        releaseIdleConnectionTaskList.forEach(Runnable::run);
    }

    public Set<CompletableFuture<ClientCnx>> getConnections() {
        return Collections.unmodifiableSet(
                pool.values().stream().collect(Collectors.toSet()));
    }
}
