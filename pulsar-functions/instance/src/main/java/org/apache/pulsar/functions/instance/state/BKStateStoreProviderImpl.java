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
package org.apache.pulsar.functions.instance.state;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;
import static org.apache.bookkeeper.stream.protocol.ProtocolConstants.DEFAULT_STREAM_CONF;
import static org.apache.bookkeeper.stream.protocol.ProtocolConstants.ROOT_STORAGE_CONTAINER_ID;
import static org.apache.bookkeeper.stream.protocol.util.ProtoUtils.validateNamespaceName;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.api.StorageClient;
import org.apache.bookkeeper.api.kv.Table;
import org.apache.bookkeeper.clients.SimpleStorageClientImpl;
import org.apache.bookkeeper.clients.admin.SimpleStorageAdminClientImpl;
import org.apache.bookkeeper.clients.admin.StorageAdminClient;
import org.apache.bookkeeper.clients.config.StorageClientSettings;
import org.apache.bookkeeper.clients.exceptions.ClientException;
import org.apache.bookkeeper.clients.exceptions.InternalServerException;
import org.apache.bookkeeper.clients.exceptions.NamespaceNotFoundException;
import org.apache.bookkeeper.clients.exceptions.StreamNotFoundException;
import org.apache.bookkeeper.clients.impl.container.StorageContainerClientInterceptor;
import org.apache.bookkeeper.clients.utils.ClientResources;
import org.apache.bookkeeper.clients.utils.GrpcChannels;
import org.apache.bookkeeper.common.util.Backoff.Jitter;
import org.apache.bookkeeper.common.util.Backoff.Jitter.Type;
import org.apache.bookkeeper.stream.proto.NamespaceConfiguration;
import org.apache.bookkeeper.stream.proto.StorageType;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.storage.RootRangeServiceGrpc;
import org.apache.pulsar.functions.api.StateStore;
import org.apache.pulsar.functions.utils.FunctionCommon;

/**
 * The state store provider that provides bookkeeper table backed state stores.
 */
@CustomLog
public class BKStateStoreProviderImpl implements StateStoreProvider {

    /**
     * How long a connection to the table service may receive nothing while a request is waiting
     * on it, before the client sends a keepalive ping.
     *
     * <p>With {@link #DEFAULT_KEEPALIVE_TIMEOUT_MS} added, it is shorter than
     * {@link BKStateStoreImpl#DEFAULT_OPERATION_TIMEOUT_MS}, so that a dead connection is closed and
     * the requests waiting on it are retried before the blocking call gives up. A request whose call
     * gave up is still retried when its connection is closed, which could apply it twice if its
     * message is redelivered in the meantime.
     *
     * <p>This is shorter than the 5 minutes between pings that the bookies' gRPC server allows by
     * default. A bookie that answers the pings, but sends nothing else for several minutes while a
     * request is open, closes the connection with a {@code too_many_pings} error. On that error, gRPC
     * doubles the keepalive time of the channel.
     */
    static final long DEFAULT_KEEPALIVE_TIME_MS = TimeUnit.MINUTES.toMillis(2);
    /**
     * How long to wait for the answer to a keepalive ping before closing the connection.
     *
     * <p>On Linux, gRPC also sets it as the {@code TCP_USER_TIMEOUT} of the connection, which closes a
     * connection whose sent data has not been acknowledged for this long, without waiting for a ping.
     */
    static final long DEFAULT_KEEPALIVE_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(20);

    /**
     * Adds the root storage container id to the root range requests. The bookie routes a request by its
     * headers, and answers a root range request without this one with {@code NOT_FOUND}.
     *
     * <p>{@link SimpleStorageClientImpl} adds it only when it builds the channel itself. The table
     * requests must not have it, because they would be routed to the root container instead of the one
     * that has their key. They carry their own routing headers.
     */
    private static final ClientInterceptor ROOT_RANGE_REQUEST_INTERCEPTOR = new ClientInterceptor() {
        private final ClientInterceptor rootContainerInterceptor =
            new StorageContainerClientInterceptor(ROOT_STORAGE_CONTAINER_ID);

        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(MethodDescriptor<ReqT, RespT> method,
                                                                   CallOptions callOptions,
                                                                   Channel next) {
            if (method.getFullMethodName().startsWith(RootRangeServiceGrpc.SERVICE_NAME + "/")) {
                return rootContainerInterceptor.interceptCall(method, callOptions, next);
            }
            return next.newCall(method, callOptions);
        }
    };

    private String stateStorageServiceUrl;
    private Map<String, StorageClient> clients;
    private Map<String, ManagedChannel> channels;
    @VisibleForTesting
    long keepAliveTimeMs = DEFAULT_KEEPALIVE_TIME_MS;
    @VisibleForTesting
    long keepAliveTimeoutMs = DEFAULT_KEEPALIVE_TIMEOUT_MS;

    @Override
    public void init(Map<String, Object> config) throws Exception {
        stateStorageServiceUrl = (String) config.get(STATE_STORAGE_SERVICE_URL);
        clients = new HashMap<>();
        channels = new HashMap<>();
    }

    @VisibleForTesting
    StorageClient getStorageClient(String tenant, String namespace) {
        final String tableNs = FunctionCommon.getStateNamespace(tenant, namespace);

        StorageClient client = clients.get(tableNs);
        if (null != client) {
            return client;
        }

        StorageClientSettings settings = StorageClientSettings.newBuilder()
            .serviceUri(stateStorageServiceUrl)
            .enableServerSideRouting(true)
            .clientName("function-" + tableNs)
            // configure a maximum 2 minutes jitter backoff for accessing table service
            .backoffPolicy(Jitter.of(
                Type.EXPONENTIAL,
                100,
                2000,
                60
            ))
            .build();

        checkArgument(validateNamespaceName(tableNs), "Namespace name '%s' is invalid", tableNs);
        // The table client builds its channel without keepalive, so a connection to a bookie that
        // stopped responding without closing it would stay in use. Build the channel here with
        // keepalive, so that such a connection is closed and the client's retry opens a new one.
        ManagedChannel channel = GrpcChannels.createChannelBuilder(stateStorageServiceUrl, settings)
            .keepAliveTime(keepAliveTimeMs, TimeUnit.MILLISECONDS)
            .keepAliveTimeout(keepAliveTimeoutMs, TimeUnit.MILLISECONDS)
            .intercept(ROOT_RANGE_REQUEST_INTERCEPTOR)
            .build();
        StorageClient storageClient = new SimpleStorageClientImpl(
            tableNs, settings, ClientResources.create().scheduler(), channel);

        clients.put(tableNs, storageClient);
        channels.put(tableNs, channel);
        return storageClient;
    }

    private void createStateTable(String stateStorageServiceUrl,
                                  String tenant,
                                  String namespace,
                                  String name) throws Exception {
        createStateTable(() -> new SimpleStorageAdminClientImpl(
                StorageClientSettings.newBuilder().serviceUri(stateStorageServiceUrl).build(),
                ClientResources.create().scheduler()),
                tenant, namespace, name, TimeUnit.MINUTES.toMillis(1));
    }

    @VisibleForTesting
    void createStateTable(Supplier<StorageAdminClient> storageAdminClientSupplier,
                          String tenant,
                          String namespace,
                          String name,
                          long timeoutMs) throws Exception {
        final String tableNs = FunctionCommon.getStateNamespace(tenant, namespace);
        final String tableName = name;
        try (StorageAdminClient storageAdminClient = storageAdminClientSupplier.get()) {
            StreamConfiguration streamConf = new StreamConfiguration().copyFrom(DEFAULT_STREAM_CONF)
                .setInitialNumRanges(4)
                .setMinNumRanges(4)
                .setStorageType(StorageType.TABLE);
            Stopwatch elapsedWatch = Stopwatch.createStarted();

            Exception lastException = null;
            while (elapsedWatch.elapsed(TimeUnit.MILLISECONDS) < timeoutMs) {
                try {
                    // each call waits only for the time left of timeoutMs, so that a request that never
                    // completes can't block the instance from starting forever
                    result(storageAdminClient.getStream(tableNs, tableName),
                            remainingMs(elapsedWatch, timeoutMs), TimeUnit.MILLISECONDS);
                    return;
                } catch (TimeoutException te) {
                    lastException = te;
                    break;
                } catch (NamespaceNotFoundException nnfe) {
                    try {
                        NamespaceConfiguration nsConf = new NamespaceConfiguration();
                        nsConf.setDefaultStreamConf().copyFrom(streamConf);
                        result(storageAdminClient.createNamespace(tableNs, nsConf),
                                remainingMs(elapsedWatch, timeoutMs), TimeUnit.MILLISECONDS);
                    } catch (Exception e) {
                        // there might be two clients conflicting at creating table, so let's retrieve the table again
                        // to make sure the table is created.
                        lastException = e;
                        log.warn()
                                .attr("tableName", tableName)
                                .exception(e)
                                .log("Encountered exception when creating namespace for state table");
                    }
                    try {
                        result(storageAdminClient.createStream(tableNs, tableName, streamConf),
                                remainingMs(elapsedWatch, timeoutMs), TimeUnit.MILLISECONDS);
                    } catch (Exception e) {
                        // there might be two clients conflicting at creating table, so let's retrieve the table again
                        // to make sure the table is created.
                        lastException = e;
                        log.warn()
                                .attr("tableNs", tableNs)
                                .attr("tableName", tableName)
                                .exception(e)
                                .log("Encountered exception when creating table");
                    }
                } catch (StreamNotFoundException snfe) {
                    try {
                        result(storageAdminClient.createStream(tableNs, tableName, streamConf),
                                remainingMs(elapsedWatch, timeoutMs), TimeUnit.MILLISECONDS);
                    } catch (Exception e) {
                        // there might be two client conflicting at creating table, so let's retrieve it to make
                        // sure the table is created.
                        lastException = e;
                        log.warn()
                                .attr("tableNs", tableNs)
                                .attr("tableName", tableName)
                                .exception(e)
                                .log("Encountered exception when creating table");
                    }
                } catch (ClientException ce) {
                    log.warn()
                            .attr("message", ce.getMessage())
                            .log("Encountered issue on fetching state stable metadata,"
                                    + " re-attempting in 100 milliseconds");
                    TimeUnit.MILLISECONDS.sleep(100);
                }
            }
            throw new IOException(
                    String.format("Failed to setup / verify state table for function %s/%s/%s within timeout", tenant,
                            namespace, name), lastException);
        }
    }

    private static long remainingMs(Stopwatch elapsedWatch, long timeoutMs) {
        return timeoutMs - elapsedWatch.elapsed(TimeUnit.MILLISECONDS);
    }

    private Table<ByteBuf, ByteBuf> openStateTable(String tenant,
                                                   String namespace,
                                                   String name) throws Exception {
        StorageClient client = getStorageClient(tenant, namespace);

        log.info()
                .attr("tenant", tenant)
                .attr("namespace", namespace)
                .attr("name", name)
                .log("Opening state table for function");
        // NOTE: this is a workaround until we bump bk version to 4.9.0
        // table might just be created above, so it might not be ready for serving traffic
        Stopwatch openSw = Stopwatch.createStarted();
        while (openSw.elapsed(TimeUnit.MINUTES) < 1) {
            try {
                return result(client.openTable(name), 1, TimeUnit.MINUTES);
            } catch (InternalServerException ise) {
                log.warn()
                        .attr("tenant", tenant)
                        .attr("namespace", namespace)
                        .attr("name", name)
                        .attr("message", ise.getMessage())
                        .log("Encountered internal server on opening state table,"
                                + " re-attempt in 100 milliseconds");
                TimeUnit.MILLISECONDS.sleep(100);
            } catch (TimeoutException e) {
                throw new RuntimeException(
                        "Failed to open state table for function " + tenant + "/" + namespace + "/" + name
                                + " within timeout period", e);
            }
        }
        throw new IOException("Failed to open state table for function " + tenant + "/" + namespace + "/" + name);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T extends StateStore> T getStateStore(String tenant, String namespace, String name) throws Exception {
        // we defer creation of the state table until a java instance is running here.
        createStateTable(stateStorageServiceUrl, tenant, namespace, name);
        Table<ByteBuf, ByteBuf> table = openStateTable(tenant, namespace, name);
        return (T) new BKStateStoreImpl(tenant, namespace, name, table);
    }

    @Override
    public void cleanUp(String tenant, String namespace, String name) throws Exception {
        StorageAdminClient storageAdminClient = new SimpleStorageAdminClientImpl(
                StorageClientSettings.newBuilder().serviceUri(stateStorageServiceUrl).build(),
                ClientResources.create().scheduler());
        String tableNs = FunctionCommon.getStateNamespace(tenant, namespace);
        storageAdminClient.deleteStream(tableNs, name).whenComplete((res, throwable) -> {
            if ((throwable == null && res)
                    || ((throwable instanceof NamespaceNotFoundException
                    || throwable instanceof StreamNotFoundException))) {
                log.info()
                        .attr("tableNs", tableNs)
                        .attr("name", name)
                        .log("Table deleted successfully");
            } else {
                if (throwable != null) {
                    log.error()
                            .attr("tableNs", tableNs)
                            .attr("name", name)
                            .exception(throwable)
                            .log("Table deletion failed but moving on");
                } else {
                    log.error()
                            .attr("tableNs", tableNs)
                            .attr("name", name)
                            .log("Table deletion failed but moving on");
                }
            }
        });
        storageAdminClient.close();
    }


    @Override
    public void close() {
        clients.forEach((name, client) -> {
            ManagedChannel channel = channels.get(name);
            client.closeAsync()
                .exceptionally(cause -> {
                    log.warn().exception(cause).log("Failed to close state storage client");
                    return null;
                })
                // the client doesn't shut down a channel it was given
                .thenRun(channel::shutdown);
        });
        clients.clear();
        channels.clear();
    }
}
