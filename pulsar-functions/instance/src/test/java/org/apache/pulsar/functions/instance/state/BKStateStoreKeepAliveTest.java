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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.common.concurrent.FutureUtils.result;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.netty.buffer.ByteBuf;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.bookkeeper.api.kv.Table;
import org.apache.bookkeeper.stream.proto.StorageType;
import org.apache.bookkeeper.stream.proto.StreamConfiguration;
import org.apache.bookkeeper.stream.proto.StreamProperties;
import org.apache.bookkeeper.stream.proto.kv.rpc.IncrementRequest;
import org.apache.bookkeeper.stream.proto.kv.rpc.IncrementResponse;
import org.apache.bookkeeper.stream.proto.kv.rpc.ResponseHeader;
import org.apache.bookkeeper.stream.proto.kv.rpc.TableServiceGrpc;
import org.apache.bookkeeper.stream.proto.storage.GetStreamRequest;
import org.apache.bookkeeper.stream.proto.storage.GetStreamResponse;
import org.apache.bookkeeper.stream.proto.storage.RootRangeServiceGrpc;
import org.apache.bookkeeper.stream.proto.storage.StatusCode;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Checks the keepalive of the table client connections of {@link BKStateStoreProviderImpl}, with a
 * real gRPC server behind a TCP proxy that can stop forwarding the bytes of a connection without
 * closing it, like a bookie that stopped responding.
 */
public class BKStateStoreKeepAliveTest {

    // gRPC doesn't accept a keepalive time below 10 seconds
    private static final long TEST_KEEPALIVE_TIME_MS = TimeUnit.SECONDS.toMillis(10);
    private static final long TEST_KEEPALIVE_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(2);
    // longer than the keepalive time and timeout together, as with the default values
    private static final long TEST_OPERATION_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(20);

    private Server server;
    private FakeTableService tableService;
    private FreezingProxy proxy;
    private BKStateStoreProviderImpl provider;

    @BeforeMethod
    public void setUp() throws Exception {
        tableService = new FakeTableService();
        server = NettyServerBuilder.forAddress(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0))
            .addService(new FakeRootRangeService())
            .addService(tableService)
            .build()
            .start();
        proxy = new FreezingProxy(server.getPort());
        provider = new BKStateStoreProviderImpl();
        provider.init(Collections.singletonMap(StateStoreProvider.STATE_STORAGE_SERVICE_URL,
            "bk://127.0.0.1:" + proxy.getPort()));
        provider.keepAliveTimeMs = TEST_KEEPALIVE_TIME_MS;
        provider.keepAliveTimeoutMs = TEST_KEEPALIVE_TIMEOUT_MS;
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (provider != null) {
            provider.close();
        }
        if (proxy != null) {
            proxy.close();
        }
        if (server != null) {
            server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testDefaultKeepAliveClosesDeadConnectionBeforeBlockingCallGivesUp() {
        assertThat(BKStateStoreProviderImpl.DEFAULT_KEEPALIVE_TIME_MS
            + BKStateStoreProviderImpl.DEFAULT_KEEPALIVE_TIMEOUT_MS)
            .as("time to close a dead connection, which must be shorter than the time a blocking call waits")
            .isLessThan(BKStateStoreImpl.DEFAULT_OPERATION_TIMEOUT_MS);
    }

    @Test(timeOut = 60000)
    public void testIncrementOnUnresponsiveConnectionIsRetriedOnNewConnection() throws Exception {
        BKStateStoreImpl store = new BKStateStoreImpl(
            "public", "default", "test-table", openTable(), TEST_OPERATION_TIMEOUT_MS);
        store.incrCounter("before-freeze", 1);
        assertThat(proxy.getConnectionCount()).as("connections opened").isEqualTo(1);

        // the connection stays open, but nothing sent on it arrives anymore
        proxy.freezeExistingConnections();

        // the request goes to the frozen connection; the unanswered ping closes it before the call
        // gives up, and the client's retry sends the request again on a new connection
        store.incrCounter("after-freeze", 1);
        assertThat(proxy.getConnectionCount()).as("connections opened").isEqualTo(2);
        assertThat(tableService.getIncrementCount("after-freeze"))
            .as("increments received for the key").isEqualTo(1);
    }

    @Test(timeOut = 60000)
    public void testCloseClosesConnections() throws Exception {
        openTable();
        assertThat(proxy.getOpenConnectionCount()).as("open connections").isEqualTo(1);

        provider.close();

        Awaitility.await().untilAsserted(() ->
            assertThat(proxy.getOpenConnectionCount()).as("open connections").isZero());
    }

    @Test
    public void testInvalidNamespaceName() {
        assertThatThrownBy(() -> provider.getStorageClient("public", "invalid namespace"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    private Table<ByteBuf, ByteBuf> openTable() throws Exception {
        return result(provider.getStorageClient("public", "default").openTable("test-table"),
            10, TimeUnit.SECONDS);
    }

    private static class FakeRootRangeService extends RootRangeServiceGrpc.RootRangeServiceImplBase {
        @Override
        public void getStream(GetStreamRequest request, StreamObserver<GetStreamResponse> responseObserver) {
            GetStreamResponse response = GetStreamResponse.newBuilder()
                .setCode(StatusCode.SUCCESS)
                .setStreamProps(StreamProperties.newBuilder()
                    .setStreamId(1L)
                    .setStorageContainerId(1L)
                    .setStreamName("test-table")
                    .setStreamConf(StreamConfiguration.newBuilder()
                        .setStorageType(StorageType.TABLE)))
                .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    /**
     * Counts the increments it receives per key.
     */
    private static class FakeTableService extends TableServiceGrpc.TableServiceImplBase {
        private final Map<String, AtomicLong> incrementCounts = new ConcurrentHashMap<>();

        long getIncrementCount(String key) {
            AtomicLong count = incrementCounts.get(key);
            return count == null ? 0 : count.get();
        }

        @Override
        public void increment(IncrementRequest request, StreamObserver<IncrementResponse> responseObserver) {
            incrementCounts.computeIfAbsent(request.getKey().toString(UTF_8), key -> new AtomicLong())
                .incrementAndGet();
            IncrementResponse response = IncrementResponse.newBuilder()
                .setHeader(ResponseHeader.getDefaultInstance())
                .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }

    /**
     * A TCP proxy that can stop forwarding the bytes of its open connections without closing them.
     * Connections opened later are forwarded normally.
     */
    private static class FreezingProxy implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final int targetPort;
        private final AtomicInteger connectionCount = new AtomicInteger();
        private final AtomicInteger openConnectionCount = new AtomicInteger();
        private final List<Connection> connections = Collections.synchronizedList(new ArrayList<>());
        private final CountDownLatch closeLatch = new CountDownLatch(1);
        private volatile boolean closed;

        FreezingProxy(int targetPort) throws IOException {
            this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            this.targetPort = targetPort;
            Thread acceptor = new Thread(this::acceptLoop, "freezing-proxy-acceptor");
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int getPort() {
            return serverSocket.getLocalPort();
        }

        int getConnectionCount() {
            return connectionCount.get();
        }

        int getOpenConnectionCount() {
            return openConnectionCount.get();
        }

        void freezeExistingConnections() {
            synchronized (connections) {
                connections.forEach(connection -> connection.frozen = true);
            }
        }

        private void acceptLoop() {
            while (!closed) {
                try {
                    Socket clientSide = serverSocket.accept();
                    Socket serverSide = new Socket(InetAddress.getLoopbackAddress(), targetPort);
                    Connection connection = new Connection(clientSide, serverSide);
                    connections.add(connection);
                    connectionCount.incrementAndGet();
                    openConnectionCount.incrementAndGet();
                    connection.start();
                } catch (IOException e) {
                    // the proxy is closed
                }
            }
        }

        @Override
        public void close() throws IOException {
            closed = true;
            serverSocket.close();
            synchronized (connections) {
                for (Connection connection : connections) {
                    connection.close();
                }
            }
            closeLatch.countDown();
        }

        private class Connection {
            private final Socket clientSide;
            private final Socket serverSide;
            private volatile boolean frozen;

            Connection(Socket clientSide, Socket serverSide) {
                this.clientSide = clientSide;
                this.serverSide = serverSide;
            }

            void start() {
                startPump(clientSide, serverSide, true);
                startPump(serverSide, clientSide, false);
            }

            private void startPump(Socket from, Socket to, boolean fromClient) {
                Thread pump = new Thread(() -> {
                    byte[] buffer = new byte[8192];
                    try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                        int read;
                        while ((read = in.read(buffer)) >= 0) {
                            if (frozen) {
                                // hold what was read, and never forward it
                                closeLatch.await();
                                return;
                            }
                            out.write(buffer, 0, read);
                            out.flush();
                        }
                    } catch (IOException | InterruptedException e) {
                        // the connection is closed
                    } finally {
                        if (fromClient) {
                            // the client closed the connection
                            openConnectionCount.decrementAndGet();
                        }
                    }
                }, "freezing-proxy-pump");
                pump.setDaemon(true);
                pump.start();
            }

            void close() throws IOException {
                clientSide.close();
                serverSide.close();
            }
        }
    }
}
