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

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mockStatic;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.FixedRecvByteBufAllocator;
import io.netty.channel.socket.SocketChannel;
import java.io.DataInputStream;
import java.net.Socket;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration.RequestFrameMemoryMode;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class RequestFrameMemoryBrokerTest extends ProducerConsumerBase {
    private static final String MEMORY = "pulsar_broker_publish_in_progress_buffer_memory_";

    private record Connection(Channel channel, AtomicInteger reads) { }

    private final Map<Integer, Connection> accepted = new ConcurrentHashMap<>();
    private boolean fixedReceiveBuffer;
    private LinkedBlockingQueue<Runnable> readyCallbacks;
    private volatile boolean holdReadiness;
    private final AtomicLong globalUsed = new AtomicLong();
    private static final long MIB = 1L << 20;

    @Override
    protected void setup() {
        // Each test starts the broker with its startup mode.
    }

    private void startBrokerWithMode(RequestFrameMemoryMode mode) throws Exception {
        if (mode != null) {
            conf.setInProgressRequestFrameMemoryLimitEnabled(mode);
        }
        conf.setNumIOThreads(1);
        conf.setMaxMessagePublishBufferSizeInMB(1);
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        globalUsed.set(0);
        if (mode == RequestFrameMemoryMode.ENABLED) {
            // Exercise the real pool, timers and broker callbacks without filling the JVM's global memory.
            try (var factory = mockStatic(RequestFrameMemoryController.class)) {
                factory.when(() -> RequestFrameMemoryController.create(any(), any(), any(), any(), any()))
                        .thenAnswer(call -> new RequestFrameMemoryController(mode, PulsarByteBufAllocator
                                .createRequestPool(), call.getArgument(1), globalUsed::get, () -> 10 * MIB,
                                call.getArgument(2), call.getArgument(3), call.getArgument(4),
                                Executors.newSingleThreadScheduledExecutor()));
                internalSetup();
            }
        } else {
            internalSetup();
        }
        producerBaseSetup();
    }

    @Override
    protected void beforePulsarStart(PulsarService service) {
        if (readyCallbacks != null) {
            doAnswer(call -> {
                if (holdReadiness) {
                    readyCallbacks.add(call.getArgument(0));
                    return null;
                }
                return call.callRealMethod();
            }).when(service).runWhenReadyForIncomingRequests(any());
        }
    }

    @Override
    protected BrokerService customizeNewBrokerService(BrokerService service) {
        service.setPulsarChannelInitializerFactory((pulsar, options) -> new PulsarChannelInitializer(pulsar, options) {
            @Override
            protected void initChannel(SocketChannel ch) throws Exception {
                super.initChannel(ch);
                if (fixedReceiveBuffer) {
                    ch.config().setRecvByteBufAllocator(new FixedRecvByteBufAllocator((int) MIB));
                }
                var counter = new AtomicInteger();
                ch.pipeline().addFirst(new ChannelOutboundHandlerAdapter() {
                    @Override
                    public void read(ChannelHandlerContext ctx) {
                        counter.incrementAndGet();
                        ctx.read();
                    }
                });
                accepted.put(ch.remoteAddress().getPort(), new Connection(ch, counter));
            }
        });
        return service;
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            internalCleanup();
        } finally {
            accepted.clear();
            fixedReceiveBuffer = false;
            holdReadiness = false;
            readyCallbacks = null;
        }
    }

    private Connection connection(Socket socket) throws Exception {
        await().until(() -> accepted.containsKey(socket.getLocalPort()));
        Connection result = accepted.get(socket.getLocalPort());
        // The initializer records the port before channelActive; wait behind the active/readiness callbacks.
        result.channel().eventLoop().submit(() -> { }).sync();
        return result;
    }

    @DataProvider
    public Object[][] releaseOrders() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "releaseOrders")
    public void newConnectionInheritsPendingPublishBeforeFirstRead(boolean releaseMemoryFirst) throws Exception {
        startBrokerWithMode(RequestFrameMemoryMode.ENABLED);
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        String topic = newTopicName();
        try (var producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            var a = (ServerCnx) pulsar.getBrokerService().getTopicReference(topic).orElseThrow()
                    .getProducers().values().iterator().next().getCnx();
            var gate = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
            var retained = controller.getPool().allocator().directBuffer((int) (2 * MIB));
            try {
                var sent = producer.sendAsync(new byte[(int) (2 * MIB)]);
                await().until(() -> !a.ctx().channel().config().isAutoRead());
                assertThat(controller.isThrottled()).isFalse();
                try (var socket = new Socket("127.0.0.1", pulsar.getBrokerListenPort().orElseThrow());
                     var tls = new Socket("127.0.0.1", pulsar.getBrokerListenPortTls().orElseThrow())) {
                    var b = connection(socket);
                    var tlsConnection = connection(tls);
                    assertThat(b.channel().eventLoop()).isSameAs(a.ctx().channel().eventLoop());
                    assertThat(b.channel().alloc()).isSameAs(controller.getPool().allocator());
                    assertThat(tlsConnection.channel().alloc()).isNotSameAs(b.channel().alloc());
                    assertThat(b.reads().get()).isZero();
                    assertThat(b.channel().config().isAutoRead()).isFalse();
                    globalUsed.set(9 * MIB);
                    await().until(controller::isThrottled);
                    if (releaseMemoryFirst) {
                        globalUsed.set(0);
                        await().until(() -> !controller.isThrottled());
                        b.channel().eventLoop().submit(() -> { }).sync();
                        assertThat(b.reads().get()).isZero();
                        gate.complete(null);
                    } else {
                        gate.complete(null);
                        sent.get(10, TimeUnit.SECONDS);
                        await().until(() -> tlsConnection.channel().config().isAutoRead());
                        assertThat(controller.isThrottled()).isTrue();
                        assertThat(b.reads().get()).isZero();
                        globalUsed.set(0);
                    }
                    sent.get(10, TimeUnit.SECONDS);
                    await().until(() -> b.reads().get() > 0);
                    assertThat(b.channel().config().isAutoRead()).isTrue();
                }
            } finally {
                gate.complete(null);
                globalUsed.set(0);
                retained.release();
            }
        }
    }

    @Test
    public void pressureClearsSharedPublishAndReaderRecoversItFromStorage() throws Exception {
        conf.setManagedLedgerCacheEvictionTimeThresholdMillis(60_000);
        conf.setManagedLedgerCacheSizeMB(32);
        startBrokerWithMode(RequestFrameMemoryMode.ENABLED);
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        String topic = newTopicName();
        try (var consumer = pulsarClient.newConsumer().topic(topic).receiverQueueSize(0)
                     .subscriptionName("cache-test").subscribe();
             var producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            byte[] payload = new byte[(int) (2 * MIB)];
            payload[payload.length - 1] = 42;
            MessageIdAdv id = (MessageIdAdv) producer.send(payload);
            assertThat(isCached(topic)).isTrue();
            assertThat(controller.getPool().backend().pinnedDirectMemory()).isGreaterThanOrEqualTo(2 * MIB);
            globalUsed.set(9 * MIB);
            await().until(controller::isThrottled);
            // Changing the insertion policy must not strip the mark from the already shared entry.
            admin.brokers().updateDynamicConfiguration("managedLedgerCacheCopyEntries", "true");
            await().until(() -> !isCached(topic));
            await().until(() -> !controller.isThrottled());
            try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest).create()) {
                var recovered = reader.readNext(5, TimeUnit.SECONDS);
                assertThat(recovered.getMessageId()).isEqualTo(id);
                assertThat(recovered.getData()).isEqualTo(payload);
            }
        }
    }

    private boolean isCached(String topic) {
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        var ledger = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        return pulsar.getDefaultManagedLedgerFactory().getEntryCacheManager().getEntryCache(ledger).getSize() > 0;
    }

    @Test
    public void dynamicLimitAndShutdownWithRetainedBuffer() throws Exception {
        startBrokerWithMode(RequestFrameMemoryMode.ENABLED);
        var endpoint = new PrometheusMetricsClient("localhost", pulsar.getListenPortHTTP().orElseThrow());
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        var retained = controller.getPool().allocator().directBuffer((int) (2 * MIB)).writeInt(37);
        String key = "maxMessagePublishBufferSizeInMB";
        try (var socket = new Socket("127.0.0.1", pulsar.getBrokerListenPort().orElseThrow())) {
            var existing = connection(socket);
            globalUsed.set(9 * MIB);
            await().until(() -> !existing.channel().config().isAutoRead());
            var metrics = endpoint.getMetrics();
            assertThat(metrics.findSingleMetricByNameAndLabels(MEMORY + "usage_bytes").value)
                    .isGreaterThanOrEqualTo(2 * MIB);
            assertThat(metrics.findSingleMetricByNameAndLabels(MEMORY + "reserved_bytes").value)
                    .isGreaterThanOrEqualTo(2 * MIB);
            assertThat(metrics.findSingleMetricByNameAndLabels(MEMORY + "throttled").value).isOne();
            try (var late = new Socket("127.0.0.1", pulsar.getBrokerListenPort().orElseThrow())) {
                var added = connection(late);
                assertThat(added.reads().get()).isZero();
                for (String update : new String[]{"7", "-1"}) {
                    admin.brokers().updateDynamicConfiguration(key, update);
                    await().until(() -> !controller.isThrottled() && existing.channel().config().isAutoRead());
                    assertThat(endpoint.getMetrics().findSingleMetricByNameAndLabels(MEMORY + "throttled").value)
                            .isZero();
                    admin.brokers().deleteDynamicConfiguration(key);
                    await().until(() -> controller.isThrottled() && !added.channel().config().isAutoRead());
                }
                pulsar.closeAsync().get(30, TimeUnit.SECONDS);
                assertThat(controller.isClosed()).isTrue();
                assertThat(controller.isThrottled()).isFalse();
                assertThat(retained.readInt()).isEqualTo(37);
            }
        } finally {
            retained.release();
        }
    }

    @Test
    public void delayedReadinessRechecksCurrentPressureOnTheEventLoop() throws Exception {
        readyCallbacks = new LinkedBlockingQueue<>();
        startBrokerWithMode(RequestFrameMemoryMode.ENABLED);
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        holdReadiness = true;
        var retained = controller.getPool().allocator().directBuffer((int) (2 * MIB));
        int port = pulsar.getBrokerListenPort().orElseThrow();
        try (var socket = new Socket("127.0.0.1", port)) {
            var existing = connection(socket);
            var ready = readyCallbacks.poll(5, TimeUnit.SECONDS);
            assertThat(ready).isNotNull();
            var loop = existing.channel().eventLoop();
            loop.submit(() -> {
                var tracker = existing.channel().pipeline().get(ServerCnx.class).getThrottleTracker();
                var reason = ServerCnxThrottleTracker.ThrottleType.ConnectionOutboundBufferFull;
                tracker.markThrottled(reason);
                tracker.unmarkThrottled(reason);
            }).sync();
            assertThat(existing.reads().get()).isZero();
            globalUsed.set(9 * MIB);
            await().until(controller::isThrottled);
            ready.run(); // Pulsar startup can invoke this callback outside the connection's event loop.
            loop.submit(() -> { }).sync();
            assertThat(existing.reads().get()).isZero();
            try (var closing = new Socket("127.0.0.1", port)) {
                var late = connection(closing);
                var lateReady = readyCallbacks.poll(5, TimeUnit.SECONDS);
                assertThat(lateReady).isNotNull();
                late.channel().close().sync();
                globalUsed.set(0);
                lateReady.run();
                await().until(() -> existing.reads().get() > 0);
                assertThat(late.reads().get()).isZero();
            }
        } finally {
            retained.release();
        }
    }

    @Test
    public void incompleteFramesSurviveReadSuspension() throws Exception {
        fixedReceiveBuffer = true;
        conf.setHaProxyProtocolEnabled(true);
        startBrokerWithMode(RequestFrameMemoryMode.ENABLED);
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        var connect = Commands.newConnect("none", "x".repeat(8192), "test");
        byte[] request;
        try {
            request = ByteBufUtil.getBytes(connect);
        } finally {
            connect.release();
        }
        int port = pulsar.getBrokerListenPort().orElseThrow();
        try (var first = new Socket("127.0.0.1", port); var second = new Socket("127.0.0.1", port)) {
            var a = connection(first);
            var b = connection(second);
            first.getOutputStream().write(request, 0, 8192);
            second.getOutputStream().write(request, 0, 8192);
            await().until(() -> controller.getPool().backend().pinnedDirectMemory() >= 2 * MIB);
            globalUsed.set(9 * MIB);
            await().until(() -> !a.channel().config().isAutoRead() && !b.channel().config().isAutoRead());
            assertThat(controller.getPool().backend().pinnedDirectMemory()).isGreaterThanOrEqualTo(2 * MIB);
            globalUsed.set(0);
            await().until(() -> a.channel().config().isAutoRead() && b.channel().config().isAutoRead());
            for (Socket socket : new Socket[]{first, second}) {
                socket.setSoTimeout(5000);
                socket.getOutputStream().write(request, 8192, request.length - 8192);
                var input = new DataInputStream(socket.getInputStream());
                int frameLength = input.readInt();
                int commandLength = input.readInt();
                assertThat(frameLength).isEqualTo(commandLength + 4);
                var bytes = Unpooled.wrappedBuffer(input.readNBytes(commandLength));
                try {
                    var command = new BaseCommand();
                    command.parseFrom(bytes, commandLength);
                    assertThat(command.getType()).isEqualTo(BaseCommand.Type.CONNECTED);
                } finally {
                    bytes.release();
                }
            }
        }
    }

    @Test
    public void defaultModeUsesOrdinaryChannelAllocator() throws Exception {
        startBrokerWithMode(null);
        assertThat(pulsar.getBrokerService().getRequestFrameMemoryController()).isNull();
        var endpoint = new PrometheusMetricsClient("localhost", pulsar.getListenPortHTTP().orElseThrow());
        assertThat(endpoint.getMetrics().getNameToDataPoints().keySet()).isNotEmpty()
                .noneMatch(name -> name.startsWith(MEMORY));
        try (var plain = new Socket("127.0.0.1", pulsar.getBrokerListenPort().orElseThrow());
             var tls = new Socket("127.0.0.1", pulsar.getBrokerListenPortTls().orElseThrow())) {
            assertThat(connection(plain).channel().alloc()).isSameAs(connection(tls).channel().alloc());
        }
    }

    @Test
    public void trackingInstallsThePoolOnPlaintextOnly() throws Exception {
        startBrokerWithMode(RequestFrameMemoryMode.TRACKING);
        var controller = pulsar.getBrokerService().getRequestFrameMemoryController();
        try (var plain = new Socket("127.0.0.1", pulsar.getBrokerListenPort().orElseThrow());
             var tls = new Socket("127.0.0.1", pulsar.getBrokerListenPortTls().orElseThrow())) {
            assertThat(connection(plain).channel().alloc()).isSameAs(controller.getPool().allocator());
            assertThat(connection(tls).channel().alloc()).isNotSameAs(controller.getPool().allocator());
            assertThat(controller.isThrottled()).isFalse();
        }
    }
}
