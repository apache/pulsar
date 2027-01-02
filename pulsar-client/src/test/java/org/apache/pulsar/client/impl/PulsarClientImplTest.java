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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.resolver.AddressResolver;
import io.netty.resolver.dns.DefaultDnsServerAddressStreamProvider;
import io.netty.util.HashedWheelTimer;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.ImmediateEventExecutor;
import java.lang.reflect.Field;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import lombok.Cleanup;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientSharedResources;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * PulsarClientImpl unit tests.
 */
public class PulsarClientImplTest {
    private EventLoopGroup eventLoopGroup;

    private void initializeEventLoopGroup(ClientConfigurationData conf) {
        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        if (eventLoopGroup != null) {
            eventLoopGroup.shutdownGracefully().get();
            eventLoopGroup = null;
        }
    }

    @Test
    public void testIsClosed() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup);
        assertFalse(client.isClosed());
        client.close();
        assertTrue(client.isClosed());
    }

    @Test(timeOut = 30_000)
    public void testShutdownClosesClient() throws Exception {
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .build();
        client.shutdown();

        // Unless they fail on the client's state, these wait for ever on the lookup that shutdown() released
        String topic = "persistent://public/default/test";
        assertFailsAsClosed(client.newProducer().topic(topic).createAsync());
        assertFailsAsClosed(client.newConsumer().topic(topic).subscriptionName("sub").subscribeAsync());
        assertFailsAsClosed(client.newReader().topic(topic).startMessageId(MessageId.earliest).createAsync());
        assertFailsAsClosed(client.newTableView().topic(topic).createAsync());
        assertTrue(client.isClosed());
        // Nothing is left to close
        client.close();
    }

    private static void assertFailsAsClosed(CompletableFuture<?> future) {
        assertThat(future).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);
    }

    @DataProvider
    public Object[][] sharedEventLoop() {
        return new Object[][]{{false}, {true}};
    }

    /**
     * A lookup on a closed client fails without asking for a new connection: once the client's own event loop has
     * terminated, a new connection never completes, and a shared event loop would still open one.
     */
    @Test(dataProvider = "sharedEventLoop", timeOut = 30_000)
    public void testLookupsFailOnClosedClient(boolean sharedEventLoop) throws Exception {
        @Cleanup
        PulsarClientSharedResources sharedResources = sharedEventLoop
                ? PulsarClientSharedResources.builder()
                        .resourceTypes(PulsarClientSharedResources.SharedResource.EventLoopGroup)
                        .build()
                : null;
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .sharedResources(sharedResources)
                .build();
        client.close();

        String topic = "persistent://public/default/test";
        assertFailsAsClosed(client.getSchema(topic));
        assertFailsAsClosed(client.getConnection(topic));
        assertFailsAsClosed(client.getConnectionToServiceUrl());
    }

    @Test(timeOut = 30_000)
    public void testCloseDoesNotWaitForEventLoopQuietPeriod() throws Exception {
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .build();
        EventLoopGroup clientEventLoopGroup = client.eventLoopGroup();

        long startNanos = System.nanoTime();
        client.close();
        long closeMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);

        assertThat(clientEventLoopGroup.isTerminated()).as("event loop terminated").isTrue();
        // Netty's default quiet period would hold close() for at least 2 s
        assertThat(closeMillis).as("close() time in ms").isLessThan(1000);
    }

    @Test(timeOut = 60_000)
    public void testCloseClosesConnectionWhenShutdownStartsDuringEventLoopTask() throws Exception {
        // A peer that accepts the connection but never answers the Pulsar handshake
        @Cleanup
        ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
        server.setSoTimeout(10_000);
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://" + InetAddress.getLoopbackAddress().getHostAddress() + ":"
                        + server.getLocalPort())
                .ioThreads(1)
                .build();
        client.getPartitionsForTopic("persistent://public/default/test", false);
        @Cleanup
        Socket connection = server.accept();

        // Keep the client's only event loop running a task until the client has started shutting the loop down
        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        client.eventLoopGroup().execute(() -> {
            taskStarted.countDown();
            try {
                releaseTask.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        taskStarted.await();
        CompletableFuture<Void> closeFuture = client.closeAsync();
        Awaitility.await().until(() -> client.eventLoopGroup().isShuttingDown());
        releaseTask.countDown();
        closeFuture.get(30, TimeUnit.SECONDS);

        // Reaches the end of the stream only if the client closed its end of the connection
        connection.setSoTimeout(10_000);
        connection.getInputStream().readAllBytes();
    }

    @Test(timeOut = 60_000)
    public void testPoolCloseClosesChannelRegisteredAfterIt() throws Exception {
        // Pauses the connection attempt right after it has queued the registration of its channel
        CompletableFuture<Channel> registeringChannel = new CompletableFuture<>();
        CountDownLatch resumeConnectionAttempt = new CountDownLatch(1);
        @Cleanup("shutdownGracefully")
        EventLoopGroup group = new MultiThreadIoEventLoopGroup(1, new DefaultThreadFactory("pool-close-test"),
                NioIoHandler.newFactory()) {
            @Override
            public ChannelFuture register(Channel channel) {
                ChannelFuture registerFuture = super.register(channel);
                registeringChannel.complete(channel);
                try {
                    resumeConnectionAttempt.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return registerFuture;
            }
        };
        // Resolves on the calling thread, so that the connection attempt registers its channel from outside the loop
        @SuppressWarnings("unchecked")
        AddressResolver<InetSocketAddress> resolver = mock(AddressResolver.class);
        when(resolver.resolveAll(any())).thenAnswer(invocation -> ImmediateEventExecutor.INSTANCE
                .newSucceededFuture(List.of((InetSocketAddress) invocation.getArgument(0))));
        ConnectionPool pool = ConnectionPool.builder()
                .instrumentProvider(InstrumentProvider.NOOP)
                .conf(new ClientConfigurationData())
                .eventLoopGroup(group)
                .addressResolverSupplier(Optional.of(() -> resolver))
                .build();

        // Keep the only event loop running a task until it has been asked to shut down, so that it registers the
        // channel after the pool has been closed
        CountDownLatch taskStarted = new CountDownLatch(1);
        CountDownLatch releaseTask = new CountDownLatch(1);
        group.execute(() -> {
            taskStarted.countDown();
            try {
                releaseTask.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        taskStarted.await();
        // The connection attempt blocks until it is resumed, so it doesn't run on the common pool
        @Cleanup("shutdownNow")
        ExecutorService connectionAttemptExecutor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> connectionAttempt = CompletableFuture.runAsync(
                () -> pool.getConnection(new InetSocketAddress(InetAddress.getLoopbackAddress(), 6650)),
                connectionAttemptExecutor);
        Channel channel = registeringChannel.get(10, TimeUnit.SECONDS);

        pool.close();
        group.shutdownGracefully(0, 10, TimeUnit.SECONDS);
        releaseTask.countDown();
        assertTrue(group.awaitTermination(10, TimeUnit.SECONDS));
        // The connection attempt only goes on once the event loop has terminated
        resumeConnectionAttempt.countDown();
        connectionAttempt.get(10, TimeUnit.SECONDS);

        assertThat(channel.isOpen()).as("channel open").isFalse();
    }

    @DataProvider
    public Object[][] partitions() {
        return new Object[][]{{0}, {2}};
    }

    /**
     * Cancelling the creation future does not stop the creation: the producer still comes up, and the client keeps
     * owning it, so it is closed with the client.
     */
    @Test(dataProvider = "partitions")
    @SuppressWarnings("unchecked")
    public void testCancelledCreationLeavesTheProducerOwnedByTheClient(int partitions) throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        LookupService lookup = mock(LookupService.class);
        CompletableFuture<PartitionedTopicMetadata> metadata = new CompletableFuture<>();
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(metadata);
        when(lookup.getBroker(any()))
                .thenReturn(CompletableFuture.completedFuture(new LookupTopicResult(
                        mock(InetSocketAddress.class), mock(InetSocketAddress.class), false)));
        ConnectionPool pool = mock(ConnectionPool.class);
        ClientCnx cnx = mock(ClientCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        when(channel.remoteAddress()).thenReturn(mock(SocketAddress.class));
        when(channel.eventLoop()).thenReturn(eventLoopGroup.next());
        when(ctx.channel()).thenReturn(channel);
        when(ctx.writeAndFlush(any(), any(ChannelPromise.class))).thenReturn(mock(ChannelFuture.class));
        when(ctx.voidPromise()).thenReturn(mock(ChannelPromise.class));
        when(cnx.channel()).thenReturn(channel);
        when(cnx.ctx()).thenReturn(ctx);
        ProducerResponse response = mock(ProducerResponse.class);
        when(response.getProducerName()).thenReturn("cancelled-creation-producer");
        when(cnx.sendRequestWithId(any(ByteBuf.class), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(response));
        when(pool.getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(cnx));
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, pool);
        client.setLookup(lookup);
        try {
            ProducerConfigurationData producerConf = new ProducerConfigurationData();
            producerConf.setTopicName("persistent://public/default/cancelled-creation");
            producerConf.setMessageRoutingMode(MessageRoutingMode.RoundRobinPartition);
            CompletableFuture<Producer<byte[]>> creation = client.createProducerAsync(producerConf, Schema.BYTES);

            // Cancelled before the metadata is known, which is before the producer exists.
            creation.cancel(true);
            metadata.complete(new PartitionedTopicMetadata(partitions));

            assertEquals(client.producersCount(), 1, "The client must keep owning the producer");
        } finally {
            client.close();
        }
        assertEquals(client.producersCount(), 0, "Closing the client must close the producer it kept");
    }

    @DataProvider
    public Object[][] endedBeforeRegistration() {
        return new Object[][]{
                {"closed", (Consumer<ProducerImpl<?>>) ProducerImpl::closeAsync},
                {"failed", (Consumer<ProducerImpl<?>>) producer ->
                        producer.connectionFailed(new PulsarClientException.AuthorizationException("not allowed"))},
        };
    }

    /**
     * A producer whose creation fails before the client has registered it, from another thread or from a
     * connection that fails at once, removes itself from the client while it is not there yet. The client must not
     * keep it afterwards.
     */
    @Test(dataProvider = "endedBeforeRegistration")
    @SuppressWarnings("unchecked")
    public void testProducerEndedBeforeItIsRegisteredIsNotKept(String how, Consumer<ProducerImpl<?>> end)
            throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()));
        when(lookup.getBroker(any())).thenReturn(new CompletableFuture<>());
        ConnectionPool pool = mock(ConnectionPool.class);
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, pool) {
            @Override
            protected <T> ProducerImpl<T> newProducerImpl(String topic, int partitionIndex,
                                                          ProducerConfigurationData producerConf, Schema<T> schema,
                                                          ProducerInterceptors interceptors,
                                                          CompletableFuture<Producer<T>> producerCreatedFuture,
                                                          Optional<String> overrideProducerName) {
                ProducerImpl<T> producer = super.newProducerImpl(topic, partitionIndex, producerConf, schema,
                        interceptors, producerCreatedFuture, overrideProducerName);
                // Before createProducerAsync() has added the producer.
                end.accept(producer);
                return producer;
            }
        };
        client.setLookup(lookup);
        try {
            ProducerConfigurationData producerConf = new ProducerConfigurationData();
            producerConf.setTopicName("persistent://public/default/closed-before-registered");
            client.createProducerAsync(producerConf, Schema.BYTES);

            assertEquals(client.producersCount(), 0,
                    "A producer " + how + " before it was registered must not be kept");
        } finally {
            client.close();
        }
    }

    @DataProvider
    public Object[][] subscriptionsFailingAtOnce() {
        return new Object[][]{
                {"consumer", 0, "subscribe request"}, {"consumer", 0, "connection"},
                {"reader", 0, "subscribe request"}, {"reader", 0, "connection"},
                {"consumer", 2, "subscribe request"}, {"reader", 2, "subscribe request"},
        };
    }

    /**
     * A subscription whose connection is already open and whose subscribe request has already failed when the
     * consumer attaches its callbacks (the broker's error arrived first), or whose connection fails at once, fails
     * inside the consumer's constructor, before the client has registered the consumer: the consumer removes itself
     * from the client while it is not there yet. The client must not keep it afterwards. On a partitioned topic, the
     * partitions' failures reach the parent consumer through the client's executors, which run tasks at once here.
     */
    @Test(dataProvider = "subscriptionsFailingAtOnce")
    public void testConsumerFailedBeforeItIsRegisteredIsNotKept(String kind, int partitions, String failing)
            throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitions)));
        when(lookup.getBroker(any()))
                .thenReturn(CompletableFuture.completedFuture(new LookupTopicResult(
                        mock(InetSocketAddress.class), mock(InetSocketAddress.class), false)));
        ConnectionPool pool = mock(ConnectionPool.class);
        if (failing.equals("subscribe request")) {
            ClientCnx cnx = mock(ClientCnx.class);
            Channel channel = mock(Channel.class);
            when(cnx.channel()).thenReturn(channel);
            when(cnx.sendRequestWithId(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
                invocation.getArgument(0, ByteBuf.class).release();
                return CompletableFuture.failedFuture(
                        new PulsarClientException.IncompatibleSchemaException("incompatible schema"));
            });
            when(pool.getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt()))
                    .thenReturn(CompletableFuture.completedFuture(cnx));
        } else {
            when(pool.getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt()))
                    .thenReturn(CompletableFuture.failedFuture(
                            new PulsarClientException.AuthorizationException("not allowed")));
        }
        ExecutorProvider executors = mock(ExecutorProvider.class);
        when(executors.getExecutor()).thenReturn(ImmediateEventExecutor.INSTANCE);
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, pool, null, executors, executors, null);
        client.setLookup(lookup);
        try {
            String topic = "persistent://public/default/failed-before-registered";
            CompletableFuture<?> subscription = kind.equals("consumer")
                    ? client.newConsumer().topic(topic).subscriptionName("sub").subscribeAsync()
                    : client.newReader().topic(topic).startMessageId(MessageId.earliest).createAsync();

            assertThat(subscription).isCompletedExceptionally();
            assertEquals(client.consumersCount(), 0, "A " + kind + " on " + partitions + " partitions whose "
                    + failing + " failed before it was registered must not be kept");
        } finally {
            client.close();
        }
    }

    @Test
    public void testInterceptorIsClosedWhenProducerMetadataLookupFails() throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(new PulsarClientException.NotFoundException("No topic")));
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(newClientConfigurationData(), eventLoopGroup,
                mock(ConnectionPool.class));
        client.setLookup(lookup);
        ProducerInterceptor interceptor = mock();

        assertThatThrownBy(() -> client.newProducer().topic("persistent://public/default/failing-metadata")
                .intercept(interceptor).create()).isInstanceOf(PulsarClientException.NotFoundException.class);
        verify(interceptor).close();
    }

    @Test
    public void testInterceptorIsClosedWhenProducerCreationFailsAfterCancellation() throws Exception {
        LookupService lookup = mock(LookupService.class);
        CompletableFuture<PartitionedTopicMetadata> metadata = new CompletableFuture<>();
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(metadata);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(newClientConfigurationData(), eventLoopGroup,
                mock(ConnectionPool.class));
        client.setLookup(lookup);
        ProducerInterceptor interceptor = mock();

        var creation = client.newProducer().topic("persistent://public/default/cancelled-creation")
                .intercept(interceptor).createAsync();
        assertThat(creation.cancel(false)).isTrue();
        verify(interceptor, Mockito.never()).close();

        metadata.completeExceptionally(new PulsarClientException.NotFoundException("No topic"));
        verify(interceptor).close();
    }

    @Test(dataProvider = "partitions")
    public void testInterceptorIsClosedWhenProducerConnectionFails(int partitions) throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitions)));
        CompletableFuture<LookupTopicResult> broker = new CompletableFuture<>();
        when(lookup.getBroker(any())).thenReturn(broker);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(newClientConfigurationData(), eventLoopGroup,
                mock(ConnectionPool.class));
        client.setLookup(lookup);
        ProducerInterceptor interceptor = mock();

        var creation = client.newProducer().topic("persistent://public/default/failing-connection")
                .intercept(interceptor).createAsync();
        assertThat(creation).isNotDone();
        verify(interceptor, Mockito.never()).close();
        broker.completeExceptionally(new PulsarClientException.AuthorizationException("Not allowed"));

        assertThat(creation).failsWithin(Duration.ofSeconds(5)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.AuthorizationException.class);
        verify(interceptor).close();
    }

    @DataProvider
    public Object[][] producerCreationErrors() {
        return new Object[][]{
                {new PulsarClientException.TopicTerminatedException("Terminated")},
                {new PulsarClientException.ProducerFencedException("Fenced")},
                {new PulsarClientException.AuthorizationException("Not allowed")},
        };
    }

    @Test(dataProvider = "producerCreationErrors")
    public void testInterceptorIsClosedWhenProducerIsRejected(PulsarClientException error) throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()));
        when(lookup.getBroker(any())).thenReturn(CompletableFuture.completedFuture(new LookupTopicResult(
                mock(InetSocketAddress.class), mock(InetSocketAddress.class), false)));
        ConnectionPool pool = mock(ConnectionPool.class);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(newClientConfigurationData(), eventLoopGroup, pool);
        client.setLookup(lookup);
        ClientCnx cnx = mock(ClientCnx.class);
        Channel channel = mock(Channel.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(cnx.ctx()).thenReturn(ctx);
        when(ctx.channel()).thenReturn(channel);
        when(channel.eventLoop()).thenReturn(eventLoopGroup.next());
        when(cnx.channel()).thenReturn(channel);
        when(cnx.sendRequestWithId(any(ByteBuf.class), anyLong())).thenAnswer(invocation -> {
            invocation.getArgument(0, ByteBuf.class).release();
            return CompletableFuture.failedFuture(error);
        });
        when(pool.getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(cnx));
        ProducerInterceptor interceptor = mock();

        var creation = client.newProducer().topic("persistent://public/default/rejected-producer")
                .intercept(interceptor).createAsync();
        assertThat(creation).isCompletedExceptionally();
        assertThatThrownBy(creation::join).hasCause(error);
        verify(interceptor).close();
    }

    /**
     * A subscribe that fails before a consumer is created must close the interceptors passed to
     * subscribeAsync(), as the paths that fail after the consumer was created do. Otherwise whatever the
     * interceptors hold is never released.
     */
    @Test
    public void testInterceptorIsClosedWhenSubscribeFailsBeforeConsumerIsCreated() throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(
                        new PulsarClientException.NotFoundException("Topic not found")));
        ClientConfigurationData conf = newClientConfigurationData();
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, mock(ConnectionPool.class));
        client.setLookup(lookup);
        try {
            ConsumerInterceptor<byte[]> interceptor = mock();
            var subscription = client.newConsumer()
                    .topic("persistent://public/default/failing-metadata")
                    .subscriptionName("sub")
                    .intercept(interceptor)
                    .subscribeAsync();

            assertThat(subscription).isCompletedExceptionally();
            verify(interceptor, times(1)).close();
        } finally {
            client.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testInterceptorIsClosedWhenPatternSubscribeFailsBeforeConsumerIsCreated() throws Exception {
        LookupService lookup = mock(LookupService.class);
        doReturn(CompletableFuture.failedFuture(new PulsarClientException.NotFoundException("Namespace not found")))
                .when(lookup).getTopicsUnderNamespace(
                        any(NamespaceName.class),
                        any(CommandGetTopicsOfNamespace.Mode.class),
                        nullable(String.class),
                        nullable(String.class),
                        nullable(Map.class));
        ClientConfigurationData conf = newClientConfigurationData();
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, mock(ConnectionPool.class));
        client.setLookup(lookup);
        try {
            ConsumerInterceptor<byte[]> interceptor = mock();
            var subscription = client.newConsumer()
                    .topicsPattern(Pattern.compile("persistent://public/default/.*"))
                    .subscriptionName("sub")
                    .intercept(interceptor)
                    .subscribeAsync();

            assertThat(subscription).isCompletedExceptionally();
            verify(interceptor, times(1)).close();
        } finally {
            client.close();
        }
    }

    @Test
    public void testInterceptorIsClosedWhenSchemaPreProcessFailsBeforeConsumerIsCreated() throws Exception {
        ClientConfigurationData conf = newClientConfigurationData();
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, mock(ConnectionPool.class)) {
            @Override
            protected <T> CompletableFuture<Schema<T>> preProcessSchemaBeforeSubscribe(
                    PulsarClientImpl pulsarClientImpl, Schema<T> schema, String topicName) {
                return CompletableFuture.failedFuture(
                        new PulsarClientException.NotFoundException("No latest schema found for topic " + topicName));
            }
        };
        try {
            ConsumerInterceptor<byte[]> interceptor = mock();
            var subscription = client.newConsumer()
                    .topic("persistent://public/default/failing-schema")
                    .subscriptionName("sub")
                    .intercept(interceptor)
                    .subscribeAsync();

            assertThat(subscription).isCompletedExceptionally();
            verify(interceptor, times(1)).close();
        } finally {
            client.close();
        }
    }

    @Test
    public void testInterceptorIsClosedWhenSubscribeConfigurationIsRejected() throws Exception {
        ClientConfigurationData conf = newClientConfigurationData();
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, mock(ConnectionPool.class));

        ConsumerInterceptor<byte[]> interceptor = mock();
        var subscription = client.newConsumer()
                .topic("persistent://public/default/rejected-configuration")
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .readCompacted(true)
                .intercept(interceptor)
                .subscribeAsync();

        assertThat(subscription).isCompletedExceptionally();
        verify(interceptor, times(1)).close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSubscribeRejectsAckTimeoutPartitionOverflow() throws Exception {
        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.failedFuture(new PulsarClientException.NotFoundException("No topic")));
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(newClientConfigurationData(), eventLoopGroup,
                mock(ConnectionPool.class));
        client.setLookup(lookup);
        ConsumerInterceptor<byte[]> interceptor = mock();
        var subscription = client.newConsumer()
                .topics(List.of("persistent://public/default/first", "persistent://public/default/second"))
                .subscriptionName("sub")
                .ackTimeout(Integer.MAX_VALUE, TimeUnit.SECONDS)
                .intercept(interceptor)
                .subscribeAsync();

        assertThat(subscription).isCompletedExceptionally();
        assertThatThrownBy(subscription::join)
                .hasCauseInstanceOf(PulsarClientException.InvalidConfigurationException.class)
                .hasRootCauseMessage("ackTimeoutMillis (2147483647000) and tickDurationMillis (1000) "
                        + "require too many time partitions");
        verify(interceptor).close();
    }

    @Test
    public void testInterceptorIsClosedWhenSubscribeOnClosedClient() throws Exception {
        ClientConfigurationData conf = newClientConfigurationData();
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, mock(ConnectionPool.class));
        client.close();

        ConsumerInterceptor<byte[]> interceptor = mock();
        var subscription = client.newConsumer()
                .topic("persistent://public/default/closed-client")
                .subscriptionName("sub")
                .intercept(interceptor)
                .subscribeAsync();

        assertThat(subscription).isCompletedExceptionally();
        verify(interceptor, times(1)).close();
    }

    private ClientConfigurationData newClientConfigurationData() {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        return conf;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConsumerIsClosed() throws Exception {
        // mock client connection
        LookupService lookup = mock(LookupService.class);
        doReturn(CompletableFuture.completedFuture(
                        new GetTopicsResult(Collections.emptyList(), null, false, true)))
                .when(lookup).getTopicsUnderNamespace(
                any(NamespaceName.class),
                any(CommandGetTopicsOfNamespace.Mode.class),
                nullable(String.class),
                nullable(String.class),
                nullable(Map.class));
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()));
        when(lookup.getBroker(any()))
                .thenReturn(CompletableFuture.completedFuture(new LookupTopicResult(
                        mock(InetSocketAddress.class), mock(InetSocketAddress.class), false)));
        ConnectionPool pool = mock(ConnectionPool.class);
        ClientCnx cnx = mock(ClientCnx.class);
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        when(channel.remoteAddress()).thenReturn(mock(SocketAddress.class));
        when(ctx.channel()).thenReturn(channel);
        when(ctx.writeAndFlush(any(), any(ChannelPromise.class))).thenReturn(mock(ChannelFuture.class));
        when(ctx.voidPromise()).thenReturn(mock(ChannelPromise.class));
        when(cnx.channel()).thenReturn(channel);
        when(cnx.ctx()).thenReturn(ctx);
        when(cnx.sendRequestWithId(any(ByteBuf.class), anyLong()))
                .thenReturn(CompletableFuture.completedFuture(mock(ProducerResponse.class)));
        when(pool.getConnection(any(InetSocketAddress.class), any(InetSocketAddress.class), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(cnx));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup, pool);
        client.setLookup(lookup);

        List<ConsumerBase<byte[]>> consumers = new ArrayList<>();
        /**
         * {@link org.apache.pulsar.client.impl.PulsarClientImpl#patternTopicSubscribeAsync}
         */
        ConsumerConfigurationData<byte[]> consumerConf0 = new ConsumerConfigurationData<>();
        consumerConf0.setSubscriptionName("test-subscription0");
        consumerConf0.setTopicsPattern(Pattern.compile("test-topic"));
        consumers.add((ConsumerBase<byte[]>) client.subscribeAsync(consumerConf0).get());
        /**
         * {@link org.apache.pulsar.client.impl.PulsarClientImpl#singleTopicSubscribeAsync}
         */
        ConsumerConfigurationData<byte[]> consumerConf1 = new ConsumerConfigurationData<>();
        consumerConf1.setSubscriptionName("test-subscription1");
        consumerConf1.setTopicNames(Collections.singleton("test-topic"));
        consumers.add((ConsumerBase<byte[]>) client.subscribeAsync(consumerConf1).get());
        /**
         * {@link org.apache.pulsar.client.impl.PulsarClientImpl#multiTopicSubscribeAsync}
         */
        ConsumerConfigurationData<byte[]> consumerConf2 = new ConsumerConfigurationData<>();
        consumerConf2.setSubscriptionName("test-subscription2");
        consumers.add((ConsumerBase<byte[]>) client.subscribeAsync(consumerConf2).get());

        consumers.forEach(consumer ->
                assertNotSame(consumer.getState(), HandlerState.State.Closed));
        client.close();
        consumers.forEach(consumer ->
                assertSame(consumer.getState(), HandlerState.State.Closed));
    }

    @Test
    public void testInitializeWithoutTimer() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        PulsarClientImpl client = new PulsarClientImpl(conf);

        HashedWheelTimer timer = mock(HashedWheelTimer.class);
        Field field = client.getClass().getDeclaredField("timer");
        field.setAccessible(true);
        field.set(client, timer);

        client.shutdown();
        verify(timer).stop();
    }

    @Test
    public void testShutdownContinuesWhenAddressResolverCloseFails() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        PulsarClientImpl client = new PulsarClientImpl(conf);

        // Simulate the Netty DNS resolver shutdown race where AddressResolver.close()
        // throws "channel not registered to an event loop".
        @SuppressWarnings("unchecked")
        AddressResolver<InetSocketAddress> failingResolver = mock(AddressResolver.class);
        doThrow(new IllegalStateException("channel not registered to an event loop"))
                .when(failingResolver).close();
        Field addressResolverField = PulsarClientImpl.class.getDeclaredField("addressResolver");
        addressResolverField.setAccessible(true);
        addressResolverField.set(client, failingResolver);

        // Replace the timer with a mock so we can assert that shutdown still reaches the
        // cleanup steps that run after the address resolver is closed.
        HashedWheelTimer timer = mock(HashedWheelTimer.class);
        Field timerField = PulsarClientImpl.class.getDeclaredField("timer");
        timerField.setAccessible(true);
        timerField.set(client, timer);

        // shutdown() still surfaces the original failure, but it must not abort early:
        // the remaining resources have to be released regardless. The key assertion is
        // that timer.stop() (a step that runs after the resolver is closed) is reached.
        assertThrows(IllegalStateException.class, client::shutdown);

        verify(failingResolver).close();
        verify(timer).stop();
    }

    @Test(timeOut = 30_000)
    public void testClosingClientLeavesSharedDnsResolverOpenForOtherClients() throws Exception {
        // A DNS server that never answers: it only shows whether a resolver still sends queries
        @Cleanup
        DatagramSocket dnsServer = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        dnsServer.setSoTimeout(10_000);
        @Cleanup
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder()
                // One event loop, so that both clients get the group's same resolver
                .configureEventLoop(config -> config.numberOfThreads(1))
                .configureDnsResolver(config -> config
                        .serverAddresses(List.of((InetSocketAddress) dnsServer.getLocalSocketAddress()))
                        .searchDomains(List.of())
                        .queryTimeoutMillis(TimeUnit.SECONDS.toMillis(20)))
                .build();
        PulsarClientImpl closedClient = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").sharedResources(sharedResources).build();
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650").sharedResources(sharedResources).build();
        assertSame(client.getAddressResolver(), closedClient.getAddressResolver());

        closedClient.close();

        // A closed resolver would fail the lookup without querying the DNS server
        client.getAddressResolver().resolve(InetSocketAddress.createUnresolved("broker.pulsar.invalid", 6650));
        DatagramPacket query = new DatagramPacket(new byte[512], 512);
        dnsServer.receive(query);
        assertTrue(query.getLength() > 0);
    }

    @Test
    public void testInitializeWithTimer() throws PulsarClientException {
        ClientConfigurationData conf = new ClientConfigurationData();
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoop = EventLoopUtil.newEventLoopGroup(1, false, new DefaultThreadFactory("test"));
        ConnectionPool pool = Mockito.spy(new ConnectionPool(InstrumentProvider.NOOP, conf, eventLoop, null));
        conf.setServiceUrl("pulsar://localhost:6650");

        @Cleanup("stop")
        HashedWheelTimer timer = new HashedWheelTimer();
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoop, pool, timer);

        client.shutdown();
    }

    @Test
    public void testInitializeWithDNSServerAddresses() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setDnsServerAddresses(DefaultDnsServerAddressStreamProvider.defaultAddressList());
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup);
        client.shutdown();
    }

    @Test
    public void testResourceCleanup() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("");
        initializeEventLoopGroup(conf);
        try (ConnectionPool connectionPool = new ConnectionPool(InstrumentProvider.NOOP, conf, eventLoopGroup, null)) {
            assertThrows(() -> new PulsarClientImpl(conf, eventLoopGroup, connectionPool));
        } finally {
            // Externally passed eventLoopGroup should not be shutdown.
            assertFalse(eventLoopGroup.isShutdown());
        }
    }

    @Test
    public void testFailedServiceUrlProviderInitializationDoesNotCloseProvider() throws Exception {
        CloseCountingServiceUrlProvider provider = new CloseCountingServiceUrlProvider();

        ClientConfigurationData firstConf = new ClientConfigurationData();
        firstConf.setServiceUrl(provider.getServiceUrl());
        firstConf.setServiceUrlProvider(provider);
        initializeEventLoopGroup(firstConf);

        PulsarClientImpl client = new PulsarClientImpl(firstConf, eventLoopGroup);
        assertEquals(provider.getCloseCount(), 0);

        ClientConfigurationData secondConf = new ClientConfigurationData();
        secondConf.setServiceUrl(provider.getServiceUrl());
        secondConf.setServiceUrlProvider(provider);

        Throwable error = org.testng.Assert.expectThrows(IllegalStateException.class,
                () -> new PulsarClientImpl(secondConf, eventLoopGroup));
        assertEquals(error.getMessage(), "ServiceUrlProvider has already been initialized");
        assertEquals(provider.getCloseCount(), 0);

        client.close();
        assertEquals(provider.getCloseCount(), 1);
    }

    @Test
    public void testInitializingWithExecutorProviders() throws PulsarClientException {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);

        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(2, "shared-executor");
        @Cleanup("shutdownNow")
        ScheduledExecutorProvider scheduledExecutorProvider =
                new ScheduledExecutorProvider(2, "scheduled-executor");
        @Cleanup
        PulsarClientImpl client2 = PulsarClientImpl.builder().conf(conf)
                .internalExecutorProvider(executorProvider)
                .externalExecutorProvider(executorProvider)
                .scheduledExecutorProvider(scheduledExecutorProvider)
                .build();
        @Cleanup
        PulsarClientImpl client3 = PulsarClientImpl.builder().conf(conf)
                .internalExecutorProvider(executorProvider)
                .externalExecutorProvider(executorProvider)
                .scheduledExecutorProvider(scheduledExecutorProvider)
                .build();

        assertEquals(client2.getScheduledExecutorProvider(), scheduledExecutorProvider);
        assertEquals(client3.getScheduledExecutorProvider(), scheduledExecutorProvider);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp =
                    "Both externalExecutorProvider and internalExecutorProvider must be specified or unspecified.")
    public void testBothExecutorProvidersMustBeSpecified() throws PulsarClientException {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(2, "shared-executor");
        @Cleanup
        PulsarClientImpl ignore = PulsarClientImpl.builder()
                .conf(conf)
                .internalExecutorProvider(executorProvider)
                .build();
    }

    @Test
    public void testRejectScalableDomainOnProducer() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup);

        // topic:// domain should be rejected
        var topicFuture = client.newProducer().topic("topic://tenant/ns/my-topic").createAsync();
        var ex = topicFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException);
        assertTrue(ex.getMessage().contains("V5 client SDK"));

        // segment:// domain should be rejected
        var segFuture = client.newProducer()
                .topic("segment://tenant/ns/my-topic/0000-ffff-0").createAsync();
        ex = segFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException);
        assertTrue(ex.getMessage().contains("V5 client SDK"));
    }

    @Test
    public void testRejectScalableDomainOnConsumer() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup);

        // topic:// domain should be rejected
        ConsumerConfigurationData<byte[]> consConf = new ConsumerConfigurationData<>();
        consConf.getTopicNames().add("topic://tenant/ns/my-topic");
        consConf.setSubscriptionName("sub");
        var topicFuture = client.subscribeAsync(consConf);
        var ex = topicFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException,
                "Expected InvalidTopicNameException but got: " + ex);
        assertTrue(ex.getMessage().contains("V5 client SDK"));

        // segment:// domain should be rejected
        ConsumerConfigurationData<byte[]> segConf = new ConsumerConfigurationData<>();
        segConf.getTopicNames().add("segment://tenant/ns/my-topic/0000-ffff-0");
        segConf.setSubscriptionName("sub");
        var segFuture = client.subscribeAsync(segConf);
        ex = segFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException);
        assertTrue(ex.getMessage().contains("V5 client SDK"));
    }

    @Test
    public void testRejectScalableDomainOnReader() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        initializeEventLoopGroup(conf);
        @Cleanup
        PulsarClientImpl client = new PulsarClientImpl(conf, eventLoopGroup);

        // topic:// domain should be rejected
        org.apache.pulsar.client.impl.conf.ReaderConfigurationData<byte[]> readerConf =
                new org.apache.pulsar.client.impl.conf.ReaderConfigurationData<>();
        readerConf.getTopicNames().add("topic://tenant/ns/my-topic");
        readerConf.setStartMessageId(org.apache.pulsar.client.api.MessageId.earliest);
        var topicFuture = client.createReaderAsync(readerConf, org.apache.pulsar.client.api.Schema.BYTES);
        var ex = topicFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException,
                "Expected InvalidTopicNameException but got: " + ex);
        assertTrue(ex.getMessage().contains("V5 client SDK"));

        // segment:// domain should be rejected
        org.apache.pulsar.client.impl.conf.ReaderConfigurationData<byte[]> segReaderConf =
                new org.apache.pulsar.client.impl.conf.ReaderConfigurationData<>();
        segReaderConf.getTopicNames().add("segment://tenant/ns/my-topic/0000-ffff-0");
        segReaderConf.setStartMessageId(org.apache.pulsar.client.api.MessageId.earliest);
        var segFuture = client.createReaderAsync(segReaderConf, org.apache.pulsar.client.api.Schema.BYTES);
        ex = segFuture.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException.InvalidTopicNameException);
        assertTrue(ex.getMessage().contains("V5 client SDK"));
    }

    // Regression: a rejected retry schedule in getPartitionedTopicMetadata used to escape and leave the future pending.
    // A user-supplied scheduler can reject while the client is still open, so the caller must see a generic
    // PulsarClientException instead of AlreadyClosedException.
    @Test(timeOut = 30_000)
    public void testGetPartitionedTopicMetadataFailsOnRejectedRetryByOpenScheduler() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setLookupTimeoutMs(5_000);
        initializeEventLoopGroup(conf);

        // Lookup always fails with a retriable error so the retry path is exercised.
        LookupService lookup = mock(LookupService.class);
        PulsarClientException.LookupException lookupCause =
                new PulsarClientException.LookupException("retriable lookup failure");
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(FutureUtil.failedFuture(lookupCause));

        // Scheduler rejects while the client stays open — e.g. a user-supplied scheduler was stopped before
        // the client was closed.
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                .thenThrow(new RejectedExecutionException("scheduler is shut down"));

        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(1, "test-executor");

        ConnectionPool pool = mock(ConnectionPool.class);

        @Cleanup
        PulsarClientImpl client = PulsarClientImpl.builder()
                .conf(conf)
                .eventLoopGroup(eventLoopGroup)
                .connectionPool(pool)
                .internalExecutorProvider(executorProvider)
                .externalExecutorProvider(executorProvider)
                .scheduledExecutorProvider(scheduledProvider)
                .build();
        client.setLookup(lookup);

        assertFalse(client.isClosed(), "Precondition: client must be open for this scenario.");
        CompletableFuture<PartitionedTopicMetadata> metadata =
                client.getPartitionedTopicMetadata("persistent://public/default/rejected-retry", true, true);

        // Use failsWithin so a regression leaves the test thread bounded instead of blocking on join().
        assertThat(metadata).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.class)
                .withMessageContaining("rejected");
        Throwable ex = metadata.handle((v, t) -> t).join();
        assertTrue(ex instanceof PulsarClientException,
                "Expected PulsarClientException but got: " + ex);
        assertFalse(ex instanceof PulsarClientException.AlreadyClosedException,
                "Open client must not surface AlreadyClosedException on scheduler rejection, got: " + ex);
        assertTrue(ex.getCause() instanceof RejectedExecutionException,
                "Expected RejectedExecutionException cause but got: " + ex.getCause());
        assertTrue(Arrays.asList(ex.getSuppressed()).contains(lookupCause),
                "Expected the original lookup failure in suppressed, but got: "
                        + Arrays.toString(ex.getSuppressed()));
    }

    // Regression: a lookup that registers after close() drained the pending set (and before shutdownExecutors()
    // runs) used to schedule its retry on a scheduler that was about to be stopped, leaving the caller pending.
    // The state recheck after registration must fail the lookup immediately.
    @Test(timeOut = 30_000)
    public void testGetPartitionedTopicMetadataFailsWhenRegisteredAfterClose() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setLookupTimeoutMs(5_000);
        initializeEventLoopGroup(conf);

        LookupService lookup = mock(LookupService.class);
        // If the state recheck doesn't fire, the lookup future would be the one returned here and never complete.
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(new CompletableFuture<>());

        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);

        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(1, "test-executor");

        ConnectionPool pool = mock(ConnectionPool.class);

        PulsarClientImpl client = PulsarClientImpl.builder()
                .conf(conf)
                .eventLoopGroup(eventLoopGroup)
                .connectionPool(pool)
                .internalExecutorProvider(executorProvider)
                .externalExecutorProvider(executorProvider)
                .scheduledExecutorProvider(scheduledProvider)
                .build();
        client.setLookup(lookup);

        client.close();
        assertTrue(client.isClosed(), "Precondition: client state must be Closed after close().");

        CompletableFuture<PartitionedTopicMetadata> metadata =
                client.getPartitionedTopicMetadata("persistent://public/default/after-close", true, true);

        // Without the state recheck after register, this would stay pending — the lookup mock never completes
        // and the caller never sees the race with the already-finished drain.
        assertFailsAsClosed(metadata);
    }

    // Regression: a retry that the scheduler already accepted is silently discarded by shutdownNow(),
    // so the caller used to wait forever. close() now fails pending metadata lookups.
    @Test(timeOut = 30_000)
    public void testGetPartitionedTopicMetadataFailsOnCloseAfterAcceptedRetry() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setLookupTimeoutMs(60_000);
        initializeEventLoopGroup(conf);

        LookupService lookup = mock(LookupService.class);
        when(lookup.getPartitionedTopicMetadata(any(TopicName.class), anyBoolean(), anyBoolean()))
                .thenReturn(FutureUtil.failedFuture(
                        new PulsarClientException.LookupException("retriable lookup failure")));

        // Scheduler accepts the retry but holds it — this is what shutdownNow() would then discard.
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
        when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class)))
                .thenAnswer(inv -> mock(java.util.concurrent.ScheduledFuture.class));

        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(1, "test-executor");

        ConnectionPool pool = mock(ConnectionPool.class);

        PulsarClientImpl client = PulsarClientImpl.builder()
                .conf(conf)
                .eventLoopGroup(eventLoopGroup)
                .connectionPool(pool)
                .internalExecutorProvider(executorProvider)
                .externalExecutorProvider(executorProvider)
                .scheduledExecutorProvider(scheduledProvider)
                .build();
        client.setLookup(lookup);

        CompletableFuture<PartitionedTopicMetadata> metadata =
                client.getPartitionedTopicMetadata("persistent://public/default/accepted-retry", true, true);

        // The retry was accepted (scheduler returned a mock future); the lookup future should still be pending
        // because no retry runnable ever runs on the mocked scheduler.
        assertThat(metadata).isNotDone();
        // Simulate the normal shutdown path.
        client.close();
        // Without the close-time fail, the lookup future would never complete and this would fail at timeOut.
        assertFailsAsClosed(metadata);
    }

    private static class CloseCountingServiceUrlProvider implements ServiceUrlProvider {
        private PulsarClient client;
        private int closeCount;

        @Override
        public synchronized void initialize(PulsarClient client) {
            if (this.client != null) {
                throw new IllegalStateException("ServiceUrlProvider has already been initialized");
            }
            this.client = client;
        }

        @Override
        public String getServiceUrl() {
            return "pulsar://localhost:6650";
        }

        @Override
        public synchronized void close() {
            closeCount++;
        }

        synchronized int getCloseCount() {
            return closeCount;
        }
    }
}
