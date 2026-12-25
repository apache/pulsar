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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.customroute.PartialRoundRobinMessageRouterImpl;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.assertj.core.util.Sets;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit Tests of {@link PartitionedProducerImpl}.
 */
public class PartitionedProducerImplTest {

    private static final String TOPIC_NAME = "testTopicName";
    private PulsarClientImpl client;
    @SuppressWarnings("rawtypes")
    private ProducerBuilderImpl producerBuilderImpl;
    @SuppressWarnings("rawtypes")
    private Schema schema;
    private ProducerInterceptors producerInterceptors;
    @SuppressWarnings("rawtypes")
    private CompletableFuture producerCreatedFuture;

    @BeforeMethod(alwaysRun = true)
    @SuppressWarnings({"rawtypes", "unchecked"})
    public void setup() {
        client = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        @SuppressWarnings("unchecked")
        Schema<byte[]> mockedSchema = mock(Schema.class);
        schema = mockedSchema;
        producerInterceptors = mock(ProducerInterceptors.class);
        producerCreatedFuture = new CompletableFuture<>();
        ClientConfigurationData clientConfigurationData = mock(ClientConfigurationData.class);
        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenReturn(mock(Timeout.class));

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);

        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        when(client.getConfiguration()).thenReturn(clientConfigurationData);
        when(client.timer()).thenReturn(timer);
        when(client.newProducer()).thenReturn(producerBuilderImpl);
        when(client.newProducerImpl(anyString(), anyInt(), any(), any(), any(), any(), any()))
                .thenAnswer(invocationOnMock -> {
            return new ProducerImpl<>(client, invocationOnMock.getArgument(0),
                    invocationOnMock.getArgument(2), invocationOnMock.getArgument(5),
                    invocationOnMock.getArgument(1), invocationOnMock.getArgument(3),
                    invocationOnMock.getArgument(4), invocationOnMock.getArgument(6));
        });
    }

    @Test
    public void testSinglePartitionMessageRouterImplInstance() throws NoSuchFieldException, IllegalAccessException {
        ProducerConfigurationData producerConfigurationData = new ProducerConfigurationData();
        producerConfigurationData.setMessageRoutingMode(MessageRoutingMode.SinglePartition);

        MessageRouter messageRouter = getMessageRouter(producerConfigurationData);
        assertTrue(messageRouter instanceof SinglePartitionMessageRouterImpl);
    }

    @Test
    public void testRoundRobinPartitionMessageRouterImplInstance() throws NoSuchFieldException, IllegalAccessException {
        ProducerConfigurationData producerConfigurationData = new ProducerConfigurationData();
        producerConfigurationData.setMessageRoutingMode(MessageRoutingMode.RoundRobinPartition);

        MessageRouter messageRouter = getMessageRouter(producerConfigurationData);
        assertTrue(messageRouter instanceof RoundRobinPartitionMessageRouterImpl);
    }

    @Test
    public void testCustomMessageRouterInstance() throws NoSuchFieldException, IllegalAccessException {
        ProducerConfigurationData producerConfigurationData = new ProducerConfigurationData();
        producerConfigurationData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfigurationData.setCustomMessageRouter(new CustomMessageRouter());

        MessageRouter messageRouter = getMessageRouter(producerConfigurationData);
        assertTrue(messageRouter instanceof CustomMessageRouter);
    }

    @Test
    public void testPartialPartition() {
        final MessageRouter router = new PartialRoundRobinMessageRouterImpl(3);
        final Set<Integer> actualSet = Sets.newHashSet();
        final Message<byte[]> msg = MessageImpl
                .create(new MessageMetadata(), ByteBuffer.wrap(new byte[0]), Schema.BYTES, null);

        for (int i = 0; i < 10; i++) {
            final TopicMetadata metadata = new TopicMetadataImpl(10);
            actualSet.add(router.choosePartition(msg, metadata));
        }
        assertEquals(actualSet.size(), 3);

        try {
            new PartialRoundRobinMessageRouterImpl(0);
            fail();
        } catch (Exception e) {
            assertEquals(e.getClass(), IllegalArgumentException.class);
        }
    }

    @Test
    public void testPartialPartitionWithKey() {
        final MessageRouter router = new PartialRoundRobinMessageRouterImpl(3);
        final Hash hash = Murmur3Hash32.getInstance();
        final List<Integer> expectedHashList = new ArrayList<>();
        final List<Integer> actualHashList = new ArrayList<>();

        for (int i = 0; i < 10; i++) {
            final String key = String.valueOf(i);
            final Message<byte[]> msg = MessageImpl
                    .create(new MessageMetadata().setPartitionKey(key),
                            ByteBuffer.wrap(new byte[0]), Schema.BYTES, null);
            final TopicMetadata metadata = new TopicMetadataImpl(10);
            expectedHashList.add(signSafeMod(hash.makeHash(key), 10));
            actualHashList.add(router.choosePartition(msg, metadata));
        }
        assertNotEquals(actualHashList, expectedHashList);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private MessageRouter getMessageRouter(ProducerConfigurationData producerConfigurationData)
            throws NoSuchFieldException, IllegalAccessException {
        PartitionedProducerImpl impl = new PartitionedProducerImpl(
                client, TOPIC_NAME, producerConfigurationData,
                2, producerCreatedFuture, schema, producerInterceptors);

        Field routerPolicy = impl.getClass().getDeclaredField("routerPolicy");
        routerPolicy.setAccessible(true);
        MessageRouter messageRouter = (MessageRouter) routerPolicy.get(impl);
        assertNotNull(messageRouter);
        return messageRouter;
    }

    private class CustomMessageRouter implements MessageRouter {
        @Override
        public int choosePartition(Message<?> msg, TopicMetadata metadata) {
            int partitionIndex = Integer.parseInt(msg.getKey()) % metadata.numPartitions();
            return partitionIndex;
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetStats() throws Exception {
        String topicName = "test-stats";
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setStatsIntervalSeconds(100);

        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        ProducerConfigurationData producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());

        assertEquals(Long.parseLong("100"), clientImpl.getConfiguration().getStatsIntervalSeconds());

        PartitionedProducerImpl<?> impl = new PartitionedProducerImpl<>(
            clientImpl, topicName, producerConfData,
            1, null, null, null);

        impl.getStats();
    }

    @Test
    public void testGetStatsWithoutArriveUpdateInterval() throws Exception {
        String topicName = "test-stats-without-arrive-interval";
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setStatsIntervalSeconds(100);

        ThreadFactory threadFactory =
                new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoopGroup = EventLoopUtil
                .newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        ProducerConfigurationData producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());

        assertEquals(Long.parseLong("100"), clientImpl.getConfiguration().getStatsIntervalSeconds());

        PartitionedProducerImpl<byte[]> impl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData,
                1, null, null, null);

        impl.getProducers().get(0).getStats().incrementSendFailed();
        ProducerStatsRecorderImpl stats = impl.getStats();
        assertEquals(stats.getTotalSendFailed(), 0);
        // When close producer, the ProducerStatsRecorder will update stats immediately
        impl.close();
        stats = impl.getStats();
        assertEquals(stats.getTotalSendFailed(), 1);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetNumOfPartitions() throws Exception {
        String topicName = "test-get-num-of-partitions";
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setStatsIntervalSeconds(100);

        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        ProducerConfigurationData producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());

        PartitionedProducerImpl<?> partitionedProducerImpl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData, 1, null, null, null);

        assertEquals(partitionedProducerImpl.getNumOfPartitions(), 1);

        String nonPartitionedTopicName = "test-get-num-of-partitions-for-non-partitioned-topic";
        ProducerConfigurationData producerConfDataNonPartitioned = new ProducerConfigurationData();
        ProducerImpl<?> producerImpl = new ProducerImpl<>(clientImpl, nonPartitionedTopicName,
                producerConfDataNonPartitioned, null, 0, null, null, Optional.empty());
        assertEquals(producerImpl.getNumOfPartitions(), 0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testMaxPendingQueueSize() throws Exception {
        String topicName = "test-max-pending-queue-size";
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setStatsIntervalSeconds(100);

        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        // Test set maxPendingMessage to 10
        ProducerConfigurationData producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());
        producerConfData.setMaxPendingMessages(10);
        PartitionedProducerImpl<?> partitionedProducerImpl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData, 1, null, null, null);
        assertEquals(partitionedProducerImpl.getConfiguration().getMaxPendingMessages(), 10);

        // Test set MaxPendingMessagesAcrossPartitions=5 with maxPendingMessages left unset. A fresh
        // configuration is required to express "unset": setting maxPendingMessages back to 0 would mean
        // "no message-count limit", which is a limit of its own and would win over the budget's share.
        producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());
        producerConfData.setMaxPendingMessagesAcrossPartitions(5);
        partitionedProducerImpl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData, 1, null, null, null);
        assertEquals(partitionedProducerImpl.getConfiguration().getMaxPendingMessages(), 5);

        // Test set maxPendingMessage=10 and MaxPendingMessagesAcrossPartitions=10 with 2 partitions
        producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());
        producerConfData.setMaxPendingMessages(10);
        producerConfData.setMaxPendingMessagesAcrossPartitions(10);
        partitionedProducerImpl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData, 2, null, null, null);
        assertEquals(partitionedProducerImpl.getConfiguration().getMaxPendingMessages(), 5);
    }


    @Test
    @SuppressWarnings("unchecked")
    public void testOnTopicsExtended() throws Exception {
        String topicName = "test-on-topics-extended";
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("pulsar://localhost:6650");
        conf.setStatsIntervalSeconds(100);
        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());
        @Cleanup("shutdownGracefully")
        EventLoopGroup eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        ProducerConfigurationData producerConfData = new ProducerConfigurationData();
        producerConfData.setMessageRoutingMode(MessageRoutingMode.CustomPartition);
        producerConfData.setCustomMessageRouter(new CustomMessageRouter());
        producerConfData.setAutoUpdatePartitionsIntervalSeconds(1, TimeUnit.MILLISECONDS);

        PartitionedProducerImpl<?> impl = new PartitionedProducerImpl<>(
                clientImpl, topicName, producerConfData, 1, null, null, null);

        impl.setState(HandlerState.State.Ready);
        Thread.sleep(1000);
        CompletableFuture<?> future = impl.getPartitionsAutoUpdateFuture();

        // When null is returned in method thenCompose we will encounter an NPE exception.
        // Because the returned value will be applied to the next stage.
        // We use future instead of null as the return value.
        assertNotNull(future);
    }

    /**
     * Captures the partition update timer tasks the producer schedules, and only those: the partition producers
     * schedule their own tasks on the same timer.
     */
    private List<Timeout> capturePartitionUpdateTimeouts() {
        List<Timeout> scheduled = new ArrayList<>();
        when(client.timer().newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            Timeout timeout = mock(Timeout.class);
            when(timeout.task()).thenReturn(task);
            if (task.getClass().getEnclosingClass() == PartitionedProducerImpl.class) {
                scheduled.add(timeout);
            }
            return timeout;
        });
        return scheduled;
    }

    private PartitionedProducerImpl<byte[]> newPartitionedProducer() {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setMessageRoutingMode(MessageRoutingMode.RoundRobinPartition);
        return new PartitionedProducerImpl<>(client, TOPIC_NAME, conf, 2, new CompletableFuture<>(), Schema.BYTES,
                null);
    }

    /**
     * A first partition whose connection fails at once ends the creation inside the constructor, before the
     * partition update timer is scheduled. The close found no timer to cancel, so the constructor must cancel the
     * timer it schedules afterwards.
     */
    @Test
    public void testPartitionUpdateTimerIsCancelledWhenTheCreationEndsInTheConstructor() {
        when(client.getConnection(anyString(), anyInt()))
                .thenReturn(FutureUtil.failedFuture(new PulsarClientException.AuthorizationException("not allowed")));
        List<Timeout> scheduled = capturePartitionUpdateTimeouts();

        PartitionedProducerImpl<byte[]> producer = newPartitionedProducer();

        assertTrue(producer.producerCreatedFuture().isCompletedExceptionally());
        assertTrue(producer.isTerminalState(), "the producer ended in its constructor, state " + producer.getState());
        assertEquals(scheduled.size(), 1);
        verify(scheduled.get(0)).cancel();
    }

    /**
     * The partition update task reschedules itself after every run. Once the producer has ended, it must stop,
     * otherwise a timer scheduled after the producer closed keeps the producer reachable forever.
     */
    @Test
    public void testPartitionUpdateTimerStopsOnceTheProducerEnded() throws Exception {
        when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
        List<Timeout> scheduled = capturePartitionUpdateTimeouts();
        PartitionedProducerImpl<byte[]> producer = newPartitionedProducer();
        assertEquals(scheduled.size(), 1, "A producer still being created schedules the timer");

        producer.closeAsync();
        assertTrue(producer.isTerminalState(), "state " + producer.getState());
        scheduled.get(0).task().run(mock(Timeout.class));

        assertEquals(scheduled.size(), 1, "An ended producer does not reschedule the partition update task");
    }

    /**
     * start() creates the producers of partitions 1..n-1 in a callback that runs when the creation future of the
     * first producer completes. When closeAsync() has already iterated the producers, a producer inserted by that
     * callback is never closed and stays connected for the life of the client. Close while the callback creates the
     * second producer, before it is inserted: every partition producer must end closed.
     */
    @Test
    public void testPartitionProducersCreatedAfterCloseAsyncAreClosed() {
        when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());

        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setMessageRoutingMode(MessageRoutingMode.RoundRobinPartition);
        conf.setProducerName("test-partitioned-producer-name");
        CompletableFuture<Producer<byte[]>> created = new CompletableFuture<>();
        PartitionedProducerImpl<byte[]> producer = new PartitionedProducerImpl<>(
                client, TOPIC_NAME, conf, 2, created, Schema.BYTES, null);

        assertEquals(producer.getProducers().size(), 1,
                "only the first partition producer exists while its creation is pending");

        // The creation of the first producer completes, and the close runs concurrently with the callback
        ProducerImpl<byte[]> first = producer.getProducers().get(0);
        doAnswer(invocation -> {
            producer.closeAsync();
            return new ProducerImpl<>(client, invocation.getArgument(0), invocation.getArgument(2),
                    invocation.getArgument(5), invocation.getArgument(1), invocation.getArgument(3),
                    invocation.getArgument(4), invocation.getArgument(6));
        }).when(client).newProducerImpl(anyString(), eq(1), any(), any(), any(), any(), any());
        first.producerCreatedFuture().complete(first);
        assertEquals(producer.getState(), HandlerState.State.Closed);

        // The late producer is closed and stays in the map, like every other closed partition producer: closeAsync()
        // sizes its counter with the map size, so removing it could leave the close future pending.
        assertEquals(producer.getProducers().size(), 2);
        assertTrue(created.isCompletedExceptionally(), "the creation future must not be left pending");
        for (ProducerImpl<byte[]> partitionProducer : producer.getProducers()) {
            assertEquals(partitionProducer.getState(), HandlerState.State.Closed,
                    "the producer of " + partitionProducer.getTopic()
                            + " was created after closeAsync() and left open");
        }
    }

    /**
     * The partition auto-update creates the producers of the new partitions once the lookup of the partitions
     * completes. When closeAsync() ran during the lookup, it has already iterated the producers, so the new
     * producers must be closed instead of being left connected.
     */
    @Test
    public void testPartitionProducersCreatedByAutoUpdateAfterCloseAsyncAreClosed() throws Exception {
        when(client.getConnection(anyString(), anyInt())).thenReturn(new CompletableFuture<>());
        CompletableFuture<List<String>> lookup = new CompletableFuture<>();
        when(client.getPartitionsForTopic(eq(TOPIC_NAME), eq(false))).thenReturn(lookup);
        List<Timeout> scheduled = capturePartitionUpdateTimeouts();
        PartitionedProducerImpl<byte[]> producer = newPartitionedProducer();
        producer.setState(HandlerState.State.Ready);

        scheduled.get(0).task().run(mock(Timeout.class));
        CompletableFuture<Void> updateFuture = producer.getPartitionsAutoUpdateFuture();
        assertFalse(updateFuture.isDone(), "the update waits for the lookup of the partitions");

        producer.closeAsync();
        assertEquals(producer.getState(), HandlerState.State.Closed);

        TopicName topicName = TopicName.get(TOPIC_NAME);
        lookup.complete(List.of(topicName.getPartition(0).toString(), topicName.getPartition(1).toString(),
                topicName.getPartition(2).toString()));

        assertTrue(updateFuture.isCompletedExceptionally());
        assertEquals(producer.getProducers().size(), 2, "the new producer stays in the map, closed");
        for (ProducerImpl<byte[]> partitionProducer : producer.getProducers()) {
            assertEquals(partitionProducer.getState(), HandlerState.State.Closed,
                    "the producer of " + partitionProducer.getTopic()
                            + " was created after closeAsync() and left open");
        }
    }

}
