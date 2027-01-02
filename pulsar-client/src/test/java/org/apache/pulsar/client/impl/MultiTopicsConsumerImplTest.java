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

import static org.apache.pulsar.client.impl.ClientTestFixtures.assertConsumerDeregistered;
import static org.apache.pulsar.client.impl.ClientTestFixtures.assertConsumerRegistered;
import static org.apache.pulsar.client.impl.ClientTestFixtures.createDelayedCompletedFuture;
import static org.apache.pulsar.client.impl.ClientTestFixtures.createExceptionFuture;
import static org.apache.pulsar.client.impl.ClientTestFixtures.createPulsarClientMockWithMockedClientCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import lombok.Cleanup;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerInterceptor;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.netty.EventLoopUtil;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit Tests of {@link MultiTopicsConsumerImpl}.
 */
public class MultiTopicsConsumerImplTest {

    private ExecutorProvider executorProvider;
    private ExecutorService internalExecutor;

    @BeforeMethod(alwaysRun = true)
    public void setUp() {
        executorProvider = new ExecutorProvider(1, "MultiTopicsConsumerImplTest");
        internalExecutor = Executors.newSingleThreadScheduledExecutor();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanUp() {
        if (executorProvider != null) {
            executorProvider.shutdownNow();
            executorProvider = null;
        }
        if (internalExecutor != null) {
            internalExecutor.shutdownNow();
            internalExecutor = null;
        }
    }

    @SuppressWarnings({"deprecation", "unchecked"})
    @Test
    public void testGetStats() throws Exception {
        String topicName = "test-stats";
        ClientConfigurationData conf = new ClientConfigurationData();
        // ip and port is arbitrary since test will attempt to make a connection
        // and the connection is not needed for making the test to pass. This test should be improved.
        conf.setServiceUrl("pulsar://127.0.0.99:23456");
        conf.setStatsIntervalSeconds(100);

        ThreadFactory threadFactory = new DefaultThreadFactory("client-test-stats", Thread.currentThread().isDaemon());

        @Cleanup("shutdown")
        EventLoopGroup eventLoopGroup = EventLoopUtil.newEventLoopGroup(conf.getNumIoThreads(), false, threadFactory);

        @Cleanup("shutdownNow")
        ExecutorProvider executorProvider = new ExecutorProvider(1, "client-test-stats");

        @Cleanup
        PulsarClientImpl clientImpl = new PulsarClientImpl(conf, eventLoopGroup);

        @SuppressWarnings("rawtypes")
        ConsumerConfigurationData consumerConfData = new ConsumerConfigurationData();
        consumerConfData.setTopicNames(Sets.newHashSet(topicName));

        assertEquals(Long.parseLong("100"), clientImpl.getConfiguration().getStatsIntervalSeconds());

        @SuppressWarnings("rawtypes")
        MultiTopicsConsumerImpl impl = new MultiTopicsConsumerImpl(
            clientImpl, consumerConfData,
            executorProvider, null, Schema.BYTES, null, true);

        impl.getStats();

        clientImpl.close();
        executorProvider.shutdownNow();
        eventLoopGroup.shutdownGracefully().get();
    }

    // Test uses a mocked PulsarClientImpl which will complete the getPartitionedTopicMetadata() internal async call
    // after a delay longer than the interval between the two subscribeAsync() calls in the test method body.
    //
    // Code under tests is using CompletableFutures. Theses may hang indefinitely if code is broken.
    // That's why a test timeout is defined.
    @Test(timeOut = 10000)
    public void testParallelSubscribeAsync() throws Exception {
        String topicName = "parallel-subscribe-async-topic";
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer();

        CompletableFuture<Void> firstInvocation = impl.subscribeAsync(topicName, true);
        Thread.sleep(5); // less than completionDelayMillis
        CompletableFuture<Void> secondInvocation = impl.subscribeAsync(topicName, true);

        firstInvocation.get(); // does not throw
        Throwable t = expectThrows(ExecutionException.class, secondInvocation::get);
        Throwable cause = t.getCause();
        assertEquals(cause.getClass(), PulsarClientException.class);
        assertTrue(cause.getMessage().endsWith("Topic is already being subscribed for in other thread."));
    }

    private MultiTopicsConsumerImpl<byte[]> createMultiTopicsConsumer() {
        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        return createMultiTopicsConsumer(consumerConfData);
    }

    private MultiTopicsConsumerImpl<byte[]> createMultiTopicsConsumer(
            ConsumerConfigurationData<byte[]> consumerConfData) {
        int completionDelayMillis = 100;
        Schema<byte[]> schema = Schema.BYTES;
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenAnswer(invocation -> createDelayedCompletedFuture(
                new PartitionedTopicMetadata(), completionDelayMillis));
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, consumerConfData, executorProvider,
                new CompletableFuture<>(), schema, null, true);
        return impl;
    }

    @DataProvider
    public static Object[][] unsubscribeOneTopic() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "unsubscribeOneTopic")
    public void testRejectedUnsubscribeKeepsRemainingPartitionUsable(boolean oneTopic) throws Exception {
        String topic = "persistent://public/default/rejected-unsubscribe";
        String first = topic + "-partition-0";
        String second = topic + "-partition-1";
        ClientCnx cnx = ClientTestFixtures.mockClientCnx();
        PulsarClientImpl client = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor, cnx);
        ClientCnx busy = ClientTestFixtures.mockClientCnx();
        doReturn(CompletableFuture.completedFuture(Pair.of(busy, false)))
                .when(client).getConnection(eq(second), anyInt());
        @Cleanup("stop")
        Timer timer = new HashedWheelTimer();
        when(client.timer()).thenReturn(timer);
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setSubscriptionType(SubscriptionType.Shared);
        conf.setAutoUpdatePartitions(true);
        conf.setAutoUpdatePartitionsIntervalSeconds(60);
        conf.setAckTimeoutMillis(60_000);
        try (MultiTopicsConsumerImpl<byte[]> parent = new MultiTopicsConsumerImpl<>(client, conf, executorProvider,
                new CompletableFuture<>(), Schema.BYTES, null, true)) {
            parent.subscribeAsync(topic, 2).get(5, TimeUnit.SECONDS);
            ConsumerImpl<byte[]> accepted = parent.consumers.get(first);
            ConsumerImpl<byte[]> rejected = parent.consumers.get(second);
            Timeout original = parent.getPartitionsAutoUpdateTimeout();
            TopicMessageIdImpl pending = new TopicMessageIdImpl(second, new MessageIdImpl(2, 0, 1));
            parent.getUnAckedMessageTracker().add(new TopicMessageIdImpl(first, new MessageIdImpl(1, 0, 0)));
            parent.getUnAckedMessageTracker().add(pending);
            parent.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(first, newMessage(first, 1, 1, 0), accepted));
            parent.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(second, newMessage(second, 2, 1, 1), rejected));

            // Only the second partition still has another consumer on the subscription.
            doAnswer(invocation -> {
                invocation.<ByteBuf>getArgument(0).release();
                return CompletableFuture.failedFuture(new PulsarClientException.ConsumerBusyException("busy"));
            }).doAnswer(invocation -> {
                invocation.<ByteBuf>getArgument(0).release();
                return CompletableFuture.completedFuture(null);
            }).when(busy).sendRequestWithId(any(), anyLong());
            if (oneTopic) {
                ExecutionException error = expectThrows(ExecutionException.class,
                        () -> parent.unsubscribeAsync(topic).get(5, TimeUnit.SECONDS));
                assertThat(error.getCause()).isInstanceOf(PulsarClientException.ConsumerBusyException.class);
            } else {
                expectThrows(PulsarClientException.ConsumerBusyException.class, parent::unsubscribe);
            }

            assertThat(accepted.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(rejected.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(parent.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(parent.getConsumers()).containsExactly(rejected);
            assertThat(parent.allTopicPartitionsNumber.get()).isEqualTo(1);
            assertThat(parent.getUnAckedMessageTracker().size()).isEqualTo(1);
            assertThat(parent.getUnAckedMessageTracker().remove(pending)).isTrue();
            assertThat(parent.topicsForPartitionUpdate).containsExactly(topic);
            assertThat(parent.getPartitionsAutoUpdateTimeout()).isNotNull();
            assertThat(parent.getPartitionsAutoUpdateTimeout().isCancelled()).isFalse();
            assertThat(original.isCancelled()).isEqualTo(!oneTopic);
            assertThat(parent.receive(5, TimeUnit.SECONDS).getTopicName()).isEqualTo(second);

            CompletableFuture<Message<byte[]>> receive = parent.receiveAsync();
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(rejected::hasNextPendingReceive);
            rejected.notifyPendingReceivedCallback(newMessage(second, 2, 2, 1), null);
            assertThat(receive.get(5, TimeUnit.SECONDS).getTopicName()).isEqualTo(second);
            parent.unsubscribeAsync().get(5, TimeUnit.SECONDS);
            assertThat(parent.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(parent.getPartitionsAutoUpdateTimeout()).isNull();
        }
    }

    @Test(timeOut = 10000)
    public void testUnsubscribeThenCloseClosesConsumerInterceptors() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerInterceptor<byte[]> interceptor = mock();
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<>(clientMock, conf, executorProvider,
                new CompletableFuture<>(), Schema.BYTES,
                new ConsumerInterceptors<>(Collections.singletonList(interceptor)), true);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        when(partitionConsumer.unsubscribeAsync(anyBoolean())).thenReturn(CompletableFuture.completedFuture(null));
        when(partitionConsumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));

        impl.unsubscribeAsync().get(5, TimeUnit.SECONDS);
        // unsubscribe() leaves the consumer Closed, and the later close() returns early, so the interceptors
        // must be closed by the unsubscribe itself.
        assertThat(impl.getState()).isEqualTo(HandlerState.State.Closed);

        impl.closeAsync().get(5, TimeUnit.SECONDS);

        verify(interceptor).close();
    }

    @Test
    public void testPartitionUpdateSkipsInitialSubscriptionDuringRollback() throws Exception {
        String topic = "persistent://public/default/initial-subscription";
        String failedPartition = topic + "-partition-0";
        String pendingPartition = topic + "-partition-1";
        ClientCnx connection = ClientTestFixtures.mockClientCnx();
        PulsarClientImpl client = createPulsarClientMockWithMockedClientCnx(
                executorProvider, internalExecutor, connection);
        when(client.timer().newTimeout(any(), eq(60L), eq(TimeUnit.SECONDS))).thenAnswer(invocation -> {
            Timeout timeout = mock(Timeout.class);
            TimerTask task = invocation.getArgument(0);
            when(timeout.task()).thenReturn(task);
            return timeout;
        });
        var failure = new PulsarClientException.AuthorizationException("lookup denied");
        when(client.getConnection(eq(failedPartition), anyInt()))
                .thenReturn(CompletableFuture.failedFuture(failure))
                .thenReturn(CompletableFuture.completedFuture(Pair.of(connection, false)));
        CompletableFuture<Pair<ClientCnx, Boolean>> pendingConnection = new CompletableFuture<>();
        when(client.getConnection(eq(pendingPartition), anyInt())).thenReturn(pendingConnection);
        when(client.getPartitionsForTopic(topic, false))
                .thenReturn(CompletableFuture.completedFuture(List.of(failedPartition, pendingPartition)));

        Schema<byte[]> schema = mock();
        when(schema.getSchemaInfo()).thenReturn(Schema.BYTES.getSchemaInfo());
        CompletableFuture<Void> rollbackStarted = new CompletableFuture<>();
        CompletableFuture<Void> schemaClosed = new CompletableFuture<>();
        when(schema.closeAsync()).thenAnswer(invocation -> {
            rollbackStarted.complete(null);
            return schemaClosed;
        });

        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.getTopicNames().add(topic);
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(true);
        CompletableFuture<Consumer<byte[]>> subscription = new CompletableFuture<>();
        MultiTopicsConsumerImpl<byte[]> parent = MultiTopicsConsumerImpl.createPartitionedConsumer(
                client, conf, executorProvider, subscription, 2, schema, null);
        Timeout timeout = parent.getPartitionsAutoUpdateTimeout();
        ConsumerImpl<byte[]> failedChild = parent.consumers.get(failedPartition);
        assertTrue(failedChild.subscribeFuture().isCompletedExceptionally());

        ConsumerImpl<byte[]> childAfterUpdate = null;
        try {
            pendingConnection.completeExceptionally(failure);
            rollbackStarted.get(5, TimeUnit.SECONDS);
            assertFalse(subscription.isDone());

            // Rollback has captured the original children, but their asynchronous close is still pending.
            PartitionsChangedListener listener = parent.topicsPartitionChangedListener;
            listener.onTopicsExtended(List.of(topic)).get(5, TimeUnit.SECONDS);
            childAfterUpdate = parent.consumers.get(failedPartition);
            assertSame(childAfterUpdate, failedChild, "Partition update replaced a child during initial rollback");
            verify(client).getConnection(eq(failedPartition), anyInt());
        } finally {
            schemaClosed.complete(null);
            try {
                expectThrows(ExecutionException.class, () -> subscription.get(5, TimeUnit.SECONDS));
            } finally {
                if (childAfterUpdate != null && childAfterUpdate != failedChild) {
                    childAfterUpdate.closeAsync().get(5, TimeUnit.SECONDS);
                }
            }
        }
        assertTrue(parent.getPartitions().isEmpty());
        // An expired timeout can still run after cleanup cancelled partition updates.
        timeout.task().run(timeout);
        assertNull(parent.getPartitionsAutoUpdateTimeout());
    }

    @Test
    public void testFailedPartitionedSubscribeClosesInterceptorsOnce() throws Exception {
        String topic = "persistent://public/default/failed-subscribe-interceptors";
        String partition = topic + "-partition-0";
        PulsarClientImpl client = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        client.getConfiguration().setStatsIntervalSeconds(0);
        when(client.getConnection(eq(partition), anyInt())).thenReturn(CompletableFuture.failedFuture(
                new PulsarClientException.AuthorizationException("lookup denied")));

        ConsumerInterceptor<byte[]> interceptor = mock();
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.getTopicNames().add(topic);
        conf.setSubscriptionName("subscription");
        CompletableFuture<Consumer<byte[]>> subscription = new CompletableFuture<>();
        MultiTopicsConsumerImpl<byte[]> parent = MultiTopicsConsumerImpl.createPartitionedConsumer(
                client, conf, executorProvider, subscription, 1, Schema.BYTES,
                new ConsumerInterceptors<>(Collections.singletonList(interceptor)));

        expectThrows(ExecutionException.class, () -> subscription.get(5, TimeUnit.SECONDS));
        assertEquals(parent.getState(), HandlerState.State.Failed);
        verify(interceptor).close();
    }

    @Test
    public void testCloseWaitsForPartitionReplacement() throws Exception {
        String topic = "persistent://public/default/close-during-retry";
        String first = topic + "-partition-0";
        String second = topic + "-partition-1";
        ClientCnx connection = ClientTestFixtures.mockClientCnx();
        PulsarClientImpl client = createPulsarClientMockWithMockedClientCnx(
                executorProvider, internalExecutor, connection);
        client.getConfiguration().setStatsIntervalSeconds(0);
        doReturn(CompletableFuture.completedFuture(List.of(first, second)))
                .when(client).getPartitionsForTopic(topic, false);
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch continueLookup = new CountDownLatch(1);
        doReturn(CompletableFuture.failedFuture(new PulsarClientException.AuthorizationException("denied")))
                .doAnswer(invocation -> {
                    lookupStarted.countDown();
                    assertTrue(continueLookup.await(20, TimeUnit.SECONDS));
                    return CompletableFuture.completedFuture(Pair.of(connection, false));
                }).when(client).getConnection(eq(second), anyInt());

        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.getTopicNames().add(topic);
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(true);
        CompletableFuture<Consumer<byte[]>> subscribed = new CompletableFuture<>();
        MultiTopicsConsumerImpl<byte[]> parent = MultiTopicsConsumerImpl.createPartitionedConsumer(
                client, conf, executorProvider, subscribed, 1, Schema.BYTES, null);
        subscribed.get(10, TimeUnit.SECONDS);
        ConsumerImpl<byte[]> firstChild = parent.consumers.get(first);
        assertConsumerRegistered(connection, firstChild);

        PartitionsChangedListener updates = parent.topicsPartitionChangedListener;
        updates.onTopicsExtended(List.of(topic)).get(10, TimeUnit.SECONDS);
        assertTrue(parent.consumers.get(second).subscribeFuture().isCompletedExceptionally());

        // The retry blocks in the lookup until it is released, so it doesn't run on the common pool
        @Cleanup("shutdownNow")
        ExecutorService retryExecutor = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> retry = CompletableFuture.runAsync(() ->
                updates.onTopicsExtended(List.of(topic)).join(), retryExecutor);
        CompletableFuture<Void> close;
        CompletableFuture<Void> secondClose;
        try {
            assertTrue(lookupStarted.await(10, TimeUnit.SECONDS));
            close = parent.closeAsync();
            assertFalse(close.isDone(), "close must wait until the replacement is published");
            secondClose = parent.closeAsync();
            assertFalse(secondClose.isDone(), "concurrent callers must wait for the same shutdown");
        } finally {
            continueLookup.countDown();
        }
        close.get(10, TimeUnit.SECONDS);
        secondClose.get(10, TimeUnit.SECONDS);
        retry.get(10, TimeUnit.SECONDS);
        ConsumerImpl<byte[]> replacement = parent.consumers.get(second);
        assertEquals(parent.getState(), HandlerState.State.Closed);
        try {
            assertFalse(replacement.isConnected(), "Replacement still connected after parent.closeAsync() completed");
            assertConsumerDeregistered(connection, firstChild);
            assertConsumerDeregistered(connection, replacement);
        } finally {
            replacement.closeAsync().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPartitionUpdateJittersFailedSubscriptionsOnly() throws Exception {
        String topic = "persistent://public/default/partition-update";
        String partition = topic + "-partition-0";
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        Timer timer = mock(Timer.class);
        List<Timeout> scheduled = new ArrayList<>();
        List<Long> delays = new ArrayList<>();
        List<TimeUnit> units = new ArrayList<>();
        when(clientMock.timer()).thenReturn(timer);
        when(timer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            Timeout timeout = mock(Timeout.class);
            when(timeout.task()).thenReturn(task);
            scheduled.add(timeout);
            delays.add(invocation.getArgument(1));
            units.add(invocation.getArgument(2));
            return timeout;
        });

        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(true);
        conf.setAutoUpdatePartitionsIntervalSeconds(60);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<>(clientMock, conf, executorProvider,
                new CompletableFuture<>(), Schema.BYTES, null, true);
        impl.partitionedTopics.put(topic, 1);
        impl.topicsForPartitionUpdate.add(topic);
        ConsumerImpl<byte[]> child = mock(ConsumerImpl.class);
        when(child.subscribeFuture()).thenReturn(CompletableFuture.completedFuture(child));
        impl.consumers.put(partition, child);
        CompletableFuture<List<String>> healthyLookup = new CompletableFuture<>();
        CompletableFuture<List<String>> failedLookup = new CompletableFuture<>();
        when(clientMock.getPartitionsForTopic(topic, false)).thenReturn(healthyLookup, failedLookup);

        // Healthy children start the metadata check immediately and only schedule the next periodic check.
        scheduled.get(0).task().run(scheduled.get(0));
        verify(clientMock, times(1)).getPartitionsForTopic(topic, false);
        assertEquals(scheduled.size(), 2);
        assertEquals(units.get(1), TimeUnit.SECONDS);
        scheduled.get(1).task().run(scheduled.get(1));
        verify(clientMock, times(1)).getPartitionsForTopic(topic, false);
        assertEquals(scheduled.size(), 3);
        healthyLookup.complete(List.of(partition));
        assertTrue(impl.partitionsAutoUpdateFuture.isDone());

        // A failed child schedules one short delay, and further ticks cannot overlap it.
        when(child.subscribeFuture()).thenReturn(CompletableFuture.failedFuture(new RuntimeException("failed")));
        scheduled.get(2).task().run(scheduled.get(2));
        verify(clientMock, times(1)).getPartitionsForTopic(topic, false);
        assertEquals(scheduled.size(), 5);
        assertEquals(units.get(3), TimeUnit.MILLISECONDS);
        assertTrue(delays.get(3) >= 0 && delays.get(3) <= 5_000);
        assertEquals(units.get(4), TimeUnit.SECONDS);
        scheduled.get(4).task().run(scheduled.get(4));
        assertEquals(scheduled.size(), 6);
        assertEquals(units.get(5), TimeUnit.SECONDS);
        scheduled.get(3).task().run(scheduled.get(3));
        verify(clientMock, times(2)).getPartitionsForTopic(topic, false);
        assertFalse(impl.partitionsAutoUpdateFuture.isDone());
        scheduled.get(5).task().run(scheduled.get(5));
        verify(clientMock, times(2)).getPartitionsForTopic(topic, false);
        assertEquals(scheduled.size(), 7);
        impl.setState(HandlerState.State.Closed);
        failedLookup.complete(List.of(partition));
        assertTrue(impl.partitionsAutoUpdateFuture.isDone());
    }

    @Test
    public void testReceiveAsyncCanBeCancelled() {
        // given
        MultiTopicsConsumerImpl<byte[]> consumer = createMultiTopicsConsumer();
        CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
        Awaitility.await().untilAsserted(() -> assertTrue(consumer.hasNextPendingReceive()));
        // when
        future.cancel(true);
        // then
        assertTrue(consumer.pendingReceives.isEmpty());
    }

    @Test
    public void testBatchReceiveAsyncCanBeCancelled() {
        // given
        MultiTopicsConsumerImpl<byte[]> consumer = createMultiTopicsConsumer();
        CompletableFuture<Messages<byte[]>> future = consumer.batchReceiveAsync();
        Awaitility.await().untilAsserted(() -> assertTrue(consumer.hasPendingBatchReceive()));
        // when
        future.cancel(true);
        // then
        assertFalse(consumer.hasPendingBatchReceive());
    }

    @Test(expectedExceptions = {IllegalArgumentException.class})
    public void testValidTopicNames() {
        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        consumerConfData.setTopicNames(Sets.newHashSet("persistent://public/invalid-topic"));
        createMultiTopicsConsumer(consumerConfData);
    }

    @Test
    public void testConsumerCleanupOnSubscribeFailure() {
        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        consumerConfData.setTopicNames(new HashSet<>(Arrays.asList("a", "b", "c")));
        int completionDelayMillis = 10;
        Schema<byte[]> schema = Schema.BYTES;
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenAnswer(invocation -> createExceptionFuture(
                new PulsarClientException.InvalidConfigurationException("a mock exception"), completionDelayMillis));
        CompletableFuture<Consumer<byte[]>> completeFuture = new CompletableFuture<>();
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(clientMock, consumerConfData,
                executorProvider, completeFuture, schema, null, true);
        // assert that we don't start in closed, then we move to closed and get an exception
        // indicating that closeAsync was called
        assertEquals(impl.getState(), HandlerState.State.Uninitialized);
        try {
            completeFuture.get(2, TimeUnit.SECONDS);
        } catch (Throwable ignore) {
            // just ignore the exception
        }
        assertTrue(completeFuture.isCompletedExceptionally());
        assertEquals(impl.getConsumers().size(), 0);
        assertEquals(impl.getState(), HandlerState.State.Closed);
        verify(clientMock, times(1)).cleanupConsumer(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCloseDiscardsQueuedMessages() throws Exception {
        MultiTopicsConsumerImpl<byte[]> consumer = createMultiTopicsConsumer();
        TopicMessageImpl<byte[]> message = mock(TopicMessageImpl.class);
        when(message.size()).thenReturn(100);
        consumer.enqueueMessageAndCheckBatchReceive(message);
        assertEquals(consumer.getIncomingMessageSize(), 100);

        consumer.closeAsync().get(10, TimeUnit.SECONDS);

        verify(message).release();
        assertEquals(consumer.getTotalIncomingMessages(), 0);
        assertEquals(consumer.getIncomingMessageSize(), 0);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testRedeliverGivesBackPermitsOfMessagesQueuedForListener() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        int numMessages = 3;
        AtomicInteger listenedMessages = new AtomicInteger();
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Failover);
        conf.setMessageListenerExecutor((message, runnable) -> runnable.run());
        conf.setMessageListener((consumer, message) -> listenedMessages.incrementAndGet());
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);

        ConsumerImpl<byte[]> partitionConsumer = mock(ConsumerImpl.class);
        when(partitionConsumer.getTopic()).thenReturn(topic);
        when(partitionConsumer.isValidConsumerEpoch(any())).thenReturn(true);

        impl.internalPinnedExecutor.submit(() -> {
            // Queue messages for the listener, as receiving them from a partition consumer does...
            for (int i = 0; i < numMessages; i++) {
                MessageImpl<byte[]> message = MessageImpl.create(topic, new MessageIdImpl(1, i, 0),
                        new MessageMetadata(), Unpooled.wrappedBuffer(new byte[1]), Optional.empty(), null,
                        Schema.BYTES, 0, false, 0);
                impl.enqueueMessageAndCheckBatchReceive(new TopicMessageImpl<>(topic, message, partitionConsumer));
            }
            // ...while another thread requests a redelivery, whose task is queued before the listener drain
            impl.redeliverUnacknowledgedMessages();
            impl.tryTriggerListener();
        }).get();
        // The redelivery and the listener drain run on the pinned executor before this task
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The redelivery discarded the messages, so each must give its permit back to the consumer that received it
        assertEquals(listenedMessages.get(), 0);
        verify(partitionConsumer, times(numMessages)).increaseAvailablePermits(any(MessageImpl.class));
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testSelectiveSeekGivesBackPermitsOfDroppedMessageOnce() throws Exception {
        String soughtTopic = "persistent://public/default/topic-partition-0";
        String skippedTopic = "persistent://public/default/topic-partition-1";
        int receiverQueueSize = 1;
        AtomicInteger listenedMessages = new AtomicInteger();
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setMessageListenerExecutor((message, runnable) -> runnable.run());
        conf.setMessageListener((consumer, message) -> listenedMessages.incrementAndGet());
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ClientCnx cnx = mock(ClientCnx.class);
        ConsumerImpl<byte[]> soughtConsumer = addPartitionConsumer(impl, soughtTopic, cnx, receiverQueueSize);
        ConsumerImpl<byte[]> skippedConsumer = addPartitionConsumer(impl, skippedTopic, cnx, receiverQueueSize);
        // Seeking a message of one partition skips the other, whose consumer neither seeks nor reconnects
        TopicMessageIdImpl seekMessageId = new TopicMessageIdImpl(soughtTopic, new MessageIdImpl(1, 0, 0));
        when(soughtConsumer.seekAsyncAtPosition(seekMessageId)).thenReturn(CompletableFuture.completedFuture(null));

        impl.internalPinnedExecutor.submit(() -> {
            // Queue a message of each partition for the listener, as receiving them from their consumers does
            impl.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(soughtTopic, newMessage(soughtTopic, 1, 1, 0), soughtConsumer));
            impl.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(skippedTopic, newMessage(skippedTopic, 2, 0, 1), skippedConsumer));
        }).get();
        impl.seekAsync(seekMessageId).get();
        // The receive tasks that the seek started run on the pinned executor before this task
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The seek dropped the message of the partition that sought, and refilled the receiver queue of its consumer:
        // the refill covers the message's permit, so giving it back too would credit it twice
        assertEquals(listenedMessages.get(), 0);
        verify(soughtConsumer, never()).increaseAvailablePermits(any(MessageImpl.class));
        verify(soughtConsumer).increaseAvailablePermits(cnx, receiverQueueSize);
        // The message of the skipped partition stays queued, still holding its permit
        assertEquals(impl.getTotalIncomingMessages(), 1);
        verify(skippedConsumer, never()).increaseAvailablePermits(any(MessageImpl.class));
        verify(skippedConsumer, never()).increaseAvailablePermits(any(ClientCnx.class), anyInt());
    }

    @Test
    public void testUnsubscribeAsyncInvalidTopicNameReturnsFailedFuture() {
        MultiTopicsConsumerImpl<byte[]> consumer = createMultiTopicsConsumer();
        CompletableFuture<Void> future = consumer.unsubscribeAsync("persistent://public/invalid-topic");

        assertTrue(future.isCompletedExceptionally());
        CompletionException ex = expectThrows(CompletionException.class, future::join);
        assertTrue(ex.getCause() instanceof IllegalArgumentException);
    }

    // unsubscribeAsync() closes the child consumers in one pass over consumers.values(), but a
    // topic subscription that is already in flight inserts its child consumer afterwards and nothing re-checks
    // the state. The child is created and subscribed on the broker, but never unsubscribed or closed, and a
    // later close() returns immediately because the parent is already Closed. The same race is reachable from
    // PatternMultiTopicsConsumerImpl, whose topic recheck calls subscribeAsync() for every new topic.
    @Test(timeOut = 30_000)
    public void testUnsubscribeDoesNotLeaveChildOfInFlightSubscribeOpen() throws Exception {
        String topic = "persistent://public/default/late-subscribe";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        CompletableFuture<PartitionedTopicMetadata> pendingMetadata = new CompletableFuture<>();
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean())).thenReturn(pendingMetadata);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, conf, executorProvider, new CompletableFuture<>(), Schema.BYTES, null, true);

        try {
            // A subscription to a new topic is in flight: its metadata lookup has not completed yet
            CompletableFuture<Void> subscribe = impl.subscribeAsync(topic, true);
            // The application unsubscribes the consumer while the subscription is in flight
            CompletableFuture<Void> unsubscribe = impl.unsubscribeAsync(false);
            // The metadata lookup completes after the unsubscribe pass has visited consumers.values(): the
            // in-flight subscription inserts its child into a consumer that is Closing or Closed
            pendingMetadata.complete(new PartitionedTopicMetadata());

            // Wait for both operations to complete, whatever the race handling does with them
            settleIgnoringResult(subscribe);
            settleIgnoringResult(unsubscribe);

            // The late child must get the same treatment as the children the pass saw: it must be closed or
            // unsubscribed, or never created. It must not be left Ready and open.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                ConsumerImpl<byte[]> child = impl.consumers.get(topic);
                assertThat(child == null || child.getState() != HandlerState.State.Ready)
                        .as("child consumers inserted after the unsubscribe pass must not be left open")
                        .isTrue();
            });
        } finally {
            // Best-effort cleanup, so that a failing run does not leak child consumers
            for (ConsumerImpl<byte[]> child : impl.getConsumers()) {
                try {
                    child.closeAsync().get(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }
        }
    }

    // The unsubscribe arrives after the subscription has passed its state check and is only waiting for the lookup
    // of the existing partitions: the children it inserts afterwards must be released by the unsubscribe.
    @Test(timeOut = 30_000)
    public void testUnsubscribeWaitsForChildrenOfInFlightSubscribe() throws Exception {
        String topic = "persistent://public/default/late-partitions";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(false);
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));
        CompletableFuture<GetTopicsResult> pendingPartitions = new CompletableFuture<>();
        LookupService lookup = mock(LookupService.class);
        when(lookup.getTopicsUnderNamespace(any(), any(), any(), any())).thenReturn(pendingPartitions);
        when(clientMock.getLookup()).thenReturn(lookup);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, conf, executorProvider, new CompletableFuture<>(), Schema.BYTES, null, true);

        try {
            CompletableFuture<Void> subscribe = impl.subscribeAsync(topic, false);
            CompletableFuture<Void> unsubscribe = impl.unsubscribeAsync(false);
            assertFalse(unsubscribe.isDone(), "unsubscribe must wait for the in-flight subscription to publish");

            pendingPartitions.complete(new GetTopicsResult(
                    List.of(topic + "-partition-0", topic + "-partition-1"), null, false, true));

            settleIgnoringResult(subscribe);
            settleIgnoringResult(unsubscribe);

            assertEquals(impl.getState(), HandlerState.State.Closed);
            assertThat(impl.getConsumers())
                    .as("children published by the in-flight subscription must not be left open")
                    .allSatisfy(child -> assertNotEquals(child.getState(), HandlerState.State.Ready));
        } finally {
            for (ConsumerImpl<byte[]> child : impl.getConsumers()) {
                try {
                    child.closeAsync().get(5, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }
        }
    }

    // The publication a topic subscribe registers must be completed on every path. If it is not, beginClosing() waits
    // for it forever and close() never completes.
    @Test(timeOut = 30_000)
    public void testCloseCompletesAfterSubscribeFailedToLookupExistingPartitions() throws Exception {
        String topic = "persistent://public/default/failed-partitions-lookup";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(false);
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));
        LookupService lookup = mock(LookupService.class);
        when(lookup.getTopicsUnderNamespace(any(), any(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new PulsarClientException("lookup failed")));
        when(clientMock.getLookup()).thenReturn(lookup);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, conf, executorProvider, new CompletableFuture<>(), Schema.BYTES, null, true);

        CompletableFuture<Void> subscribe = impl.subscribeAsync(topic, false);
        assertThrows(ExecutionException.class, () -> subscribe.get(10, TimeUnit.SECONDS));

        impl.closeAsync().get(10, TimeUnit.SECONDS);
        assertEquals(impl.getState(), HandlerState.State.Closed);
    }

    @Test(timeOut = 30_000)
    public void testCloseCompletesAfterSubscribeThrewWhileLookingUpExistingPartitions() throws Exception {
        String topic = "persistent://public/default/throwing-partitions-lookup";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setAutoUpdatePartitions(false);
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(2)));
        LookupService lookup = mock(LookupService.class);
        when(lookup.getTopicsUnderNamespace(any(), any(), any(), any()))
                .thenThrow(new IllegalStateException("lookup threw"));
        when(clientMock.getLookup()).thenReturn(lookup);
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, conf, executorProvider, new CompletableFuture<>(), Schema.BYTES, null, true);

        CompletableFuture<Void> subscribe = impl.subscribeAsync(topic, false);
        assertThrows(ExecutionException.class, () -> subscribe.get(10, TimeUnit.SECONDS));

        impl.closeAsync().get(10, TimeUnit.SECONDS);
        assertEquals(impl.getState(), HandlerState.State.Closed);
    }

    @Test(timeOut = 30_000)
    public void testCloseCompletesAfterSubscribeToNonPartitionedTopic() throws Exception {
        String topic = "persistent://public/default/non-partitioned";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()));
        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<byte[]>(
                clientMock, conf, executorProvider, new CompletableFuture<>(), Schema.BYTES, null, true);

        settleIgnoringResult(impl.subscribeAsync(topic, true));

        impl.closeAsync().get(10, TimeUnit.SECONDS);
        assertEquals(impl.getState(), HandlerState.State.Closed);
    }

    // A fix may complete either normally or exceptionally; the test asserts the fate of the child, not of the
    // future, so a failed result is not a test failure here.
    private static void settleIgnoringResult(CompletableFuture<?> future) throws Exception {
        try {
            future.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException ignored) {
        }
    }

    @Test
    public void testDontCheckForPartitionsUpdatesOnNonPartitionedTopics() throws Exception {
        ExecutorProvider executorProvider = mock(ExecutorProvider.class);
        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        consumerConfData.setTopicNames(new HashSet<>(Arrays.asList("a", "b", "c")));
        consumerConfData.setAutoUpdatePartitionsIntervalSeconds(1);
        consumerConfData.setAutoUpdatePartitions(true);

        @Cleanup("stop")
        Timer timer = new HashedWheelTimer();

        PulsarClientImpl clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor);
        when(clientMock.timer()).thenReturn(timer);

        // Simulate non partitioned topics
        PartitionedTopicMetadata metadata = new PartitionedTopicMetadata(0);
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenReturn(CompletableFuture.completedFuture(metadata));
        CompletableFuture<Consumer<byte[]>> completeFuture = new CompletableFuture<>();

        MultiTopicsConsumerImpl<byte[]> impl = new MultiTopicsConsumerImpl<>(
                clientMock, consumerConfData, executorProvider,
                completeFuture, Schema.BYTES, null, true);
        impl.setState(HandlerState.State.Ready);
        Thread.sleep(5000);

        // getPartitionedTopicMetadata should have been called only the first time, for each of the 3 topics,
        // but not anymore since the topics are not partitioned.
        verify(clientMock, times(3)).getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOnTopicsExtendedRemovedTopicCleansUnackedMessages() {
        String topicName = "persistent://public/default/deleted-topic";
        String topicPartition0 = topicName + "-partition-0";
        String topicPartition1 = topicName + "-partition-1";
        String otherTopicPartition = "persistent://public/default/other-topic-partition-0";

        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        consumerConfData.setAutoUpdatePartitions(true);
        consumerConfData.setAutoUpdatePartitionsIntervalSeconds(60);
        consumerConfData.setAckTimeoutMillis(1000);

        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(consumerConfData);

        impl.partitionedTopics.put(topicName, 2);
        impl.topicsForPartitionUpdate.add(topicName);
        impl.allTopicPartitionsNumber.set(2);

        ConsumerImpl<byte[]> partitionConsumer0 = (ConsumerImpl<byte[]>) mock(ConsumerImpl.class);
        ConsumerImpl<byte[]> partitionConsumer1 = (ConsumerImpl<byte[]>) mock(ConsumerImpl.class);
        when(partitionConsumer0.getTopic()).thenReturn(topicPartition0);
        when(partitionConsumer1.getTopic()).thenReturn(topicPartition1);
        when(partitionConsumer0.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(partitionConsumer1.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        impl.consumers.put(topicPartition0, partitionConsumer0);
        impl.consumers.put(topicPartition1, partitionConsumer1);

        TopicMessageIdImpl removedTopicMessageId = new TopicMessageIdImpl(topicPartition0, new MessageIdImpl(1, 1, 0));
        TopicMessageIdImpl otherTopicMessageId =
                new TopicMessageIdImpl(otherTopicPartition, new MessageIdImpl(2, 2, 0));
        impl.getUnAckedMessageTracker().add(removedTopicMessageId);
        impl.getUnAckedMessageTracker().add(otherTopicMessageId);
        assertEquals(impl.getUnAckedMessageTracker().size(), 2);

        when(impl.client.getPartitionsForTopic(topicName, false)).thenReturn(CompletableFuture.completedFuture(
                Collections.emptyList()));

        PartitionsChangedListener listener = impl.topicsPartitionChangedListener;
        listener.onTopicsExtended(Collections.singleton(topicName)).join();

        assertTrue(impl.getConsumers().isEmpty());
        assertEquals(impl.partitionedTopics.get(topicName), Integer.valueOf(0));
        assertEquals(impl.allTopicPartitionsNumber.get(), 0);
        assertEquals(impl.getUnAckedMessageTracker().size(), 1);
        assertTrue(impl.getUnAckedMessageTracker().remove(otherTopicMessageId));
        verify(partitionConsumer0).closeAsync();
        verify(partitionConsumer1).closeAsync();
    }

    @DataProvider
    public static Object[][] seekByFunction() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 10000, dataProvider = "seekByFunction")
    @SuppressWarnings("unchecked")
    public void testSelectiveSeekKeepsMessagesOfSkippedPartition(boolean seekByFunction) throws Exception {
        String soughtTopic = "persistent://public/default/topic-partition-0";
        String skippedTopic = "persistent://public/default/topic-partition-1";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        // The parent can still hold a message from the previous consumer when the current one seeks.
        ConsumerImpl<byte[]> previous = addPartitionConsumer(impl, soughtTopic, null, 10);
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(soughtTopic, newMessage(soughtTopic, 0, 1, 0), previous));
        ConsumerImpl<byte[]> soughtConsumer = addPartitionConsumer(impl, soughtTopic, null, 10);
        ConsumerImpl<byte[]> skippedConsumer = addPartitionConsumer(impl, skippedTopic, null, 10);
        CompletableFuture<Void> soughtSeek = new CompletableFuture<>();
        when(soughtConsumer.seekAsyncAtPosition(any(MessageId.class))).thenReturn(soughtSeek);
        CompletableFuture<Messages<byte[]>> handedOver = new CompletableFuture<>();
        when(skippedConsumer.batchReceiveAsync()).thenReturn(handedOver, new CompletableFuture<>());

        // Each partition has a message queued, and a delivered message that is not acknowledged yet
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(soughtTopic, newMessage(soughtTopic, 1, 1, 0), soughtConsumer));
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(skippedTopic, newMessage(skippedTopic, 2, 1, 1), skippedConsumer));
        TopicMessageIdImpl soughtUnacked = new TopicMessageIdImpl(soughtTopic, new MessageIdImpl(1, 0, 0));
        TopicMessageIdImpl skippedUnacked = new TopicMessageIdImpl(skippedTopic, new MessageIdImpl(2, 0, 1));
        impl.getUnAckedMessageTracker().add(soughtUnacked);
        impl.getUnAckedMessageTracker().add(skippedUnacked);

        // While the seek of one partition is in progress, the consumer of the other partition hands over a message
        impl.receiveMessageFromConsumer(skippedConsumer, true);
        CompletableFuture<Void> seek = seekPartition(impl, seekByFunction, soughtTopic, new MessageIdImpl(1, 0, 0));
        MessagesImpl<byte[]> messages = new MessagesImpl<>(-1, -1);
        messages.add(newMessage(skippedTopic, 2, 2, 1));
        handedOver.complete(messages);
        impl.internalPinnedExecutor.submit(() -> { }).get();
        soughtSeek.complete(null);
        seek.get();
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The seek dropped the queued and the unacknowledged messages of the partition that sought only
        assertEquals(impl.getTotalIncomingMessages(), 2);
        assertEquals(impl.getIncomingMessageSize(), 2);
        assertEquals(impl.incomingMessages.poll().getMessageId(), new MessageIdImpl(2, 1, 1));
        assertEquals(impl.incomingMessages.poll().getMessageId(), new MessageIdImpl(2, 2, 1));
        assertEquals(impl.getUnAckedMessageTracker().size(), 1);
        assertTrue(impl.getUnAckedMessageTracker().remove(skippedUnacked));
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testSeekRemovesChunkMappingsOfDiscardedMessages() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> consumer = addPartitionConsumer(impl, topic, null, 10);
        CompletableFuture<Void> consumerSeek = new CompletableFuture<>();
        when(consumer.seekAsyncAtPosition(any(MessageId.class))).thenReturn(consumerSeek);
        CompletableFuture<Messages<byte[]>> handedOver = new CompletableFuture<>();
        when(consumer.batchReceiveAsync()).thenReturn(handedOver, new CompletableFuture<>());
        // The sub consumer registers the chunk message IDs of a reassembled message when it receives it. One message
        // is queued in the parent, one is on its way to it during the seek, one was delivered to the application.
        MessageIdImpl queuedId = new MessageIdImpl(1, 0, 0);
        MessageIdImpl inFlightId = new MessageIdImpl(1, 1, 0);
        MessageIdImpl deliveredId = new MessageIdImpl(1, 2, 0);
        for (MessageIdImpl id : new MessageIdImpl[] {queuedId, inFlightId, deliveredId}) {
            consumer.unAckedChunkedMessageIdSequenceMap.put(id, new MessageIdImpl[] {new MessageIdImpl(0, 0, 0)});
        }
        impl.enqueueMessageAndCheckBatchReceive(new TopicMessageImpl<>(topic, newMessage(topic, 1, 0, 0), consumer));

        impl.receiveMessageFromConsumer(consumer, true);
        CompletableFuture<Void> seek = impl.seekAsync(new TopicMessageIdImpl(topic, new MessageIdImpl(5, 0, 0)));
        MessagesImpl<byte[]> messages = new MessagesImpl<>(-1, -1);
        messages.add(newMessage(topic, 1, 1, 0));
        handedOver.complete(messages);
        impl.internalPinnedExecutor.submit(() -> { }).get();
        consumerSeek.complete(null);
        seek.get();

        assertEquals(impl.getTotalIncomingMessages(), 0);
        assertEquals(consumer.unAckedChunkedMessageIdSequenceMap.keySet(), Set.of(deliveredId));
    }

    @DataProvider
    @SuppressWarnings("deprecation")
    public static Object[][] invalidSeekPositions() {
        return new Object[][] {
                {Integer.valueOf(0)},
                {new MultiMessageIdImpl(Collections.singletonMap("topic", MessageId.earliest))}
        };
    }

    @Test(dataProvider = "invalidSeekPositions")
    public void testSeekByFunctionRejectsInvalidPositionBeforeCleanup(Object invalidPosition) {
        String validTopic = "persistent://public/default/topic-partition-0";
        String invalidTopic = "persistent://public/default/topic-partition-1";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> validConsumer = addPartitionConsumer(impl, validTopic, null, 10);
        ConsumerImpl<byte[]> invalidConsumer = addPartitionConsumer(impl, invalidTopic, null, 10);

        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(validTopic, newMessage(validTopic, 1, 1, 0), validConsumer));
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(invalidTopic, newMessage(invalidTopic, 2, 1, 1), invalidConsumer));
        TopicMessageIdImpl validUnacked = new TopicMessageIdImpl(validTopic, new MessageIdImpl(1, 0, 0));
        TopicMessageIdImpl invalidUnacked = new TopicMessageIdImpl(invalidTopic, new MessageIdImpl(2, 0, 1));
        impl.getUnAckedMessageTracker().add(validUnacked);
        impl.getUnAckedMessageTracker().add(invalidUnacked);

        CompletableFuture<Void> seek = impl.seekAsync(
                topic -> topic.equals(validTopic) ? MessageId.earliest : invalidPosition);

        CompletionException error = expectThrows(CompletionException.class, seek::join);
        assertEquals(error.getCause().getMessage(), "Only support seek by messageId or timestamp");
        verify(validConsumer, never()).seekAsyncAtPosition(any());
        verify(invalidConsumer, never()).seekAsyncAtPosition(any());
        assertEquals(impl.getTotalIncomingMessages(), 2);
        assertEquals(impl.getIncomingMessageSize(), 2);
        Message<byte[]> validQueued = impl.incomingMessages.poll();
        Message<byte[]> invalidQueued = impl.incomingMessages.poll();
        assertEquals(validQueued.getMessageId(), new MessageIdImpl(1, 1, 0));
        assertEquals(invalidQueued.getMessageId(), new MessageIdImpl(2, 1, 1));
        validQueued.release();
        invalidQueued.release();
        assertEquals(impl.getUnAckedMessageTracker().size(), 2);
        assertTrue(impl.getUnAckedMessageTracker().remove(validUnacked));
        assertTrue(impl.getUnAckedMessageTracker().remove(invalidUnacked));
    }

    @Test(timeOut = 10000, dataProvider = "seekByFunction")
    public void testSelectiveSeekRefillsOnlySoughtPartition(boolean seekByFunction) throws Exception {
        String soughtTopic = "persistent://public/default/topic-partition-0";
        String skippedTopic = "persistent://public/default/topic-partition-1";
        int receiverQueueSize = 10;
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ClientCnx cnx = mock(ClientCnx.class);
        ConsumerImpl<byte[]> soughtConsumer = addPartitionConsumer(impl, soughtTopic, cnx, receiverQueueSize);
        ConsumerImpl<byte[]> skippedConsumer = addPartitionConsumer(impl, skippedTopic, cnx, receiverQueueSize);
        when(soughtConsumer.seekAsyncAtPosition(any(MessageId.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        seekPartition(impl, seekByFunction, soughtTopic, new MessageIdImpl(1, 0, 0)).get();
        // The receive tasks that the seek started run on the pinned executor before this task
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The consumer that sought gets a full receiver queue of permits. The consumer that the seek skipped kept its
        // permits and its connection, and kept receiving: the seek gives it nothing.
        verify(soughtConsumer).increaseAvailablePermits(cnx, receiverQueueSize);
        verify(skippedConsumer, never()).seekAsyncAtPosition(any());
        verify(skippedConsumer, never()).increaseAvailablePermits(any(ClientCnx.class), anyInt());
        verify(skippedConsumer, never()).batchReceiveAsync();
    }

    @Test(timeOut = 10000)
    public void testSeekKeepsFirstMessageFromPartitionThatFinishesEarly() throws Exception {
        String fastTopic = "persistent://public/default/topic-partition-0";
        String slowTopic = "persistent://public/default/topic-partition-1";
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> fast = addPartitionConsumer(parent, fastTopic, null, 10);
        ConsumerImpl<byte[]> slow = addPartitionConsumer(parent, slowTopic, null, 10);
        List<CompletableFuture<?>> receives = recordReceives(fast);
        CompletableFuture<Void> fastSeek = new CompletableFuture<>();
        CompletableFuture<Void> slowSeek = new CompletableFuture<>();
        when(fast.seekAsyncAtPosition(MessageId.earliest)).thenReturn(fastSeek);
        when(slow.seekAsyncAtPosition(MessageId.earliest)).thenReturn(slowSeek);

        parent.internalPinnedExecutor.submit(() -> parent.receiveMessageFromConsumer(fast, false)).get();
        CompletableFuture<Void> seek = parent.seekAsync(MessageId.earliest);
        // The broker confirms the first partition's seek. Its pending receive gets the first message
        // from the new position while the other partition is still seeking.
        when(fast.getSeekCount()).thenReturn(1L);
        fastSeek.complete(null);
        MessageImpl<byte[]> first = newMessage(fastTopic, 1, 0, 0);
        first.setConsumerSeekCount(1L);
        completeReceive(receives.get(0), first);
        parent.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(seek).isNotDone();
        slowSeek.complete(null);
        seek.get();

        @Cleanup("release")
        Message<byte[]> received = parent.receive(0, TimeUnit.MILLISECONDS);
        assertThat(received).as("first message after the fast partition's seek").isNotNull();
        assertThat(received.getMessageId()).isEqualTo(first.getMessageId());
    }

    @Test(timeOut = 10000)
    public void testSeekKeepsOneReceiveLoopPerConsumer() throws Exception {
        String stoppedTopic = "persistent://public/default/topic-partition-0";
        String waitingTopic = "persistent://public/default/topic-partition-1";
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> stoppedConsumer = addPartitionConsumer(impl, stoppedTopic, null, 10);
        ConsumerImpl<byte[]> waitingConsumer = addPartitionConsumer(impl, waitingTopic, null, 10);
        List<CompletableFuture<?>> stoppedReceives = recordReceives(stoppedConsumer);
        List<CompletableFuture<?>> waitingReceives = recordReceives(waitingConsumer);
        CompletableFuture<Void> stoppedSeek = new CompletableFuture<>();
        CompletableFuture<Void> waitingSeek = new CompletableFuture<>();
        when(stoppedConsumer.seekAsyncAtPosition(MessageId.earliest)).thenReturn(stoppedSeek);
        when(waitingConsumer.seekAsyncAtPosition(MessageId.earliest)).thenReturn(waitingSeek);

        // Both receive loops wait for the next message of their consumer
        impl.internalPinnedExecutor.submit(() -> {
            impl.receiveMessageFromConsumer(stoppedConsumer, false);
            impl.receiveMessageFromConsumer(waitingConsumer, false);
        }).get();
        CompletableFuture<Void> seek = impl.seekAsync(MessageId.earliest);
        // A message from before the seek reaches one of the loops during the seek: the loop drops it, and stops until
        // the seek completes. The other loop still waits for its receive.
        completeReceive(stoppedReceives.get(0), newMessage(stoppedTopic, 1, 2, 0));
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertEquals(impl.getTotalIncomingMessages(), 0);
        assertEquals(stoppedReceives.size(), 1);

        // The stopped loop must restart as soon as its own seek finishes.
        stoppedSeek.complete(null);
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(seek).isNotDone();
        assertThat(stoppedReceives).as("receives on the partition that finished seeking").hasSize(2);
        assertThat(waitingReceives).hasSize(1);

        waitingSeek.complete(null);
        seek.get();
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The seek restarted the stopped loop only. A second loop on the consumer whose loop still waits would race
        // the first one for its messages, and could hand a later message over first.
        assertEquals(stoppedReceives.size(), 2);
        assertEquals(waitingReceives.size(), 1);

        // The waiting loop goes on when its receive completes
        completeReceive(waitingReceives.get(0), newMessage(waitingTopic, 2, 0, 1));
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertEquals(impl.getTotalIncomingMessages(), 1);
        assertEquals(waitingReceives.size(), 2);
    }

    @Test(timeOut = 10000)
    public void testCancelSeekFutureStillResumesReceiving() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> child = addPartitionConsumer(parent, topic, null, 10);
        List<CompletableFuture<?>> receives = recordReceives(child);
        CompletableFuture<Void> childSeek = new CompletableFuture<>();
        when(child.seekAsyncAtPosition(MessageId.earliest)).thenReturn(childSeek);

        parent.internalPinnedExecutor.submit(() -> parent.receiveMessageFromConsumer(child, false)).get();
        CompletableFuture<Void> seek = parent.seekAsync(MessageId.earliest);
        completeReceive(receives.get(0), newMessage(topic, 1, 0, 0));
        parent.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(receives).hasSize(1);

        assertThat(seek.cancel(false)).isTrue();
        assertThat(childSeek).isNotDone();
        childSeek.complete(null);
        parent.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(receives).hasSize(2);
    }

    @DataProvider
    public static Object[][] ackTimeoutBackoffEnabled() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 10000, dataProvider = "ackTimeoutBackoffEnabled")
    public void testSeekPreservesMessagesFromConsumerReplacedDuringSelection(boolean ackTimeoutBackoff)
            throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscription");
        conf.setAckTimeoutMillis(60_000);
        if (ackTimeoutBackoff) {
            conf.setAckTimeoutRedeliveryBackoff(MultiplierRedeliveryBackoff.builder().build());
        }
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer(conf);
        // The shared queue can still hold messages from an earlier subscription.
        ConsumerImpl<byte[]> previous = addPartitionConsumer(parent, topic, null, 10);
        parent.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 0, 0, 0), previous));
        ConsumerImpl<byte[]> original = addPartitionConsumer(parent, topic, null, 10);
        TopicMessageIdImpl unacked = new TopicMessageIdImpl(topic, new MessageIdImpl(1, 0, 0));
        MessageImpl<byte[]> queued = newMessage(topic, 1, 1, 0);
        parent.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 0, 1, 0), original));
        try {
            CompletableFuture<Void> seek = parent.seekAsync(selectedTopic -> {
                // Replace the selected child before the caller supplies its seek position.
                ConsumerImpl<byte[]> replacement = addPartitionConsumer(parent, selectedTopic, null, 10);
                parent.getUnAckedMessageTracker().add(unacked);
                parent.enqueueMessageAndCheckBatchReceive(new TopicMessageImpl<>(selectedTopic, queued, replacement));
                return MessageId.earliest;
            });

            assertThat(expectThrows(CompletionException.class, seek::join).getCause())
                    .isExactlyInstanceOf(PulsarClientException.class)
                    .hasMessage("Consumer for topic " + topic + " was removed or replaced before seek");
            verify(original, never()).seekAsyncAtPosition(any());
            assertTrue(parent.getUnAckedMessageTracker().remove(unacked));
            assertEquals(parent.getTotalIncomingMessages(), 1);
            assertEquals(parent.receive(1, TimeUnit.SECONDS).getMessageId(), queued.getMessageId());
        } finally {
            parent.getUnAckedMessageTracker().close();
        }
    }

    @Test(timeOut = 10000)
    public void testSeekDiscardsEarlierMessagesWhenSelectedTopicIsRemoved() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> original = addPartitionConsumer(parent, topic, null, 10);
        parent.allTopicPartitionsNumber.incrementAndGet();
        when(original.unsubscribeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        parent.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 0, 1, 0), original));
        parent.unsubscribeAsync(topic).join();
        assertThat(parent.getTotalIncomingMessages()).isEqualTo(1);

        ConsumerImpl<byte[]> selected = addPartitionConsumer(parent, topic, null, 10);
        parent.allTopicPartitionsNumber.incrementAndGet();
        when(selected.unsubscribeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Void> seek = parent.seekAsync(selectedTopic -> {
            parent.unsubscribeAsync(selectedTopic).join();
            return MessageId.earliest;
        });

        assertThat(expectThrows(CompletionException.class, seek::join).getCause())
                .isExactlyInstanceOf(PulsarClientException.class)
                .hasMessage("Consumer for topic " + topic + " was removed or replaced before seek");
        verify(selected, never()).seekAsyncAtPosition(any());
        assertThat(parent.receive(0, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test(timeOut = 10000)
    public void testSeekVisitsReinsertedPartitionOnlyOnce() {
        // These names hash to the same bucket. A live map traversal can visit the first topic again
        // if it is removed and reinserted while the callback visits the second topic.
        String replacedTopic = "persistent://public/default/Aa-partition-0";
        String otherTopic = "persistent://public/default/BB-partition-0";
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer();
        ConsumerImpl<byte[]> original = addPartitionConsumer(parent, replacedTopic, null, 10);
        when(original.unsubscribeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        addPartitionConsumer(parent, otherTopic, null, 10);
        List<String> visited = new ArrayList<>();

        CompletableFuture<Void> seek = parent.seekAsync(topic -> {
            visited.add(topic);
            if (topic.equals(otherTopic)) {
                parent.unsubscribeAsync(replacedTopic).join();
                addPartitionConsumer(parent, replacedTopic, null, 10);
                return null;
            }
            return MessageId.earliest;
        });

        assertThat(expectThrows(CompletionException.class, seek::join).getCause())
                .isExactlyInstanceOf(PulsarClientException.class)
                .hasMessage("Consumer for topic " + replacedTopic + " was removed or replaced before seek");
        assertThat(visited).containsExactlyInAnyOrder(replacedTopic, otherTopic);
        verify(parent.consumers.get(replacedTopic), never()).seekAsyncAtPosition(any());
    }

    @Test(timeOut = 10000)
    public void testSeekPropagatesPositionFunctionFailure() {
        MultiTopicsConsumerImpl<byte[]> parent = createMultiTopicsConsumer();
        addPartitionConsumer(parent, "persistent://public/default/topic-partition-0", null, 10);
        IllegalArgumentException failure = new IllegalArgumentException("invalid seek position");
        Function<String, Object> position = topic -> {
            throw failure;
        };

        assertThat(expectThrows(IllegalArgumentException.class, () -> parent.seek(position))).isSameAs(failure);
        CompletableFuture<Void> seek = parent.seekAsync(position);
        assertThat(expectThrows(CompletionException.class, seek::join).getCause()).isSameAs(failure);
    }

    @Test(timeOut = 10000)
    public void testSeekLeavesConsumerReplacedDuringSeekToItsReplacement() throws Exception {
        String replacedTopic = "persistent://public/default/topic-partition-0";
        String slowTopic = "persistent://public/default/topic-partition-1";
        int receiverQueueSize = 10;
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer();
        ClientCnx cnx = mock(ClientCnx.class);
        ConsumerImpl<byte[]> replacedConsumer = addPartitionConsumer(impl, replacedTopic, cnx, receiverQueueSize);
        ConsumerImpl<byte[]> slowConsumer = addPartitionConsumer(impl, slowTopic, cnx, receiverQueueSize);
        List<CompletableFuture<?>> replacedReceives = recordReceives(replacedConsumer);
        CompletableFuture<Void> replacedSeek = new CompletableFuture<>();
        when(replacedConsumer.seekAsyncAtPosition(MessageId.earliest)).thenReturn(replacedSeek);
        CompletableFuture<Void> slowSeek = new CompletableFuture<>();
        when(slowConsumer.seekAsyncAtPosition(MessageId.earliest)).thenReturn(slowSeek);

        impl.internalPinnedExecutor.submit(() -> impl.receiveMessageFromConsumer(replacedConsumer, false)).get();
        CompletableFuture<Void> seek = impl.seekAsync(MessageId.earliest);
        // The first partition drops a message from before its seek and pauses its loop until that seek completes.
        completeReceive(replacedReceives.get(0), newMessage(replacedTopic, 1, 0, 0));
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // Meanwhile, unsubscribing and subscribing the topic of the first partition again replaces its consumer. The
        // new consumer does not seek: its loop receives, and its messages reach the queue.
        ConsumerImpl<byte[]> replacement = addPartitionConsumer(impl, replacedTopic, cnx, receiverQueueSize);
        List<CompletableFuture<?>> replacementReceives = recordReceives(replacement);
        impl.internalPinnedExecutor.submit(() -> impl.receiveMessageFromConsumer(replacement, false)).get();
        assertEquals(replacementReceives.size(), 1);
        completeReceive(replacementReceives.get(0), newMessage(replacedTopic, 2, 0, 0));
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertEquals(impl.getTotalIncomingMessages(), 1);
        assertEquals(replacementReceives.size(), 2);

        replacedSeek.complete(null);
        slowSeek.complete(null);
        seek.get();
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The seek neither restarts nor refills the replaced consumer, nor the replacement, which got its permits when
        // it subscribed. It refills the other consumer that sought.
        assertEquals(replacedReceives.size(), 1);
        verify(replacedConsumer, never()).increaseAvailablePermits(any(ClientCnx.class), anyInt());
        assertEquals(replacementReceives.size(), 2);
        verify(replacement, never()).increaseAvailablePermits(any(ClientCnx.class), anyInt());
        verify(slowConsumer).increaseAvailablePermits(cnx, receiverQueueSize);
    }

    // Seek one partition only: by a message id of the partition, or by a function that gives no position for the other
    // partitions
    private static CompletableFuture<Void> seekPartition(MultiTopicsConsumerImpl<byte[]> impl, boolean byFunction,
                                                         String topic, MessageIdImpl messageId) {
        if (byFunction) {
            return impl.seekAsync(t -> t.equals(topic) ? messageId : null);
        }
        return impl.seekAsync(new TopicMessageIdImpl(topic, messageId));
    }

    @SuppressWarnings("unchecked")
    private static ConsumerImpl<byte[]> addPartitionConsumer(MultiTopicsConsumerImpl<byte[]> impl, String topic,
                                                             ClientCnx cnx, int receiverQueueSize) {
        ConnectionHandler connectionHandler = mock(ConnectionHandler.class);
        when(connectionHandler.cnx()).thenReturn(cnx);
        ConsumerImpl<byte[]> consumer = mock(ConsumerImpl.class);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        when(consumer.getTopic()).thenReturn(topic);
        when(consumer.getConnectionHandler()).thenReturn(connectionHandler);
        when(consumer.getCurrentReceiverQueueSize()).thenReturn(receiverQueueSize);
        when(consumer.batchReceiveAsync()).thenReturn(new CompletableFuture<>());
        when(consumer.receiveAsync()).thenReturn(new CompletableFuture<>());
        impl.consumers.put(topic, consumer);
        return consumer;
    }

    private static MessageImpl<byte[]> newMessage(String topic, long ledgerId, long entryId, int partitionIndex) {
        return newMessage(topic, new MessageIdImpl(ledgerId, entryId, partitionIndex));
    }

    private static MessageImpl<byte[]> newMessage(String topic, MessageIdImpl messageId) {
        return newMessage(topic, messageId, 1);
    }

    private static MessageImpl<byte[]> newMessage(String topic, MessageIdImpl messageId, int size) {
        return MessageImpl.create(topic, messageId, new MessageMetadata(),
                Unpooled.wrappedBuffer(new byte[size]), Optional.empty(), null, Schema.BYTES, 0, false, 0);
    }

    // Make each receive request of a partition consumer wait until the test completes it, and record it
    private static List<CompletableFuture<?>> recordReceives(ConsumerImpl<byte[]> consumer) {
        List<CompletableFuture<?>> receives = new CopyOnWriteArrayList<>();
        when(consumer.receiveAsync()).thenAnswer(invocation -> {
            CompletableFuture<Message<byte[]>> receive = new CompletableFuture<>();
            receives.add(receive);
            return receive;
        });
        when(consumer.batchReceiveAsync()).thenAnswer(invocation -> {
            CompletableFuture<Messages<byte[]>> receive = new CompletableFuture<>();
            receives.add(receive);
            return receive;
        });
        return receives;
    }

    // Complete a receive request for a single message, see receiveMessageFromConsumer(consumer, false)
    @SuppressWarnings("unchecked")
    private static void completeReceive(CompletableFuture<?> receive, MessageImpl<byte[]> message) {
        assertTrue(((CompletableFuture<Message<byte[]>>) receive).complete(message));
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testRedeliverExpiredMessagesKeepsNextQueuedMessages() {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Key_Shared);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        TopicMessageIdImpl expiredId = new TopicMessageIdImpl(topic, new MessageIdImpl(1, 1, 0));
        TopicMessageIdImpl nextId = new TopicMessageIdImpl(topic, new MessageIdImpl(1, 2, 0));
        TopicMessageIdImpl lastId = new TopicMessageIdImpl(topic, new MessageIdImpl(1, 3, 0));

        // The head of the queue is a message whose ack timeout expired, the messages behind it did not expire
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 1, 1, 0), partitionConsumer));
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 1, 2, 0), partitionConsumer));
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, 1, 3, 0), partitionConsumer));
        Set<MessageId> expiredIds = new HashSet<>(Collections.singleton(expiredId));

        impl.redeliverUnacknowledgedMessages(expiredIds);

        assertThat(impl.incomingMessages.toList())
                .extracting(Message::getMessageId)
                .as("messages that did not expire stay queued, in their order")
                .containsExactly(nextId, lastId);
        assertThat(impl.getTotalIncomingMessages()).as("number of queued messages").isEqualTo(2);
        assertThat(impl.getIncomingMessageSize()).as("size of queued messages").isEqualTo(2);
        assertThat(expiredIds).as("message ids to redeliver").containsExactly(expiredId);
        ArgumentCaptor<Set<MessageId>> redelivered = ArgumentCaptor.forClass(Set.class);
        verify(partitionConsumer).redeliverUnacknowledgedMessages(redelivered.capture());
        assertThat(redelivered.getValue()).as("message ids that the partition consumer redelivers")
                .containsExactly(expiredId);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testRedeliverChunkedMessageRequestsAllChunks() {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Shared);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        // The partition consumer that assembled the message knows the position of each chunk
        MessageIdImpl[] chunkIds = {
                new MessageIdImpl(1, 1, 0), new MessageIdImpl(1, 2, 0), new MessageIdImpl(1, 3, 0)};
        ChunkMessageIdImpl chunkedId = new ChunkMessageIdImpl(chunkIds[0], chunkIds[2]);
        partitionConsumer.unAckedChunkedMessageIdSequenceMap.put(chunkedId, chunkIds);
        TopicMessageIdImpl plainId = new TopicMessageIdImpl(topic, new MessageIdImpl(1, 4, 0));

        impl.redeliverUnacknowledgedMessages(
                new HashSet<>(List.of(new TopicMessageIdImpl(topic, chunkedId), plainId)));

        ArgumentCaptor<Set<MessageId>> redelivered = ArgumentCaptor.forClass(Set.class);
        verify(partitionConsumer).redeliverUnacknowledgedMessages(redelivered.capture());
        assertThat(redelivered.getValue()).as("message ids that the partition consumer redelivers")
                .containsExactlyInAnyOrder(chunkIds[0], chunkIds[1], chunkIds[2], plainId);
        assertThat(partitionConsumer.unAckedChunkedMessageIdSequenceMap).doesNotContainKey(chunkedId);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testRedeliverExpiredMessagesKeepsNextQueuedMessageOfSameBatch() {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Key_Shared);
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        // The ack timeout expired for the first two messages in the queue. The message behind them is in the same
        // entry as the second one, at another batch index, and the application did not receive it yet. It stays
        // queued: removing it would move its first delivery behind the last message
        MessageIdImpl expired = new MessageIdImpl(1, 1, 0);
        MessageIdImpl expiredInBatch = new BatchMessageIdImpl(1, 2, 0, 0, 2, null);
        MessageIdImpl nextInBatch = new BatchMessageIdImpl(1, 2, 0, 1, 2, null);
        MessageIdImpl last = new MessageIdImpl(1, 3, 0);
        for (MessageIdImpl messageId : List.of(expired, expiredInBatch, nextInBatch, last)) {
            impl.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(topic, newMessage(topic, messageId), partitionConsumer));
        }
        TopicMessageIdImpl expiredId = new TopicMessageIdImpl(topic, expired);
        TopicMessageIdImpl expiredInBatchId = new TopicMessageIdImpl(topic, expiredInBatch);

        impl.redeliverUnacknowledgedMessages(new HashSet<>(List.of(expiredId, expiredInBatchId)));

        assertThat(impl.incomingMessages.toList())
                .extracting(Message::getMessageId)
                .as("messages that the application did not receive yet stay queued, in their order")
                .containsExactly(new TopicMessageIdImpl(topic, nextInBatch), new TopicMessageIdImpl(topic, last));
        ArgumentCaptor<Set<MessageId>> redelivered = ArgumentCaptor.forClass(Set.class);
        verify(partitionConsumer).redeliverUnacknowledgedMessages(redelivered.capture());
        assertThat(redelivered.getValue()).as("message ids that the partition consumer redelivers")
                .containsExactlyInAnyOrder(expiredId, expiredInBatchId);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testRedeliverExpiredMessagesRemovesNextQueuedMessageOfSameBatchReceivedBefore() {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Key_Shared);
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        // The ack timeout expired for the first two messages in the queue. The message behind them is in the same
        // entry as the second one, at another batch index. The application received it before and did not
        // acknowledge it, so the queued one is a second copy, and the broker redelivers it with its entry
        MessageIdImpl expired = new MessageIdImpl(1, 1, 0);
        MessageIdImpl expiredInBatch = new BatchMessageIdImpl(1, 2, 0, 0, 2, null);
        MessageIdImpl nextInBatch = new BatchMessageIdImpl(1, 2, 0, 1, 2, null);
        MessageIdImpl last = new MessageIdImpl(1, 3, 0);
        for (MessageIdImpl messageId : List.of(expired, expiredInBatch, nextInBatch, last)) {
            impl.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(topic, newMessage(topic, messageId), partitionConsumer));
        }
        impl.getUnAckedMessageTracker().add(new TopicMessageIdImpl(topic, nextInBatch));
        TopicMessageIdImpl expiredId = new TopicMessageIdImpl(topic, expired);
        TopicMessageIdImpl expiredInBatchId = new TopicMessageIdImpl(topic, expiredInBatch);

        impl.redeliverUnacknowledgedMessages(new HashSet<>(List.of(expiredId, expiredInBatchId)));

        assertThat(impl.incomingMessages.toList())
                .extracting(Message::getMessageId)
                .as("only the message of an entry that is not redelivered stays queued")
                .containsExactly(new TopicMessageIdImpl(topic, last));
        ArgumentCaptor<Set<MessageId>> redelivered = ArgumentCaptor.forClass(Set.class);
        verify(partitionConsumer).redeliverUnacknowledgedMessages(redelivered.capture());
        assertThat(redelivered.getValue()).as("message ids that the partition consumer redelivers")
                .containsExactlyInAnyOrder(expiredId, expiredInBatchId);
    }

    @Test(timeOut = 10000)
    public void testRedeliverExpiredMessagesKeepsNextQueuedMessageOfOtherTopic() {
        String topic = "persistent://public/default/topic-partition-0";
        String otherTopic = "persistent://public/default/other-topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Key_Shared);
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        ConsumerImpl<byte[]> otherPartitionConsumer = addPartitionConsumer(impl, otherTopic, null, 10);
        // The application received the message behind the expired one before and did not acknowledge it. It has the
        // same ledger and entry as the expired one, but it is a message of another topic
        MessageIdImpl expiredInBatch = new BatchMessageIdImpl(1, 2, 0, 0, 2, null);
        MessageIdImpl sameEntryOfOtherTopic = new BatchMessageIdImpl(1, 2, 0, 1, 2, null);
        impl.enqueueMessageAndCheckBatchReceive(
                new TopicMessageImpl<>(topic, newMessage(topic, expiredInBatch), partitionConsumer));
        impl.enqueueMessageAndCheckBatchReceive(new TopicMessageImpl<>(otherTopic,
                newMessage(otherTopic, sameEntryOfOtherTopic), otherPartitionConsumer));
        impl.getUnAckedMessageTracker().add(new TopicMessageIdImpl(otherTopic, sameEntryOfOtherTopic));

        impl.redeliverUnacknowledgedMessages(new HashSet<>(List.of(new TopicMessageIdImpl(topic, expiredInBatch))));

        assertThat(impl.incomingMessages.toList())
                .extracting(Message::getTopicName)
                .as("topics of the messages that stay queued")
                .containsExactly(otherTopic);
    }

    @Test(timeOut = 10000)
    public void testRedeliverExpiredMessagesKeepsNextQueuedMessageOfNonPersistentTopic() {
        String topic = "non-persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Key_Shared);
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> partitionConsumer = addPartitionConsumer(impl, topic, null, 10);
        // All messages of a non-persistent topic have the same ledger and entry, so the id that the tracker holds
        // can be the id of an earlier message. The broker does not redeliver the message behind the expired one
        MessageIdImpl expiredInBatch = new BatchMessageIdImpl(0, 0, 0, 0, 2, null);
        MessageIdImpl nextInBatch = new BatchMessageIdImpl(0, 0, 0, 1, 2, null);
        for (MessageIdImpl messageId : List.of(expiredInBatch, nextInBatch)) {
            impl.enqueueMessageAndCheckBatchReceive(
                    new TopicMessageImpl<>(topic, newMessage(topic, messageId), partitionConsumer));
        }
        impl.getUnAckedMessageTracker().add(new TopicMessageIdImpl(topic, nextInBatch));

        impl.redeliverUnacknowledgedMessages(new HashSet<>(List.of(new TopicMessageIdImpl(topic, expiredInBatch))));

        assertThat(impl.incomingMessages.toList())
                .extracting(Message::getMessageId)
                .as("the message of a non-persistent topic that did not expire stays queued")
                .containsExactly(new TopicMessageIdImpl(topic, nextInBatch));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testBatchAcknowledgeRemovesOnlyAckedMessageIdsFromTracker() {
        String topic0 = "persistent://public/default/topic-a-partition-0";
        String topic1 = "persistent://public/default/topic-b-partition-0";

        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setAckTimeoutMillis(1000);
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        impl.setState(HandlerState.State.Ready);

        ConsumerImpl<byte[]> consumer0 = mock(ConsumerImpl.class);
        ConsumerImpl<byte[]> consumer1 = mock(ConsumerImpl.class);
        CompletableFuture<Void> pendingAck = new CompletableFuture<>();
        when(consumer0.getTopic()).thenReturn(topic0);
        when(consumer1.getTopic()).thenReturn(topic1);
        when(consumer0.doAcknowledgeWithTxn(anyList(), any(), any(), any())).thenReturn(pendingAck);
        when(consumer1.doAcknowledgeWithTxn(anyList(), any(), any(), any())).thenReturn(new CompletableFuture<>());

        impl.consumers.put(topic0, consumer0);
        impl.consumers.put(topic1, consumer1);

        TopicMessageIdImpl messageId0 = new TopicMessageIdImpl(topic0, new MessageIdImpl(1, 1, 0));
        TopicMessageIdImpl messageId1 = new TopicMessageIdImpl(topic1, new MessageIdImpl(2, 2, 0));
        impl.getUnAckedMessageTracker().add(messageId0);
        impl.getUnAckedMessageTracker().add(messageId1);

        impl.acknowledgeAsync(Arrays.asList(messageId0, messageId1));
        pendingAck.complete(null);

        assertEquals(impl.getUnAckedMessageTracker().size(), 1);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testListenerDrainGivesBackPermitsAfterRedeliver() throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        int numMessages = 3;
        AtomicInteger queuedAtRedeliver = new AtomicInteger(-1);
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Failover);
        // Run the listener inside the listener drain, so that it requests the redelivery while the drain still has
        // queued messages
        conf.setMessageListenerExecutor((message, runnable) -> runnable.run());
        conf.setMessageListener((consumer, message) -> {
            if (queuedAtRedeliver.get() < 0) {
                queuedAtRedeliver.set(((ConsumerBase<byte[]>) consumer).getTotalIncomingMessages());
                consumer.redeliverUnacknowledgedMessages();
            }
        });
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);

        ConsumerImpl<byte[]> partitionConsumer = mock(ConsumerImpl.class);
        when(partitionConsumer.isValidConsumerEpoch(any())).thenReturn(true);

        // Queue messages received before the redelivery, then start the listener drain
        impl.internalPinnedExecutor.submit(() -> {
            for (int i = 0; i < numMessages; i++) {
                MessageImpl<byte[]> message = MessageImpl.create(topic, new MessageIdImpl(1, i, 0),
                        new MessageMetadata(), Unpooled.wrappedBuffer(new byte[1]), Optional.empty(), null,
                        Schema.BYTES, 0, false, 0);
                impl.enqueueMessageAndCheckBatchReceive(new TopicMessageImpl<>(topic, message, partitionConsumer));
            }
            impl.tryTriggerListener();
        }).get();
        // The drain runs on the pinned executor before this task
        impl.internalPinnedExecutor.submit(() -> { }).get();

        assertEquals(queuedAtRedeliver.get(), numMessages - 1);
        // Each drained message gave its permit back to the consumer that received it
        verify(partitionConsumer, times(numMessages)).increaseAvailablePermits(any(MessageImpl.class));
    }

    @DataProvider
    public static Object[][] hasListener() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 10000, dataProvider = "hasListener")
    @SuppressWarnings("unchecked")
    public void testOldEpochMessageFromSubConsumerGivesBackPermitOnce(boolean hasListener) throws Exception {
        String topic = "persistent://public/default/topic-partition-0";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setSubscriptionType(SubscriptionType.Failover);
        if (hasListener) {
            conf.setMessageListener((consumer, message) -> { });
        }
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);

        ConsumerImpl<byte[]> partitionConsumer = mock(ConsumerImpl.class);
        when(partitionConsumer.getTopic()).thenReturn(topic);
        CompletableFuture<Messages<byte[]>> handedOver = new CompletableFuture<>();
        when(partitionConsumer.batchReceiveAsync()).thenReturn(handedOver, new CompletableFuture<>());

        // Hold the pinned executor, so that the hand-over of a message received before the redelivery is queued
        // ahead of the redelivery task and runs after the epoch bump
        CountDownLatch release = new CountDownLatch(1);
        impl.internalPinnedExecutor.execute(() -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        impl.receiveMessageFromConsumer(partitionConsumer, true);
        MessagesImpl<byte[]> messages = new MessagesImpl<>(-1, -1);
        messages.add(MessageImpl.create(topic, new MessageIdImpl(1, 0, 0), new MessageMetadata(),
                Unpooled.wrappedBuffer(new byte[1]), Optional.empty(), null, Schema.BYTES, 0, false, 0));
        handedOver.complete(messages);
        impl.redeliverUnacknowledgedMessages();
        release.countDown();
        impl.internalPinnedExecutor.submit(() -> { }).get();

        // The hand-over dropped the message. Without a listener, the partition consumer already gave its permit back
        // when it handed the message over.
        verify(partitionConsumer, times(hasListener ? 1 : 0)).increaseAvailablePermits(nullable(ClientCnx.class));
    }

    @Test(timeOut = 10000)
    public void testPendingBatchReceivesAcrossPartitions() throws Exception {
        String topic0 = "persistent://public/default/topic-partition-0";
        String topic1 = "persistent://public/default/topic-partition-1";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setBatchReceivePolicy(BatchReceivePolicy.builder()
                .maxNumBytes(3).messagesFromMultiTopicsEnabled(false).build());
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> consumer0 = addPartitionConsumer(impl, topic0, null, 10);
        ConsumerImpl<byte[]> consumer1 = addPartitionConsumer(impl, topic1, null, 10);
        var receives0 = recordReceives(consumer0);
        var receives1 = recordReceives(consumer1);
        impl.receiveMessageFromConsumer(consumer0, false);
        impl.receiveMessageFromConsumer(consumer1, false);
        var first = impl.batchReceiveAsync();
        var second = impl.batchReceiveAsync();
        var third = impl.batchReceiveAsync();

        // The two one-byte messages fit together, but the partition boundary must split them.
        MessageIdImpl firstId = new MessageIdImpl(1, 0, 0);
        MessageIdImpl secondId = new MessageIdImpl(2, 0, 1);
        completeReceive(receives0.get(0), newMessage(topic0, firstId));
        completeReceive(receives1.get(0), newMessage(topic1, secondId));
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(impl.getIncomingMessageSize()).isEqualTo(2);
        assertThat(first).isNotDone();

        // This one arrival meets the byte limit even after both earlier messages have been drained.
        MessageIdImpl thirdId = new MessageIdImpl(1, 1, 0);
        completeReceive(receives0.get(1), newMessage(topic0, thirdId, 3));
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertThat(first).isCompleted();
        assertThat(first.join()).extracting(Message::getMessageId).containsExactly(firstId);
        assertThat(second).isCompleted();
        assertThat(second.join()).extracting(Message::getMessageId).containsExactly(secondId);
        assertThat(third).isCompleted();
        assertThat(third.join()).extracting(Message::getMessageId).containsExactly(thirdId);
        assertThat(impl.getIncomingMessageSize()).isZero();
    }

    @Test(timeOut = 10000)
    public void testBatchReceiveWaitingForMessagesResumesPausedConsumers() throws Exception {
        String topic0 = "persistent://public/default/topic-partition-0";
        String topic1 = "persistent://public/default/topic-partition-1";
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("subscriptionName");
        conf.setReceiverQueueSize(4);
        // A batch takes a full receiver queue, and has no timeout to return fewer messages
        conf.setBatchReceivePolicy(BatchReceivePolicy.builder().maxNumMessages(4).build());
        MultiTopicsConsumerImpl<byte[]> impl = createMultiTopicsConsumer(conf);
        ConsumerImpl<byte[]> consumer0 = addPartitionConsumer(impl, topic0, null, 4);
        ConsumerImpl<byte[]> consumer1 = addPartitionConsumer(impl, topic1, null, 4);
        List<CompletableFuture<?>> receives0 = recordReceives(consumer0);
        List<CompletableFuture<?>> receives1 = recordReceives(consumer1);

        // Before the application asks for a batch, partition 0 fills the queue, and partition 1 hands over 3 more
        // messages: both are paused, with 7 messages in the queue
        impl.receiveMessageFromConsumer(consumer0, true);
        impl.receiveMessageFromConsumer(consumer1, true);
        completeBatchReceive(receives0.get(0), topic0, 0, 4);
        impl.internalPinnedExecutor.submit(() -> { }).get();
        completeBatchReceive(receives1.get(0), topic1, 1, 3);
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertEquals(impl.incomingMessages.size(), 7);
        assertEquals(receives0.size(), 1);
        assertEquals(receives1.size(), 1);

        // The first batch leaves 3 messages, more than half of the queue
        assertEquals(impl.internalBatchReceiveAsync().get().size(), 4);
        assertEquals(impl.incomingMessages.size(), 3);

        // The second batch waits for a 4th message: the paused partitions must be asked for more
        CompletableFuture<Messages<byte[]>> secondBatch = impl.internalBatchReceiveAsync();
        impl.internalPinnedExecutor.submit(() -> { }).get();
        impl.internalPinnedExecutor.submit(() -> { }).get();
        assertFalse(secondBatch.isDone());
        assertEquals(receives0.size(), 2);
        completeBatchReceive(receives0.get(1), topic0, 0, 1);
        assertEquals(secondBatch.get().size(), 4);
    }

    @SuppressWarnings("unchecked")
    private static void completeBatchReceive(CompletableFuture<?> receive, String topic, int partitionIndex,
                                             int numMessages) {
        MessagesImpl<byte[]> messages = new MessagesImpl<>(-1, -1);
        for (int i = 0; i < numMessages; i++) {
            messages.add(newMessage(topic, partitionIndex, i, partitionIndex));
        }
        assertTrue(((CompletableFuture<Messages<byte[]>>) receive).complete(messages));
    }

}
