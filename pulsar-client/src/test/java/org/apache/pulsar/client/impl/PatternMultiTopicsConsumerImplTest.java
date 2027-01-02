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
import static org.apache.pulsar.client.impl.ClientTestFixtures.createPulsarClientMockWithMockedClientCnx;
import static org.apache.pulsar.client.impl.ClientTestFixtures.mockClientCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ExecutorProvider.CleanupTask;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTopicListSuccess;
import org.apache.pulsar.common.api.proto.CommandWatchTopicUpdate;
import org.apache.pulsar.common.lookup.GetTopicsResult;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.topics.TopicList;
import org.apache.pulsar.common.topics.TopicsPattern;
import org.apache.pulsar.common.topics.TopicsPatternFactory;
import org.awaitility.Awaitility;
import org.jspecify.annotations.NonNull;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit Tests of {@link PatternMultiTopicsConsumerImpl}.
 */
public class PatternMultiTopicsConsumerImplTest {
    private PatternMultiTopicsConsumerImpl.TopicsChangedListener mockListener;
    private ExecutorProvider executorProvider;
    private ExecutorProvider internalExecutorProvider;
    private ExecutorService internalExecutor;
    private PulsarClientImpl clientMock;
    private ClientCnx cnx;
    private Timer timer;

    @BeforeMethod(alwaysRun = true)
    public void setUp() {
        executorProvider = new ExecutorProvider(1, "PatternMultiTopicsConsumerImplTest");
        internalExecutorProvider = new ExecutorProvider(1, "PatternConsumerInternalTest");
        internalExecutor = internalExecutorProvider.getExecutor();
        cnx = mockClientCnx();
        clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor, cnx);
        timer = new HashedWheelTimer();
        when(clientMock.timer()).thenReturn(timer);
        mockListener = mock(PatternMultiTopicsConsumerImpl.TopicsChangedListener.class);
        when(mockListener.onTopicsAdded(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(mockListener.onTopicsRemoved(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterMethod(alwaysRun = true)
    public void cleanUp() {
        if (executorProvider != null) {
            executorProvider.shutdownNow();
            executorProvider = null;
        }
        if (internalExecutorProvider != null) {
            internalExecutorProvider.shutdownNow();
            internalExecutorProvider = null;
            internalExecutor = null;
        }
        if (timer != null) {
            timer.stop();
        }
    }

    @Test
    public void testChangedUnfilteredResponse() {
        PatternMultiTopicsConsumerImpl.updateSubscriptions(
                TopicsPatternFactory.create(Pattern.compile("tenant/my-ns/name-.*")),
                new GetTopicsResult(Arrays.asList(
                        "persistent://tenant/my-ns/name-1",
                        "persistent://tenant/my-ns/name-2",
                        "persistent://tenant/my-ns/non-matching"),
                        null, false, true),
                mockListener,
                Collections.emptyList(), "");
        verify(mockListener).onTopicsAdded(Sets.newHashSet(
                "persistent://tenant/my-ns/name-1",
                "persistent://tenant/my-ns/name-2"));
        verify(mockListener).onTopicsRemoved(eq(Collections.emptySet()), any());
    }

    @Test
    public void testChangedFilteredResponse() {
        PatternMultiTopicsConsumerImpl.updateSubscriptions(
                TopicsPatternFactory.create(Pattern.compile("tenant/my-ns/name-.*")),
                new GetTopicsResult(Arrays.asList(
                        "persistent://tenant/my-ns/name-0",
                        "persistent://tenant/my-ns/name-1",
                        "persistent://tenant/my-ns/name-2"),
                        "TOPICS_HASH", true, true),
                mockListener,
                Arrays.asList("persistent://tenant/my-ns/name-0"), "");
        verify(mockListener).onTopicsAdded(Sets.newHashSet(
                "persistent://tenant/my-ns/name-1",
                "persistent://tenant/my-ns/name-2"));
        verify(mockListener).onTopicsRemoved(eq(Collections.emptySet()), any());
    }

    @Test
    public void testUnchangedResponse() {
        PatternMultiTopicsConsumerImpl.updateSubscriptions(
                TopicsPatternFactory.create(Pattern.compile("tenant/my-ns/name-.*")),
                new GetTopicsResult(Arrays.asList(
                        "persistent://tenant/my-ns/name-0",
                        "persistent://tenant/my-ns/name-1",
                        "persistent://tenant/my-ns/name-2"),
                        "TOPICS_HASH", true, false),
                mockListener,
                Arrays.asList("persistent://tenant/my-ns/name-0"), "");
        verify(mockListener, never()).onTopicsAdded(any());
        verify(mockListener, never()).onTopicsRemoved(any(), any());
    }

    @Test
    public void testPatternSubscribeAndReconcileLoop() throws Exception {
        TopicsPattern topicsPattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> consumerConfData = createConsumerConfigurationData();
        consumerConfData.setPatternAutoDiscoveryPeriod(1);

        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add("persistent://tenant/namespace/topic1");
        doAnswer(invocationOnMock -> {
            long requestId = invocationOnMock.getArgument(0);
            long watcherId = invocationOnMock.getArgument(1);
            String localHash = invocationOnMock.getArgument(4);
            CommandWatchTopicListSuccess success = new CommandWatchTopicListSuccess();
            success.setRequestId(requestId);
            success.setWatcherId(watcherId);
            List<String> topicsCopy = new ArrayList<>(topics);
            String calculatedHash = TopicList.calculateHash(topicsCopy);
            if (!localHash.equals(calculatedHash)) {
                success.addAllTopics(topicsCopy);
            }
            success.setTopicsHash(calculatedHash);
            return CompletableFuture.completedFuture(success);
        }).when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(true).when(cnx).isSupportsTopicWatcherReconcile();

        PatternMultiTopicsConsumerImpl<byte[]> consumer =
                createPatternMultiTopicsConsumer(consumerConfData, topicsPattern);
        assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
        assertThat(consumer.getWatcherFuture()).succeedsWithin(Duration.ofSeconds(5));
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1");
        });
        topics.add("persistent://tenant/namespace/topic2");
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1",
                    "persistent://tenant/namespace/topic2");
        });
    }

    @Test
    public void testLookupDiscoveryWhileInitialWatcherIsPending() throws Exception {
        timer.stop();
        timer = mock(Timer.class);
        when(clientMock.timer()).thenReturn(timer);
        Deque<Timeout> scheduled = new ConcurrentLinkedDeque<>();
        doAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            if (!(task instanceof PatternMultiTopicsConsumerImpl)) {
                return mock(Timeout.class);
            }
            assertThat(invocation.<Long>getArgument(1)).isEqualTo(7L);
            assertThat(invocation.<TimeUnit>getArgument(2)).isEqualTo(TimeUnit.SECONDS);
            Timeout timeout = mock(Timeout.class);
            AtomicBoolean cancelled = new AtomicBoolean();
            when(timeout.task()).thenReturn(task);
            when(timeout.isCancelled()).thenAnswer(ignored -> cancelled.get());
            when(timeout.cancel()).thenAnswer(ignored -> cancelled.compareAndSet(false, true));
            scheduled.add(timeout);
            return timeout;
        }).when(timer).newTimeout(any(), anyLong(), any());

        TopicsPattern pattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add("persistent://tenant/namespace/topic1");
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setTopicNames(new HashSet<>(topics));
        conf.setPatternAutoDiscoveryPeriod(7);
        CompletableFuture<CommandWatchTopicListSuccess> initialWatch = new CompletableFuture<>();
        AtomicInteger watchRequests = new AtomicInteger();
        doAnswer(invocation -> {
            if (watchRequests.incrementAndGet() == 1) {
                return initialWatch;
            }
            List<String> snapshot = new ArrayList<>(topics);
            return CompletableFuture.completedFuture(new CommandWatchTopicListSuccess()
                    .setRequestId(invocation.getArgument(0)).setWatcherId(invocation.getArgument(1))
                    .setTopicsHash(TopicList.calculateHash(snapshot)).addAllTopics(snapshot));
        }).when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(true).when(cnx).isSupportsTopicWatcherReconcile();
        doReturn(CompletableFuture.completedFuture(new CommandSuccess()))
                .when(cnx).newWatchTopicListClose(any(), anyLong());
        AtomicInteger lookupRequests = new AtomicInteger();
        LookupService lookup = clientMock.getLookup();
        doAnswer(invocation -> {
            lookupRequests.incrementAndGet();
            List<String> snapshot = new ArrayList<>(topics);
            return CompletableFuture.completedFuture(
                    new GetTopicsResult(snapshot, TopicList.calculateHash(snapshot), true, true));
        }).when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());

        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        try {
            assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
            Awaitility.await().untilAsserted(() -> assertThat(scheduled).hasSize(1));
            assertThat(consumer.getWatcherFuture()).isNotDone();
            assertThat(watchRequests.get()).isEqualTo(1);
            assertThat(lookupRequests.get()).isZero();

            topics.add("persistent://tenant/namespace/topic2");
            Timeout fallbackTimeout = scheduled.poll();
            fallbackTimeout.task().run(fallbackTimeout);
            Awaitility.await().untilAsserted(() -> {
                assertThat(consumer.getPartitions()).containsExactlyInAnyOrderElementsOf(topics);
                assertThat(lookupRequests.get()).isEqualTo(1);
                assertThat(scheduled).hasSize(1);
            });
            assertThat(consumer.getWatcherFuture()).isNotDone();
            Timeout pendingFallback = scheduled.peek();

            initialWatch.complete(new CommandWatchTopicListSuccess().setRequestId(0).setWatcherId(0)
                    .setTopicsHash(TopicList.calculateHash(topics)).addAllTopics(new ArrayList<>(topics)));
            assertThat(consumer.getWatcherFuture()).succeedsWithin(Duration.ofSeconds(5));
            assertThat(pendingFallback.isCancelled()).isTrue();
            assertThat(scheduled.stream().filter(timeout -> !timeout.isCancelled())).hasSize(1);

            topics.add("persistent://tenant/namespace/topic3");
            Timeout reconcileTimeout = consumer.getRecheckPatternTimeout();
            reconcileTimeout.task().run(reconcileTimeout);
            Awaitility.await().untilAsserted(() -> {
                assertThat(consumer.getPartitions()).containsExactlyInAnyOrderElementsOf(topics);
                assertThat(watchRequests.get()).isEqualTo(2);
            });
            assertThat(lookupRequests.get()).isEqualTo(1);
            assertThat(consumer.supportsTopicListWatcherReconcile()).isTrue();
            Awaitility.await().untilAsserted(() -> {
                assertThat(reconcileTimeout.isCancelled()).isTrue();
                assertThat(consumer.getRecheckPatternTimeout()).isNotSameAs(reconcileTimeout);
            });
        } finally {
            Timeout activeTimeout = consumer.getRecheckPatternTimeout();
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
            if (activeTimeout != null) {
                assertThat(activeTimeout.isCancelled()).isTrue();
            }
            assertThat(consumer.getRecheckPatternTimeout()).isNull();
        }
    }

    @Test
    public void testUnsubscribeStopsRecheckTimerTopicListWatcherAndUpdateQueue() throws Exception {
        timer.stop();
        timer = mock(Timer.class);
        when(clientMock.timer()).thenReturn(timer);
        doAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            if (!(task instanceof PatternMultiTopicsConsumerImpl)) {
                return mock(Timeout.class);
            }
            Timeout timeout = mock(Timeout.class);
            AtomicBoolean cancelled = new AtomicBoolean();
            when(timeout.task()).thenReturn(task);
            when(timeout.isCancelled()).thenAnswer(ignored -> cancelled.get());
            when(timeout.cancel()).thenAnswer(ignored -> cancelled.compareAndSet(false, true));
            return timeout;
        }).when(timer).newTimeout(any(), anyLong(), any());

        TopicsPattern pattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        String topic1 = "persistent://tenant/namespace/topic1";
        String topic2 = "persistent://tenant/namespace/topic2";
        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add(topic1);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setPatternAutoDiscoveryPeriod(7);
        doAnswer(invocation -> {
            List<String> snapshot = new ArrayList<>(topics);
            return CompletableFuture.completedFuture(new CommandWatchTopicListSuccess()
                    .setRequestId(invocation.getArgument(0)).setWatcherId(invocation.getArgument(1))
                    .setTopicsHash(TopicList.calculateHash(snapshot)).addAllTopics(snapshot));
        }).when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(CompletableFuture.completedFuture(new CommandSuccess()))
                .when(cnx).newWatchTopicListClose(any(), anyLong());
        AtomicInteger lookupRequests = new AtomicInteger();
        LookupService lookup = clientMock.getLookup();
        doAnswer(invocation -> {
            lookupRequests.incrementAndGet();
            List<String> snapshot = new ArrayList<>(topics);
            return CompletableFuture.completedFuture(
                    new GetTopicsResult(snapshot, TopicList.calculateHash(snapshot), true, true));
        }).when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());

        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        try {
            assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getWatcherFuture()).succeedsWithin(Duration.ofSeconds(5));
            Awaitility.await().untilAsserted(() ->
                    assertThat(consumer.getPartitions()).containsExactly(topic1));
            TopicListWatcher watcher = consumer.getTopicListWatcher();
            assertThat(watcher).isNotNull();
            assertThat(watcher.getState()).isEqualTo(HandlerState.State.Ready);
            Timeout recheckTimeout = consumer.getRecheckPatternTimeout();
            assertThat(recheckTimeout).isNotNull();

            // Unsubscribe the pattern consumer while discovery machinery is running.
            consumer.unsubscribeAsync(true).get(5, TimeUnit.SECONDS);
            assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);

            // The periodic recheck timer must be stopped, as closeAsync() stops it.
            assertThat(recheckTimeout.isCancelled())
                    .as("unsubscribe() must cancel the periodic recheck timer like closeAsync() does")
                    .isTrue();
            assertThat(consumer.getRecheckPatternTimeout())
                    .as("unsubscribe() must clear the recheck timer like closeAsync() does")
                    .isNull();

            // The topic list watcher must be closed, as closeAsync() closes it.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(watcher.getState())
                            .as("unsubscribe() must close the topic list watcher like closeAsync() does")
                            .isEqualTo(HandlerState.State.Closed));

            // The update queue must be stopped too: neither a recheck task that fires anyway nor a
            // watcher topic-change push may trigger discovery after unsubscribe.
            int lookupRequestsBefore = lookupRequests.get();
            topics.add(topic2);
            recheckTimeout.task().run(recheckTimeout);
            CommandWatchTopicUpdate update = new CommandWatchTopicUpdate();
            update.setWatcherId(watcher.getWatcherId());
            update.addNewTopic(topic2);
            update.setTopicsHash(TopicList.calculateHash(new ArrayList<>(topics)));
            watcher.handleCommandWatchTopicUpdate(update);
            assertThat(lookupRequests.get())
                    .as("no recheck lookup may run after unsubscribe()")
                    .isEqualTo(lookupRequestsBefore);
            assertThat(consumer.getPartitions())
                    .as("no new child consumer may be subscribed after unsubscribe()")
                    .doesNotContain(topic2);
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testUnsubscribeWaitsForRunningRecheckBeforeUnsubscribingChildren() throws Exception {
        timer.stop();
        timer = mock(Timer.class);
        when(clientMock.timer()).thenReturn(timer);
        doAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            if (!(task instanceof PatternMultiTopicsConsumerImpl)) {
                return mock(Timeout.class);
            }
            Timeout timeout = mock(Timeout.class);
            AtomicBoolean cancelled = new AtomicBoolean();
            when(timeout.task()).thenReturn(task);
            when(timeout.isCancelled()).thenAnswer(ignored -> cancelled.get());
            when(timeout.cancel()).thenAnswer(ignored -> cancelled.compareAndSet(false, true));
            return timeout;
        }).when(timer).newTimeout(any(), anyLong(), any());
        AtomicInteger subscribeRequests = new AtomicInteger();
        AtomicInteger unsubscribeRequests = new AtomicInteger();
        doAnswer(invocation -> {
            ByteBuf buf = invocation.getArgument(0);
            try {
                buf.skipBytes(4);
                int size = buf.readInt();
                BaseCommand command = new BaseCommand();
                command.parseFrom(buf, size);
                if (command.getType() == BaseCommand.Type.SUBSCRIBE) {
                    subscribeRequests.incrementAndGet();
                } else if (command.getType() == BaseCommand.Type.UNSUBSCRIBE) {
                    unsubscribeRequests.incrementAndGet();
                }
            } finally {
                buf.release();
            }
            return CompletableFuture.completedFuture(mock(ProducerResponse.class));
        }).when(cnx).sendRequestWithId(any(ByteBuf.class), anyLong());
        doReturn(false).when(cnx).isSupportsTopicWatchers();

        TopicsPattern pattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        String topic1 = "persistent://tenant/namespace/topic1";
        String topic2 = "persistent://tenant/namespace/topic2";
        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add(topic1);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setTopicNames(new HashSet<>(topics));
        conf.setPatternAutoDiscoveryPeriod(7);
        // The lookup of the recheck under test is held until the test releases it.
        AtomicReference<CompletableFuture<GetTopicsResult>> heldLookup = new AtomicReference<>();
        AtomicInteger heldLookupRequests = new AtomicInteger();
        LookupService lookup = clientMock.getLookup();
        doAnswer(invocation -> {
            CompletableFuture<GetTopicsResult> held = heldLookup.get();
            if (held != null) {
                heldLookupRequests.incrementAndGet();
                return held;
            }
            List<String> snapshot = new ArrayList<>(topics);
            return CompletableFuture.completedFuture(
                    new GetTopicsResult(snapshot, TopicList.calculateHash(snapshot), true, true));
        }).when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());

        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        try {
            assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
            Awaitility.await().untilAsserted(() ->
                    assertThat(consumer.getPartitions()).containsExactly(topic1));
            Timeout recheckTimeout = consumer.getRecheckPatternTimeout();
            assertThat(recheckTimeout).isNotNull();
            assertThat(subscribeRequests.get()).isEqualTo(1);

            // A recheck that is about to add topic2 is running: its lookup has not returned yet.
            heldLookup.set(new CompletableFuture<>());
            topics.add(topic2);
            recheckTimeout.task().run(recheckTimeout);
            Awaitility.await().untilAsserted(() -> assertThat(heldLookupRequests.get()).isEqualTo(1));

            CompletableFuture<Void> unsubscribeFuture = consumer.unsubscribeAsync(true);

            // The unsubscribe has to wait for the running recheck, otherwise a child that the recheck adds later
            // would not be unsubscribed. Nothing is unsubscribed while the recheck is running.
            Awaitility.await().during(Duration.ofMillis(300)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(unsubscribeFuture).isNotDone();
                assertThat(consumer.getState()).isEqualTo(HandlerState.State.Ready);
                assertThat(unsubscribeRequests.get()).isZero();
            });

            // The recheck adds topic2 and then the unsubscribe unsubscribes both children.
            List<String> snapshot = new ArrayList<>(topics);
            heldLookup.get().complete(new GetTopicsResult(snapshot, TopicList.calculateHash(snapshot), true, true));
            unsubscribeFuture.get(5, TimeUnit.SECONDS);
            assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(subscribeRequests.get()).as("both topics were subscribed").isEqualTo(2);
            assertThat(unsubscribeRequests.get()).as("both children were unsubscribed").isEqualTo(2);

            // The recheck that was running must not schedule the next recheck for the unsubscribed consumer.
            assertThat(consumer.getRecheckPatternTimeout()).isNull();
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testCloseDuringFailedUnsubscribeClosesTopicConsumers() throws Exception {
        String topic = "persistent://tenant/namespace/topic1";
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(TopicsPatternFactory.create(
                "persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK));
        CompletableFuture<Void> topicUnsubscribe = new CompletableFuture<>();
        ConsumerImpl<byte[]> topicConsumer = mock();
        when(topicConsumer.getTopic()).thenReturn(topic);
        when(topicConsumer.unsubscribeAsync(false)).thenReturn(topicUnsubscribe);
        when(topicConsumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        consumer.consumers.put(topic, topicConsumer);

        CompletableFuture<Void> unsubscribe = consumer.unsubscribeAsync(false);
        verify(topicConsumer, timeout(5000)).unsubscribeAsync(false);
        CompletableFuture<Void> close = consumer.closeAsync();
        assertThat(close).isNotDone();

        topicUnsubscribe.completeExceptionally(
                new PulsarClientException.BrokerMetadataException("Unsubscribe rejected"));
        assertThatThrownBy(() -> unsubscribe.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(PulsarClientException.BrokerMetadataException.class);

        close.get(5, TimeUnit.SECONDS);
        verify(topicConsumer).closeAsync();
        assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
    }

    @Test
    public void testPatternSubscribeWithoutWatcher() throws Exception {
        TopicsPattern topicsPattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> consumerConfData = createConsumerConfigurationData();
        consumerConfData.setPatternAutoDiscoveryPeriod(1);

        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add("persistent://tenant/namespace/topic1");
        LookupService mockLookup = clientMock.getLookup();
        doAnswer(invocationOnMock -> {
            String localHash = invocationOnMock.getArgument(3);
            List<String> topicsCopy = new ArrayList<>(topics);
            String calculatedHash = TopicList.calculateHash(topicsCopy);
            boolean changed = false;
            if (!localHash.equals(calculatedHash)) {
                changed = true;
            }
            GetTopicsResult result = new GetTopicsResult(topicsCopy, calculatedHash, false, changed);
            return CompletableFuture.completedFuture(result);
        }).when(mockLookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());
        doReturn(false).when(cnx).isSupportsTopicWatchers();

        PatternMultiTopicsConsumerImpl<byte[]> consumer =
                createPatternMultiTopicsConsumer(consumerConfData, topicsPattern);
        assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1");
        });
        topics.add("persistent://tenant/namespace/topic2");
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1",
                    "persistent://tenant/namespace/topic2");
        });
    }

    @Test
    public void testPatternSubscribeAndHashHandlingWithChanges() throws Exception {
        TopicsPattern topicsPattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> consumerConfData = createConsumerConfigurationData();
        consumerConfData.setPatternAutoDiscoveryPeriod(5);
        Timer timer = mock(Timer.class);
        when(clientMock.timer()).thenReturn(timer);
        doAnswer(invocationOnMock -> {
            TimerTask task = invocationOnMock.getArgument(0);
            Timeout timeout = mock(Timeout.class);
            when(timeout.task()).thenReturn(task);
            return timeout;
        }).when(timer).newTimeout(any(), anyLong(), any());
        CopyOnWriteArrayList<String> topics = new CopyOnWriteArrayList<>();
        topics.add("persistent://tenant/namespace/topic1");
        consumerConfData.setTopicNames(new HashSet<>(topics));
        AtomicInteger invocationCount = new AtomicInteger(0);
        doAnswer(invocationOnMock -> {
            invocationCount.incrementAndGet();
            long requestId = invocationOnMock.getArgument(0);
            long watcherId = invocationOnMock.getArgument(1);
            String localHash = invocationOnMock.getArgument(4);
            CommandWatchTopicListSuccess success = new CommandWatchTopicListSuccess();
            success.setRequestId(requestId);
            success.setWatcherId(watcherId);
            List<String> topicsCopy = new ArrayList<>(topics);
            String calculatedHash = TopicList.calculateHash(topicsCopy);
            if (!localHash.equals(calculatedHash)) {
                throw new RuntimeException("Assuming no changes");
            }
            success.setTopicsHash(calculatedHash);
            return CompletableFuture.completedFuture(success);
        }).when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(true).when(cnx).isSupportsTopicWatcherReconcile();

        PatternMultiTopicsConsumerImpl<byte[]> consumer =
                createPatternMultiTopicsConsumer(consumerConfData, topicsPattern);
        assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
        assertThat(consumer.getWatcherFuture()).succeedsWithin(Duration.ofSeconds(5));
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1");
            assertThat(consumer.getRecheckPatternTimeout()).isNotNull();
        });
        runScheduledRecheck(consumer);
        assertThat(invocationCount.get()).isEqualTo(2);
        topics.add("persistent://tenant/namespace/topic2");
        CommandWatchTopicUpdate update = new CommandWatchTopicUpdate();
        TopicListWatcher topicListWatcher = consumer.getTopicListWatcher();
        update.setWatcherId(topicListWatcher.getWatcherId());
        update.addNewTopic("persistent://tenant/namespace/topic2");
        update.setTopicsHash(TopicList.calculateHash(topics));
        topicListWatcher.handleCommandWatchTopicUpdate(update);
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic1",
                    "persistent://tenant/namespace/topic2");
        });
        runScheduledRecheck(consumer);
        runScheduledRecheck(consumer);
        assertThat(invocationCount.get()).isEqualTo(4);
        ConsumerImpl<byte[]> removed = consumer.consumers.get("persistent://tenant/namespace/topic1");
        ConsumerImpl<byte[]> retained = consumer.consumers.get("persistent://tenant/namespace/topic2");
        assertConsumerRegistered(cnx, removed);
        CommandWatchTopicUpdate update2 = new CommandWatchTopicUpdate();
        update2.setWatcherId(topicListWatcher.getWatcherId());
        topics.add("persistent://tenant/namespace/topic3");
        update2.addNewTopic("persistent://tenant/namespace/topic3");
        topics.add("persistent://tenant/namespace/topic4");
        update2.addNewTopic("persistent://tenant/namespace/topic4");
        topics.remove("persistent://tenant/namespace/topic1");
        update2.addDeletedTopic("persistent://tenant/namespace/topic1");
        update2.setTopicsHash(TopicList.calculateHash(topics));
        topicListWatcher.handleCommandWatchTopicUpdate(update2);
        Awaitility.await().untilAsserted(() -> {
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder("persistent://tenant/namespace/topic2",
                    "persistent://tenant/namespace/topic3", "persistent://tenant/namespace/topic4");
        });
        assertConsumerDeregistered(cnx, removed);
        assertConsumerRegistered(cnx, retained);
        assertThat(invocationCount.get()).isEqualTo(4);
        runScheduledRecheck(consumer);
        assertThat(invocationCount.get()).isEqualTo(5);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testOnTopicsRemovedCleansUnackedMessagesForRemovedPartitionedTopic() {
        String partitionedTopic = "persistent://tenant/namespace/deleted-topic";
        String partition0 = partitionedTopic + "-partition-0";
        String partition1 = partitionedTopic + "-partition-1";
        String otherTopicPartition = "persistent://tenant/namespace/other-topic-partition-0";
        TopicsPattern topicsPattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> consumerConfData = createConsumerConfigurationData();
        consumerConfData.setAckTimeoutMillis(1000);

        PatternMultiTopicsConsumerImpl<byte[]> consumer =
                createPatternMultiTopicsConsumer(consumerConfData, topicsPattern);

        consumer.partitionedTopics.put(partitionedTopic, 2);

        ConsumerImpl<byte[]> partitionConsumer0 = (ConsumerImpl<byte[]>) mock(ConsumerImpl.class);
        ConsumerImpl<byte[]> partitionConsumer1 = (ConsumerImpl<byte[]>) mock(ConsumerImpl.class);
        when(partitionConsumer0.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(partitionConsumer1.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        consumer.consumers.put(partition0, partitionConsumer0);
        consumer.consumers.put(partition1, partitionConsumer1);

        TopicMessageIdImpl removedTopicMessageId = new TopicMessageIdImpl(partition0, new MessageIdImpl(1, 1, 0));
        TopicMessageIdImpl otherTopicMessageId =
                new TopicMessageIdImpl(otherTopicPartition, new MessageIdImpl(2, 2, 0));
        consumer.getUnAckedMessageTracker().add(removedTopicMessageId);
        consumer.getUnAckedMessageTracker().add(otherTopicMessageId);
        assertThat(consumer.getUnAckedMessageTracker().size()).isEqualTo(2);

        consumer.topicsChangeListener.onTopicsRemoved(Arrays.asList(partition0, partition1)).join();

        assertThat(consumer.partitionedTopics.containsKey(partitionedTopic)).isFalse();
        assertThat(consumer.consumers).doesNotContainKeys(partition0, partition1);
        assertThat(consumer.getUnAckedMessageTracker().size()).isEqualTo(1);
        assertThat(consumer.getUnAckedMessageTracker().remove(otherTopicMessageId)).isTrue();
        verify(partitionConsumer0).closeAsync();
        verify(partitionConsumer1).closeAsync();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSeekClearsUnackedMessagesForRemovedNonPartitionedTopic() {
        String topic = "persistent://tenant/namespace/removed-topic";
        TopicsPattern pattern =
                TopicsPatternFactory.create("persistent://tenant/namespace/.*", TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAckTimeoutMillis(60_000);
        conf.setSubscriptionType(SubscriptionType.Shared);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);

        ConsumerImpl<byte[]> child = mock(ConsumerImpl.class);
        when(child.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        consumer.consumers.put(topic, child);
        UnAckedMessageTracker tracker = consumer.getUnAckedMessageTracker();
        try {
            assertThat(tracker.add(new TopicMessageIdImpl(topic, new MessageIdImpl(1, 1, -1)))).isTrue();

            CompletableFuture<Void> seek = consumer.seekAsync(partition -> {
                consumer.topicsChangeListener.onTopicsRemoved(List.of(partition)).join();
                return MessageId.earliest;
            });

            assertThatThrownBy(seek::join).cause()
                    .isExactlyInstanceOf(PulsarClientException.class)
                    .hasMessage("Consumer for topic " + topic + " was removed or replaced before seek");
            assertThat(tracker.size()).isZero();
        } finally {
            tracker.close();
        }
    }

    @Test
    public void testFailedChildIsRemovedAndFullRecheckCreatesReadyReplacement() throws Exception {
        String topic = "persistent://tenant/namespace/t190008";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/t.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        AtomicBoolean firstRequest = new AtomicBoolean(true);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return firstRequest.compareAndSet(true, false)
                    ? firstSubscribe : CompletableFuture.completedFuture(mock(ProducerResponse.class));
        }).when(cnx).sendRequestWithId(any(), anyLong());
        clientMock.getConfiguration().setOperationTimeoutMs(0);
        try {
            CompletableFuture<Void> adding = consumer.topicsChangeListener.onTopicsAdded(Collections.singleton(topic));
            Awaitility.await().untilAsserted(() -> assertThat(consumer.getConsumers()).hasSize(1));
            ConsumerImpl<byte[]> failedChild = consumer.getConsumers().get(0);
            assertConsumerRegistered(cnx, failedChild);

            firstSubscribe.completeExceptionally(
                    new PulsarClientException.TimeoutException("Initial subscribe timed out"));

            assertThat(adding).failsWithin(Duration.ofSeconds(5));
            assertThat(failedChild.subscribeFuture()).isCompletedExceptionally();
            assertConsumerDeregistered(cnx, failedChild);
            assertThat(consumer.getPartitions()).as("a failed child must not mask a missing subscription").isEmpty();
            assertThat(consumer.allTopicPartitionsNumber.get()).isZero();

            clientMock.getConfiguration().setOperationTimeoutMs(30000);
            List<String> fullSnapshot = Collections.singletonList(topic);
            LookupService lookup = clientMock.getLookup();
            doReturn(CompletableFuture.completedFuture(new GetTopicsResult(fullSnapshot,
                    TopicList.calculateHash(fullSnapshot), true, true)))
                    .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());
            consumer.recheckTopicsChange().get(5, TimeUnit.SECONDS);

            assertThat(consumer.getPartitions()).containsExactly(topic);
            assertThat(consumer.getConsumers()).hasSize(1);
            ConsumerImpl<byte[]> replacement = consumer.getConsumers().get(0);
            assertThat(replacement).isNotSameAs(failedChild);
            assertThat(replacement.consumerId).isGreaterThan(failedChild.consumerId);
            assertConsumerRegistered(cnx, replacement);
            assertThat(replacement.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(replacement.isConnected()).isTrue();
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(1);
        } finally {
            firstSubscribe.complete(mock(ProducerResponse.class));
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testPartitionLookupFailureRollsBackCountBeforeRecheckRetries() throws Exception {
        String base = "persistent://tenant/namespace/partition-lookup";
        String healthyTopic = "persistent://tenant/namespace/healthy";
        List<String> partitionTopics = List.of(base + "-partition-0", base + "-partition-1");
        List<String> fullSnapshot = new ArrayList<>(partitionTopics);
        fullSnapshot.add(healthyTopic);
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setPatternAutoDiscoveryPeriod(3600);
        conf.setReceiverQueueSize(1);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitionTopics.size())))
                .when(clientMock).getPartitionedTopicMetadata(base, true, false);
        LookupService lookup = clientMock.getLookup();
        doReturn(CompletableFuture.completedFuture(new GetTopicsResult(fullSnapshot,
                TopicList.calculateHash(fullSnapshot), true, true)))
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());
        AtomicReference<CompletableFuture<GetTopicsResult>> partitionLookupResponse = new AtomicReference<>();
        doAnswer(invocation -> partitionLookupResponse.get())
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any());
        try {
            consumer.topicsChangeListener.onTopicsAdded(Collections.singleton(healthyTopic)).get(5, TimeUnit.SECONDS);
            ConsumerImpl<byte[]> healthyChild = consumer.consumers.get(healthyTopic);
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(1);
            int initialQueueSize = consumer.getCurrentReceiverQueueSize();

            for (int attempt = 0; attempt < 2; attempt++) {
                CompletableFuture<GetTopicsResult> partitionLookup = new CompletableFuture<>();
                partitionLookupResponse.set(partitionLookup);
                CompletableFuture<Void> recheck = consumer.recheckTopicsChange();
                assertThat(consumer.partitionedTopics).containsEntry(base, partitionTopics.size());
                assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(fullSnapshot.size());
                assertThat(consumer.getPartitions()).containsExactly(healthyTopic);

                partitionLookup.completeExceptionally(
                        new PulsarClientException.TimeoutException("Partition lookup failed"));
                recheck.get(5, TimeUnit.SECONDS);

                assertThat(consumer.partitionedTopics).doesNotContainKey(base);
                assertThat(consumer.getPartitions()).containsExactly(healthyTopic);
                assertThat(consumer.consumers.get(healthyTopic)).isSameAs(healthyChild);
                assertConsumerRegistered(cnx, healthyChild);
                assertThat(consumer.allTopicPartitionsNumber.get())
                        .as("failed lookup must roll back only its reserved partitions, attempt %s", attempt)
                        .isEqualTo(1);
                assertThat(consumer.getCurrentReceiverQueueSize()).isEqualTo(initialQueueSize);
            }

            partitionLookupResponse.set(CompletableFuture.completedFuture(new GetTopicsResult(partitionTopics,
                    TopicList.calculateHash(partitionTopics), true, true)));
            consumer.recheckTopicsChange().get(5, TimeUnit.SECONDS);

            assertThat(consumer.getPartitions()).containsExactlyInAnyOrderElementsOf(fullSnapshot);
            assertThat(consumer.consumers.get(healthyTopic)).isSameAs(healthyChild);
            assertThat(consumer.getConsumers()).allSatisfy(child -> {
                assertThat(child.getState()).isEqualTo(HandlerState.State.Ready);
                assertThat(child.isConnected()).isTrue();
                assertConsumerRegistered(cnx, child);
            });
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(fullSnapshot.size());
            assertThat(consumer.getCurrentReceiverQueueSize()).isEqualTo(fullSnapshot.size());
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] existingPartitionCounts() {
        return new Object[][] {{0}, {1}};
    }

    @Test(dataProvider = "existingPartitionCounts")
    public void testPartialPartitionLookupReconcilesCountAcrossRechecks(int existingPartitionCount) throws Exception {
        String base = "persistent://tenant/namespace/partial-partitions";
        String healthyTopic = "persistent://tenant/namespace/healthy";
        List<String> allPartitions = List.of(base + "-partition-0", base + "-partition-1",
                base + "-partition-2", base + "-partition-3");
        List<String> existingPartitions = allPartitions.subList(0, existingPartitionCount);
        // The namespace snapshot can precede a partition deletion seen by the subsequent partition lookup.
        List<String> snapshot = List.of(healthyTopic, allPartitions.get(0));
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setPatternAutoDiscoveryPeriod(3600);
        conf.setReceiverQueueSize(1);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(allPartitions.size())))
                .when(clientMock).getPartitionedTopicMetadata(base, true, false);
        LookupService lookup = clientMock.getLookup();
        doReturn(CompletableFuture.completedFuture(new GetTopicsResult(snapshot,
                TopicList.calculateHash(snapshot), true, true)))
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());
        doReturn(CompletableFuture.completedFuture(new GetTopicsResult(existingPartitions,
                TopicList.calculateHash(existingPartitions), true, true)))
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any());
        try {
            consumer.topicsChangeListener.onTopicsAdded(List.of(healthyTopic)).get(5, TimeUnit.SECONDS);
            ConsumerImpl<byte[]> healthyChild = consumer.consumers.get(healthyTopic);
            int initialQueueSize = consumer.getCurrentReceiverQueueSize();
            clientMock.getConfiguration().setOperationTimeoutMs(0);
            doAnswer(invocation -> {
                invocation.<ByteBuf>getArgument(0).release();
                return CompletableFuture.failedFuture(
                        new PulsarClientException.TimeoutException("Initial partition subscribe failed"));
            }).when(cnx).sendRequestWithId(any(), anyLong());

            for (int attempt = 0; attempt < 3; attempt++) {
                consumer.recheckTopicsChange().get(5, TimeUnit.SECONDS);

                assertThat(consumer.partitionedTopics).doesNotContainKey(base);
                assertThat(consumer.getPartitions()).containsExactly(healthyTopic);
                assertThat(consumer.consumers.get(healthyTopic)).isSameAs(healthyChild);
                assertConsumerRegistered(cnx, healthyChild);
                assertThat(cnx.consumers.size()).as("only the healthy topic remains registered").isOne();
                assertThat(consumer.allTopicPartitionsNumber.get())
                        .as("only the healthy topic remains after attempt %s", attempt).isEqualTo(1);
                assertThat(consumer.getCurrentReceiverQueueSize()).isEqualTo(initialQueueSize);
            }

            doAnswer(invocation -> {
                invocation.<ByteBuf>getArgument(0).release();
                return CompletableFuture.completedFuture(mock(ProducerResponse.class));
            }).when(cnx).sendRequestWithId(any(), anyLong());
            List<String> recoveredSnapshot = new ArrayList<>(allPartitions);
            recoveredSnapshot.add(healthyTopic);
            doReturn(CompletableFuture.completedFuture(new GetTopicsResult(recoveredSnapshot,
                    TopicList.calculateHash(recoveredSnapshot), true, true)))
                    .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any(), any());
            doReturn(CompletableFuture.completedFuture(new GetTopicsResult(allPartitions,
                    TopicList.calculateHash(allPartitions), true, true)))
                    .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any());
            consumer.recheckTopicsChange().get(5, TimeUnit.SECONDS);

            assertThat(consumer.getPartitions()).containsExactlyInAnyOrderElementsOf(recoveredSnapshot);
            assertThat(consumer.consumers.get(healthyTopic)).isSameAs(healthyChild);
            consumer.getConsumers().forEach(child -> assertConsumerRegistered(cnx, child));
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(recoveredSnapshot.size());
            assertThat(consumer.getCurrentReceiverQueueSize()).isEqualTo(recoveredSnapshot.size());
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testPartitionSubscribeFailureDoesNotRollBackHealthySiblingCount() throws Exception {
        String base = "persistent://tenant/namespace/partition-subscribe";
        List<String> partitionTopics = List.of(base + "-partition-0", base + "-partition-1");
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(partitionTopics.size())))
                .when(clientMock).getPartitionedTopicMetadata(base, true, false);
        LookupService lookup = clientMock.getLookup();
        doReturn(CompletableFuture.completedFuture(new GetTopicsResult(partitionTopics,
                TopicList.calculateHash(partitionTopics), true, true)))
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any());
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        AtomicBoolean firstRequest = new AtomicBoolean(true);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return firstRequest.compareAndSet(true, false)
                    ? firstSubscribe : CompletableFuture.completedFuture(mock(ProducerResponse.class));
        }).when(cnx).sendRequestWithId(any(), anyLong());
        clientMock.getConfiguration().setOperationTimeoutMs(0);
        try {
            CompletableFuture<Void> adding = consumer.topicsChangeListener.onTopicsAdded(partitionTopics);
            Awaitility.await().untilAsserted(() -> {
                assertThat(consumer.getConsumers()).hasSize(2);
                assertThat(consumer.getConsumers().stream().filter(child -> !child.subscribeFuture().isDone()))
                        .hasSize(1);
                assertThat(consumer.getConsumers().stream().filter(child -> child.isConnected())).hasSize(1);
            });
            ConsumerImpl<byte[]> healthyChild = consumer.getConsumers().stream()
                    .filter(child -> child.subscribeFuture().isDone()).findFirst().orElseThrow();
            ConsumerImpl<byte[]> failedChild = consumer.getConsumers().stream()
                    .filter(child -> !child.subscribeFuture().isDone()).findFirst().orElseThrow();
            assertConsumerRegistered(cnx, failedChild);
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(2);

            firstSubscribe.completeExceptionally(
                    new PulsarClientException.TimeoutException("Initial partition subscribe failed"));

            assertThat(adding).failsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getConsumers()).containsExactly(healthyChild);
            assertConsumerRegistered(cnx, healthyChild);
            assertConsumerDeregistered(cnx, failedChild);
            assertThat(healthyChild.getState()).isEqualTo(HandlerState.State.Ready);
            assertThat(consumer.partitionedTopics).containsEntry(base, partitionTopics.size());
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(1);
        } finally {
            firstSubscribe.complete(mock(ProducerResponse.class));
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testPartitionThatIsStillSubscribingIsStartedAfterwards() throws Exception {
        String base = "persistent://tenant/namespace/partition-pending";
        String pendingPartition = base + "-partition-0";
        String otherPartition = base + "-partition-1";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        consumer.partitionedTopics.put(base, 2);
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        AtomicBoolean firstRequest = new AtomicBoolean(true);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return firstRequest.compareAndSet(true, false)
                    ? firstSubscribe : CompletableFuture.completedFuture(mock(ProducerResponse.class));
        }).when(cnx).sendRequestWithId(any(), anyLong());
        clientMock.getConfiguration().setOperationTimeoutMs(0);
        try {
            CompletableFuture<Void> adding = consumer.topicsChangeListener.onTopicsAdded(List.of(pendingPartition));
            Awaitility.await().untilAsserted(() -> assertThat(firstRequest).isFalse());
            consumer.topicsChangeListener.onTopicsAdded(List.of(otherPartition)).get(5, TimeUnit.SECONDS);
            ConsumerImpl<byte[]> pendingChild = consumer.consumers.get(pendingPartition);
            ConsumerImpl<byte[]> otherChild = consumer.consumers.get(otherPartition);
            Awaitility.await().untilAsserted(() -> assertThat(otherChild.pendingReceives).hasSize(1));
            assertThat(pendingChild.subscribeFuture()).isNotDone();

            firstSubscribe.complete(mock(ProducerResponse.class));
            adding.get(5, TimeUnit.SECONDS);

            // A loop that was started too early would have failed, and no receive would be waiting
            Awaitility.await().atMost(Duration.ofSeconds(5)).during(Duration.ofSeconds(1)).untilAsserted(() ->
                    assertThat(List.of(pendingChild, otherChild)).allSatisfy(child -> {
                        assertThat(child.pendingBatchReceives).isEmpty();
                        assertThat(child.pendingReceives).hasSize(1);
                    }));
        } finally {
            firstSubscribe.complete(mock(ProducerResponse.class));
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testReceiverQueueSizeOfPartitionsAddedToSubscribedTopic() throws Exception {
        String base = "persistent://tenant/namespace/added-partitions";
        String nonPartitionedTopic = "persistent://tenant/namespace/non-partitioned";
        List<String> partitions = IntStream.range(0, 5).mapToObj(i -> base + "-partition-" + i).toList();
        List<String> initialPartitions = partitions.subList(0, 2);
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setReceiverQueueSize(1000);
        conf.setMaxTotalReceiverQueueSizeAcrossPartitions(100);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        doReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata(initialPartitions.size())))
                .when(clientMock).getPartitionedTopicMetadata(base, true, false);
        LookupService lookup = clientMock.getLookup();
        doReturn(CompletableFuture.completedFuture(new GetTopicsResult(initialPartitions,
                TopicList.calculateHash(initialPartitions), true, true)))
                .when(lookup).getTopicsUnderNamespace(any(), any(), any(), any());
        PatternMultiTopicsConsumerImpl.TopicsChangedListener listener = consumer.topicsChangeListener;
        try {
            listener.onTopicsAdded(List.of(partitions.get(0), partitions.get(1), nonPartitionedTopic))
                    .get(5, TimeUnit.SECONDS);
            // The consumer builder shares this object: changing it now must not affect the added partitions.
            conf.setReceiverQueueSize(10);
            conf.setMaxTotalReceiverQueueSizeAcrossPartitions(5000);
            // The periodic check reports all the added partitions together, the topic list watcher one at a time.
            listener.onTopicsAdded(partitions.subList(2, 4)).get(5, TimeUnit.SECONDS);
            listener.onTopicsAdded(partitions.subList(4, 5)).get(5, TimeUnit.SECONDS);

            assertThat(partitions)
                    .extracting(partition -> consumer.consumers.get(partition).getCurrentReceiverQueueSize())
                    .as("receiver queue size of each partition")
                    .containsExactly(50, 50, 25, 25, 20);
            assertThat(consumer.consumers.get(nonPartitionedTopic).getCurrentReceiverQueueSize())
                    .as("receiver queue size of the topic without partitions").isEqualTo(1000);
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] listenerThreadCounts() {
        return new Object[][] {{1}, {3}};
    }

    @Test(dataProvider = "listenerThreadCounts")
    @SuppressWarnings("unchecked")
    public void testFailedChildCleanupDoesNotDeadlockListenerClose(int listenerThreads) throws Exception {
        executorProvider.shutdownNow();
        executorProvider = spy(new ExecutorProvider(listenerThreads, "PatternListenerCloseTest"));
        // Pin both the listener and the old cleanup path to the selected listener executor, including with >1 threads.
        ExecutorService listenerExecutor = spy(executorProvider.getExecutor());
        doReturn(listenerExecutor).when(executorProvider).getExecutor();
        internalExecutor = spy(internalExecutor);
        clientMock = createPulsarClientMockWithMockedClientCnx(executorProvider, internalExecutor, cnx);
        when(clientMock.timer()).thenReturn(timer);
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(true).when(cnx).isSupportsTopicWatcherReconcile();
        doReturn(CompletableFuture.completedFuture(new CommandWatchTopicListSuccess()
                .setRequestId(0).setWatcherId(0).setTopicsHash(TopicList.calculateHash(Collections.emptyList()))))
                .when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(CompletableFuture.completedFuture(new CommandSuccess()))
                .when(cnx).newWatchTopicListClose(any(), anyLong());
        CountDownLatch cleanupSubmitted = new CountDownLatch(1);
        for (ExecutorService executor : List.of(listenerExecutor, internalExecutor)) {
            doAnswer(invocation -> {
                Runnable task = invocation.getArgument(0);
                invocation.callRealMethod();
                if (task instanceof CleanupTask) {
                    cleanupSubmitted.countDown();
                }
                return null;
            }).when(executor).execute(any(Runnable.class));
        }
        CountDownLatch listenerEntered = new CountDownLatch(1);
        CountDownLatch allowListenerClose = new CountDownLatch(1);
        CompletableFuture<Void> listenerClosed = new CompletableFuture<>();
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        conf.setMessageListener((consumer, message) -> {
            listenerEntered.countDown();
            try {
                if (!allowListenerClose.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Failed subscribe did not reach deferred cleanup");
                }
                consumer.close();
                listenerClosed.complete(null);
            } catch (Throwable error) {
                listenerClosed.completeExceptionally(error);
            }
        });
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/t.*",
                TopicsPattern.RegexImplementation.JDK);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        CompletableFuture<ProducerResponse> firstSubscribe = new CompletableFuture<>();
        AtomicBoolean firstRequest = new AtomicBoolean(true);
        doAnswer(invocation -> {
            invocation.<ByteBuf>getArgument(0).release();
            return firstRequest.compareAndSet(true, false)
                    ? firstSubscribe : CompletableFuture.completedFuture(mock(ProducerResponse.class));
        }).when(cnx).sendRequestWithId(any(), anyLong());
        clientMock.getConfiguration().setOperationTimeoutMs(0);
        try {
            assertThat(consumer.subscribeFuture).succeedsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getWatcherFuture()).succeedsWithin(Duration.ofSeconds(5));
            Message<byte[]> message = mock(Message.class);
            // Use the consumer's actual default listener dispatch with a controlled user callback.
            consumer.messageListenerExecutor.execute(message, () -> consumer.listener.received(consumer, message));
            assertThat(listenerEntered.await(5, TimeUnit.SECONDS)).isTrue();
            String topic = "persistent://tenant/namespace/t190008";
            consumer.getTopicListWatcher().handleCommandWatchTopicUpdate(new CommandWatchTopicUpdate()
                    .setWatcherId(0).setTopicsHash(TopicList.calculateHash(Collections.singletonList(topic)))
                    .addAllNewTopics(Collections.singletonList(topic)));
            Awaitility.await().untilAsserted(() -> {
                assertThat(consumer.getConsumers()).hasSize(1);
                assertThat(consumer.getConsumers().get(0).subscribeFuture()).isNotDone();
            });

            firstSubscribe.completeExceptionally(
                    new PulsarClientException.TimeoutException("Initial subscribe failed"));
            assertThat(cleanupSubmitted.await(5, TimeUnit.SECONDS)).isTrue();
            // Let the listener close only after cleanup is submitted, so the closed flag cannot skip cleanup.
            allowListenerClose.countDown();

            assertThat(listenerClosed).succeedsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getState()).isEqualTo(HandlerState.State.Closed);
            assertThat(consumer.getConsumers()).isEmpty();
            assertThat(consumer.allTopicPartitionsNumber.get()).isZero();
        } finally {
            allowListenerClose.countDown();
            firstSubscribe.complete(mock(ProducerResponse.class));
            // Interrupt a deadlocked old listener and replay queued CleanupTasks after its executor terminates.
            executorProvider.shutdownNow();
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @SuppressWarnings("unchecked")
    private ConsumerImpl<byte[]> childForFailedAttemptTest(String topic, boolean initialFailure,
                                                          HandlerState.State state) {
        ConsumerImpl<byte[]> child = mock(ConsumerImpl.class, Mockito.RETURNS_DEEP_STUBS);
        doReturn(topic).when(child).getTopic();
        doReturn(state).when(child).getState();
        CompletableFuture<Consumer<byte[]>> initial = new CompletableFuture<>();
        if (initialFailure) {
            initial.completeExceptionally(new PulsarClientException.TimeoutException("Initial subscribe failed"));
        } else {
            initial.complete(child);
        }
        doReturn(initial).when(child).subscribeFuture();
        doReturn(CompletableFuture.completedFuture(null)).when(child).closeAsync();
        doReturn(CompletableFuture.completedFuture(null)).when(child).closeAsync(false);
        return child;
    }

    @Test
    public void testFailedPartitionExpansionPreservesHealthyAndReconnectingChildren() throws Exception {
        String base = "persistent://tenant/namespace/partitioned";
        String partition0 = base + "-partition-0";
        String partition1 = base + "-partition-1";
        String partition2 = base + "-partition-2";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        ConsumerImpl<byte[]> healthy = childForFailedAttemptTest(partition0, false, HandlerState.State.Ready);
        ConsumerImpl<byte[]> reconnecting = childForFailedAttemptTest(partition1, false, HandlerState.State.Connecting);
        // The exceptional initial future, not a later state assignment, identifies the failed attempt.
        ConsumerImpl<byte[]> failed = childForFailedAttemptTest(partition2, true, HandlerState.State.Connecting);
        CompletableFuture<Void> closingFailed = new CompletableFuture<>();
        doReturn(closingFailed).when(failed).closeAsync(false);
        consumer.partitionedTopics.put(base, 3);
        consumer.consumers.put(partition0, healthy);
        consumer.consumers.put(partition1, reconnecting);
        consumer.consumers.put(partition2, failed);
        consumer.allTopicPartitionsNumber.set(3);
        CompletableFuture<Void> failedUpdate = new CompletableFuture<>();
        try {
            consumer.handleSubscribeOneTopicError(partition2, new RuntimeException("Expansion failed"), failedUpdate);
            Awaitility.await().untilAsserted(() -> verify(failed).closeAsync(false));
            assertThat(failedUpdate).isNotDone();
            closingFailed.complete(null);
            assertThat(failedUpdate).failsWithin(Duration.ofSeconds(5));

            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder(partition0, partition1);
            assertThat(consumer.partitionedTopics).containsEntry(base, 3);
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(2);
            verify(healthy, never()).closeAsync(false);
            verify(reconnecting, never()).closeAsync(false);

            consumer.topicsChangeListener.onTopicsAdded(Collections.singleton(partition2)).get(5, TimeUnit.SECONDS);
            assertThat(consumer.getPartitions()).containsExactlyInAnyOrder(partition0, partition1, partition2);
            assertThat(consumer.consumers.get(partition0)).isSameAs(healthy);
            assertThat(consumer.consumers.get(partition1)).isSameAs(reconnecting);
            assertThat(consumer.consumers.get(partition2)).isNotSameAs(failed);
            assertThat(consumer.consumers.get(partition2).getState()).isEqualTo(HandlerState.State.Ready);
            assertConsumerRegistered(cnx, consumer.consumers.get(partition2));
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(3);
        } finally {
            closingFailed.complete(null);
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testFailedChildCleanupDoesNotRemoveHealthyReplacement() throws Exception {
        String topic = "persistent://tenant/namespace/child-replacement";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(pattern);
        ConsumerImpl<byte[]> failed = childForFailedAttemptTest(topic, true, HandlerState.State.Connecting);
        ConsumerImpl<byte[]> replacement = childForFailedAttemptTest(topic, false, HandlerState.State.Ready);
        CompletableFuture<Void> closingFailed = new CompletableFuture<>();
        doReturn(closingFailed).when(failed).closeAsync(false);
        consumer.consumers.put(topic, failed);
        consumer.allTopicPartitionsNumber.set(1);
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            consumer.handleSubscribeOneTopicError(topic, new RuntimeException("Subscribe failed"), result);
            Awaitility.await().untilAsserted(() -> verify(failed).closeAsync(false));
            consumer.consumers.put(topic, replacement);
            closingFailed.complete(null);
            assertThat(result).failsWithin(Duration.ofSeconds(5));
            assertThat(consumer.consumers.get(topic)).isSameAs(replacement);
            assertThat(consumer.allTopicPartitionsNumber.get()).isEqualTo(1);
            verify(replacement, never()).closeAsync(false);
        } finally {
            closingFailed.complete(null);
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testLateFailedChildCallbackAfterCloseDoesNotScheduleCleanup() throws Exception {
        internalExecutor = spy(internalExecutor);
        doReturn(internalExecutor).when(clientMock).getInternalExecutorService();
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(pattern);
        consumer.closeAsync().get(5, TimeUnit.SECONDS);
        clearInvocations(internalExecutor);
        CompletableFuture<Void> result = new CompletableFuture<>();
        consumer.handleSubscribeOneTopicError("persistent://tenant/namespace/t190008",
                new RuntimeException("Late failed subscribe"), result);
        assertThat(result).isCompletedExceptionally();
        verify(internalExecutor, never()).execute(any(Runnable.class));
        assertThat(consumer.getConsumers()).isEmpty();
        assertThat(consumer.allTopicPartitionsNumber.get()).isZero();
    }

    @Test
    public void testAllFailedPartitionsRemoveEmptyBaseEntry() throws Exception {
        String base = "persistent://tenant/namespace/all-failed";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(conf, pattern);
        consumer.partitionedTopics.put(base, 2);
        consumer.allTopicPartitionsNumber.set(2);
        for (int index = 0; index < 2; index++) {
            String partition = base + "-partition-" + index;
            consumer.consumers.put(partition,
                    childForFailedAttemptTest(partition, true, HandlerState.State.Connecting));
        }
        try {
            CompletableFuture<Void> result = new CompletableFuture<>();
            consumer.handleSubscribeOneTopicError(base, new RuntimeException("Initial partitions failed"), result);
            assertThat(result).failsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getConsumers()).isEmpty();
            assertThat(consumer.partitionedTopics).doesNotContainKey(base);
            assertThat(consumer.allTopicPartitionsNumber.get()).isZero();
        } finally {
            consumer.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCloseCannotPublishRecheckTimeoutAfterCancellingIt() throws Exception {
        timer.stop();
        timer = mock(Timer.class);
        when(clientMock.timer()).thenReturn(timer);
        CountDownLatch scheduling = new CountDownLatch(1);
        CountDownLatch publishTimeout = new CountDownLatch(1);
        AtomicReference<PatternMultiTopicsConsumerImpl<byte[]>> parent = new AtomicReference<>();
        Timeout timeout = mock(Timeout.class);
        doAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            if (task instanceof PatternMultiTopicsConsumerImpl) {
                parent.set((PatternMultiTopicsConsumerImpl<byte[]>) task);
                scheduling.countDown();
                assertThat(publishTimeout.await(5, TimeUnit.SECONDS)).isTrue();
                return timeout;
            }
            return mock(Timeout.class);
        }).when(timer).newTimeout(any(), anyLong(), any());
        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        ExecutorService creator = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pattern-close-creation"));
        CompletableFuture<PatternMultiTopicsConsumerImpl<byte[]>> created = CompletableFuture.supplyAsync(
                () -> createPatternMultiTopicsConsumer(conf, pattern), creator);
        CompletableFuture<Void> closed = new CompletableFuture<>();
        Thread closer = new Thread(() -> {
            try {
                parent.get().closeAsync().get(5, TimeUnit.SECONDS);
                closed.complete(null);
            } catch (Throwable error) {
                closed.completeExceptionally(error);
            }
        }, "pattern-close-during-schedule");
        try {
            assertThat(scheduling.await(5, TimeUnit.SECONDS)).isTrue();
            closer.start();
            // Old code finishes close while newTimeout is blocked. Correct code waits for the scheduler monitor.
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> {
                ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(closer.getId());
                return closed.isDone() || info != null && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockInfo() != null
                        && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(parent.get());
            });
            publishTimeout.countDown();
            PatternMultiTopicsConsumerImpl<byte[]> consumer = created.get(5, TimeUnit.SECONDS);
            closed.get(5, TimeUnit.SECONDS);
            assertThat(consumer.getRecheckPatternTimeout()).isNull();
            verify(timeout).cancel();
        } finally {
            publishTimeout.countDown();
            closer.join(1000);
            creator.shutdownNow();
        }
    }

    @Test
    public void testCloseAsyncRacingInitialSubscribeClosesLateTopicListWatcher() throws Exception {
        doReturn(true).when(cnx).isSupportsTopicWatchers();
        doReturn(true).when(cnx).isSupportsTopicWatcherReconcile();
        // The TopicListWatcher constructor starts the connection and the broker-side watch inside the
        // constructor call. Blocking there keeps the subscribe-completion callback between its `closed`
        // check and the assignment of the `topicListWatcher` field, the window closeAsync() races with.
        CountDownLatch watcherCreating = new CountDownLatch(1);
        CountDownLatch allowWatcherCreation = new CountDownLatch(1);
        CompletableFuture<CommandWatchTopicListSuccess> initialWatchResponse = new CompletableFuture<>();
        doAnswer(invocation -> {
            watcherCreating.countDown();
            assertThat(allowWatcherCreation.await(30, TimeUnit.SECONDS))
                    .as("the test must release watcher creation").isTrue();
            return initialWatchResponse;
        }).when(cnx).newWatchTopicList(anyLong(), anyLong(), any(), any(), any());
        doReturn(CompletableFuture.completedFuture(new CommandSuccess()))
                .when(cnx).newWatchTopicListClose(any(), anyLong());

        ConsumerConfigurationData<byte[]> conf = createConsumerConfigurationData();
        conf.setAutoUpdatePartitions(false);
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        AtomicReference<PatternMultiTopicsConsumerImpl<byte[]>> consumerRef = new AtomicReference<>();
        ExecutorService creator = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pattern-close-race"));
        CompletableFuture<PatternMultiTopicsConsumerImpl<byte[]>> created = CompletableFuture.supplyAsync(() -> {
            // Capture the consumer while its constructor is still blocked inside the TopicListWatcher
            // constructor: the callback has already read `closed == false` and the `topicListWatcher`
            // field is not assigned yet.
            return new PatternMultiTopicsConsumerImpl<byte[]>(
                    pattern, clientMock, conf, executorProvider,
                    new CompletableFuture<>(), Schema.BYTES, CommandGetTopicsOfNamespace.Mode.PERSISTENT, null) {
                @Override
                int getNextRecheckPatternEpoch() {
                    consumerRef.set(this);
                    return super.getNextRecheckPatternEpoch();
                }
            };
        }, creator);

        try {
            assertThat(watcherCreating.await(10, TimeUnit.SECONDS)).isTrue();
            PatternMultiTopicsConsumerImpl<byte[]> consumer = consumerRef.get();
            assertThat(consumer).isNotNull();
            assertThat(consumer.getTopicListWatcher())
                    .as("closeAsync must run before the watcher field is assigned").isNull();
            // closeAsync() sets `closed` and reads `topicListWatcher` while the callback is still inside
            // the watcher constructor, so it sees null and closes nothing.
            consumer.closeAsync().get(10, TimeUnit.SECONDS);

            // The callback now finishes constructing the watcher and assigns the field after
            // closeAsync() already completed. The watcher must not be left started: it has to be closed.
            allowWatcherCreation.countDown();
            Awaitility.await().atMost(Duration.ofSeconds(10))
                    .until(() -> consumer.getTopicListWatcher() != null);
            TopicListWatcher watcher = consumer.getTopicListWatcher();
            assertThat(watcher).isNotNull();
            Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(watcher.getState())
                            .as("TopicListWatcher created after closeAsync() returned must be closed, "
                                    + "not left started and registered")
                            .isIn(HandlerState.State.Closing, HandlerState.State.Closed));
            verify(cnx, atLeastOnce()).removeTopicListWatcher(watcher.getWatcherId());
        } finally {
            allowWatcherCreation.countDown();
            initialWatchResponse.complete(new CommandWatchTopicListSuccess());
            creator.shutdownNow();
        }
    }

    @Test
    public void testFailedChildCleanupCompletesWhenExecutorRejectsTask() throws Exception {
        String topic = "persistent://tenant/namespace/rejected-cleanup";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(pattern);
        ConsumerImpl<byte[]> failed = childForFailedAttemptTest(topic, true, HandlerState.State.Connecting);
        consumer.consumers.put(topic, failed);
        consumer.allTopicPartitionsNumber.set(1);
        internalExecutor.shutdown();
        try {
            CompletableFuture<Void> result = new CompletableFuture<>();
            RuntimeException subscribeError = new RuntimeException("Initial subscribe failed");
            consumer.handleSubscribeOneTopicError(topic, subscribeError, result);
            assertThat(result).isCompletedExceptionally();
            verify(failed, never()).closeAsync(false);
        } finally {
            // The base close path also needs the deliberately terminated internal executor.
            assertThatThrownBy(() -> consumer.closeAsync().get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(RejectedExecutionException.class);
            consumer.getUnAckedMessageTracker().close();
        }
    }

    @Test
    public void testQueuedFailedChildCleanupRunsWhenExecutorShutsDown() throws Exception {
        String topic = "persistent://tenant/namespace/queued-cleanup";
        TopicsPattern pattern = TopicsPatternFactory.create("persistent://tenant/namespace/.*",
                TopicsPattern.RegexImplementation.JDK);
        PatternMultiTopicsConsumerImpl<byte[]> consumer = createPatternMultiTopicsConsumer(pattern);
        ConsumerImpl<byte[]> failed = childForFailedAttemptTest(topic, true, HandlerState.State.Connecting);
        consumer.consumers.put(topic, failed);
        consumer.allTopicPartitionsNumber.set(1);
        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        internalExecutor.execute(() -> {
            blocked.countDown();
            try {
                release.await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            assertThat(blocked.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> result = new CompletableFuture<>();
            consumer.handleSubscribeOneTopicError(topic, new RuntimeException("Initial subscribe failed"), result);
            assertThat(result).isNotDone();
            internalExecutorProvider.shutdownNow();
            assertThat(result).failsWithin(Duration.ofSeconds(5));
            assertThat(consumer.getConsumers()).isEmpty();
            assertThat(consumer.allTopicPartitionsNumber.get()).isZero();
            verify(failed).closeAsync(false);
        } finally {
            release.countDown();
            // The base close path also needs the deliberately terminated internal executor.
            assertThatThrownBy(() -> consumer.closeAsync().get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(RejectedExecutionException.class);
            consumer.getUnAckedMessageTracker().close();
        }
    }

    private static void runScheduledRecheck(PatternMultiTopicsConsumerImpl<?> consumer) throws Exception {
        Timeout timeout = consumer.getRecheckPatternTimeout();
        timeout.task().run(timeout);
        // The recheck may be queued behind a subscription even after its partition is visible.
        Awaitility.await().pollDelay(Duration.ZERO).untilAsserted(() ->
                assertThat(consumer.getRecheckPatternTimeout()).isNotNull().isNotSameAs(timeout));
    }

    private PatternMultiTopicsConsumerImpl<byte[]> createPatternMultiTopicsConsumer(TopicsPattern topicsPattern) {
        ConsumerConfigurationData<byte[]> consumerConfData = createConsumerConfigurationData();
        return createPatternMultiTopicsConsumer(consumerConfData, topicsPattern);
    }

    private static @NonNull ConsumerConfigurationData<byte[]> createConsumerConfigurationData() {
        ConsumerConfigurationData<byte[]> consumerConfData = new ConsumerConfigurationData<>();
        consumerConfData.setSubscriptionName("subscriptionName");
        consumerConfData.setAutoUpdatePartitionsIntervalSeconds(0);
        return consumerConfData;
    }

    private PatternMultiTopicsConsumerImpl<byte[]> createPatternMultiTopicsConsumer(
            ConsumerConfigurationData<byte[]> consumerConfData, TopicsPattern topicsPattern) {
        int completionDelayMillis = 100;
        Schema<byte[]> schema = Schema.BYTES;
        when(clientMock.getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean()))
                .thenAnswer(invocation -> createDelayedCompletedFuture(
                new PartitionedTopicMetadata(), completionDelayMillis));
        PatternMultiTopicsConsumerImpl<byte[]> consumer = new PatternMultiTopicsConsumerImpl<byte[]>(
                topicsPattern, clientMock, consumerConfData, executorProvider,
                new CompletableFuture<>(), schema, CommandGetTopicsOfNamespace.Mode.PERSISTENT, null);
        return consumer;
    }
}
