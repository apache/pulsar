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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import io.netty.channel.EventLoopGroup;
import io.netty.util.HashedWheelTimer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Clock;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.MockBucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.MockManagedCursor;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.policies.data.PolicyHierarchyValue;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PersistentDispatcherMultipleConsumersReplayYieldTest extends SharedPulsarBaseTest {

    private static final long BOUND_MILLIS = 100;
    private static final long MS = TimeUnit.MILLISECONDS.toNanos(1);

    private PersistentTopic topic;
    private ManagedCursorImpl cursor;
    private Subscription subscription;
    private ServiceConfiguration serviceConfig;
    private Consumer consumer;
    private int originalPerConsumerLookAhead;

    @BeforeMethod
    public void setupDispatcher() {
        topic = mock(PersistentTopic.class);
        doReturn(getPulsar().getBrokerService()).when(topic).getBrokerService();
        doReturn("persistent://public/default/replay-yield").when(topic).getName();
        doReturn(false).when(topic).isDelayedDeliveryEnabled();
        doReturn(1000L).when(topic).getDelayedDeliveryTickTimeMillis();
        doReturn(false).when(topic).isDispatcherPauseOnAckStatePersistentEnabled();
        doReturn(PositionFactory.create(1, 10)).when(topic).getMaxReadPosition();
        HierarchyTopicPolicies policies = mock(HierarchyTopicPolicies.class);
        doReturn(new PolicyHierarchyValue<Integer>()).when(policies).getMaxConsumersPerSubscription();
        doReturn(policies).when(topic).getHierarchyTopicPolicies();

        cursor = mock(ManagedCursorImpl.class);
        doReturn("sub").when(cursor).getName();
        doReturn(true).when(cursor).hasMoreEntries();
        doReturn(PositionFactory.create(1, 0)).when(cursor).getReadPosition();
        doReturn(100).when(cursor).applyMaxSizeCap(anyInt(), anyLong());
        doReturn(Collections.emptySet()).when(cursor).asyncReplayEntries(anySet(), any(), any());
        doReturn(Collections.emptySet()).when(cursor).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        subscription = mock(PersistentSubscription.class);
        doReturn("sub").when(subscription).getName();
        doReturn(topic).when(subscription).getTopic();

        serviceConfig = getPulsar().getConfig();
        originalPerConsumerLookAhead = serviceConfig.getKeySharedLookAheadMsgInReplayThresholdPerConsumer();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreConfig() {
        serviceConfig.setKeySharedLookAheadMsgInReplayThresholdPerConsumer(originalPerConsumerLookAhead);
    }

    @DataProvider
    public Object[][] staleReadOutcomes() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "staleReadOutcomes")
    public void testStaleNormalReadDoesNotChangeNewBatchSizeOrPendingSlot(boolean failed) {
        doReturn(new Object()).when(cursor).getReadGeneration();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(
                new PersistentDispatcherMultipleConsumers(topic, cursor, subscription));
        dispatcher.readBatchSize = 7;
        runPassAt(dispatcher, 0);
        ArgumentCaptor<Object> ctx = ArgumentCaptor.forClass(Object.class);
        verify(cursor).asyncReadEntriesIfCurrent(any(), anyInt(), anyLong(), any(), ctx.capture(), any(), any());
        assertThat(dispatcher.havePendingRead).isTrue();

        doReturn(new Object()).when(cursor).getReadGeneration();
        if (failed) {
            dispatcher.readEntriesFailed(new ManagedLedgerException("stale"), ctx.getValue());
        } else {
            Entry entry = mock(Entry.class);
            dispatcher.readEntriesComplete(List.of(entry), ctx.getValue());
            verify(entry).release();
        }
        assertThat(dispatcher.readBatchSize).isEqualTo(7);
        assertThat(dispatcher.havePendingRead).isFalse();
        dispatcher.internalReadMoreEntries();
        assertThat(dispatcher.havePendingRead).isTrue();
        dispatcher.readEntriesFailed(new ManagedLedgerException("late failure"), ctx.getValue());
        assertThat(dispatcher.havePendingRead).isTrue();
        assertThat(dispatcher.readBatchSize).isEqualTo(7);
    }

    @Test
    public void testResetDuringInlineReplayPreservesPositionsAcknowledgedBeforeReset() {
        AtomicReference<Object> generation = new AtomicReference<>(new Object());
        doAnswer(invocation -> generation.get()).when(cursor).getReadGeneration();
        Position position = PositionFactory.create(1, 1);
        doAnswer(invocation -> {
            // All positions were ACKed when the cursor filtered them. A reset revoked those ACKs
            // before the empty completion and the deleted positions reached the dispatcher.
            generation.set(new Object());
            ReadEntriesCallback callback = invocation.getArgument(2);
            callback.readEntriesComplete(List.of(), invocation.getArgument(3));
            return Set.of(position);
        }).doReturn(Collections.emptySet()).when(cursor).asyncReplayEntriesIfCurrent(
                any(), anySet(), any(), any(), anyBoolean());
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(
                new PersistentDispatcherMultipleConsumers(topic, cursor, subscription), 0);
        dispatcher.addMessageToReplay(1, 1);
        dispatcher.internalReadMoreEntries();
        assertThat(dispatcher.havePendingReplayRead).isFalse();
        assertThat(dispatcher.redeliveryMessages.contains(1, 1)).isTrue();

        dispatcher.internalReadMoreEntries();
        assertThat(dispatcher.havePendingReplayRead).isTrue();
        verify(cursor).asyncReplayEntriesIfCurrent(eq(generation.get()), eq(Set.of(position)), any(), any(),
                anyBoolean());
    }

    @Test(dataProvider = "staleReadOutcomes")
    public void testKeySharedReplayGenerationCheckedAtCompletionAndQueuedDispatch(boolean queued) throws Exception {
        boolean originalDispatchMode = serviceConfig.isDispatcherDispatchMessagesInSubscriptionThread();
        serviceConfig.setDispatcherDispatchMessagesInSubscriptionThread(true);
        try {
            doReturn(new Object()).when(cursor).getReadGeneration();
            doReturn(Collections.emptySet()).when(cursor).asyncReplayEntriesIfCurrent(
                    any(), anySet(), any(), any(), anyBoolean());
            KeySharedMeta meta = new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT);
            PersistentStickyKeyDispatcherMultipleConsumers dispatcher =
                    (PersistentStickyKeyDispatcherMultipleConsumers) newDispatcher(
                            new PersistentStickyKeyDispatcherMultipleConsumers(topic, cursor, subscription,
                                    serviceConfig, meta));
            dispatcher.addMessageToReplay(1, 1);
            runPassAt(dispatcher, 0);
            ArgumentCaptor<Object> ctx = ArgumentCaptor.forClass(Object.class);
            verify(cursor).asyncReplayEntriesIfCurrent(any(), anySet(), any(), ctx.capture(), anyBoolean());
            assertThat(dispatcher.getReplayReadsInFlight()).isOne();

            Entry entry = mock(Entry.class);
            doReturn(10).when(entry).getLength();
            // Keep the dispatch worker outside the monitor while invalidating the queued replay.
            synchronized (dispatcher) {
                if (!queued) {
                    doReturn(new Object()).when(cursor).getReadGeneration();
                }
                dispatcher.readEntriesComplete(List.of(entry), ctx.getValue());
                assertThat(dispatcher.getReplayDispatchesQueued()).isEqualTo(queued ? 1 : 0);
                if (queued) {
                    doReturn(new Object()).when(cursor).getReadGeneration();
                }
            }
            dispatcher.dispatchMessagesThread.submit(() -> null).get(5, TimeUnit.SECONDS);
            verify(entry).release();
            assertThat(dispatcher.havePendingReplayRead).isFalse();
            assertThat(dispatcher.isSendInProgress()).isFalse();
            assertThat(dispatcher.getReplayReadsInFlight()).isZero();
            assertThat(dispatcher.getReplayDispatchesQueued()).isZero();
            assertThat(dispatcher.redeliveryMessages.size()).isOne();
        } finally {
            serviceConfig.setDispatcherDispatchMessagesInSubscriptionThread(originalDispatchMode);
        }
    }

    /** Exercise both slots concurrently, varying the order of their completions and the reset. */
    @Test(dataProvider = "staleReadOutcomes")
    public void testRandomizedOverlappingReadGenerations(boolean keyShared) throws Exception {
        long seed = Long.getLong("pulsar.cursor.test.seed", 0x5ACFA110L);
        int sequences = Integer.getInteger("pulsar.cursor.test.brokerSequences", 100);
        assertThat(sequences).isPositive();
        SplittableRandom random = new SplittableRandom(seed);
        AtomicReference<Object> generation = new AtomicReference<>(new Object());
        AtomicReference<Object> normal = new AtomicReference<>();
        AtomicReference<Object> normalGeneration = new AtomicReference<>();
        AtomicReference<Object> replay = new AtomicReference<>();
        doAnswer(invocation -> generation.get()).when(cursor).getReadGeneration();
        doAnswer(invocation -> {
            normal.set(invocation.getArgument(4));
            normalGeneration.set(invocation.getArgument(0));
            return null;
        }).when(cursor).asyncReadEntriesIfCurrent(any(), anyInt(), anyLong(), any(), any(), any(), any());
        doAnswer(invocation -> {
            replay.set(invocation.getArgument(3));
            return Collections.emptySet();
        }).when(cursor).asyncReplayEntriesIfCurrent(any(), anySet(), any(), any(), anyBoolean());

        boolean originalMode = serviceConfig.isDispatcherDispatchMessagesInSubscriptionThread();
        serviceConfig.setDispatcherDispatchMessagesInSubscriptionThread(true);
        try {
            PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(keyShared
                    ? new PersistentStickyKeyDispatcherMultipleConsumers(topic, cursor, subscription, serviceConfig,
                            new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT))
                    : new PersistentDispatcherMultipleConsumers(topic, cursor, subscription), 0);
            // Run the actual coalesced continuation after the dispatch thread has released its monitor.
            var resumptions = new ConcurrentLinkedQueue<Runnable>();
            EventLoopGroup executor = mock(EventLoopGroup.class);
            doAnswer(invocation -> {
                resumptions.add(invocation.getArgument(0));
                return null;
            }).when(executor).execute(any(Runnable.class));
            BrokerService brokerService = spy(getPulsar().getBrokerService());
            doReturn(executor).when(brokerService).executor();
            doReturn(brokerService).when(topic).getBrokerService();
            doCallRealMethod().when(dispatcher).readMoreEntriesAsync();
            dispatcher.readMoreEntries();
            for (int round = 0; round < sequences; round++) {
                boolean replayFirst = random.nextBoolean();
                boolean queued = random.nextBoolean();
                boolean failSecond = random.nextBoolean();
                try {
                    dispatcher.addMessageToReplay(1, 1);
                    dispatcher.internalReadMoreEntries();
                    assertThat(dispatcher.havePendingRead && dispatcher.havePendingReplayRead).isTrue();
                    Object first = (replayFirst ? replay : normal).getAndSet(null);
                    Object second = (replayFirst ? normal : replay).getAndSet(null);
                    assertThat(first).isNotNull();
                    assertThat(second).isNotNull();
                    Entry firstEntry = mock(Entry.class);
                    Entry secondEntry = mock(Entry.class);
                    synchronized (dispatcher) {
                        if (!queued) {
                            generation.set(new Object());
                        }
                        dispatcher.readEntriesComplete(List.of(firstEntry), first);
                        assertThat(dispatcher.havePendingRead).isEqualTo(replayFirst);
                        assertThat(dispatcher.havePendingReplayRead).isEqualTo(!replayFirst);
                        if (queued) {
                            // The first dispatch cannot acquire the monitor until both reads have ended.
                            generation.set(new Object());
                        }
                        int batchSize = dispatcher.readBatchSize;
                        if (failSecond) {
                            dispatcher.readEntriesFailed(new ManagedLedgerException("late"), second);
                        } else {
                            dispatcher.readEntriesComplete(List.of(secondEntry), second);
                        }
                        assertThat(dispatcher.readBatchSize).isEqualTo(batchSize);
                    }
                    dispatcher.dispatchMessagesThread.submit(() -> null).get(5, TimeUnit.SECONDS);
                    verify(firstEntry).release();
                    if (!failSecond) {
                        verify(secondEntry).release();
                    }
                    assertThat(dispatcher.havePendingRead || dispatcher.havePendingReplayRead).isFalse();
                    assertThat(dispatcher.isSendInProgress()).isFalse();
                    assertThat(resumptions).as("coalesced read request").hasSize(1);
                    assertThat(dispatcher.redeliveryMessages.contains(1, 1)).isTrue();
                    if (dispatcher instanceof PersistentStickyKeyDispatcherMultipleConsumers sticky) {
                        assertThat(sticky.getReplayReadsInFlight()).isZero();
                        assertThat(sticky.getReplayDispatchesQueued()).isZero();
                    }
                    // The replay has now been ACKed. Only the scheduled continuation can arm the next normal read.
                    dispatcher.removeFromReplayQueue(1, 1);
                    resumptions.remove().run();
                    assertThat(dispatcher.havePendingRead).isTrue();
                    assertThat(normalGeneration.get()).isSameAs(generation.get());
                    assertThat(resumptions).isEmpty();
                } catch (AssertionError | Exception failure) {
                    throw new AssertionError("seed=" + seed + " round=" + round + " keyShared=" + keyShared
                            + " replayFirst=" + replayFirst + " queued=" + queued + " failSecond=" + failSecond,
                            failure);
                }
            }
        } finally {
            serviceConfig.setDispatcherDispatchMessagesInSubscriptionThread(originalMode);
        }
    }

    @Test
    public void testYieldsToNormalReadOnceTheBoundElapses() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);

        // The first replay round that postpones the normal read starts the clock.
        runPassAt(dispatcher, 0);
        assertThat(dispatcher.havePendingReplayRead).isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();

        runPassAt(dispatcher, 50 * MS);
        assertThat(dispatcher.havePendingReplayRead).as("replays keep priority before the bound").isTrue();
        verify(cursor, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        runPassAt(dispatcher, 150 * MS);
        assertThat(dispatcher.havePendingRead).as("the bound yields one round to the normal read").isTrue();
        assertThat(dispatcher.havePendingReplayRead).isFalse();
        assertThat(dispatcher.redeliveryMessages.size()).as("the due replays stay queued").isEqualTo(1);
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testYieldsToNormalReadWhileDelayedMessagesKeepBecomingDue() {
        // The motivating delayed-delivery workload: a due message arrives on every dispatch pass,
        // so the replay queue never drains. With strict replay priority the normal read is never
        // scheduled; the bound must give it a round once the configured duration elapses, while
        // the due messages stay queued for replay.
        doReturn(true).when(topic).isDelayedDeliveryEnabled();
        DelayedDeliveryTracker tracker = mock(DelayedDeliveryTracker.class);
        doReturn(false).when(tracker).hasMessageAvailable();
        doReturn(true).when(tracker).addMessage(anyLong(), anyLong(), anyLong());
        DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(CompletableFuture.completedFuture(tracker)).when(trackerFactory).newTrackerAsync(any());
        BrokerService brokerService = spy(getPulsar().getBrokerService());
        doReturn(trackerFactory).when(brokerService).getDelayedDeliveryTrackerFactory();
        doReturn(brokerService).when(topic).getBrokerService();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        assertThat(dispatcher.trackDelayedDelivery(1, 0,
                new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 300))).isTrue();
        Awaitility.await("the delayed delivery tracker is installed").atMost(Duration.ofSeconds(10))
                .untilAsserted(() ->
                        assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());

        // The first due message is drained into the replay queue; the replay round starts the clock.
        doReturn(true).when(tracker).hasMessageAvailable();
        doReturn(new java.util.TreeSet<>(Set.of(PositionFactory.create(1, 0))))
                .when(tracker).getScheduledMessages(anyInt());
        runPassAt(dispatcher, 0);
        assertThat(dispatcher.havePendingReplayRead).isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();

        // The delayed backlog keeps becoming due: each pass drains one more message into the queue.
        doReturn(new java.util.TreeSet<>(Set.of(PositionFactory.create(1, 1))))
                .when(tracker).getScheduledMessages(anyInt());
        runPassAt(dispatcher, 50 * MS);
        assertThat(dispatcher.havePendingReplayRead).as("replays keep priority before the bound").isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();

        doReturn(new java.util.TreeSet<>(Set.of(PositionFactory.create(1, 2))))
                .when(tracker).getScheduledMessages(anyInt());
        runPassAt(dispatcher, 150 * MS);
        assertThat(dispatcher.havePendingRead)
                .as("a delayed backlog that keeps becoming due no longer postpones the normal read past the bound")
                .isTrue();
        assertThat(dispatcher.havePendingReplayRead).isFalse();
        assertThat(dispatcher.redeliveryMessages.size()).as("the due messages stay queued for replay").isEqualTo(3);
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testKeepsReplaysWhileANormalReadIsPending() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        // A slow normal read is in flight: replays run alongside it instead of being dropped.
        dispatcher.havePendingRead = true;
        doReturn(150 * MS).when(dispatcher).currentTimeNanos();
        dispatcher.havePendingReplayRead = false;
        dispatcher.internalReadMoreEntries();

        assertThat(dispatcher.havePendingReplayRead).as("replays are still scheduled").isTrue();
        verify(cursor, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testKeepsReplaysWhileKeySharedLookAheadLimitIsReached() {
        serviceConfig.setKeySharedLookAheadMsgInReplayThresholdPerConsumer(1);
        KeySharedMeta keySharedMeta = new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT);
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(
                new PersistentStickyKeyDispatcherMultipleConsumers(topic, cursor, subscription, serviceConfig,
                        keySharedMeta));
        // The look-ahead queue is at its limit, so the normal read is refused until the replays run.
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingReplayRead).as("the replay that lowers the queue must still run").isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();
        verify(cursor, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testRestartsTheClockWhenTheCursorReachesTheTail() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        // The pending normal read drains the backlog while replays keep running: the old clock
        // must not make the next entry yield straight away.
        doReturn(false).when(cursor).hasMoreEntries();
        runPassAt(dispatcher, 10 * MS);
        doReturn(true).when(cursor).hasMoreEntries();

        runPassAt(dispatcher, 500 * MS);
        assertThat(dispatcher.havePendingRead).as("a fresh entry starts a fresh clock").isFalse();
        assertThat(dispatcher.havePendingReplayRead).isTrue();

        runPassAt(dispatcher, 650 * MS);
        assertThat(dispatcher.havePendingRead).as("the bound elapses from the fresh clock").isTrue();
    }

    @Test
    public void testDoesNotCountPostponementWhileTheMaxReadPositionHoldsTheEntriesBack() {
        doReturn(PositionFactory.create(2, 0)).when(cursor).getReadPosition();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        runPassAt(dispatcher, 500 * MS);

        assertThat(dispatcher.havePendingRead).as("a normal read would deliver nothing").isFalse();
        assertThat(dispatcher.havePendingReplayRead).isTrue();
    }

    @Test
    public void testKeepsStrictPriorityWhileTheBoundIsDisabled() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(
                new PersistentDispatcherMultipleConsumers(topic, cursor, subscription), 0);
        dispatcher.addMessageToReplay(1, 1);

        runPassAt(dispatcher, 0);
        runPassAt(dispatcher, TimeUnit.DAYS.toNanos(1));

        assertThat(dispatcher.havePendingReplayRead).as("replays keep priority indefinitely").isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();
        verify(cursor, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testRestartsTheClockWhenReplaysDrainWithoutANormalRead() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        // The replays drain while the normal read cannot be scheduled (a read is pending): the
        // postponement by replays still ends, so the next storm gets the full bound again.
        dispatcher.redeliveryMessages.clear();
        dispatcher.havePendingRead = true;
        dispatcher.havePendingReplayRead = false;
        doReturn(10 * MS).when(dispatcher).currentTimeNanos();
        dispatcher.internalReadMoreEntries();

        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 500 * MS);
        assertThat(dispatcher.havePendingRead).as("the next storm starts a fresh clock").isFalse();
        assertThat(dispatcher.havePendingReplayRead).isTrue();

        runPassAt(dispatcher, 650 * MS);
        assertThat(dispatcher.havePendingRead).as("the bound elapses from the fresh clock").isTrue();
    }

    @Test
    public void testReplaysGetPriorityAgainAfterAYieldedNormalRead() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);
        runPassAt(dispatcher, 150 * MS);
        assertThat(dispatcher.havePendingRead).isTrue();

        // Scheduling the normal read ended the postponement; the replays that stayed queued get
        // priority again for a full bound once it completes.
        runPassAt(dispatcher, 200 * MS);
        assertThat(dispatcher.havePendingReplayRead).as("replays get priority again").isTrue();
        runPassAt(dispatcher, 260 * MS);
        assertThat(dispatcher.havePendingRead).as("for a full bound, not the remainder of the old clock").isFalse();
        runPassAt(dispatcher, 350 * MS);
        assertThat(dispatcher.havePendingRead).isTrue();
    }

    @Test
    public void testRestartsTheClockWhenReplaysDrainWithoutPermits() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        // The replays drain while the consumers hold no permits, so the round returns before the
        // replay selection: the postponement must still end.
        dispatcher.redeliveryMessages.clear();
        doReturn(0).when(consumer).getAvailablePermits();
        doReturn(10 * MS).when(dispatcher).currentTimeNanos();
        dispatcher.internalReadMoreEntries();
        doReturn(100).when(consumer).getAvailablePermits();

        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 500 * MS);
        assertThat(dispatcher.havePendingRead).as("the next storm starts a fresh clock").isFalse();
        assertThat(dispatcher.havePendingReplayRead).isTrue();

        runPassAt(dispatcher, 650 * MS);
        assertThat(dispatcher.havePendingRead).as("the bound elapses from the fresh clock").isTrue();
    }

    @Test
    public void testRunsYieldedReplaysWhenTheAckStatePauseFlipsAfterTheYield() {
        doReturn(true).when(topic).isDispatcherPauseOnAckStatePersistentEnabled();
        doReturn(false).when(cursor).isCursorDataFullyPersistable();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        // The pause flag flips between the yield decision and the normal-read guards: the second
        // guard check of the round sees the dispatcher paused on ack-state persistence.
        AtomicInteger guardChecks = new AtomicInteger();
        doAnswer(invocation -> {
            if (guardChecks.incrementAndGet() == 2) {
                dispatcher.afterAckMessages(null, null);
            }
            return invocation.callRealMethod();
        }).when(dispatcher).doesntHavePendingRead();

        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingReplayRead).as("the replays the yield gave up run instead").isTrue();
        assertThat(dispatcher.havePendingRead).isFalse();
        verify(cursor, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    public void testFallbackUsesOnlyTheCappedSelection() {
        // When a normal-read guard refuses after the yield decision, the fallback runs the
        // replays the round gave up — and those must be the capped selection, not every position
        // in the replay queue.
        doReturn(true).when(topic).isDispatcherPauseOnAckStatePersistentEnabled();
        doReturn(false).when(cursor).isCursorDataFullyPersistable();
        doReturn(2).when(cursor).applyMaxSizeCap(anyInt(), anyLong());
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        for (int i = 1; i <= 5; i++) {
            dispatcher.addMessageToReplay(1, i);
        }
        runPassAt(dispatcher, 0);

        // The pause flag flips between the yield decision and the normal-read guards: the second
        // guard check of the round sees the dispatcher paused on ack-state persistence.
        AtomicInteger guardChecks = new AtomicInteger();
        doAnswer(invocation -> {
            if (guardChecks.incrementAndGet() == 2) {
                dispatcher.afterAckMessages(null, null);
            }
            return invocation.callRealMethod();
        }).when(dispatcher).doesntHavePendingRead();

        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingReplayRead).as("the fallback runs the yielded replays").isTrue();
        verify(cursor, times(2)).asyncReplayEntries(argThat(positions -> positions.size() == 2), any(), any());
    }

    @Test
    public void testFallbackUsesTheFilteredCappedSelection() {
        // The fallback must also keep the replay filter of the selection: the full ownership
        // snapshot bypasses the filter, and a Key_Shared-style filter that drops positions for
        // the order guarantee must not see them come back through the fallback.
        doReturn(true).when(topic).isDispatcherPauseOnAckStatePersistentEnabled();
        doReturn(false).when(cursor).isCursorDataFullyPersistable();
        doReturn(2).when(cursor).applyMaxSizeCap(anyInt(), anyLong());
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        // The filter keeps only even entry ids; positions 1:2 and 1:4 are the filtered selection.
        doReturn((Predicate<Position>) position -> position.getEntryId() % 2 == 0)
                .when(dispatcher).createFilterForReplay();
        for (int i = 1; i <= 5; i++) {
            dispatcher.addMessageToReplay(1, i);
        }
        runPassAt(dispatcher, 0);
        verify(cursor).asyncReplayEntries(
                argThat(positions -> positions.size() == 2 && positions.contains(PositionFactory.create(1, 2))
                        && positions.contains(PositionFactory.create(1, 4))), any(), any());

        AtomicInteger guardChecks = new AtomicInteger();
        doAnswer(invocation -> {
            if (guardChecks.incrementAndGet() == 2) {
                dispatcher.afterAckMessages(null, null);
            }
            return invocation.callRealMethod();
        }).when(dispatcher).doesntHavePendingRead();

        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingReplayRead).as("the fallback runs the yielded replays").isTrue();
        verify(cursor, times(2)).asyncReplayEntries(
                argThat(positions -> positions.size() == 2 && positions.contains(PositionFactory.create(1, 2))
                        && positions.contains(PositionFactory.create(1, 4))), any(), any());
    }

    @Test
    public void testYieldedReadKeepsSkippingPositionsRemovedAfterTheReadStarted() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        dispatcher.addMessageToReplay(1, 2);
        runPassAt(dispatcher, 0);

        ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
        runPassAt(dispatcher, 150 * MS);
        assertThat(dispatcher.havePendingRead).as("the bound yields to the normal read").isTrue();
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                skipCondition.capture());
        Predicate<Position> skip = skipCondition.getValue();
        assertThat(skip.test(PositionFactory.create(1, 1))).as("queued replay stays protected").isTrue();
        assertThat(skip.test(PositionFactory.create(1, 2))).as("queued replay stays protected").isTrue();
        assertThat(skip.test(PositionFactory.create(1, 3))).as("an unowned position is not skipped").isFalse();

        // A replay dispatch drains position 1:1 while the normal read is still in flight. The live
        // queue no longer owns it, but the read must keep skipping it: the replay already delivered
        // it, so dispatching it from the normal read would duplicate it.
        dispatcher.removeFromReplayQueue(1, 1);
        assertThat(dispatcher.redeliveryMessages.contains(1, 1)).isFalse();
        assertThat(skip.test(PositionFactory.create(1, 1)))
                .as("a position drained after the read started stays protected").isTrue();
        assertThat(skip.test(PositionFactory.create(1, 2))).as("the other queued replay is still protected").isTrue();
    }

    @Test
    public void testYieldedReadAlsoProtectsPositionsQueuedAfterTheYield() {
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);

        ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
        runPassAt(dispatcher, 150 * MS);
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                skipCondition.capture());
        Predicate<Position> skip = skipCondition.getValue();
        assertThat(skip.test(PositionFactory.create(1, 2))).as("not queued yet").isFalse();

        dispatcher.addMessageToReplay(1, 2);
        assertThat(skip.test(PositionFactory.create(1, 2)))
                .as("a position queued while the read is in flight is still protected").isTrue();
    }

    @Test(timeOut = 10000)
    public void testConcurrentReplayRemovalKeepsTheYieldedReadProtected() throws Exception {
        int positions = 64;
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        for (int i = 1; i <= positions; i++) {
            dispatcher.addMessageToReplay(1, i);
        }
        runPassAt(dispatcher, 0);

        ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
        runPassAt(dispatcher, 150 * MS);
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                skipCondition.capture());
        Predicate<Position> skip = skipCondition.getValue();

        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                start.await();
                for (int i = 1; i <= positions; i++) {
                    dispatcher.removeFromReplayQueue(1, i);
                }
            } catch (Throwable failure) {
                writerFailure.set(failure);
            }
        }, "replay-remover");
        writer.start();
        start.countDown();
        while (writer.isAlive()) {
            for (int i = 1; i <= positions; i++) {
                if (!dispatcher.redeliveryMessages.contains(1, i)) {
                    // The remover records the position before taking it out of the queue, so as soon
                    // as the queue stops owning it the normal read must still skip it.
                    assertThat(skip.test(PositionFactory.create(1, i)))
                            .as("position %d removed concurrently stays protected", i).isTrue();
                }
            }
        }
        writer.join();
        if (writerFailure.get() != null) {
            throw new AssertionError("replay remover failed", writerFailure.get());
        }
        for (int i = 1; i <= positions; i++) {
            assertThat(dispatcher.redeliveryMessages.contains(1, i)).isFalse();
            assertThat(skip.test(PositionFactory.create(1, i)))
                    .as("position %d drained after the read started stays protected", i).isTrue();
        }
    }

    @Test
    public void testYieldedNormalReadSkipsPositionsOwnedByReplay() {
        // A delayed entry drained from the tracker into the replay queue is no longer in the
        // tracker, so the normal read's skip predicate alone would deliver it while it stays
        // queued for the replay that follows — a duplicate, since Shared dispatch does not remove
        // normal-read positions from the replay queue. The yielded read must skip every position
        // the round gave up.
        doReturn(true).when(topic).isDelayedDeliveryEnabled();
        doReturn(PositionFactory.create(1, 0)).when(cursor).getReadPosition();
        doReturn(100).when(cursor).applyMaxSizeCap(anyInt(), anyLong());
        DelayedDeliveryTracker tracker = mock(DelayedDeliveryTracker.class);
        doReturn(false).when(tracker).hasMessageAvailable();
        doReturn(true).when(tracker).addMessage(anyLong(), anyLong(), anyLong());
        DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(CompletableFuture.completedFuture(tracker)).when(trackerFactory).newTrackerAsync(any());
        BrokerService brokerService = spy(getPulsar().getBrokerService());
        doReturn(trackerFactory).when(brokerService).getDelayedDeliveryTrackerFactory();
        doReturn(brokerService).when(topic).getBrokerService();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        // The delayed entry sits in the tracker; a plain replay starts the clock at 0.
        assertThat(dispatcher.trackDelayedDelivery(1, 0,
                new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 300))).isTrue();
        Awaitility.await("the delayed delivery tracker is installed").atMost(Duration.ofSeconds(10))
                .untilAsserted(() ->
                        assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());
        dispatcher.addMessageToReplay(2, 1);
        runPassAt(dispatcher, 0);
        assertThat(dispatcher.havePendingReplayRead).isTrue();

        // The entry becomes due: the next pass drains it through getScheduledMessages, selects it
        // with the plain replay, and — the bound having elapsed — yields.
        doReturn(true).when(tracker).hasMessageAvailable();
        doReturn(new java.util.TreeSet<>(Set.of(PositionFactory.create(1, 0))))
                .when(tracker).getScheduledMessages(anyInt());
        ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingRead).as("the bound yields to the normal read").isTrue();
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                skipCondition.capture());
        assertThat(skipCondition.getValue().test(PositionFactory.create(1, 0)))
                .as("the drained delayed entry stays owned by replay").isTrue();
        assertThat(skipCondition.getValue().test(PositionFactory.create(2, 1)))
                .as("the selected replay stays owned by replay").isTrue();
        assertThat(dispatcher.redeliveryMessages.size()).as("both positions stay queued for replay").isEqualTo(2);
    }

    @Test
    public void testYieldedNormalReadSkipsADrainedBucketDelayedEntry() throws Exception {
        // A real bucket tracker: a future-dated delayed entry sits in the bucket index while a
        // plain replay starts the clock. When the entry becomes due on a later pass, the drain
        // removes its index bit and queues it for replay, and the bound having elapsed, the round
        // yields. The normal read must still skip the drained entry: the bucket no longer holds
        // it, and Shared dispatch does not remove normal-read positions from the replay queue.
        doReturn(true).when(topic).isDelayedDeliveryEnabled();
        doReturn(100L).when(topic).getDelayedDeliveryTickTimeMillis();
        doReturn(PositionFactory.create(1, 5)).when(topic).getMaxReadPosition();
        AtomicLong trackerClockMillis = new AtomicLong(System.currentTimeMillis());
        Clock trackerClock = mock(Clock.class);
        doAnswer(invocation -> trackerClockMillis.get()).when(trackerClock).millis();
        MockBucketSnapshotStorage bucketSnapshotStorage = new MockBucketSnapshotStorage();
        bucketSnapshotStorage.start();
        HashedWheelTimer timer = new HashedWheelTimer(
                new DefaultThreadFactory("bucket-yield-delayed-delivery"));
        AbstractPersistentDispatcherMultipleConsumers trackerDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        doReturn(new MockManagedCursor("bucket-yield-cursor")).when(trackerDispatcher).getCursor();
        doReturn("persistent://public/default/bucket-yield").when(trackerDispatcher).getName();
        BucketDelayedDeliveryTracker bucketTracker = new BucketDelayedDeliveryTracker(trackerDispatcher,
                timer, 100, trackerClock, false, bucketSnapshotStorage, 5,
                TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
        try {
            DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
            doReturn(CompletableFuture.completedFuture(bucketTracker)).when(trackerFactory).newTrackerAsync(any());
            BrokerService brokerService = spy(getPulsar().getBrokerService());
            doReturn(trackerFactory).when(brokerService).getDelayedDeliveryTrackerFactory();
            doReturn(brokerService).when(topic).getBrokerService();

            PersistentDispatcherMultipleConsumers dispatcher =
                    newDispatcher(new PersistentDispatcherMultipleConsumers(topic, cursor, subscription));
            // The future-dated delayed entry is accepted into the bucket index.
            assertThat(dispatcher.trackDelayedDelivery(1, 0,
                    new MessageMetadata().setDeliverAtTime(trackerClockMillis.get() + 300))).isTrue();
            Awaitility.await("the delayed entry is tracked").atMost(Duration.ofSeconds(10))
                    .untilAsserted(() -> assertThat(bucketTracker.getNumberOfDelayedMessages()).isEqualTo(1));
            assertThat(bucketTracker.containsMessage(1, 0)).isTrue();
            dispatcher.addMessageToReplay(2, 1);
            runPassAt(dispatcher, 0);
            assertThat(dispatcher.havePendingReplayRead).isTrue();

            // The entry becomes due: the drain through getScheduledMessages removes its index bit
            // and queues it for replay, and the bound having elapsed, the round yields.
            trackerClockMillis.set(trackerClockMillis.get() + 500);
            ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
            runPassAt(dispatcher, 150 * MS);

            assertThat(bucketTracker.containsMessage(1, 0))
                    .as("the drain removed the index bit: the bucket no longer owns the entry").isFalse();
            assertThat(dispatcher.havePendingRead).as("the bound yields to the normal read").isTrue();
            verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                    skipCondition.capture());
            assertThat(skipCondition.getValue().test(PositionFactory.create(1, 0)))
                    .as("the drained entry stays owned by replay").isTrue();
            assertThat(skipCondition.getValue().test(PositionFactory.create(2, 1)))
                    .as("the selected replay stays owned by replay").isTrue();
            assertThat(dispatcher.redeliveryMessages.size()).isEqualTo(2);
        } finally {
            bucketTracker.close();
            timer.stop();
            bucketSnapshotStorage.close();
        }
    }

    @Test
    public void testYieldedNormalReadSkipsDrainedEntriesOutsideTheCappedSelection() {
        // An already-queued replay can displace a drained entry out of the capped selection: the
        // displaced entry has left the delayed tracker but is still in the replay queue, so the
        // yielded read's live queue check must keep it from being dispatched again.
        doReturn(true).when(topic).isDelayedDeliveryEnabled();
        doReturn(PositionFactory.create(1, 5)).when(topic).getMaxReadPosition();
        doReturn(2).when(cursor).applyMaxSizeCap(anyInt(), anyLong());
        DelayedDeliveryTracker tracker = mock(DelayedDeliveryTracker.class);
        doReturn(false).when(tracker).hasMessageAvailable();
        doReturn(true).when(tracker).addMessage(anyLong(), anyLong(), anyLong());
        DelayedDeliveryTrackerFactory trackerFactory = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(CompletableFuture.completedFuture(tracker)).when(trackerFactory).newTrackerAsync(any());
        BrokerService brokerService = spy(getPulsar().getBrokerService());
        doReturn(trackerFactory).when(brokerService).getDelayedDeliveryTrackerFactory();
        doReturn(brokerService).when(topic).getBrokerService();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcher(new PersistentDispatcherMultipleConsumers(
                topic, cursor, subscription));
        assertThat(dispatcher.trackDelayedDelivery(1, 0,
                new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 300))).isTrue();
        assertThat(dispatcher.trackDelayedDelivery(1, 2,
                new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 300))).isTrue();
        Awaitility.await("the delayed delivery tracker is installed").atMost(Duration.ofSeconds(10))
                .untilAsserted(() ->
                        assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());
        // Already queued, and sorting between the two delayed entries.
        dispatcher.addMessageToReplay(1, 1);
        runPassAt(dispatcher, 0);
        assertThat(dispatcher.havePendingReplayRead).isTrue();

        // Both delayed entries become due: the drain moves them out of the tracker, the capped
        // selection keeps only {1:0, 1:1}, and the bound having elapsed, the round yields.
        doReturn(true).when(tracker).hasMessageAvailable();
        doReturn(new java.util.TreeSet<>(Set.of(
                PositionFactory.create(1, 0), PositionFactory.create(1, 2))))
                .when(tracker).getScheduledMessages(anyInt());
        ArgumentCaptor<Predicate<Position>> skipCondition = ArgumentCaptor.forClass(Predicate.class);
        runPassAt(dispatcher, 150 * MS);

        assertThat(dispatcher.havePendingRead).as("the bound yields to the normal read").isTrue();
        verify(cursor).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                skipCondition.capture());
        assertThat(skipCondition.getValue().test(PositionFactory.create(1, 0)))
                .as("the selected replay stays protected").isTrue();
        assertThat(skipCondition.getValue().test(PositionFactory.create(1, 1)))
                .as("the already-queued replay stays protected").isTrue();
        assertThat(skipCondition.getValue().test(PositionFactory.create(1, 2)))
                .as("the drained entry displaced out of the capped selection stays protected").isTrue();
        assertThat(dispatcher.redeliveryMessages.size()).isEqualTo(3);
    }

    private PersistentDispatcherMultipleConsumers newDispatcher(PersistentDispatcherMultipleConsumers dispatcher) {
        return newDispatcher(dispatcher, BOUND_MILLIS);
    }

    private PersistentDispatcherMultipleConsumers newDispatcher(PersistentDispatcherMultipleConsumers dispatcher,
                                                               long boundMillis) {
        PersistentDispatcherMultipleConsumers spied = spy(dispatcher);
        doNothing().when(spied).readMoreEntriesAsync();
        spied.setMaxReplayPriorityDurationInMillisForTesting((int) boundMillis);
        consumer = connectableConsumer();
        spied.addConsumer(consumer);
        return spied;
    }

    private void runPassAt(PersistentDispatcherMultipleConsumers dispatcher, long nanos) {
        dispatcher.havePendingRead = false;
        dispatcher.havePendingReplayRead = false;
        doReturn(nanos).when(dispatcher).currentTimeNanos();
        dispatcher.internalReadMoreEntries();
    }

    private Consumer connectableConsumer() {
        Consumer consumer = mock(Consumer.class);
        TransportCnx cnx = mock(TransportCnx.class);
        doReturn(cnx).when(consumer).cnx();
        doReturn(true).when(cnx).isActive();
        doReturn(false).when(consumer).isBlocked();
        doReturn(true).when(consumer).isWritable();
        doReturn(100).when(consumer).getAvailablePermits();
        return consumer;
    }
}
