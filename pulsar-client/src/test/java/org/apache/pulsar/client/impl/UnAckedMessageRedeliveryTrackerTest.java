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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class UnAckedMessageRedeliveryTrackerTest {

    @Test
    @SuppressWarnings("unchecked")
    public void testConsumerCallbacksRunWithoutTrackerLock() throws Exception {
        ManualTimer timer = new ManualTimer();
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer.timer);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        ConsumerBase<byte[]> consumer = mock(ConsumerBase.class);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        ExecutorService lockProbe = Executors.newSingleThreadExecutor(
                new DefaultThreadFactory("ack-timeout-lock-probe"));
        try (UnAckedMessageRedeliveryTracker tracker =
                     new UnAckedMessageRedeliveryTracker(client, consumer, configuration())) {
            List<Boolean> callbackLockAvailability = new ArrayList<>();
            List<Set<MessageId>> callbackMessageIds = new ArrayList<>();
            doAnswer(invocation -> {
                callbackMessageIds.add(new HashSet<>(invocation.<Set<MessageId>>getArgument(0)));
                callbackLockAvailability.add(canAcquireWriteLock(tracker, lockProbe));
                return null;
            }).when(consumer).onAckTimeoutSend(any());
            doAnswer(invocation -> {
                callbackMessageIds.add(new HashSet<>(invocation.<Set<MessageId>>getArgument(0)));
                callbackLockAvailability.add(canAcquireWriteLock(tracker, lockProbe));
                return null;
            }).when(consumer).redeliverUnacknowledgedMessages(any());

            MessageId messageId = new MessageIdImpl(1, 1, -1);
            assertThat(tracker.add(messageId, 3)).isTrue();
            timer.runTick();
            assertThat(callbackMessageIds).isEmpty();
            timer.runTick();

            assertThat(callbackLockAvailability)
                    .as("Both consumer callbacks must allow another thread to acquire the tracker write lock")
                    .containsExactly(true, true);
            assertThat(callbackMessageIds).containsExactly(Set.of(messageId), Set.of(messageId));
            assertThat(tracker.isEmpty()).isTrue();
            timer.runTick();
            verify(consumer, times(1)).onAckTimeoutSend(any());
            verify(consumer, times(1)).redeliverUnacknowledgedMessages(any());
        } finally {
            lockProbe.shutdownNow();
        }
    }

    private enum ConsumerOperation {
        RECEIVE, REDELIVER
    }

    @DataProvider(name = "consumerOperations")
    public Object[][] consumerOperations() {
        return new Object[][] {
                {SubscriptionType.Exclusive, ConsumerOperation.RECEIVE},
                {SubscriptionType.Failover, ConsumerOperation.RECEIVE},
                {SubscriptionType.Exclusive, ConsumerOperation.REDELIVER},
                {SubscriptionType.Failover, ConsumerOperation.REDELIVER}
        };
    }

    @Test(dataProvider = "consumerOperations")
    public void testConcurrentConsumerOperation(SubscriptionType subscriptionType, ConsumerOperation operation)
            throws Exception {
        ManualTimer timer = new ManualTimer();
        ExecutorProvider executorProvider = new ExecutorProvider(1, "ack-timeout-redelivery-test");
        ExecutorService internalExecutor = Executors.newSingleThreadExecutor(
                new DefaultThreadFactory("ack-timeout-internal"));
        ExecutorService timeoutExecutor = Executors.newSingleThreadExecutor(
                new DefaultThreadFactory("ack-timeout-redelivery"));
        AtomicReference<Thread> timeoutThread = new AtomicReference<>();
        ConsumerImpl<byte[]> consumerToClose = null;
        Future<?> timeoutRedelivery = null;
        try {
            PulsarClientImpl client = ClientTestFixtures.createPulsarClientMock(executorProvider, internalExecutor);
            when(client.timer()).thenReturn(timer.timer);
            when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
            client.getConfiguration().setStatsIntervalSeconds(0);
            ConsumerConfigurationData<byte[]> conf = configuration();
            conf.setSubscriptionType(subscriptionType);
            ConsumerImpl<byte[]> consumer = ConsumerImpl.newConsumerImpl(client,
                    "persistent://tenant/ns/ack-timeout-redelivery", conf, executorProvider,
                    -1, false, new CompletableFuture<Consumer<byte[]>>(), null, null, null, true);
            consumerToClose = consumer;
            consumer.setState(HandlerState.State.Ready);
            UnAckedMessageTracker tracker = consumer.getUnAckedMessageTracker();
            consumer.trackMessage(new MessageIdImpl(1, 1, -1));
            assertThat(tracker.size()).isEqualTo(1);
            timer.runTick();

            synchronized (consumer) {
                long applicationThreadId = Thread.currentThread().threadId();
                timeoutRedelivery = timeoutExecutor.submit(() -> {
                    timeoutThread.set(Thread.currentThread());
                    timer.runTick();
                    return null;
                });
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(timeoutThread.get()).isNotNull();
                    ThreadInfo threadInfo = ManagementFactory.getThreadMXBean()
                            .getThreadInfo(timeoutThread.get().threadId(), 30);
                    assertThat(threadInfo).isNotNull();
                    assertThat(threadInfo.getThreadState()).isEqualTo(Thread.State.BLOCKED);
                    assertThat(threadInfo.getLockOwnerId()).isEqualTo(applicationThreadId);
                    assertThat(threadInfo.getLockInfo().getIdentityHashCode())
                            .isEqualTo(System.identityHashCode(consumer));
                    assertThat(List.of(threadInfo.getStackTrace())).anyMatch(frame ->
                            frame.getClassName().equals(ConsumerImpl.class.getName())
                                    && frame.getMethodName().equals("redeliverUnacknowledgedMessages"));
                });
                // The timeout is actually waiting for the consumer monitor. Probe the other edge of the
                // original lock cycle without blocking forever when testing the unfixed implementation.
                boolean trackerLockAvailable = tracker.writeLock.tryLock();
                if (trackerLockAvailable) {
                    tracker.writeLock.unlock();
                }
                assertThat(trackerLockAvailable)
                        .as("Timeout redelivery must release the tracker lock before waiting for the consumer monitor")
                        .isTrue();
                if (operation == ConsumerOperation.RECEIVE) {
                    MessageImpl<?> message = mock(MessageImpl.class);
                    when(message.getMessageId()).thenReturn(new MessageIdImpl(1, 2, -1));
                    // Both receive() and receiveAsync() process messages through this synchronized method.
                    consumer.messageProcessed(message);
                    assertThat(tracker.size()).as("The received message must be tracked").isEqualTo(1);
                } else {
                    consumer.redeliverUnacknowledgedMessages();
                }
            }
            timeoutRedelivery.get(10, TimeUnit.SECONDS);
            assertThat(tracker.isEmpty()).isTrue();

            consumer.trackMessage(new MessageIdImpl(1, 3, -1));
            assertThat(tracker.size()).isEqualTo(1);
            timer.runTick();
            timer.runTick();
            assertThat(tracker.isEmpty()).isTrue();
        } finally {
            try {
                // The consumer monitor has been released even when the lock probe failed.
                if (timeoutRedelivery != null) {
                    timeoutRedelivery.get(10, TimeUnit.SECONDS);
                }
                if (consumerToClose != null) {
                    consumerToClose.closeAsync().get(10, TimeUnit.SECONDS);
                }
            } finally {
                timeoutExecutor.shutdownNow();
                executorProvider.shutdownNow();
                internalExecutor.shutdownNow();
            }
        }
    }

    @DataProvider(name = "subscriptionTypes")
    public Object[][] subscriptionTypes() {
        return new Object[][] {
                {SubscriptionType.Exclusive, true},
                {SubscriptionType.Failover, true},
                {SubscriptionType.Shared, false},
                {SubscriptionType.Key_Shared, false},
        };
    }

    /**
     * An Exclusive or Failover consumer cannot redeliver single messages, so when the backoff of a timed-out message
     * elapses it redelivers all of its unacked messages and clears the tracker: also the ones still waiting out their
     * backoff and the ones that did not time out yet. onAckTimeoutSend must report all of them, or they are
     * redelivered without ever being reported.
     */
    @Test(dataProvider = "subscriptionTypes")
    @SuppressWarnings("unchecked")
    public void testAckTimeoutReportsAllRedeliveredMessages(SubscriptionType subscriptionType,
                                                            boolean redeliversAll) throws Exception {
        ManualTimer timer = new ManualTimer();
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer.timer);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        ConsumerBase<byte[]> consumer = mock(ConsumerBase.class);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        List<Set<MessageId>> ackTimeoutSends = new ArrayList<>();
        List<Set<MessageId>> redeliveries = new ArrayList<>();
        // Copy the sets, since the tracker reuses them
        doAnswer(invocation -> ackTimeoutSends.add(new HashSet<>(invocation.<Set<MessageId>>getArgument(0))))
                .when(consumer).onAckTimeoutSend(any());
        doAnswer(invocation -> redeliveries.add(new HashSet<>(invocation.<Set<MessageId>>getArgument(0))))
                .when(consumer).redeliverUnacknowledgedMessages(any());
        ConsumerConfigurationData<byte[]> conf = configuration();
        conf.setSubscriptionType(subscriptionType);
        conf.setAckTimeoutMillis(300);
        conf.setTickDurationMillis(100);
        // The first message to time out waits out a long backoff, the second one is redelivered right away
        Queue<Long> backoffs = new ArrayDeque<>(List.of(TimeUnit.MINUTES.toMillis(10), 0L));
        conf.setAckTimeoutRedeliveryBackoff(redeliveryCount -> backoffs.remove());

        try (UnAckedMessageRedeliveryTracker tracker = new UnAckedMessageRedeliveryTracker(client, consumer, conf)) {
            MessageId waiting = new MessageIdImpl(1, 1, -1);
            MessageId due = new MessageIdImpl(1, 2, -1);
            MessageId notTimedOut = new MessageIdImpl(1, 3, -1);
            // ceil(300 / 100) + 1 time partitions: a message times out at the 4th tick after it is tracked
            tracker.add(waiting);
            timer.runTick();
            tracker.add(due);
            timer.runTick();
            tracker.add(notTimedOut);
            timer.runTick();
            // waiting times out and waits out its backoff
            timer.runTick();
            assertThat(ackTimeoutSends).isEmpty();

            // due times out and its backoff has elapsed already
            timer.runTick();
            Set<MessageId> redelivered = redeliversAll ? Set.of(waiting, due, notTimedOut) : Set.of(due);
            assertThat(ackTimeoutSends).containsExactly(redelivered);
            assertThat(redeliveries).containsExactly(redelivered);
            assertThat(tracker.size()).isEqualTo(redeliversAll ? 0 : 2);
            // Only the messages that timed out count as ack-timeout redeliveries
            assertThat(tracker.getLocalRedeliveryCount(waiting)).isEqualTo(redeliversAll ? 1 : 0);
            assertThat(tracker.getLocalRedeliveryCount(due)).isEqualTo(redeliversAll ? 1 : 0);
            assertThat(tracker.getLocalRedeliveryCount(notTimedOut)).isEqualTo(0);
        }
    }

    /**
     * When an Exclusive or Failover consumer redelivers chunked messages before their redelivery is due, the tracker
     * must keep the mappings to their chunks: the application can still acknowledge the messages it received, and
     * the acknowledgments must cover all of their chunks, not only the last ones.
     */
    @Test(dataProvider = "subscriptionTypes")
    @SuppressWarnings("unchecked")
    public void testAckTimeoutKeepsChunkMappingsOfMessagesNotDue(SubscriptionType subscriptionType,
                                                                  boolean redeliversAll) throws Exception {
        ManualTimer timer = new ManualTimer();
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer.timer);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        ConsumerBase<byte[]> consumer = mock(ConsumerBase.class);
        consumer.unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
        List<Set<MessageId>> ackTimeoutSends = new ArrayList<>();
        // Copy the set, since the tracker reuses it
        doAnswer(invocation -> ackTimeoutSends.add(new HashSet<>(invocation.<Set<MessageId>>getArgument(0))))
                .when(consumer).onAckTimeoutSend(any());
        ConsumerConfigurationData<byte[]> conf = configuration();
        conf.setSubscriptionType(subscriptionType);
        conf.setAckTimeoutMillis(300);
        conf.setTickDurationMillis(100);
        // The first message to time out waits out a long backoff, the second one is redelivered right away
        Queue<Long> backoffs = new ArrayDeque<>(List.of(TimeUnit.MINUTES.toMillis(10), 0L));
        conf.setAckTimeoutRedeliveryBackoff(redeliveryCount -> backoffs.remove());

        try (UnAckedMessageRedeliveryTracker tracker = new UnAckedMessageRedeliveryTracker(client, consumer, conf)) {
            MessageIdImpl[] waitingChunks = {new MessageIdImpl(1, 1, -1), new MessageIdImpl(1, 2, -1)};
            ChunkMessageIdImpl waiting = new ChunkMessageIdImpl(waitingChunks[0], waitingChunks[1]);
            MessageId due = new MessageIdImpl(1, 3, -1);
            MessageIdImpl[] notTimedOutChunks = {new MessageIdImpl(1, 4, -1), new MessageIdImpl(1, 5, -1)};
            ChunkMessageIdImpl notTimedOut = new ChunkMessageIdImpl(notTimedOutChunks[0], notTimedOutChunks[1]);
            consumer.unAckedChunkedMessageIdSequenceMap.put(waiting, waitingChunks);
            consumer.unAckedChunkedMessageIdSequenceMap.put(notTimedOut, notTimedOutChunks);
            tracker.add(waiting);
            timer.runTick();
            tracker.add(due);
            timer.runTick();
            tracker.add(notTimedOut);
            timer.runTick();
            // waiting times out and waits out its backoff
            timer.runTick();

            // due times out and its backoff has elapsed already
            timer.runTick();
            assertThat(ackTimeoutSends).hasSize(1);
            if (redeliversAll) {
                assertThat(ackTimeoutSends.get(0)).contains(waitingChunks).contains(notTimedOutChunks);
            }
            // PersistentAcknowledgmentsGroupingTracker acknowledges all the chunks of a message only through these
            // mappings
            assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(waiting)).isSameAs(waitingChunks);
            assertThat(consumer.unAckedChunkedMessageIdSequenceMap.get(notTimedOut)).isSameAs(notTimedOutChunks);
        }
    }

    /**
     * The tracker holds a message id from {@code add} until {@code remove}, also while the timed out message waits
     * out its backoff.
     */
    @Test
    @SuppressWarnings("unchecked")
    public void testContainsMessageUntilItIsRemoved() throws Exception {
        ManualTimer timer = new ManualTimer();
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer.timer);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        ConsumerBase<byte[]> consumer = mock(ConsumerBase.class);
        ConsumerConfigurationData<byte[]> conf = configuration();
        conf.setAckTimeoutRedeliveryBackoff(redeliveryCount -> TimeUnit.MINUTES.toMillis(10));

        try (UnAckedMessageRedeliveryTracker tracker = new UnAckedMessageRedeliveryTracker(client, consumer, conf)) {
            MessageId messageId = new MessageIdImpl(1, 1, -1);
            assertThat(tracker.contains(messageId)).as("before the message is tracked").isFalse();
            tracker.add(messageId);
            assertThat(tracker.contains(messageId)).as("while the ack timeout of the message runs").isTrue();
            // ceil(1000 / 1000) + 1 time partitions: the message times out at the 2nd tick after it is tracked
            timer.runTick();
            timer.runTick();
            assertThat(tracker.contains(messageId)).as("while the message waits out its backoff").isTrue();
            tracker.remove(messageId);
            assertThat(tracker.contains(messageId)).as("after the message is removed").isFalse();
        }
    }

    @Test(dataProvider = "subscriptionTypes")
    @SuppressWarnings("unchecked")
    public void testRemoveBatchTrackedAgainDuringBackoff(SubscriptionType subscriptionType,
                                                         boolean redeliversAll) throws Exception {
        ManualTimer timer = new ManualTimer();
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.timer()).thenReturn(timer.timer);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        ConsumerBase<byte[]> consumer = mock(ConsumerBase.class);
        ConsumerConfigurationData<byte[]> conf = configuration();
        conf.setSubscriptionType(subscriptionType);
        conf.setAckTimeoutRedeliveryBackoff(count -> TimeUnit.MINUTES.toMillis(10));

        try (UnAckedMessageRedeliveryTracker tracker = new UnAckedMessageRedeliveryTracker(client, consumer, conf)) {
            var ackSet = BatchMessageIdImpl.newAckSet(2);
            var first = new BatchMessageIdImpl(1, 1, -1, 0, 2, ackSet);
            var second = new BatchMessageIdImpl(1, 1, -1, 1, 2, ackSet);
            // ConsumerImpl tracks both messages by entry even if the second is received after the first times out.
            MessageId entry = MessageIdAdvUtils.discardBatch(first);
            assertThat(tracker.add(entry)).isTrue();
            timer.runTick();
            timer.runTick();
            assertThat(tracker.contains(entry)).isTrue();
            assertThat(tracker.getLocalRedeliveryCount(entry)).isEqualTo(redeliversAll ? 1 : 0);

            tracker.add(MessageIdAdvUtils.discardBatch(second));
            assertThat(tracker.remove(entry)).isTrue();
            assertThat(tracker.contains(entry)).as("entry after acknowledging the batch").isFalse();
            assertThat(tracker.size()).isZero();
            assertThat(tracker.getLocalRedeliveryCount(entry)).isZero();
            assertThat(tracker.remove(entry)).isFalse();
        }
    }

    private static ConsumerConfigurationData<byte[]> configuration() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test-subscription");
        conf.setAckTimeoutMillis(1000);
        conf.setTickDurationMillis(1000);
        conf.setAckTimeoutRedeliveryBackoff(redeliveryCount -> 0);
        return conf;
    }

    private static boolean canAcquireWriteLock(UnAckedMessageTracker tracker, ExecutorService executor)
            throws Exception {
        return executor.submit(() -> {
            if (!tracker.writeLock.tryLock()) {
                return false;
            }
            tracker.writeLock.unlock();
            return true;
        }).get(10, TimeUnit.SECONDS);
    }

    private static final class ManualTimer {
        private final Timer timer = mock(Timer.class);
        private Timeout nextTimeout;

        private ManualTimer() {
            when(timer.newTimeout(any(TimerTask.class), anyLong(), eq(TimeUnit.MILLISECONDS)))
                    .thenAnswer(invocation -> {
                        Timeout timeout = mock(Timeout.class);
                        when(timeout.task()).thenReturn(invocation.getArgument(0));
                        AtomicBoolean cancelled = new AtomicBoolean();
                        when(timeout.isCancelled()).thenAnswer(ignored -> cancelled.get());
                        when(timeout.cancel()).thenAnswer(ignored -> !cancelled.getAndSet(true));
                        nextTimeout = timeout;
                        return timeout;
                    });
        }

        private void runTick() throws Exception {
            Timeout timeout = nextTimeout;
            timeout.task().run(timeout);
        }
    }
}
