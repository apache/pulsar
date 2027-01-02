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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.carrotsearch.hppc.ObjectSet;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-api")
public class PersistentDispatcherMultipleConsumersTest extends SharedPulsarBaseTest {
    @DataProvider(name = "queuedDispatchReconnectVariants")
    public Object[][] queuedDispatchReconnectVariants() {
        return new Object[][] {
                {SubscriptionType.Shared, false, false},
                {SubscriptionType.Shared, true, false},
                {SubscriptionType.Shared, true, true},
                {SubscriptionType.Key_Shared, false, false},
                {SubscriptionType.Key_Shared, true, false},
                {SubscriptionType.Key_Shared, true, true}
        };
    }

    @Test(dataProvider = "queuedDispatchReconnectVariants", timeOut = 60000)
    public void testQueuedDispatchIsNotDeliveredAfterReconnect(SubscriptionType subscriptionType, boolean replay,
                                                             boolean overlappingNormalRead)
            throws Exception {
        boolean originalDispatchMode = getConfig().isDispatcherDispatchMessagesInSubscriptionThread();
        getConfig().setDispatcherDispatchMessagesInSubscriptionThread(true);
        CountDownLatch releaseDispatch = new CountDownLatch(1);
        CountDownLatch releaseSecondDispatch = new CountDownLatch(1);
        Future<?> blockedDispatch = null;
        Future<?> blockedSecondDispatch = null;
        try (Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32).topic(newTopicName())
                .enableBatching(false).create();
             Consumer<Integer> original = pulsarClient.newConsumer(Schema.INT32).topic(producer.getTopic())
                     .subscriptionName("sub").subscriptionType(subscriptionType).subscribe()) {
            PersistentTopic topic = (PersistentTopic) getTopic(producer.getTopic(), false).join().orElseThrow();
            PersistentDispatcherMultipleConsumers dispatcher =
                    (PersistentDispatcherMultipleConsumers) topic.getSubscription("sub").getDispatcher();
            Awaitility.await().untilAsserted(() -> assertThat(dispatcher.havePendingRead).isTrue());
            double pendingBytesBefore = pendingBytesToDispatch();
            MessageId firstId = null;
            if (replay) {
                firstId = producer.newMessage().key("same-key").value(1).send();
                Message<Integer> first = original.receive(5, TimeUnit.SECONDS);
                assertThat(first).isNotNull();
                assertThat(first.getMessageId()).isEqualTo(firstId);
                Awaitility.await().untilAsserted(() -> {
                    assertThat(dispatcher.havePendingRead).isTrue();
                    assertThat(dispatcher.isSendInProgress()).isFalse();
                });
            }

            CountDownLatch dispatchBlocked = new CountDownLatch(1);
            blockedDispatch = dispatcher.dispatchMessagesThread.submit(() -> {
                dispatchBlocked.countDown();
                assertThat(releaseDispatch.await(45, TimeUnit.SECONDS)).isTrue();
                return null;
            });
            assertThat(dispatchBlocked.await(5, TimeUnit.SECONDS)).isTrue();
            if (replay) {
                original.redeliverUnacknowledgedMessages();
            } else {
                firstId = producer.newMessage().key("same-key").value(1).send();
            }
            Awaitility.await().untilAsserted(() -> {
                synchronized (dispatcher) {
                    assertThat(dispatcher.isSendInProgress()).isTrue();
                    assertThat(dispatcher.havePendingReplayRead).isFalse();
                    if (!replay) {
                        assertThat(dispatcher.havePendingRead).isFalse();
                    }
                }
            });
            List<MessageId> expectedIds = new ArrayList<>();
            expectedIds.add(firstId);
            CountDownLatch firstDispatchFinished = new CountDownLatch(1);
            if (overlappingNormalRead) {
                // The replay read did not cancel the waiting normal read. Complete that one too, leaving two
                // dispatches queued, with a barrier between them to observe the first one's cleanup.
                assertThat(dispatcher.havePendingRead).isTrue();
                blockedSecondDispatch = dispatcher.dispatchMessagesThread.submit(() -> {
                    firstDispatchFinished.countDown();
                    assertThat(releaseSecondDispatch.await(45, TimeUnit.SECONDS)).isTrue();
                    return null;
                });
                expectedIds.add(producer.newMessage().key("same-key").value(2).send());
                Awaitility.await().untilAsserted(() -> assertThat(dispatcher.havePendingRead).isFalse());
            }

            // The read has really completed, but its dispatch cannot run until the replacement is connected.
            original.close();
            try (Consumer<Integer> replacement = pulsarClient.newConsumer(Schema.INT32).topic(producer.getTopic())
                    .subscriptionName("sub").subscriptionType(subscriptionType).subscribe()) {
                Awaitility.await().untilAsserted(() -> {
                    synchronized (dispatcher) {
                        assertThat(dispatcher.getConsumers()).hasSize(1);
                        assertThat(dispatcher.getConsumers().get(0).getAvailablePermits()).isPositive();
                        assertThat(dispatcher.totalAvailablePermits).isPositive();
                    }
                });
                releaseDispatch.countDown();
                blockedDispatch.get(5, TimeUnit.SECONDS);
                if (overlappingNormalRead) {
                    assertThat(firstDispatchFinished.await(5, TimeUnit.SECONDS)).isTrue();
                    synchronized (dispatcher) {
                        assertThat(dispatcher.isSendInProgress()).as("normal dispatch is still queued").isTrue();
                        assertThat(dispatcher.shouldRewindBeforeReadingOrReplaying)
                                .as("rewind must wait for both queued dispatches").isTrue();
                    }
                    releaseSecondDispatch.countDown();
                    blockedSecondDispatch.get(5, TimeUnit.SECONDS);
                }
                expectedIds.add(producer.newMessage().key("same-key").value(3).send());
                List<Message<Integer>> received = new ArrayList<>();
                for (MessageId expectedId : expectedIds) {
                    Message<Integer> message = replacement.receive(5, TimeUnit.SECONDS);
                    assertThat(message).isNotNull();
                    assertThat(message.getMessageId()).as("each position once after reconnect").isEqualTo(expectedId);
                    received.add(message);
                }
                // Don't let an ACK filter a duplicate from the rewind before the whole sequence is checked.
                for (Message<Integer> message : received) {
                    replacement.acknowledge(message);
                }
                Awaitility.await().untilAsserted(() -> {
                    assertThat(dispatcher.cursor.getNumberOfEntriesInBacklog(false)).isZero();
                    assertThat(dispatcher.isSendInProgress()).isFalse();
                    assertThat(pendingBytesToDispatch()).isEqualTo(pendingBytesBefore);
                    if (dispatcher instanceof PersistentStickyKeyDispatcherMultipleConsumers keyShared) {
                        assertThat(keyShared.getReplayAdditionsHashCount()).isZero();
                        assertThat(keyShared.getReplayReadsInFlight()).isZero();
                        assertThat(keyShared.getReplayDispatchesQueued()).isZero();
                    }
                });
                assertThat(replacement.receive(100, TimeUnit.MILLISECONDS)).isNull();
            }
        } finally {
            releaseDispatch.countDown();
            releaseSecondDispatch.countDown();
            try {
                if (blockedDispatch != null) {
                    blockedDispatch.get(5, TimeUnit.SECONDS);
                }
                if (blockedSecondDispatch != null) {
                    blockedSecondDispatch.get(5, TimeUnit.SECONDS);
                }
            } finally {
                getConfig().setDispatcherDispatchMessagesInSubscriptionThread(originalDispatchMode);
            }
        }
    }

    private static double pendingBytesToDispatch() {
        GaugeSnapshot snapshot = (GaugeSnapshot) PrometheusRegistry.defaultRegistry
                .scrape("pulsar_broker_pending_bytes_to_dispatch"::equals).get(0);
        return snapshot.getDataPoints().get(0).getValue();
    }

    // Concurrent mock calls only run on executors that the test shuts down and joins.
    private final List<Object> ownedMocks = new ArrayList<>();

    private <T> T ownMock(Class<T> type) {
        T mock = Mockito.mock(type);
        ownedMocks.add(mock);
        return mock;
    }

    @AfterMethod(alwaysRun = true)
    public void releaseOwnedMocks() {
        try {
            Mockito.reset(ownedMocks.toArray());
        } finally {
            ownedMocks.forEach(mock -> Mockito.framework().clearInlineMock(mock));
            ownedMocks.clear();
        }
    }

    @DataProvider
    public Object[][] staleAckUnackedLimits() {
        return new Object[][] {{1}, {2}, {4}};
    }

    @Test(dataProvider = "staleAckUnackedLimits", timeOut = 30_000)
    public void testStaleAckDoesNotBlockDispatcherAfterUnackedMessagesDrained(int limit) throws Exception {
        String topicName = newTopicName();
        String subscriptionName = "sub";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscriptionName, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription subscription = topic.getSubscription(subscriptionName);
        admin.topicPolicies().setMaxUnackedMessagesOnSubscription(topicName, limit);
        Awaitility.await().untilAsserted(
                () -> assertThat(topic.getMaxUnackedMessagesOnSubscription()).isEqualTo(limit));

        int initialUnackedMessages = limit + 2;
        AtomicInteger readRequests = new AtomicInteger();
        PausingDispatcher dispatcher = new PausingDispatcher(topic, subscription.getCursor(), subscription,
                readRequests);
        dispatcher.addUnAckedMessages(initialUnackedMessages);
        assertThat(dispatcher.isBlockedDispatcherOnUnackedMsgs()).isTrue();
        assertThat(dispatcher.getTotalUnackedMessages()).isEqualTo(initialUnackedMessages);

        dispatcher.pauseNextBlockAttempt();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<?> staleAck = null;
        try {
            staleAck = executor.submit(() -> dispatcher.addUnAckedMessages(-1));
            assertThat(dispatcher.awaitPaused()).isTrue();
            // Drain the remaining messages while the stale ack is paused before its compare-and-set.
            dispatcher.addUnAckedMessages(-(initialUnackedMessages - 1));
            assertThat(dispatcher.getTotalUnackedMessages()).isZero();
            assertThat(dispatcher.isBlockedDispatcherOnUnackedMsgs()).isFalse();
            int readsAfterDrain = readRequests.get();

            dispatcher.release();
            staleAck.get(10, TimeUnit.SECONDS);
            assertThat(dispatcher.isBlockedDispatcherOnUnackedMsgs()).isFalse();
            assertThat(readRequests.get()).as("the stale block is reverted with a new read")
                    .isGreaterThan(readsAfterDrain);
        } finally {
            dispatcher.release();
            if (staleAck != null) {
                staleAck.cancel(true);
            }
            executor.shutdownNow();
        }
    }

    private static final class PausingDispatcher extends PersistentDispatcherMultipleConsumers {
        private final AtomicInteger readRequests;
        private final AtomicBoolean pauseArmed = new AtomicBoolean();
        private final CountDownLatch paused = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        private PausingDispatcher(PersistentTopic topic, ManagedCursor cursor, PersistentSubscription subscription,
                                  AtomicInteger readRequests) {
            super(topic, cursor, subscription);
            this.readRequests = readRequests;
        }

        void pauseNextBlockAttempt() {
            pauseArmed.set(true);
        }

        boolean awaitPaused() throws InterruptedException {
            return paused.await(10, TimeUnit.SECONDS);
        }

        void release() {
            release.countDown();
        }

        @Override
        void beforeBlockingDispatcherOnUnackedMsgs() {
            if (pauseArmed.compareAndSet(true, false)) {
                paused.countDown();
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> release.getCount() == 0);
            }
        }

        @Override
        public void readMoreEntriesAsync() {
            readRequests.incrementAndGet();
        }
    }

    @Test(timeOut = 30_000)
    public void testReadMoreEntriesConflatesConcurrentRequests() throws Exception {
        ManagedCursor cursor = ownMock(ManagedCursor.class);
        AbstractPersistentDispatcherMultipleConsumers dispatcher = createReadConflationDispatcher(cursor);
        CountDownLatch[] passStarted = {new CountDownLatch(1), new CountDownLatch(1)};
        CountDownLatch[] releasePass = {new CountDownLatch(1), new CountDownLatch(1)};
        AtomicInteger passes = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            assertThat(Thread.holdsLock(dispatcher)).isTrue();
            int pass = passes.getAndIncrement();
            if (pass < passStarted.length) {
                passStarted[pass].countDown();
                assertThat(releasePass[pass].await(10, TimeUnit.SECONDS)).isTrue();
            }
            return true;
        }).when(cursor).isClosed();

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> owner = executor.submit(dispatcher::readMoreEntries);
            for (int pass = 0; pass < passStarted.length; pass++) {
                assertThat(passStarted[pass].await(10, TimeUnit.SECONDS)).isTrue();
                // All callers must return while the owner still holds the dispatcher monitor.
                executor.submit(() -> {
                    for (int request = 0; request < 100; request++) {
                        dispatcher.readMoreEntries();
                    }
                }).get(10, TimeUnit.SECONDS);
                assertThat(passes.get()).isEqualTo(pass + 1);
                releasePass[pass].countDown();
            }
            owner.get(10, TimeUnit.SECONDS);
            assertThat(passes.get()).isEqualTo(3);
            dispatcher.readMoreEntries();
            assertThat(passes.get()).isEqualTo(4);
        } finally {
            for (CountDownLatch latch : releasePass) {
                latch.countDown();
            }
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test(timeOut = 30_000)
    public void testReadMoreEntriesConflatesReentrantRequests() throws Exception {
        ManagedCursor cursor = ownMock(ManagedCursor.class);
        AbstractPersistentDispatcherMultipleConsumers dispatcher = createReadConflationDispatcher(cursor);
        AtomicInteger passes = new AtomicInteger();
        AtomicInteger depth = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            assertThat(depth.incrementAndGet()).isEqualTo(1);
            try {
                if (passes.incrementAndGet() < 1000) {
                    dispatcher.readMoreEntries();
                    dispatcher.readMoreEntries();
                }
                return true;
            } finally {
                depth.decrementAndGet();
            }
        }).when(cursor).isClosed();

        dispatcher.readMoreEntries();
        assertThat(passes.get()).isEqualTo(1000);
    }

    @Test(timeOut = 30_000)
    public void testReadMoreEntriesRecoversAfterFailure() throws Exception {
        ManagedCursor cursor = ownMock(ManagedCursor.class);
        AbstractPersistentDispatcherMultipleConsumers dispatcher = createReadConflationDispatcher(cursor);
        IllegalStateException failure = new IllegalStateException("read failed");
        Mockito.doThrow(failure).when(cursor).isClosed();
        assertThatThrownBy(dispatcher::readMoreEntries).isSameAs(failure);

        Mockito.doReturn(true).when(cursor).isClosed();
        Mockito.clearInvocations(cursor);
        dispatcher.readMoreEntries();
        Mockito.verify(cursor).isClosed();
    }

    @Test(timeOut = 30_000)
    public void testReadMoreEntriesRunsReentrantRequestsAfterFailure() throws Exception {
        ManagedCursor cursor = ownMock(ManagedCursor.class);
        AbstractPersistentDispatcherMultipleConsumers dispatcher = createReadConflationDispatcher(cursor);
        IllegalStateException failure = new IllegalStateException("read failed");
        IllegalStateException followUpFailure = new IllegalStateException("follow-up read failed");
        AtomicInteger passes = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            int pass = passes.incrementAndGet();
            if (pass <= 3) {
                dispatcher.readMoreEntries();
                // Reusing the first exception must not cause self-suppression.
                throw pass == 2 ? followUpFailure : failure;
            }
            return true;
        }).when(cursor).isClosed();

        assertThatThrownBy(dispatcher::readMoreEntries).isSameAs(failure);
        assertThat(passes.get()).as("Registered follow-ups run before propagating the failure").isEqualTo(4);
        assertThat(failure.getSuppressed()).containsExactly(followUpFailure);
        dispatcher.readMoreEntries();
        assertThat(passes.get()).isEqualTo(5);
    }

    @Test(timeOut = 30_000)
    public void testReadMoreEntriesRunsConcurrentRequestAfterFailure() throws Exception {
        ManagedCursor cursor = ownMock(ManagedCursor.class);
        AbstractPersistentDispatcherMultipleConsumers dispatcher = createReadConflationDispatcher(cursor);
        IllegalStateException failure = new IllegalStateException("read failed");
        CountDownLatch passStarted = new CountDownLatch(1);
        CountDownLatch releasePass = new CountDownLatch(1);
        AtomicInteger passes = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            if (passes.incrementAndGet() == 1) {
                passStarted.countDown();
                assertThat(releasePass.await(10, TimeUnit.SECONDS)).isTrue();
                throw failure;
            }
            return true;
        }).when(cursor).isClosed();

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<?> owner = executor.submit(dispatcher::readMoreEntries);
            assertThat(passStarted.await(10, TimeUnit.SECONDS)).isTrue();
            executor.submit(dispatcher::readMoreEntries).get(10, TimeUnit.SECONDS);
            releasePass.countDown();
            assertThatThrownBy(() -> owner.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(passes.get()).as("The registered follow-up runs without a new caller").isEqualTo(2);
            dispatcher.readMoreEntries();
            assertThat(passes.get()).isEqualTo(3);
        } finally {
            releasePass.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    private AbstractPersistentDispatcherMultipleConsumers createReadConflationDispatcher(ManagedCursor cursor)
            throws Exception {
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "s1", MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        Mockito.doReturn("s1").when(cursor).getName();
        Subscription subscription = ownMock(PersistentSubscription.class);
        Mockito.doReturn(topic).when(subscription).getTopic();
        return new PersistentDispatcherMultipleConsumers(topic, cursor, subscription);
    }

    @Test(timeOut = 30 * 1000)
    public void testTopicDeleteIfConsumerSetMismatchConsumerList() throws Exception {
        final String topicName = newTopicName();
        final String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();
        // Make an error that "consumerSet" is mismatch with "consumerList".
        Dispatcher dispatcher = getTopic(topicName, false).join().get()
                .getSubscription(subscription).getDispatcher();
        ObjectSet<org.apache.pulsar.broker.service.Consumer> consumerSet =
                WhiteboxImpl.getInternalState(dispatcher, "consumerSet");
        List<org.apache.pulsar.broker.service.Consumer> consumerList =
                WhiteboxImpl.getInternalState(dispatcher, "consumerList");

        org.apache.pulsar.broker.service.Consumer serviceConsumer = consumerList.get(0);
        consumerSet.add(serviceConsumer);
        consumerList.add(serviceConsumer);

        // Verify: the topic can be deleted successfully.
        consumer.close();
        admin.topics().delete(topicName, false);
    }

    @Test(timeOut = 30 * 1000)
    public void testTopicDeleteIfConsumerSetMismatchConsumerList2() throws Exception {
        final String topicName = newTopicName();
        final String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();
        // Make an error that "consumerSet" is mismatch with "consumerList".
        Dispatcher dispatcher = getTopic(topicName, false).join().get()
                .getSubscription(subscription).getDispatcher();
        ObjectSet<org.apache.pulsar.broker.service.Consumer> consumerSet =
                WhiteboxImpl.getInternalState(dispatcher, "consumerSet");
        consumerSet.clear();

        // Verify: the topic can be deleted successfully.
        consumer.close();
        admin.topics().delete(topicName, false);
    }

    @Test
    public void testSkipReadEntriesFromCloseCursor() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription sub = topic.getSubscription(subscription);
        AtomicInteger scheduledReads = new AtomicInteger();
        PersistentDispatcherMultipleConsumers dispatcher =
                new PersistentDispatcherMultipleConsumers(topic, sub.getCursor(), sub) {
                    @Override
                    void scheduleReadEntriesWithDelay(Exception exception, ReadType readType, long delay) {
                        scheduledReads.incrementAndGet();
                        super.scheduleReadEntriesWithDelay(exception, readType, delay);
                    }
                };

        dispatcher.readEntriesFailed(new ManagedLedgerException.CursorAlreadyClosedException("cursor closed"),
                null);

        Assert.assertEquals(scheduledReads.get(), 0, "Closed cursor failures must not schedule another read");
        admin.topics().delete(topicName, false);
    }

    @Test
    public void testRetryAtOnceWhenOffloadReadHandleWasClosed() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, subscription, MessageId.earliest);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().orElseThrow();
        PersistentSubscription sub = topic.getSubscription(subscription);
        List<Long> retryDelaysMillis = new ArrayList<>();
        PersistentDispatcherMultipleConsumers dispatcher =
                new PersistentDispatcherMultipleConsumers(topic, sub.getCursor(), sub) {
                    @Override
                    void scheduleReadEntriesWithDelay(Exception exception, ReadType readType, long delay) {
                        retryDelaysMillis.add(delay);
                    }
                };

        // The managed ledger converts the failure of the read handle like this before it calls the dispatcher.
        dispatcher.readEntriesFailed(ManagedLedgerImpl.createManagedLedgerException(
                new CompletionException(new ManagedLedgerException.OffloadReadHandleClosedException())),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);

        assertThat(retryDelaysMillis).containsExactly(1L);
        admin.topics().delete(topicName, false);
    }

    @Test
    public void testRaceConditionInTrackDelayedDelivery() throws Exception {
        final int numThreads = 16;
        final int operationsPerThread = 2000;
        final CountDownLatch startLatch = new CountDownLatch(1);
        final CountDownLatch doneLatch = new CountDownLatch(numThreads);
        final AtomicInteger errors = new AtomicInteger(0);
        final AtomicReference<Exception> firstException = new AtomicReference<>();

        final String topicName = newTopicName();
        final String subscription = "s1";

        // Needed to create the topic
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();

        PersistentTopic topic = (PersistentTopic) getTopic(topicName, false).join().get();

        PersistentSubscription sub = topic.getSubscription(subscription);
        ManagedCursor cursor = sub.getCursor();

        PersistentDispatcherMultipleConsumers dispatcher =
            new PersistentDispatcherMultipleConsumers(topic, cursor, sub);

        // Align all writes to the same bucket
        // This is the key which triggers the race condition
        long deliverAt = System.currentTimeMillis() + 5000;

        MessageMetadata messageMetadata = new MessageMetadata()
            .setSequenceId(1)
            .setProducerName("testProducer")
            .setPartitionKeyB64Encoded(false)
            .setPublishTime(System.currentTimeMillis())
            .setDeliverAtTime(deliverAt);

        @Cleanup("shutdown")
        ExecutorService executorService = Executors.newFixedThreadPool(32);

        // Start clear message thread
        for (int i = 0; i < numThreads / 2; i++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    for (int j = 0; j < operationsPerThread; j++) {
                        dispatcher.clearDelayedMessages();
                        Thread.sleep(1);
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                    firstException.compareAndSet(null, e);
                    e.printStackTrace();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        // Start track delayed delivery thread
        for (int i = numThreads / 2; i < numThreads; i++) {
            executorService.submit(() -> {
                try {
                    startLatch.await();
                    for (int j = 0; j < operationsPerThread; j++) {
                        dispatcher.trackDelayedDelivery(1, 1, messageMetadata);
                        Thread.sleep(1);
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                    firstException.compareAndSet(null, e);
                    e.printStackTrace();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        Assert.assertTrue(doneLatch.await(30, TimeUnit.SECONDS), "Test should complete within 30 seconds");

        if (errors.get() > 0) {
            Exception exception = firstException.get();
            if (exception != null) {
                System.err.println("First exception caught: " + exception.getMessage());
                exception.printStackTrace();
            }
        }
        Assert.assertEquals(errors.get(), 0, "No exceptions should occur during concurrent operations");
    }

    @Test
    public void testCloseReleasesDelayedDeliveryTrackerCreatedAsync() throws Exception {
        // Verify close prevents a late async tracker from being installed.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1,
                newDelayedMessageMetadata(System.currentTimeMillis() + 5_000)));
        Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertTrue(dispatcher.shouldPauseDeliveryForDelayTracker());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1);
        Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 1);

        CompletableFuture<Void> clearFuture = dispatcher.clearDelayedMessages();
        Assert.assertFalse(clearFuture.isDone());

        dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        clearFuture.get(1, TimeUnit.MINUTES);

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        trackerFuture.complete(tracker);

        Mockito.verify(tracker).closeAsync();
        Mockito.verify(tracker, Mockito.never()).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.verify(dispatcher, Mockito.never()).readMoreEntriesAsync();
    }

    @Test
    public void testCloseDisconnectsUnderSubscriptionLockAfterDelayedDeliveryTrackerClose() {
        CompletableFuture<Void> trackerCloseFuture = new CompletableFuture<>();
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(trackerCloseFuture).when(tracker).closeAsync();
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        PersistentDispatcherMultipleConsumers dispatcher =
                newDispatcherWithDelayedTrackerFuture(CompletableFuture.completedFuture(tracker));
        Subscription subscription = dispatcher.getSubscription();
        Mockito.doReturn(false).when(dispatcher).isConsumersExceededOnSubscription();

        var brokerConsumer = Mockito.mock(org.apache.pulsar.broker.service.Consumer.class);
        Mockito.doReturn(Mockito.mock(PendingAcksMap.class)).when(brokerConsumer).getPendingAcks();
        Mockito.doAnswer(invocation -> {
            assertThat(Thread.holdsLock(subscription)).isTrue();
            dispatcher.removeConsumer(brokerConsumer);
            return null;
        }).when(brokerConsumer).disconnect(false, Optional.empty());
        assertThat(dispatcher.addConsumer(brokerConsumer)).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(dispatcher.trackDelayedDelivery(1, 1,
                newDelayedMessageMetadata(System.currentTimeMillis() + 5_000))).isTrue();

        CompletableFuture<Void> closeFuture;
        synchronized (subscription) {
            closeFuture = dispatcher.close(true, Optional.empty());
        }
        Mockito.verify(tracker).closeAsync();
        assertThat(closeFuture).isNotDone();
        Mockito.verify(brokerConsumer, Mockito.never()).disconnect(false, Optional.empty());

        trackerCloseFuture.complete(null);
        assertThat(closeFuture).succeedsWithin(5, TimeUnit.SECONDS);
        Mockito.verify(brokerConsumer).disconnect(false, Optional.empty());
        assertThat(dispatcher.getConsumers()).isEmpty();
    }

    @Test
    public void testClosedDispatcherDoesNotCreateDelayedDeliveryTracker() throws Exception {
        // Verify a delayed message read after close doesn't start a tracker creation that is never cleaned up.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1,
                newDelayedMessageMetadata(System.currentTimeMillis() + 5_000)));
        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertFalse(dispatcher.shouldPauseDeliveryForDelayTracker());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        dispatcher.clearDelayedMessages().get(1, TimeUnit.MINUTES);
    }

    @Test
    public void testDelayedDeliveryTrackerCreatedAsyncTracksPendingMessages() throws Exception {
        // Verify pending delayed messages are drained into the created tracker.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        long deliverAtTime = System.currentTimeMillis() + 5_000;

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 2, newDelayedMessageMetadata(deliverAtTime)));
        // A message without a delivery time is dispatched normally while the tracker is being created
        Assert.assertFalse(dispatcher.trackDelayedDelivery(1, 3, new MessageMetadata()));
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 2);

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.eq(1L), Mockito.anyLong(), Mockito.eq(deliverAtTime));
        trackerFuture.complete(tracker);

        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        Assert.assertEquals(dispatcher.getNumberOfMessagesInReplay(), 0);
        Mockito.verify(tracker).resetTickTime(1000L);
        Mockito.verify(tracker).addMessage(1, 1, deliverAtTime);
        Mockito.verify(tracker).addMessage(1, 2, deliverAtTime);
        Mockito.verify(dispatcher).readMoreEntriesAsync();
    }

    @Test
    public void testDelayedDeliveryTrackerCreatedInline() throws Exception {
        // Verify a factory that completes inline, like the in-memory one, installs the tracker right away and
        // doesn't schedule an extra read.
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        Mockito.doReturn(true).when(tracker).addMessage(1, 1, deliverAtTime);
        PersistentDispatcherMultipleConsumers dispatcher =
                newDispatcherWithDelayedTrackerFuture(CompletableFuture.completedFuture(tracker));

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertFalse(dispatcher.shouldPauseDeliveryForDelayTracker());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        Mockito.verify(tracker).addMessage(1, 1, deliverAtTime);
        Mockito.verify(dispatcher, Mockito.never()).readMoreEntriesAsync();
    }

    @Test
    public void testDelayedDeliveryTrackerCreatedAsyncReplaysElapsedMessages() throws Exception {
        // Verify a pending message whose delivery time passed during the creation is replayed.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        long deliverAtTime = System.currentTimeMillis() + 5_000;

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(false).when(tracker).addMessage(1, 1, deliverAtTime);
        trackerFuture.complete(tracker);

        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertEquals(dispatcher.getNumberOfMessagesInReplay(), 1);
        Mockito.verify(dispatcher).readMoreEntriesAsync();
    }

    @Test
    public void testDelayedDeliveryTrackerAddMessageFailureReplaysPendingMessages() throws Exception {
        // Verify a tracker that throws while taking the pending messages doesn't leave them or the dispatch stuck.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        long deliverAtTime = System.currentTimeMillis() + 5_000;

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
        CompletableFuture<Void> clearFuture = dispatcher.clearDelayedMessages();
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doThrow(new IllegalStateException("addMessage failed")).when(tracker)
                .addMessage(1, 1, deliverAtTime);
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        trackerFuture.complete(tracker);

        Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
        Assert.assertFalse(dispatcher.shouldPauseDeliveryForDelayTracker());
        Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        Assert.assertEquals(dispatcher.getNumberOfMessagesInReplay(), 1);
        clearFuture.get(1, TimeUnit.MINUTES);
        Mockito.verify(dispatcher).readMoreEntriesAsync();
    }

    @Test
    public void testClearDelayedMessagesWaitsForDelayedDeliveryTrackerCreatedAsync() throws Exception {
        // Verify clear waits for async tracker creation before clearing tracker state.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        long deliverAtTime = System.currentTimeMillis() + 5_000;

        Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
        CompletableFuture<Void> clearFuture = dispatcher.clearDelayedMessages();
        Assert.assertFalse(clearFuture.isDone());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(true).when(tracker).addMessage(1, 1, deliverAtTime);
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        trackerFuture.complete(tracker);

        clearFuture.get(1, TimeUnit.MINUTES);
        Mockito.verify(tracker).clear();
        Mockito.verify(dispatcher).readMoreEntriesAsync();
    }

    @Test
    public void testDelayedDeliveryTrackerCreateFailureKeepsMessagesPendingAndRetries() throws Exception {
        // Verify a failed creation neither delivers the pending messages early nor disables delayed delivery.
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        Mockito.doReturn(FutureUtil.failedFuture(new RuntimeException("failed to create tracker")))
                .doReturn(CompletableFuture.completedFuture(tracker))
                .when(factory).newTrackerAsync(Mockito.any());
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        Mockito.doReturn(true).when(tracker).addMessage(1, 1, deliverAtTime);

        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());
            Assert.assertTrue(dispatcher.shouldPauseDeliveryForDelayTracker());
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1);
            Assert.assertEquals(dispatcher.getNumberOfMessagesInReplay(), 0);
            CompletableFuture<Void> clearFuture = dispatcher.clearDelayedMessages();
            Assert.assertFalse(clearFuture.isDone());

            // The retry is scheduled after the initial backoff delay
            Awaitility.await().untilAsserted(() -> {
                Assert.assertFalse(dispatcher.isDelayedDeliveryTrackerCreatePending());
                Assert.assertTrue(clearFuture.isDone());
            });
            Mockito.verify(factory, Mockito.times(2)).newTrackerAsync(dispatcher);
            Mockito.verify(tracker).addMessage(1, 1, deliverAtTime);
            Mockito.verify(tracker).clear();
            Assert.assertEquals(dispatcher.getNumberOfMessagesInReplay(), 0);
            Mockito.verify(dispatcher).readMoreEntriesAsync();
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearPreservesPendingPositionsAboveMarkDelete() throws Exception {
        // An ordinary backlog clear only drops positions at or below the mark-delete position.
        // Positions published after the clear capture remain pending and are installed by the
        // tracker-creation retry.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedRetry = new CompletableFuture<>();
        AtomicInteger attempts = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            if (attempts.getAndIncrement() == 0) {
                return FutureUtil.failedFuture(new RuntimeException("failed to create tracker"));
            }
            return gatedRetry;
        }).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(1L, 0L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 0, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            dispatcher.clearDelayedMessagesAfterBacklogClear();
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1,
                    "Only the position above mark-delete should remain pending");

            gatedRetry.complete(tracker);
            // The pending field clears before the map drains, so the install checks must be part
            // of the same wait.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse();
                Mockito.verify(tracker, Mockito.never()).addMessage(1L, 0L, deliverAtTime);
                Mockito.verify(tracker).addMessage(2L, 1L, deliverAtTime);
                Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
            });
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearInstallsPendingPositionsAfterCreationSuccess() throws Exception {
        // If the tracker creation succeeds during the backlog clear, the old tracker state is
        // cleared first and the preserved positions are installed exactly once afterwards.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        // Gate the clear so the install-then-clear ordering is observable: with the base
        // install-before-clear behavior, an addMessage would land while the clear is pending.
        CompletableFuture<Void> gatedClear = new CompletableFuture<>();
        Mockito.doReturn(gatedClear).when(tracker).clear();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(1L, 0L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 0, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            CompletableFuture<Void> backlogClear = dispatcher.clearDelayedMessagesAfterBacklogClear();
            gatedCreation.complete(tracker);

            Mockito.verify(tracker).clear();
            Mockito.verify(tracker, Mockito.never()).addMessage(Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong());
            gatedClear.complete(null);

            backlogClear.get(5, TimeUnit.SECONDS);
            Mockito.verify(tracker, Mockito.never()).addMessage(1L, 0L, deliverAtTime);
            Mockito.verify(tracker, Mockito.times(1)).addMessage(2L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearKeepsPositionArrivingDuringClearPending() throws Exception {
        // A position that arrives after the clear has started must stay pending until the old
        // tracker state is cleared, otherwise the subsequent clear removes it too.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        // Gate the clear: the arriving position must stay pending while the clear is in flight,
        // and be installed exactly once after it settles.
        CompletableFuture<Void> gatedClear = new CompletableFuture<>();
        Mockito.doReturn(gatedClear).when(tracker).clear();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            CompletableFuture<Void> backlogClear = dispatcher.clearDelayedMessagesAfterBacklogClear();
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            gatedCreation.complete(tracker);

            Mockito.verify(tracker, Mockito.never()).addMessage(Mockito.anyLong(), Mockito.anyLong(),
                    Mockito.anyLong());
            gatedClear.complete(null);

            backlogClear.get(5, TimeUnit.SECONDS);
            Mockito.verify(tracker, Mockito.times(1)).addMessage(1L, 1L, deliverAtTime);
            Mockito.verify(tracker, Mockito.times(1)).addMessage(2L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearBuffersBeforeCursorCallback() throws Exception {
        // The cursor samples the backlog tail before the callback starts the delayed-state cleanup.
        // A position published in that window must be buffered instead of added to the live tracker,
        // then installed after the cleanup settles.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        Mockito.doReturn(CompletableFuture.completedFuture(tracker)).when(factory).newTrackerAsync(Mockito.any());

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero());

            dispatcher.startBufferingDelayedMessagesForBacklogClear();
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1,
                    "A post-tail entry must be buffered before the cursor callback starts cleanup");

            dispatcher.clearDelayedMessagesAfterBacklogClear().get(5, TimeUnit.SECONDS);
            Mockito.verify(tracker, Mockito.times(1)).clear();
            Mockito.verify(tracker, Mockito.times(1)).addMessage(2L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearFailureReleasesBufferedPositions() throws Exception {
        // If the cursor clear fails, buffered positions must still be installed instead of staying
        // stranded in the pending map.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(tracker)).when(factory).newTrackerAsync(Mockito.any());

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero());

            dispatcher.startBufferingDelayedMessagesForBacklogClear();
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1);

            dispatcher.releaseBufferedDelayedMessagesAfterBacklogClear();
            Mockito.verify(tracker, Mockito.times(1)).addMessage(2L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearAlreadyDuePreservedPositionInstalledOnce() throws Exception {
        // A preserved position whose delivery time has already passed is handed to the tracker
        // only once, so the dispatcher does not send it twice.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(false).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() - 1_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            CompletableFuture<Void> backlogClear = dispatcher.clearDelayedMessagesAfterBacklogClear();
            gatedCreation.complete(tracker);

            backlogClear.get(5, TimeUnit.SECONDS);
            Mockito.verify(tracker, Mockito.times(1)).addMessage(1L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testBacklogClearInstallsPreservedPositionsWhenClearFails() throws Exception {
        // Even if the tracker clear fails, the preserved positions must be installed so they are
        // not stranded in the pending map; the clear future still reports the failure.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(FutureUtil.failedFuture(new RuntimeException("clear failed")))
                .when(tracker).clear();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(1L, 0L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 0, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            CompletableFuture<Void> backlogClear = dispatcher.clearDelayedMessagesAfterBacklogClear();
            gatedCreation.complete(tracker);

            assertThat(backlogClear).failsWithin(5, TimeUnit.SECONDS);
            Mockito.verify(tracker, Mockito.never()).addMessage(1L, 0L, deliverAtTime);
            Mockito.verify(tracker).addMessage(2L, 1L, deliverAtTime);
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testTrackerInstallDropsPendingPositionsAtOrBelowMarkDeletePosition() throws Exception {
        // Even if a stale pending position arrives after the backlog clear, installing the tracker
        // must drop it using the current mark-delete position instead of delivering skipped entries.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedRetry = new CompletableFuture<>();
        AtomicInteger attempts = new AtomicInteger();
        Mockito.doAnswer(invocation -> {
            if (attempts.getAndIncrement() == 0) {
                return FutureUtil.failedFuture(new RuntimeException("failed to create tracker"));
            }
            return gatedRetry;
        }).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.isDelayedDeliveryTrackerCreatePending());

            dispatcher.clearDelayedMessagesAfterBacklogClear();
            Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 1);

            // The cursor has moved while the creation retry is still pending. The stale position
            // at/below the new mark-delete position must be dropped at install time; the live
            // position after it must still be installed.
            Mockito.doReturn(PositionFactory.create(1L, 1L)).when(dispatcherCursor).getMarkDeletedPosition();
            Assert.assertTrue(dispatcher.trackDelayedDelivery(1L, 1L, newDelayedMessageMetadata(deliverAtTime)));
            Assert.assertTrue(dispatcher.trackDelayedDelivery(2L, 1L, newDelayedMessageMetadata(deliverAtTime)));

            gatedRetry.complete(tracker);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse();
                Mockito.verify(tracker, Mockito.never()).addMessage(1L, 1L, deliverAtTime);
                Mockito.verify(tracker).addMessage(2L, 1L, deliverAtTime);
                Assert.assertEquals(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages(), 0);
            });
        } finally {
            // Stop any further retry
            dispatcher.close(false, Optional.empty()).get(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testClearAfterCursorResetSettlesOnTrackerCreationFailure() throws Exception {
        // A cursor reset must not stay fenced behind tracker-creation retries: the reset-path
        // invalidates the pending creation instead of waiting for a retry.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        Mockito.doReturn(FutureUtil.failedFuture(new RuntimeException("failed to create tracker")))
                .when(factory).newTrackerAsync(Mockito.any());
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            assertThat(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime))).isTrue();
            assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isTrue();

            assertThat(dispatcher.clearDelayedMessagesAfterCursorReset()).succeedsWithin(3, TimeUnit.SECONDS);

            // The reset-path clear dropped the pending positions and invalidated the creation.
            assertThat(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero();
            Awaitility.await().during(1, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());
        } finally {
            // Stop any further retry
            assertThat(dispatcher.close(false, Optional.empty())).succeedsWithin(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testCursorResetInvalidatesInFlightTrackerCreation() throws Exception {
        // A tracker creation that completes after the reset has been released must be closed
        // instead of installed: it may have recovered pre-reset snapshots that the reset deleted.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doNothing().when(tracker).resetTickTime(Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).closeAsync();

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            assertThat(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime))).isTrue();
            assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isTrue();

            assertThat(dispatcher.clearDelayedMessagesAfterCursorReset()).succeedsWithin(3, TimeUnit.SECONDS);
            assertThat(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero();
            assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse();

            // The in-flight creation completes after the reset. It must be closed, not installed.
            gatedCreation.complete(tracker);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    Mockito.verify(tracker).closeAsync());
            Mockito.verify(tracker, Mockito.never()).addMessage(
                    Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
            assertThat(dispatcher.getNumberOfDelayedMessages()).isZero();
        } finally {
            // Stop any further retry
            assertThat(dispatcher.close(false, Optional.empty())).succeedsWithin(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testCursorResetInvalidationFailsWaitingBacklogClear() throws Exception {
        // A reset invalidates the creation a backlog clear is waiting on. The waiting clear must
        // fail instead of running a second residual cleanup that could race the reset.
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        CompletableFuture<DelayedDeliveryTracker> gatedCreation = new CompletableFuture<>();
        Mockito.doReturn(gatedCreation).when(factory).newTrackerAsync(Mockito.any());

        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFactory(factory);
        ManagedCursor dispatcherCursor = dispatcher.getCursor();
        Mockito.doReturn(PositionFactory.create(0L, -1L)).when(dispatcherCursor).getMarkDeletedPosition();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            assertThat(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime))).isTrue();
            assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isTrue();

            CompletableFuture<Void> backlogClear = dispatcher.clearDelayedMessagesAfterBacklogClear();
            assertThat(dispatcher.clearDelayedMessagesAfterCursorReset()).succeedsWithin(3, TimeUnit.SECONDS);

            assertThat(backlogClear).failsWithin(5, TimeUnit.SECONDS);
            assertThat(dispatcher.getDelayedDeliveryTrackerCreatePendingMessages()).isZero();
            assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse();
        } finally {
            // Stop any further retry
            assertThat(dispatcher.close(false, Optional.empty())).succeedsWithin(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testCursorResetClearIgnoresDisabledDelayedDeliveryPolicy() throws Exception {
        // A tracker can be installed before the delayed-delivery policy is disabled. The
        // reset-path clear must still drop that state: the policy change does not clean it, and
        // the post-reset replay re-derives the tracker from the new baseline only if it is gone.
        CompletableFuture<DelayedDeliveryTracker> trackerFuture = new CompletableFuture<>();
        PersistentDispatcherMultipleConsumers dispatcher = newDispatcherWithDelayedTrackerFuture(trackerFuture);
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        long deliverAtTime = System.currentTimeMillis() + 5_000;
        try {
            assertThat(dispatcher.trackDelayedDelivery(1, 1, newDelayedMessageMetadata(deliverAtTime))).isTrue();
            trackerFuture.complete(tracker);
            Awaitility.await().untilAsserted(() ->
                    assertThat(dispatcher.isDelayedDeliveryTrackerCreatePending()).isFalse());

            // The policy flips to disabled after the tracker was installed and populated. Fetch the
            // topic first: calling getTopic() on the spy inside the doReturn(...).when(...) chain
            // would start an unfinished stubbing.
            PersistentTopic topic = dispatcher.getTopic();
            Mockito.doReturn(false).when(topic).isDelayedDeliveryEnabled();

            assertThat(dispatcher.clearDelayedMessagesAfterCursorReset()).succeedsWithin(1, TimeUnit.MINUTES);
            Mockito.verify(tracker).clear();
        } finally {
            assertThat(dispatcher.close(false, Optional.empty())).succeedsWithin(1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testClearDelayedMessagesIgnoresDisabledDelayedDeliveryPolicy() {
        // Unsubscribing must also clear a tracker that was installed before the policy was disabled.
        DelayedDeliveryTracker tracker = Mockito.mock(DelayedDeliveryTracker.class);
        Mockito.doReturn(true).when(tracker).addMessage(Mockito.anyLong(), Mockito.anyLong(), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(tracker).clear();
        PersistentDispatcherMultipleConsumers dispatcher =
                newDispatcherWithDelayedTrackerFuture(CompletableFuture.completedFuture(tracker));
        assertThat(dispatcher.trackDelayedDelivery(1, 1,
                newDelayedMessageMetadata(System.currentTimeMillis() + 5_000))).isTrue();

        PersistentTopic topic = dispatcher.getTopic();
        Mockito.doReturn(false).when(topic).isDelayedDeliveryEnabled();

        assertThat(dispatcher.clearDelayedMessages()).succeedsWithin(5, TimeUnit.SECONDS);
        Mockito.verify(tracker).clear();
    }

    private PersistentDispatcherMultipleConsumers newDispatcherWithDelayedTrackerFuture(
            CompletableFuture<DelayedDeliveryTracker> trackerFuture) {
        DelayedDeliveryTrackerFactory factory = Mockito.mock(DelayedDeliveryTrackerFactory.class);
        Mockito.doReturn(trackerFuture).when(factory).newTrackerAsync(Mockito.any());
        return newDispatcherWithDelayedTrackerFactory(factory);
    }

    private PersistentDispatcherMultipleConsumers newDispatcherWithDelayedTrackerFactory(
            DelayedDeliveryTrackerFactory factory) {
        BrokerService brokerService = Mockito.spy(getPulsar().getBrokerService());
        Mockito.doReturn(factory).when(brokerService).getDelayedDeliveryTrackerFactory();

        PersistentTopic topic = Mockito.mock(PersistentTopic.class);
        Mockito.doReturn(brokerService).when(topic).getBrokerService();
        Mockito.doReturn("persistent://public/default/test").when(topic).getName();
        Mockito.doReturn(true).when(topic).isDelayedDeliveryEnabled();
        Mockito.doReturn(1000L).when(topic).getDelayedDeliveryTickTimeMillis();

        ManagedCursor cursor = Mockito.mock(ManagedCursorImpl.class);
        Mockito.doReturn("sub").when(cursor).getName();

        Subscription sub = Mockito.mock(PersistentSubscription.class);
        Mockito.doReturn("sub").when(sub).getName();
        Mockito.doReturn(topic).when(sub).getTopic();

        PersistentDispatcherMultipleConsumers dispatcher =
                Mockito.spy(new PersistentDispatcherMultipleConsumers(topic, cursor, sub));
        Mockito.doNothing().when(dispatcher).readMoreEntriesAsync();
        return dispatcher;
    }

    private MessageMetadata newDelayedMessageMetadata(long deliverAtTime) {
        return new MessageMetadata()
                .setSequenceId(1)
                .setProducerName("testProducer")
                .setPublishTime(System.currentTimeMillis())
                .setDeliverAtTime(deliverAtTime);
    }
}
