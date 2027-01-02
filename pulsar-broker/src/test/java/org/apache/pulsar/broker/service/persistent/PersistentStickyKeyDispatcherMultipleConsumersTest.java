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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyList;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anySet;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.EventLoopGroup;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;
import io.netty.util.concurrent.SucceededFuture;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.util.collections.ConcurrentLongLongHashMap;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTracker;
import org.apache.pulsar.broker.delayed.DelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.ConsistentHashingStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryAndMetadata;
import org.apache.pulsar.broker.service.EntryBatchIndexesAcks;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.PendingAcksMap;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.api.proto.KeySharedMode;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PersistentStickyKeyDispatcherMultipleConsumersTest {

    private PulsarService pulsarMock;
    private BrokerService brokerMock;
    private ManagedLedgerImpl ledgerMock;
    private ManagedCursorImpl cursorMock;
    private Consumer consumerMock;
    private PersistentTopic topicMock;
    private PersistentSubscription subscriptionMock;
    private ServiceConfiguration configMock;
    private Future<Void> succeededFuture;
    private OrderedExecutor orderedExecutor;

    private PersistentStickyKeyDispatcherMultipleConsumers persistentDispatcher;

    final String topicName = "persistent://public/default/testTopic";
    final String subscriptionName = "testSubscription";
    private AtomicInteger consumerMockAvailablePermits;
    int retryBackoffInitialTimeInMs = 10;
    int retryBackoffMaxTimeInMs = 50;

    @BeforeMethod
    public void setup() throws Exception {
        configMock = mock(ServiceConfiguration.class);
        doReturn(true).when(configMock).isSubscriptionRedeliveryTrackerEnabled();
        doReturn(100).when(configMock).getDispatcherMaxReadBatchSize();
        doReturn(true).when(configMock).isSubscriptionKeySharedUseConsistentHashing();
        doReturn(20).when(configMock).getSubscriptionKeySharedConsistentHashingReplicaPoints();
        doReturn(false).when(configMock).isDispatcherDispatchMessagesInSubscriptionThread();
        doReturn(false).when(configMock).isAllowOverrideEntryFilters();
        doReturn(false).when(configMock).isDispatchThrottlingOnNonBacklogConsumerEnabled();
        doAnswer(invocation -> retryBackoffInitialTimeInMs).when(configMock).getDispatcherRetryBackoffInitialTimeInMs();
        doAnswer(invocation -> retryBackoffMaxTimeInMs).when(configMock).getDispatcherRetryBackoffMaxTimeInMs();
        pulsarMock = mock(PulsarService.class);
        doReturn(configMock).when(pulsarMock).getConfiguration();

        EntryFilterProvider mockEntryFilterProvider = mock(EntryFilterProvider.class);
        when(mockEntryFilterProvider.getBrokerEntryFilters()).thenReturn(Collections.emptyList());

        brokerMock = mock(BrokerService.class);
        doReturn(pulsarMock).when(brokerMock).pulsar();
        when(brokerMock.getEntryFilterProvider()).thenReturn(mockEntryFilterProvider);

        HierarchyTopicPolicies topicPolicies = new HierarchyTopicPolicies();
        topicPolicies.getMaxConsumersPerSubscription().updateBrokerValue(0);

        orderedExecutor = OrderedExecutor.newBuilder().build();
        doReturn(orderedExecutor).when(brokerMock).getTopicOrderedExecutor();

        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
        doReturn(eventLoopGroup).when(brokerMock).executor();
        doAnswer(invocation -> {
            orderedExecutor.execute(invocation.getArgument(0, Runnable.class));
            return null;
        }).when(eventLoopGroup).execute(any(Runnable.class));

        topicMock = mock(PersistentTopic.class);
        doReturn(brokerMock).when(topicMock).getBrokerService();
        doReturn(topicName).when(topicMock).getName();
        doReturn(topicPolicies).when(topicMock).getHierarchyTopicPolicies();

        ledgerMock = mock(ManagedLedgerImpl.class);
        doAnswer((invocationOnMock -> {
            final Position position = invocationOnMock.getArgument(0);
            if (position.getEntryId() > 0) {
                return PositionFactory.create(position.getLedgerId(), position.getEntryId() - 1);
            } else {
                fail("Undefined behavior on mock");
                return PositionFactory.EARLIEST;
            }
        })).when(ledgerMock).getPreviousPosition(any(Position.class));
        doAnswer((invocationOnMock -> {
            final Position position = invocationOnMock.getArgument(0);
            return PositionFactory.create(position.getLedgerId(),
                    position.getEntryId() < 0 ? 0 : position.getEntryId() + 1);
        })).when(ledgerMock).getNextValidPosition(any(Position.class));
        doAnswer((invocationOnMock -> {
            final Range<Position> range = invocationOnMock.getArgument(0);
            Position fromPosition = range.lowerEndpoint();
            boolean fromIncluded = range.lowerBoundType() == BoundType.CLOSED;
            Position toPosition = range.upperEndpoint();
            boolean toIncluded = range.upperBoundType() == BoundType.CLOSED;

            long count = 0;

            if (fromPosition.getLedgerId() == toPosition.getLedgerId()) {
                // If the 2 positions are in the same ledger
                count = toPosition.getEntryId() - fromPosition.getEntryId() - 1;
                count += fromIncluded ? 1 : 0;
                count += toIncluded ? 1 : 0;
            } else {
                fail("Undefined behavior on mock");
            }
            return count;
        })).when(ledgerMock).getNumberOfEntries(any());

        cursorMock = mock(ManagedCursorImpl.class);
        doReturn(null).when(cursorMock).getLastIndividualDeletedRange();
        doReturn(subscriptionName).when(cursorMock).getName();
        doReturn(ledgerMock).when(cursorMock).getManagedLedger();
        doAnswer(invocation -> {
            int max = invocation.getArgument(0);
            return max;
        }).when(cursorMock).applyMaxSizeCap(anyInt(), anyLong());

        consumerMock = createMockConsumer();
        EventExecutor eventExecutor = mock(EventExecutor.class);
        doAnswer(invocation -> {
            orderedExecutor.execute(invocation.getArgument(0, Runnable.class));
            return null;
        }).when(eventExecutor).execute(any(Runnable.class));
        doReturn(false).when(eventExecutor).inEventLoop();
        succeededFuture = new SucceededFuture<>(eventExecutor, null);
        doReturn("consumer1").when(consumerMock).consumerName();
        consumerMockAvailablePermits = new AtomicInteger(1000);
        doAnswer(invocation -> consumerMockAvailablePermits.get()).when(consumerMock).getAvailablePermits();
        doReturn(true).when(consumerMock).isWritable();
        mockSendMessages(consumerMock, null);

        subscriptionMock = mock(PersistentSubscription.class);
        when(subscriptionMock.getTopic()).thenReturn(topicMock);
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT));
    }

    private void mockSendMessages(Consumer consumerMock, java.util.function.Consumer<List<Entry>> entryConsumer) {
        doAnswer(invocation -> {
            List<Entry> entries = invocation.getArgument(0);
            if (entryConsumer != null) {
                entryConsumer.accept(entries);
            }
            entries.stream().filter(Objects::nonNull).forEach(Entry::release);
            return succeededFuture;
        }).when(consumerMock).sendMessages(
                anyList(),
                any(EntryBatchSizes.class),
                any(EntryBatchIndexesAcks.class),
                anyInt(),
                anyLong(),
                anyLong(),
                any(RedeliveryTracker.class)
        );
    }

    protected static Consumer createMockConsumer() {
        Consumer consumerMock = mock(Consumer.class);
        TransportCnx transportCnx = mock(TransportCnx.class);
        doReturn(transportCnx).when(consumerMock).cnx();
        doReturn(true).when(transportCnx).isActive();
        doReturn(100).when(consumerMock).getMaxUnackedMessages();
        doReturn(1).when(consumerMock).getAvgMessagesPerEntry();
        PendingAcksMap pendingAcksMap = mock(PendingAcksMap.class);
        doReturn(pendingAcksMap).when(consumerMock).getPendingAcks();
        return consumerMock;
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (persistentDispatcher != null && !persistentDispatcher.isClosed()) {
            persistentDispatcher.close();
        }
        if (orderedExecutor != null) {
            orderedExecutor.shutdownNow();
            orderedExecutor = null;
        }
    }

    @Test(timeOut = 10000)
    public void testAddConsumerWhenClosed() throws Exception {
        persistentDispatcher.close().get();
        Consumer consumer = createMockConsumer();
        persistentDispatcher.addConsumer(consumer).join();
        verify(consumer, times(1)).disconnect();
        assertEquals(0, persistentDispatcher.getConsumers().size());
        assertTrue(persistentDispatcher.getSelector().getConsumerKeyHashRanges().isEmpty());
    }

    @Test(timeOut = 30_000)
    public void testMarkDeleteCleanupDoesNotLeavePhantomStickyKeyHash() throws Exception {
        int stickyKeyHash = 123;
        ConcurrentLongLongHashMap refCounts = ConcurrentLongLongHashMap.newBuilder()
                .concurrencyLevel(2).expectedItems(128).autoShrink(true).build();
        CountDownLatch incrementRead = new CountDownLatch(1);
        CountDownLatch finishIncrement = new CountDownLatch(1);
        AtomicBoolean pauseIncrement = new AtomicBoolean();
        AtomicReference<Thread> cleanupThread = new AtomicReference<>();
        ExecutorService executor = Executors.newFixedThreadPool(2,
                new DefaultThreadFactory("redelivery-hash-test"));
        // Stub the cursor once, before the dispatcher starts reading: each mark-delete move schedules a read that calls
        // cursorMock.isClosed() on another thread, and Mockito takes a call from any thread that lands in a
        // doReturn(...).when(cursorMock) stubbing as the stubbed call.
        AtomicReference<Position> markDeletePosition = new AtomicReference<>();
        doAnswer(invocation -> markDeletePosition.get()).when(cursorMock).getMarkDeletedPosition();

        persistentDispatcher.close().join();
        // Preserve the real map operations and pause only between the increment's get and put.
        try (MockedConstruction<ConcurrentLongLongHashMap> construction = mockConstruction(
                ConcurrentLongLongHashMap.class, withSettings().defaultAnswer(delegatesTo(refCounts)),
                (map, context) -> doAnswer(invocation -> {
                    long count = refCounts.get(stickyKeyHash);
                    if (pauseIncrement.compareAndSet(true, false)) {
                        incrementRead.countDown();
                        assertThat(finishIncrement.await(10, TimeUnit.SECONDS)).isTrue();
                    }
                    return count;
                }).when(map).get(stickyKeyHash))) {
            try {
                persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                        topicMock, cursorMock, subscriptionMock, configMock,
                        new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT));
                PersistentStickyKeyDispatcherMultipleConsumers dispatcher = persistentDispatcher;
                assertThat(construction.constructed()).hasSize(1);
                assertThat(dispatcher.addMessageToReplay(1, 1, stickyKeyHash)).isTrue();
                assertThat(refCounts.get(stickyKeyHash)).isEqualTo(1);

                markDeletePosition.set(PositionFactory.create(1, 1));
                pauseIncrement.set(true);
                var addition = executor.submit(() -> dispatcher.addMessageToReplay(1, 2, stickyKeyHash));
                assertThat(incrementRead.await(10, TimeUnit.SECONDS)).isTrue();
                var cleanup = executor.submit(() -> {
                    cleanupThread.set(Thread.currentThread());
                    dispatcher.markDeletePositionMoveForward();
                });
                // Before the fix cleanup completes during the paused increment. With the fix it waits
                // on the same dispatcher monitor, so release the increment once that is established.
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                    if (cleanup.isDone()) {
                        return true;
                    }
                    Thread thread = cleanupThread.get();
                    ThreadInfo info = thread == null ? null
                            : ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
                    return info != null && info.getThreadState() == Thread.State.BLOCKED
                            && info.getLockInfo() != null
                            && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(dispatcher);
                });
                finishIncrement.countDown();
                assertThat(addition.get(10, TimeUnit.SECONDS)).isTrue();
                cleanup.get(10, TimeUnit.SECONDS);
                assertThat(dispatcher.redeliveryMessages.size()).isEqualTo(1);
                long countAfterConcurrentUpdate = refCounts.get(stickyKeyHash);

                markDeletePosition.set(PositionFactory.create(1, 2));
                dispatcher.markDeletePositionMoveForward();
                assertThat(dispatcher.redeliveryMessages.isEmpty()).isTrue();
                assertThat(dispatcher.redeliveryMessages.containsStickyKeyHash(stickyKeyHash))
                        .as("no phantom hash after replay is empty; count after concurrent update=%s, final count=%s",
                                countAfterConcurrentUpdate, refCounts.get(stickyKeyHash))
                        .isFalse();
            } finally {
                finishIncrement.countDown();
                executor.shutdownNow();
                assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test(timeOut = 10000)
    public void testMarkDeletePreservesDrainingHashUntilAckAndClose() throws Exception {
        AtomicReference<Position> markDelete = new AtomicReference<>();
        doAnswer(invocation -> markDelete.get()).when(cursorMock).getMarkDeletedPosition();
        doReturn(pulsarMock).when(brokerMock).getPulsar();
        Consumer owner = new Consumer(subscriptionMock, SubType.Key_Shared, topicName, 1, 0, "owner", false,
                consumerMock.cnx(), "role", null, false,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT), null, 0);
        persistentDispatcher.addConsumer(owner).join();
        PendingAcksMap pending = owner.getPendingAcks();
        int hash = 123;
        assertThat(pending.addPendingAckIfAllowed(1, 1, 1, hash)).isTrue();
        assertThat(pending.addPendingAckIfAllowed(1, 2, 1, hash)).isTrue();

        // Reassignment registers one draining reference per pending entry on the old owner.
        var tracker = persistentDispatcher.getDrainingHashesTracker();
        tracker.addEntry(owner, hash);
        tracker.addEntry(owner, hash);
        Consumer next = createMockConsumer();
        assertThat(persistentDispatcher.addMessageToReplay(1, 0, hash)).isTrue();
        markDelete.set(PositionFactory.create(1, 2));
        persistentDispatcher.markDeletePositionMoveForward();
        assertThat(persistentDispatcher.redeliveryMessages.isEmpty()).isTrue();
        assertThat(pending.size()).isEqualTo(2);
        assertThat(tracker.shouldBlockStickyKeyHash(next, hash)).isTrue();

        assertThat(pending.remove(1, 1)).isTrue();
        assertThat(tracker.shouldBlockStickyKeyHash(next, hash)).isTrue();
        pending.forEachAndClose((ledgerId, entryId, remainingUnacked, stickyKeyHash) -> { });
        assertThat(tracker.getEntry(hash)).isNull();
        assertThat(tracker.shouldBlockStickyKeyHash(next, hash)).isFalse();
    }

    /**
     * Removing the last consumer debits its unacked messages but leaves its pending acks in place. A concurrent
     * mark-delete cleanup that releases those pending acks must not debit the same messages again.
     */
    @Test(timeOut = 30_000)
    public void testMarkDeleteCleanupDoesNotDebitConsumerRemovedConcurrently() throws Exception {
        // Pending-ack cleanup on mark-delete only runs when draining is disabled.
        persistentDispatcher.close().join();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT).setAllowOutOfOrderDelivery(true));
        Consumer consumer = createMockConsumer();
        persistentDispatcher.addConsumer(consumer).join();
        // the consumer holds one pending ack, counted in both the consumer's and the dispatcher's unacked messages
        AtomicInteger consumerUnacked = new AtomicInteger(1);
        AtomicBoolean pendingAckPresent = new AtomicBoolean(true);
        doAnswer(invocation -> consumerUnacked.get()).when(consumer).getUnackedMessages();
        persistentDispatcher.addUnAckedMessages(1);

        CountDownLatch cleanupStarted = new CountDownLatch(1);
        AtomicReference<Thread> removalThread = new AtomicReference<>();
        AtomicReference<java.util.concurrent.Future<?>> removal = new AtomicReference<>();
        doAnswer(invocation -> {
            cleanupStarted.countDown();
            // Before the fix the removal completes while the cleanup is in progress. With the fix it waits on the
            // dispatcher monitor that the cleanup holds, so continue once that is established.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                java.util.concurrent.Future<?> removalFuture = removal.get();
                if (removalFuture != null && removalFuture.isDone()) {
                    return true;
                }
                Thread thread = removalThread.get();
                ThreadInfo info = thread == null ? null
                        : ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
                return info != null && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockInfo() != null
                        && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(persistentDispatcher);
            });
            // as the real consumer does, release the pending ack and debit it through the subscription
            if (pendingAckPresent.compareAndSet(true, false)) {
                consumerUnacked.decrementAndGet();
                persistentDispatcher.addUnAckedMessages(-1);
            }
            return null;
        }).when(consumer).removePendingAcksUpToPositionAndDecrementUnacked(anyLong(), anyLong());
        doReturn(PositionFactory.create(1, 1)).when(cursorMock).getMarkDeletedPosition();

        ExecutorService executor = Executors.newFixedThreadPool(2,
                new DefaultThreadFactory("cleanup-removal-test"));
        try {
            var cleanup = executor.submit(() -> persistentDispatcher.markDeletePositionMoveForward());
            assertThat(cleanupStarted.await(10, TimeUnit.SECONDS)).isTrue();
            removal.set(executor.submit(() -> {
                removalThread.set(Thread.currentThread());
                persistentDispatcher.removeConsumer(consumer);
                return null;
            }));
            cleanup.get(10, TimeUnit.SECONDS);
            removal.get().get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        }

        assertThat(persistentDispatcher.getTotalUnackedMessages()).isZero();
    }

    @Test
    public void testSendMarkerMessage() {
        try {
            persistentDispatcher.addConsumer(consumerMock).join();
            persistentDispatcher.consumerFlow(consumerMock, 1000);
        } catch (Exception e) {
            fail("Failed to add mock consumer", e);
        }

        List<Entry> entries = new ArrayList<>();
        ByteBuf markerMessage = Markers.newReplicatedSubscriptionsSnapshotRequest("testSnapshotId",
                "testSourceCluster");
        entries.add(EntryImpl.create(1, 1, markerMessage));
        markerMessage.release();
        entries.add(createEntry(1, 2, "message1", 1));
        entries.add(createEntry(1, 3, "message2", 2));
        entries.add(createEntry(1, 4, "message3", 3));
        entries.add(createEntry(1, 5, "message4", 4));
        entries.add(createEntry(1, 6, "message5", 5));

        try {
            persistentDispatcher.readEntriesComplete(copyEntries(entries),
                    PersistentStickyKeyDispatcherMultipleConsumers.ReadType.Normal);
        } catch (Exception e) {
            fail("Failed to readEntriesComplete.", e);
        }

        Awaitility.await().untilAsserted(() -> {
            ArgumentCaptor<Integer> totalMessagesCaptor = ArgumentCaptor.forClass(Integer.class);
            verify(consumerMock, times(1)).sendMessages(
                    anyList(),
                    any(EntryBatchSizes.class),
                    any(EntryBatchIndexesAcks.class),
                    totalMessagesCaptor.capture(),
                    anyLong(),
                    anyLong(),
                    any(RedeliveryTracker.class)
            );

            List<Integer> allTotalMessagesCaptor = totalMessagesCaptor.getAllValues();
            Assert.assertEquals(allTotalMessagesCaptor.get(0).intValue(), 5);
        });

        entries.forEach(Entry::release);
    }

    private static List<Entry> copyEntries(List<Entry> entries) {
        return entries.stream().map(entry -> EntryImpl.create((EntryImpl) entry))
                .collect(Collectors.toList());
    }

    @Test(timeOut = 10000)
    public void testSendMessage() {
        KeySharedMeta keySharedMeta = new KeySharedMeta().setKeySharedMode(KeySharedMode.STICKY);
        PersistentStickyKeyDispatcherMultipleConsumers persistentDispatcher =
                new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock, keySharedMeta);
        try {
            keySharedMeta.addHashRange()
                    .setStart(0)
                    .setEnd(9);

            Consumer consumerMock = createMockConsumer();
            doReturn(keySharedMeta).when(consumerMock).getKeySharedMeta();
            mockSendMessages(consumerMock, null);
            persistentDispatcher.addConsumer(consumerMock).join();
            persistentDispatcher.consumerFlow(consumerMock, 1000);
        } catch (Exception e) {
            fail("Failed to add mock consumer", e);
        }

        List<Entry> entries = new ArrayList<>();
        entries.add(createEntry(1, 1, "message1", 1));
        entries.add(createEntry(1, 2, "message2", 2));

        try {
            //Should success,see issue #8960
            persistentDispatcher.readEntriesComplete(copyEntries(entries),
                    PersistentStickyKeyDispatcherMultipleConsumers.ReadType.Normal);
        } catch (Exception e) {
            fail("Failed to readEntriesComplete.", e);
        }

        entries.forEach(Entry::release);
    }

    @Test
    public void testSkipRedeliverTemporally() throws InterruptedException {
        // add first consumer
        persistentDispatcher.addConsumer(consumerMock).join();
        // add slow consumer
        final Consumer slowConsumerMock = createMockConsumer();
        doReturn("consumer2").when(slowConsumerMock).consumerName();
        AtomicInteger slowConsumerAvailablePermits = new AtomicInteger(0);
        doAnswer(invocation -> {
            return slowConsumerAvailablePermits.get();
        }).when(slowConsumerMock).getAvailablePermits();
        persistentDispatcher.addConsumer(slowConsumerMock).join();

        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        String keyForConsumer = generateKeyForConsumer(selector, consumerMock);
        String keyForSlowConsumer = generateKeyForConsumer(selector, slowConsumerMock);

        Set<Position> alreadySent = new ConcurrentSkipListSet<>();

        final List<Entry> allEntries = new ArrayList<>();
        allEntries.add(createEntry(1, 1, "message1", 1, keyForSlowConsumer));
        allEntries.add(createEntry(1, 2, "message2", 2, keyForSlowConsumer));
        allEntries.add(createEntry(1, 3, "message3", 3, keyForConsumer));

        // add first entry to redeliver initially
        final List<Entry> redeliverEntries = new ArrayList<>();
        redeliverEntries.add(allEntries.get(0));

        try {
            Field totalAvailablePermitsField =
                    PersistentDispatcherMultipleConsumers.class.getDeclaredField("totalAvailablePermits");
            totalAvailablePermitsField.setAccessible(true);
            totalAvailablePermitsField.set(persistentDispatcher, 1000);
        } catch (Exception e) {
            fail("Failed to set to field", e);
        }

        // Mock Cursor#asyncReplayEntries
        doAnswer(invocationOnMock -> {
            Set<Position> positionsArg = invocationOnMock.getArgument(0);
            Set<Position> positions = new TreeSet<>(positionsArg);
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> entry.getLedgerId() != -1 && positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            callback.readEntriesComplete(copyEntries(entries), ctx);
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        // Simulate real cursor behavior: track read position so entries are only returned once
        // by normal reads (subsequent access must go through asyncReplayEntries).
        // When no new entries are available, don't call the callback (simulating "OrWait" behavior).
        Set<Position> normalReadReturned = new ConcurrentSkipListSet<>();
        doAnswer(invocationOnMock -> {
            int maxEntries = invocationOnMock.getArgument(0);
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(2);
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> entry.getLedgerId() != -1
                            && !normalReadReturned.contains(entry.getPosition()))
                    .limit(maxEntries)
                    .toList();
            if (entries.isEmpty()) {
                // No new entries available - simulate "wait" by not calling callback
                return null;
            }
            entries.forEach(e -> normalReadReturned.add(e.getPosition()));
            Object ctx = invocationOnMock.getArgument(3);
            callback.readEntriesComplete(copyEntries(entries), ctx);
            return null;
        }).when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        doReturn(true).when(slowConsumerMock).isWritable();
        CountDownLatch message3Sent = new CountDownLatch(1);
        mockSendMessages(consumerMock, entries -> {
            entries.forEach(entry -> {
                alreadySent.add(entry.getPosition());
            });
            boolean message3Found = entries.stream()
                    .anyMatch(entry -> entry.getLedgerId() == 1 && entry.getEntryId() == 3);
            if (message3Found) {
                message3Sent.countDown();
            }
        });
        CountDownLatch slowConsumerMessagesSent = new CountDownLatch(2);
        mockSendMessages(slowConsumerMock, entries -> {
            entries.forEach(entry -> {
                alreadySent.add(entry.getPosition());
                slowConsumerMessagesSent.countDown();
            });
        });

        // add entries to redeliver
        redeliverEntries.forEach(entry -> {
            // add extra retain since addEntryToReplay will release it
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        });

        // trigger readMoreEntries, will handle redelivery logic and skip slow consumer
        persistentDispatcher.readMoreEntriesAsync();

        assertTrue(message3Sent.await(5, TimeUnit.SECONDS));

        // verify that slow consumer messages are not sent before message3 to "consumer"
        assertEquals(slowConsumerMessagesSent.getCount(), 2);

        // set permits to 2
        slowConsumerAvailablePermits.set(2);

        // Trigger a new read cycle so the dispatcher can do a replay read to deliver
        // messages to the slow consumer. In production, this would be triggered by
        // consumerFlow when the consumer sends more permits.
        persistentDispatcher.readMoreEntriesAsync();

        // now wait for slow consumer messages since there are permits
        assertTrue(slowConsumerMessagesSent.await(5, TimeUnit.SECONDS));

        allEntries.forEach(Entry::release);
    }

    @DataProvider(name = "allowOutOfOrderDelivery")
    private Object[][] allowOutOfOrderDelivery() {
        return new Object[][] { { false }, { true } };
    }

    /**
     * Reproduces the dispatch stall behind the flaky
     * KeySharedSubscriptionTest.testContinueDispatchMessagesWhenMessageDelayed (issue #21554).
     *
     * When a replay read gets fully discarded (for example because the target consumer ran out of permits while
     * the read was in flight) and the cursor has no more entries, engaging the "look ahead" mode made the follow-up
     * read skip the replay queue and issue a normal read that waits at the end of the topic for new entries. Messages
     * in the replay queue for consumers with available permits were then stuck until an unrelated event, such as a
     * consumer flow request, triggered another read.
     */
    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 30000)
    public void testLookAheadNotEngagedWhenCursorHasNoMoreEntries(boolean allowOutOfOrderDelivery) throws Exception {
        persistentDispatcher.close();

        // the mocked executor doesn't support schedule(), so run the rescheduled read directly
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)
                        .setAllowOutOfOrderDelivery(allowOutOfOrderDelivery)) {
            @Override
            protected void reScheduleReadInMs(long readAfterMs) {
                orderedExecutor.execute(this::readMoreEntries);
            }
        };

        // consumer1 has available permits at all times
        persistentDispatcher.addConsumer(consumerMock).join();

        // the slow consumer initially has 2 permits
        final Consumer slowConsumerMock = createMockConsumer();
        doReturn("consumer2").when(slowConsumerMock).consumerName();
        doReturn(true).when(slowConsumerMock).isWritable();
        AtomicInteger slowConsumerAvailablePermits = new AtomicInteger(2);
        doAnswer(invocation -> slowConsumerAvailablePermits.get()).when(slowConsumerMock).getAvailablePermits();
        persistentDispatcher.addConsumer(slowConsumerMock).join();

        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        String keyForConsumer1 = generateKeyForConsumer(selector, consumerMock);
        String keyForSlowConsumer = generateKeyForConsumer(selector, slowConsumerMock);

        final Entry entry1 = createEntry(1, 1, "message1", 1, keyForSlowConsumer);
        final Entry entry2 = createEntry(1, 2, "message2", 2, keyForSlowConsumer);
        final Entry entry3 = createEntry(1, 3, "message3", 3, keyForConsumer1);
        final List<Entry> allEntries = List.of(entry1, entry2, entry3);

        // the cursor has no more entries; a normal read would wait for new entries without completing
        doReturn(false).when(cursorMock).hasMoreEntries();
        doAnswer(invocationOnMock -> null)
                .when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        // Mock Cursor#asyncReplayEntries. While the first replay read is in flight, the slow consumer runs out of
        // permits and a message for consumer1 becomes replayable. This mirrors the delayed delivery tracker feeding
        // messages to the replay queue while dispatching is in progress.
        doAnswer(invocationOnMock -> {
            Set<Position> positionsArg = invocationOnMock.getArgument(0);
            Set<Position> positions = new TreeSet<>(positionsArg);
            if (!positions.contains(entry3.getPosition())) {
                slowConsumerAvailablePermits.set(0);
                // add extra retain since addEntryToReplay will release it
                ((EntryImpl) entry3).retain();
                persistentDispatcher.addEntryToReplay(entry3);
            }
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            callback.readEntriesComplete(copyEntries(entries), ctx);
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        CountDownLatch consumer1ReceivedMessage3 = new CountDownLatch(1);
        mockSendMessages(consumerMock, entries -> {
            boolean message3Found = entries.stream()
                    .anyMatch(entry -> entry.getPosition().equals(entry3.getPosition()));
            if (message3Found) {
                consumer1ReceivedMessage3.countDown();
            }
        });
        mockSendMessages(slowConsumerMock, entries -> { });

        // seed the replay queue with the slow consumer's entries
        for (Entry entry : List.of(entry1, entry2)) {
            // add extra retain since addEntryToReplay will release it
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        }

        // trigger the replay read. The batch gets fully discarded since the slow consumer runs out of permits while
        // the read is in flight. The message for consumer1 that was added to the replay queue in the meantime must
        // get dispatched by the follow-up read instead of the dispatcher parking a normal read at the end of the
        // topic.
        persistentDispatcher.readMoreEntries();

        assertTrue(consumer1ReceivedMessage3.await(5, TimeUnit.SECONDS),
                "The replayed message for consumer1 with available permits should have been dispatched");

        allEntries.forEach(Entry::release);
    }

    @Test(timeOut = 10000)
    public void testOutOfOrderReplayFilterDoesNotSpendReadBudgetOnConsumerWithoutPermits() {
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)
                        .setAllowOutOfOrderDelivery(true));

        persistentDispatcher.addConsumer(consumerMock).join();

        Consumer slowConsumer = createMockConsumer();
        doReturn("consumer2").when(slowConsumer).consumerName();
        doReturn(0).when(slowConsumer).getAvailablePermits();
        persistentDispatcher.addConsumer(slowConsumer).join();

        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        String keyForConsumer = generateKeyForConsumer(selector, consumerMock);
        String keyForSlowConsumer = generateKeyForConsumer(selector, slowConsumer);
        Entry entry1 = createEntry(1, 1, "message1", 1, keyForSlowConsumer);
        Entry entry2 = createEntry(1, 2, "message2", 2, keyForSlowConsumer);
        Entry entry3 = createEntry(1, 3, "message3", 3, keyForConsumer);
        List<Entry> entries = List.of(entry1, entry2, entry3);

        try {
            for (Entry entry : entries) {
                ((EntryImpl) entry).retain();
                persistentDispatcher.addEntryToReplay(entry);
            }

            Set<Position> positions = persistentDispatcher.getMessagesToReplayNow(1, Long.MAX_VALUE);
            assertThat(positions).containsExactly(entry3.getPosition());
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test(timeOut = 10000)
    public void testGetMessagesToReplayNowSkipsSizeCapWithNothingToReplay() {
        persistentDispatcher.addConsumer(consumerMock).join();
        clearInvocations(cursorMock);
        // nothing to replay: the size cap isn't estimated, the normal read estimates it
        assertThat(persistentDispatcher.getMessagesToReplayNow(10, 1000)).isEmpty();
        verify(cursorMock, never()).applyMaxSizeCap(anyInt(), anyLong());

        String key = generateKeyForConsumer(persistentDispatcher.getSelector(), consumerMock);
        EntryImpl entry = createEntry(1, 1, "message1", 1, key);
        try {
            entry.retain();
            persistentDispatcher.addEntryToReplay(entry);
            assertThat(persistentDispatcher.getMessagesToReplayNow(10, 1000)).containsExactly(entry.getPosition());
            verify(cursorMock).applyMaxSizeCap(10, 1000);
        } finally {
            entry.release();
        }
    }

    @Test(timeOut = 10000)
    public void testGetMessagesToReplayNowChecksDelayedTrackerOnce() {
        DelayedDeliveryTracker trackerMock = mock(DelayedDeliveryTracker.class);
        DelayedDeliveryTrackerFactory trackerFactoryMock = mock(DelayedDeliveryTrackerFactory.class);
        doReturn(CompletableFuture.completedFuture(trackerMock)).when(trackerFactoryMock).newTrackerAsync(any());
        doReturn(trackerFactoryMock).when(brokerMock).getDelayedDeliveryTrackerFactory();
        doReturn(true).when(topicMock).isDelayedDeliveryEnabled();
        doReturn(true).when(trackerMock).addMessage(anyLong(), anyLong(), anyLong());
        persistentDispatcher.addConsumer(consumerMock).join();
        assertTrue(persistentDispatcher.trackDelayedDelivery(1, 1,
                new MessageMetadata().setDeliverAtTime(System.currentTimeMillis() + 60_000)));
        clearInvocations(cursorMock);

        // no delayed messages available: availability is checked once, the timer is kept, and the size cap isn't
        // estimated
        doReturn(false).when(trackerMock).hasMessageAvailable();
        assertThat(persistentDispatcher.getMessagesToReplayNow(10, 1000)).isEmpty();
        verify(trackerMock, times(1)).hasMessageAvailable();
        verify(trackerMock, never()).getScheduledMessages(anyInt());
        verify(cursorMock, never()).applyMaxSizeCap(anyInt(), anyLong());

        // a delayed message is available: the size cap is estimated and bounds the scheduled messages
        clearInvocations(trackerMock);
        Position position = PositionFactory.create(1, 1);
        doReturn(true).when(trackerMock).hasMessageAvailable();
        doReturn(new TreeSet<>(List.of(position))).when(trackerMock).getScheduledMessages(anyInt());
        assertThat(persistentDispatcher.getMessagesToReplayNow(10, 1000)).containsExactly(position);
        verify(trackerMock, times(1)).hasMessageAvailable();
        verify(cursorMock).applyMaxSizeCap(10, 1000);
        verify(trackerMock).getScheduledMessages(10);
    }

    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 10000)
    public void testReplaySkipsUnwritableConsumerWithPermits(boolean allowOutOfOrderDelivery) {
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)
                        .setAllowOutOfOrderDelivery(allowOutOfOrderDelivery));
        persistentDispatcher.addConsumer(consumerMock).join();
        Consumer slowConsumer = createMockConsumer();
        doReturn("consumer2").when(slowConsumer).consumerName();
        doReturn(1000).when(slowConsumer).getAvailablePermits();
        doReturn(false).when(slowConsumer).isWritable();
        persistentDispatcher.addConsumer(slowConsumer).join();
        String fastKey = generateKeyForConsumer(persistentDispatcher.getSelector(), consumerMock);
        String slowKey = generateKeyForConsumer(persistentDispatcher.getSelector(), slowConsumer);
        persistentDispatcher.addEntryToReplay(createEntry(1, 1, "slow", 1, slowKey));
        persistentDispatcher.addEntryToReplay(createEntry(1, 2, "fast", 2, fastKey));

        assertThat(persistentDispatcher.getMessagesToReplayNow(1, Long.MAX_VALUE))
                .containsExactly(PositionFactory.create(1, 2));
        doReturn(true).when(slowConsumer).isWritable();
        assertThat(persistentDispatcher.getMessagesToReplayNow(1, Long.MAX_VALUE))
                .containsExactly(PositionFactory.create(1, 1));
    }

    @DataProvider(name = "avgMessagesPerEntry")
    public Object[][] avgMessagesPerEntry() {
        return new Object[][] {{2}, {10}, {Integer.MAX_VALUE}};
    }

    @Test(dataProvider = "avgMessagesPerEntry", timeOut = 10000)
    public void testDispatchDoesNotOverflowWithMaxUnackedMessagesAtIntMax(int avgMessagesPerEntry) throws Exception {
        doReturn(Integer.MAX_VALUE).when(consumerMock).getMaxUnackedMessages();
        doReturn(avgMessagesPerEntry).when(consumerMock).getAvgMessagesPerEntry();
        persistentDispatcher.addConsumer(consumerMock).join();
        String key = generateKeyForConsumer(persistentDispatcher.getSelector(), consumerMock);
        persistentDispatcher.readEntriesComplete(new ArrayList<>(List.of(
                        createEntry(1, 1, "msg", 1, key))),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        verify(consumerMock).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        assertThat(persistentDispatcher.redeliveryMessages.size()).isZero();
    }

    @Test(timeOut = 10000)
    public void testSlowWriteDoesNotBlockOtherConsumers() throws Exception {
        succeededFuture = ImmediateEventExecutor.INSTANCE.newSucceededFuture(null);
        EventLoopGroup brokerExecutor = brokerMock.executor();
        ArrayDeque<Runnable> readyTasks = new ArrayDeque<>();
        doAnswer(inv -> {
            readyTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).execute(any(Runnable.class));
        Consumer slowConsumer = createMockConsumer();
        doReturn("slow-consumer").when(slowConsumer).consumerName();
        doReturn(1000).when(slowConsumer).getAvailablePermits();
        doReturn(true).when(slowConsumer).isWritable();
        Promise<Void> slowWrite = ImmediateEventExecutor.INSTANCE.newPromise();
        doAnswer(inv -> {
            List<Entry> entries = inv.getArgument(0);
            entries.stream().filter(Objects::nonNull).forEach(Entry::release);
            // The selected batch fills this socket, but its write promise remains incomplete.
            doReturn(false).when(slowConsumer).isWritable();
            return slowWrite;
        }).when(slowConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        persistentDispatcher.addConsumer(consumerMock).join();
        persistentDispatcher.addConsumer(slowConsumer).join();
        persistentDispatcher.totalAvailablePermits = 2000;
        String fastKey = generateKeyForConsumer(persistentDispatcher.getSelector(), consumerMock);
        String slowKey = generateKeyForConsumer(persistentDispatcher.getSelector(), slowConsumer);
        try {
            persistentDispatcher.readEntriesComplete(new ArrayList<>(List.of(
                    createEntry(1, 1, "fast", 1, fastKey), createEntry(1, 2, "slow", 2, slowKey))),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
            verify(consumerMock).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            verify(slowConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            assertThat(slowWrite.isDone()).isFalse();
            // Another bounded read can serve the writable consumer without waiting for the slow socket.
            assertThat(readyTasks).hasSize(1);
            readyTasks.remove().run();
            verify(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            slowWrite.trySuccess(null);
        }
    }

    @Test(timeOut = 10000)
    public void testSlowWriteOfWholeBatchDoesNotBlockOtherConsumers() throws Exception {
        succeededFuture = ImmediateEventExecutor.INSTANCE.newSucceededFuture(null);
        EventLoopGroup brokerExecutor = brokerMock.executor();
        ArrayDeque<Runnable> readyTasks = new ArrayDeque<>();
        doAnswer(inv -> {
            readyTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).execute(any(Runnable.class));
        Consumer slowConsumer = createMockConsumer();
        doReturn("slow-consumer").when(slowConsumer).consumerName();
        doReturn(1000).when(slowConsumer).getAvailablePermits();
        // The pending bytes stay below the high watermark: no writability change will resume dispatch.
        doReturn(true).when(slowConsumer).isWritable();
        Promise<Void> slowWrite = ImmediateEventExecutor.INSTANCE.newPromise();
        doAnswer(inv -> {
            List<Entry> entries = inv.getArgument(0);
            entries.stream().filter(Objects::nonNull).forEach(Entry::release);
            return slowWrite;
        }).when(slowConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        persistentDispatcher.addConsumer(consumerMock).join();
        persistentDispatcher.addConsumer(slowConsumer).join();
        persistentDispatcher.totalAvailablePermits = 2000;
        String slowKey = generateKeyForConsumer(persistentDispatcher.getSelector(), slowConsumer);
        try {
            // Every entry of this read belongs to the slow consumer, so no other write completes.
            persistentDispatcher.readEntriesComplete(new ArrayList<>(List.of(
                    createEntry(1, 1, "slow", 1, slowKey), createEntry(1, 2, "slow", 2, slowKey))),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
            verify(slowConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            verify(consumerMock, never()).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(),
                    any());
            assertThat(slowWrite.isDone()).isFalse();
            while (!readyTasks.isEmpty()) {
                readyTasks.remove().run();
            }
            // The writable consumer's entries come from a read that doesn't wait for the slow socket.
            verify(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            slowWrite.trySuccess(null);
        }
    }

    @Test(timeOut = 10000)
    public void testPendingWritesToAllConsumersDeferNextReadUntilOneCompletes() throws Exception {
        EventLoopGroup brokerExecutor = brokerMock.executor();
        ArrayDeque<Runnable> readyTasks = new ArrayDeque<>();
        doAnswer(inv -> {
            readyTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).execute(any(Runnable.class));
        Promise<Void> firstWrite = ImmediateEventExecutor.INSTANCE.newPromise();
        doAnswer(inv -> {
            List<Entry> entries = inv.getArgument(0);
            entries.stream().filter(Objects::nonNull).forEach(Entry::release);
            return firstWrite;
        }).when(consumerMock).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        Consumer secondConsumer = createMockConsumer();
        doReturn("second-consumer").when(secondConsumer).consumerName();
        doReturn(1000).when(secondConsumer).getAvailablePermits();
        doReturn(true).when(secondConsumer).isWritable();
        Promise<Void> secondWrite = ImmediateEventExecutor.INSTANCE.newPromise();
        doAnswer(inv -> {
            List<Entry> entries = inv.getArgument(0);
            entries.stream().filter(Objects::nonNull).forEach(Entry::release);
            return secondWrite;
        }).when(secondConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        persistentDispatcher.addConsumer(consumerMock).join();
        persistentDispatcher.addConsumer(secondConsumer).join();
        persistentDispatcher.totalAvailablePermits = 2000;
        String firstKey = generateKeyForConsumer(persistentDispatcher.getSelector(), consumerMock);
        String secondKey = generateKeyForConsumer(persistentDispatcher.getSelector(), secondConsumer);
        try {
            persistentDispatcher.readEntriesComplete(new ArrayList<>(List.of(
                    createEntry(1, 1, "first", 1, firstKey), createEntry(1, 2, "second", 2, secondKey))),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
            verify(consumerMock).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            verify(secondConsumer).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            while (!readyTasks.isEmpty()) {
                readyTasks.remove().run();
            }
            // Every eligible consumer received entries: the next read waits for a write to complete.
            verify(cursorMock, never()).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(),
                    any());
            firstWrite.setSuccess(null);
            while (!readyTasks.isEmpty()) {
                readyTasks.remove().run();
            }
            verify(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            firstWrite.trySuccess(null);
            secondWrite.trySuccess(null);
        }
    }

    @Test(timeOut = 10000)
    public void testOutOfOrderReplayFilterIncludesPositionWithoutStickyKeyHash() {
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)
                        .setAllowOutOfOrderDelivery(true));

        assertTrue(persistentDispatcher.addMessageToReplay(1, 1));

        Set<Position> positions = persistentDispatcher.getMessagesToReplayNow(1, Long.MAX_VALUE);
        assertThat(positions).containsExactly(PositionFactory.create(1, 1));
    }

    @Test(timeOut = 30000)
    public void testMessageRedelivery() throws Exception {
        final List<Position> actualEntriesToConsumer1 = new CopyOnWriteArrayList<>();
        final List<Position> actualEntriesToConsumer2 = new CopyOnWriteArrayList<>();

        final List<Position> expectedEntriesToConsumer1 = new CopyOnWriteArrayList<>();
        final List<Position> expectedEntriesToConsumer2 = new CopyOnWriteArrayList<>();

        final CountDownLatch remainingEntriesNum = new CountDownLatch(3);

        final Consumer consumer1 = createMockConsumer();
        doReturn("consumer1").when(consumer1).consumerName();
        // Change availablePermits of consumer1 to 0 and then back to normal
        when(consumer1.getAvailablePermits()).thenReturn(0).thenReturn(10);
        doReturn(true).when(consumer1).isWritable();
        mockSendMessages(consumer1, entries -> {
            for (Entry entry : entries) {
                actualEntriesToConsumer1.add(entry.getPosition());
                remainingEntriesNum.countDown();
            }
        });

        final Consumer consumer2 = createMockConsumer();
        doReturn("consumer2").when(consumer2).consumerName();
        when(consumer2.getAvailablePermits()).thenReturn(10);
        doReturn(true).when(consumer2).isWritable();
        mockSendMessages(consumer2, entries -> {
            for (Entry entry : entries) {
                actualEntriesToConsumer2.add(entry.getPosition());
                remainingEntriesNum.countDown();
            }
        });

        persistentDispatcher.addConsumer(consumer1).join();
        persistentDispatcher.addConsumer(consumer2).join();

        final Field totalAvailablePermitsField = PersistentDispatcherMultipleConsumers.class
                .getDeclaredField("totalAvailablePermits");
        totalAvailablePermitsField.setAccessible(true);
        totalAvailablePermitsField.set(persistentDispatcher, 1000);

        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();

        String keyForConsumer1 = generateKeyForConsumer(selector, consumer1);
        String keyForConsumer2 = generateKeyForConsumer(selector, consumer2);

        // Messages with key1 are routed to consumer1 and messages with key2 are routed to consumer2
        final List<Entry> allEntries = new ArrayList<>();
        allEntries.add(createEntry(1, 1, "message1", 1, keyForConsumer1));
        allEntries.add(createEntry(1, 2, "message2", 2, keyForConsumer1));
        allEntries.add(createEntry(1, 3, "message3", 3, keyForConsumer2));

        // add first entry to redeliver initially
        final List<Entry> redeliverEntries = new ArrayList<>();
        redeliverEntries.add(allEntries.get(0)); // message1

        expectedEntriesToConsumer1.add(allEntries.get(0).getPosition());
        expectedEntriesToConsumer1.add(allEntries.get(1).getPosition());
        expectedEntriesToConsumer2.add(allEntries.get(2).getPosition());

        // Mock Cursor#asyncReplayEntries
        doAnswer(invocationOnMock -> {
            Set<Position> positionsArg = invocationOnMock.getArgument(0);
            Set<Position> positions = new TreeSet<>(positionsArg);
            Set<Position> alreadyReceived = new TreeSet<>();
            alreadyReceived.addAll(actualEntriesToConsumer1);
            alreadyReceived.addAll(actualEntriesToConsumer2);
            List<Entry> entries = allEntries.stream().filter(entry -> entry.getLedgerId() != -1
                            && positions.contains(entry.getPosition())
                            && !alreadyReceived.contains(entry.getPosition()))
                    .collect(Collectors.toList());
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            callback.readEntriesComplete(copyEntries(entries), ctx);
            return alreadyReceived;
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        // Mock Cursor#asyncReadEntriesOrWait
        doAnswer(invocationOnMock -> {
            int maxEntries = invocationOnMock.getArgument(0);
            Set<Position> alreadyReceived = new TreeSet<>();
            alreadyReceived.addAll(actualEntriesToConsumer1);
            alreadyReceived.addAll(actualEntriesToConsumer2);
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> entry.getLedgerId() != -1 && !alreadyReceived.contains(entry.getPosition()))
                    .limit(maxEntries)
                    .collect(Collectors.toList());
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(2);
            Object ctx = invocationOnMock.getArgument(3);
            callback.readEntriesComplete(copyEntries(entries), ctx);
            return null;
        }).when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        // add entries to redeliver
        redeliverEntries.forEach(entry -> {
            // add extra retain since addEntryToReplay will release it
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        });

        // trigger logic to read entries, includes redelivery logic
        persistentDispatcher.readMoreEntries();

        assertTrue(remainingEntriesNum.await(5, TimeUnit.SECONDS));

        assertThat(actualEntriesToConsumer1).containsExactlyElementsOf(expectedEntriesToConsumer1);
        assertThat(actualEntriesToConsumer2).containsExactlyElementsOf(expectedEntriesToConsumer2);

        allEntries.forEach(entry -> entry.release());
    }

    /**
     * Reproduces #26867: a replay read is in flight with a newer entry of a hash, the consumer that owns
     * the hash is removed, which adds its older pending entry of the same hash to the replay queue, and the queue
     * already holds an even older position of another hash. The in-flight read's newer entry must not be dispatched
     * to the hash's new owner before the older one.
     */
    @Test(timeOut = 30000)
    public void testInFlightReplayReadDoesNotOvertakeRemovedConsumersPendingEntry() throws Exception {
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
            @Override
            protected void reScheduleReadInMs(long readAfterMs) {
                orderedExecutor.execute(this::readMoreEntries);
            }
        };
        doReturn(PositionFactory.create(1, 0)).when(cursorMock).getMarkDeletedPosition();
        doReturn(false).when(cursorMock).hasMoreEntries();
        doAnswer(invocationOnMock -> null)
                .when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        // a: the consumer that is removed; b: the hash's next owner; c: a consumer without permits, whose entry
        // stays in the replay queue as its oldest position
        Consumer consumerA = createMockConsumer();
        doReturn("a").when(consumerA).consumerName();
        doReturn(true).when(consumerA).isWritable();
        doReturn(1000).when(consumerA).getAvailablePermits();
        Consumer consumerB = createMockConsumer();
        doReturn("b").when(consumerB).consumerName();
        doReturn(true).when(consumerB).isWritable();
        doReturn(1000).when(consumerB).getAvailablePermits();
        Consumer consumerC = createMockConsumer();
        doReturn("c").when(consumerC).consumerName();
        doReturn(true).when(consumerC).isWritable();
        doReturn(0).when(consumerC).getAvailablePermits();
        for (Consumer consumer : List.of(consumerA, consumerB, consumerC)) {
            persistentDispatcher.addConsumer(consumer).join();
        }
        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        // the ring after a's removal, to find a key of a that moves to b
        ConsistentHashingStickyKeyConsumerSelector withoutA = new ConsistentHashingStickyKeyConsumerSelector(20);
        withoutA.addConsumer(consumerB).join();
        withoutA.addConsumer(consumerC).join();
        String movingKey = null;
        for (int i = 0; movingKey == null; i++) {
            String key = "key" + i;
            if (selector.select(key.getBytes(UTF_8)) == consumerA
                    && withoutA.select(key.getBytes(UTF_8)) == consumerB) {
                movingKey = key;
            }
        }
        String keyOfC = generateKeyForConsumer(selector, consumerC);
        int movingHash = selector.makeStickyKeyHash(movingKey.getBytes(UTF_8));

        Entry oldestOfC = createEntry(1, 1, "c-message", 1, keyOfC);
        Entry olderOfA = createEntry(1, 3, "message3", 3, movingKey);
        Entry newerOfA = createEntry(1, 4, "message4", 4, movingKey);
        List<Entry> allEntries = List.of(oldestOfC, olderOfA, newerOfA);

        // a holds the older entry as a pending ack, as an old consumer whose connection vanished does
        PendingAcksMap pendingAcksOfA = consumerA.getPendingAcks();
        doAnswer(invocation -> {
            PendingAcksMap.PendingAcksConsumer processor = invocation.getArgument(0);
            processor.accept(1, 3, 1, movingHash);
            return null;
        }).when(pendingAcksOfA).forEachAndClose(any());

        // the first replay read stays in flight until the test completes it
        CompletableFuture<Runnable> firstReplayRead = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            Set<Position> positions = new TreeSet<>(invocationOnMock.<Set<Position>>getArgument(0));
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            Runnable complete = () -> callback.readEntriesComplete(copyEntries(entries), ctx);
            if (!firstReplayRead.complete(complete)) {
                complete.run();
            }
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        List<Position> receivedByB = new CopyOnWriteArrayList<>();
        mockSendMessages(consumerB, entries -> entries.forEach(entry -> receivedByB.add(entry.getPosition())));
        mockSendMessages(consumerC, entries -> { });
        mockSendMessages(consumerA, entries -> { });

        // the replay queue holds c's oldest entry, which c can't take, and a's newer entry
        for (Entry entry : List.of(oldestOfC, newerOfA)) {
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        }
        // the replay read of a's newer entry starts, and a is removed while it's in flight
        persistentDispatcher.readMoreEntries();
        Runnable completeFirstReplayRead = firstReplayRead.get(5, TimeUnit.SECONDS);
        persistentDispatcher.removeConsumer(consumerA);
        completeFirstReplayRead.run();

        Awaitility.await().untilAsserted(() -> assertThat(receivedByB).contains(PositionFactory.create(1, 3),
                PositionFactory.create(1, 4)));
        // exactly once each and in order: a newer entry delivered early and then again after the older one fails
        assertThat(receivedByB.stream().filter(position -> position.getEntryId() == 3 || position.getEntryId() == 4))
                .as("the key's messages in order").containsExactly(PositionFactory.create(1, 3),
                        PositionFactory.create(1, 4));
        // the record of the replay additions doesn't outlive the reads
        Awaitility.await().untilAsserted(() -> assertThat(persistentDispatcher.getReplayAdditionsHashCount())
                .isZero());
        allEntries.forEach(Entry::release);
    }

    /**
     * As {@link #testInFlightReplayReadDoesNotOvertakeRemovedConsumersPendingEntry}, with
     * {@code dispatcherDispatchMessagesInSubscriptionThread}: the completed read's dispatch is queued, and another
     * replay read starts before it runs.
     */
    @Test(timeOut = 30000)
    public void testQueuedDispatchKeepsItsOrderingProtectionWhenTheNextReadStarts() throws Exception {
        // the read's dispatch is queued on the subscription's thread
        doReturn(true).when(configMock).isDispatcherDispatchMessagesInSubscriptionThread();
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
            @Override
            protected void reScheduleReadInMs(long readAfterMs) {
                orderedExecutor.execute(this::readMoreEntries);
            }
        };
        doReturn(PositionFactory.create(1, 0)).when(cursorMock).getMarkDeletedPosition();
        doReturn(false).when(cursorMock).hasMoreEntries();
        doAnswer(invocationOnMock -> null)
                .when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        // a: the consumer that is removed; b: the hash's next owner; c: a consumer without permits, whose entry
        // stays in the replay queue as its oldest position
        Consumer consumerA = createMockConsumer();
        doReturn("a").when(consumerA).consumerName();
        doReturn(true).when(consumerA).isWritable();
        doReturn(1000).when(consumerA).getAvailablePermits();
        Consumer consumerB = createMockConsumer();
        doReturn("b").when(consumerB).consumerName();
        doReturn(true).when(consumerB).isWritable();
        doReturn(1000).when(consumerB).getAvailablePermits();
        Consumer consumerC = createMockConsumer();
        doReturn("c").when(consumerC).consumerName();
        doReturn(true).when(consumerC).isWritable();
        doReturn(0).when(consumerC).getAvailablePermits();
        for (Consumer consumer : List.of(consumerA, consumerB, consumerC)) {
            persistentDispatcher.addConsumer(consumer).join();
        }
        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        // the ring after a's removal, to find a key of a that moves to b
        ConsistentHashingStickyKeyConsumerSelector withoutA = new ConsistentHashingStickyKeyConsumerSelector(20);
        withoutA.addConsumer(consumerB).join();
        withoutA.addConsumer(consumerC).join();
        String movingKey = null;
        for (int i = 0; movingKey == null; i++) {
            String key = "key" + i;
            if (selector.select(key.getBytes(UTF_8)) == consumerA
                    && withoutA.select(key.getBytes(UTF_8)) == consumerB) {
                movingKey = key;
            }
        }
        String keyOfC = generateKeyForConsumer(selector, consumerC);
        int movingHash = selector.makeStickyKeyHash(movingKey.getBytes(UTF_8));

        Entry oldestOfC = createEntry(1, 1, "c-message", 1, keyOfC);
        Entry olderOfA = createEntry(1, 3, "message3", 3, movingKey);
        Entry newerOfA = createEntry(1, 4, "message4", 4, movingKey);
        List<Entry> allEntries = List.of(oldestOfC, olderOfA, newerOfA);

        // a holds the older entry as a pending ack, as an old consumer whose connection vanished does
        PendingAcksMap pendingAcksOfA = consumerA.getPendingAcks();
        doAnswer(invocation -> {
            PendingAcksMap.PendingAcksConsumer processor = invocation.getArgument(0);
            processor.accept(1, 3, 1, movingHash);
            return null;
        }).when(pendingAcksOfA).forEachAndClose(any());

        // the first replay read stays in flight until the test completes it
        CompletableFuture<Runnable> firstReplayRead = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            Set<Position> positions = new TreeSet<>(invocationOnMock.<Set<Position>>getArgument(0));
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            Runnable complete = () -> callback.readEntriesComplete(copyEntries(entries), ctx);
            if (!firstReplayRead.complete(complete)) {
                complete.run();
            }
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        List<Position> receivedByB = new CopyOnWriteArrayList<>();
        mockSendMessages(consumerB, entries -> entries.forEach(entry -> receivedByB.add(entry.getPosition())));
        mockSendMessages(consumerC, entries -> { });
        mockSendMessages(consumerA, entries -> { });

        // the replay queue holds c's oldest entry, which c can't take, and a's newer entry
        for (Entry entry : List.of(oldestOfC, newerOfA)) {
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        }
        // the replay read of a's newer entry starts, and a is removed while it's in flight
        persistentDispatcher.readMoreEntries();
        Runnable completeFirstReplayRead = firstReplayRead.get(5, TimeUnit.SECONDS);
        persistentDispatcher.removeConsumer(consumerA);
        // the read completes while the subscription's thread is busy, so its dispatch waits in the queue, and
        // another replay read starts before it runs, which must not erase what the queued dispatch needs; the
        // started read never ends, so the record also stays, and mustn't stall the key
        CountDownLatch dispatchThreadBusy = new CountDownLatch(1);
        persistentDispatcher.dispatchMessagesThread.execute(() -> {
            try {
                dispatchThreadBusy.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        completeFirstReplayRead.run();
        persistentDispatcher.onReadStarted(PersistentDispatcherMultipleConsumers.ReadType.Replay);
        dispatchThreadBusy.countDown();

        Awaitility.await().untilAsserted(() -> assertThat(receivedByB).contains(PositionFactory.create(1, 3),
                PositionFactory.create(1, 4)));
        // exactly once each and in order: a newer entry delivered early and then again after the older one fails
        assertThat(receivedByB.stream().filter(position -> position.getEntryId() == 3 || position.getEntryId() == 4))
                .as("the key's messages in order").containsExactly(PositionFactory.create(1, 3),
                        PositionFactory.create(1, 4));
        allEntries.forEach(Entry::release);
    }

    /**
     * As {@link #testInFlightReplayReadDoesNotOvertakeRemovedConsumersPendingEntry}, with a normal read in flight at
     * the same time as the replay read, which completes first: the replay read must still not dispatch the newer
     * entry before the older one that the removal added to the replay queue.
     */
    @Test(timeOut = 30000)
    public void testOverlappingNormalReadDoesNotConsumeReplayReadsOrderingProtection() throws Exception {
        persistentDispatcher.close();
        persistentDispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                topicMock, cursorMock, subscriptionMock, configMock,
                new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
            @Override
            protected void reScheduleReadInMs(long readAfterMs) {
                orderedExecutor.execute(this::readMoreEntries);
            }
        };
        doReturn(PositionFactory.create(1, 0)).when(cursorMock).getMarkDeletedPosition();
        doReturn(true).when(cursorMock).hasMoreEntries();

        Consumer consumerA = createMockConsumer();
        doReturn("a").when(consumerA).consumerName();
        doReturn(true).when(consumerA).isWritable();
        doReturn(1000).when(consumerA).getAvailablePermits();
        Consumer consumerB = createMockConsumer();
        doReturn("b").when(consumerB).consumerName();
        doReturn(true).when(consumerB).isWritable();
        doReturn(1000).when(consumerB).getAvailablePermits();
        Consumer consumerC = createMockConsumer();
        doReturn("c").when(consumerC).consumerName();
        doReturn(true).when(consumerC).isWritable();
        doReturn(0).when(consumerC).getAvailablePermits();
        for (Consumer consumer : List.of(consumerA, consumerB, consumerC)) {
            persistentDispatcher.addConsumer(consumer).join();
        }
        StickyKeyConsumerSelector selector = persistentDispatcher.getSelector();
        ConsistentHashingStickyKeyConsumerSelector withoutA = new ConsistentHashingStickyKeyConsumerSelector(20);
        withoutA.addConsumer(consumerB).join();
        withoutA.addConsumer(consumerC).join();
        String movingKey = null;
        for (int i = 0; movingKey == null; i++) {
            String key = "key" + i;
            if (selector.select(key.getBytes(UTF_8)) == consumerA
                    && withoutA.select(key.getBytes(UTF_8)) == consumerB) {
                movingKey = key;
            }
        }
        String keyOfB = null;
        for (int i = 0; keyOfB == null; i++) {
            String key = "other" + i;
            if (selector.select(key.getBytes(UTF_8)) == consumerB) {
                keyOfB = key;
            }
        }
        String keyOfC = generateKeyForConsumer(selector, consumerC);
        int movingHash = selector.makeStickyKeyHash(movingKey.getBytes(UTF_8));

        Entry oldestOfC = createEntry(1, 1, "c-message", 1, keyOfC);
        Entry olderOfA = createEntry(1, 3, "message3", 3, movingKey);
        Entry newerOfA = createEntry(1, 4, "message4", 4, movingKey);
        Entry unrelatedOfB = createEntry(1, 5, "b-message", 5, keyOfB);
        List<Entry> allEntries = List.of(oldestOfC, olderOfA, newerOfA, unrelatedOfB);

        PendingAcksMap pendingAcksOfA = consumerA.getPendingAcks();
        doAnswer(invocation -> {
            PendingAcksMap.PendingAcksConsumer processor = invocation.getArgument(0);
            processor.accept(1, 3, 1, movingHash);
            return null;
        }).when(pendingAcksOfA).forEachAndClose(any());

        // the first normal read stays in flight until the test completes it with b's unrelated entry
        CompletableFuture<Runnable> firstNormalRead = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(2);
            Object ctx = invocationOnMock.getArgument(3);
            firstNormalRead.complete(() -> callback.readEntriesComplete(copyEntries(List.of(unrelatedOfB)), ctx));
            return null;
        }).when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        // the first replay read stays in flight until the test completes it
        CompletableFuture<Runnable> firstReplayRead = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            Set<Position> positions = new TreeSet<>(invocationOnMock.<Set<Position>>getArgument(0));
            List<Entry> entries = allEntries.stream()
                    .filter(entry -> positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            Runnable complete = () -> callback.readEntriesComplete(copyEntries(entries), ctx);
            if (!firstReplayRead.complete(complete)) {
                complete.run();
            }
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        List<Position> receivedByB = new CopyOnWriteArrayList<>();
        mockSendMessages(consumerB, entries -> entries.forEach(entry -> receivedByB.add(entry.getPosition())));
        mockSendMessages(consumerC, entries -> { });
        mockSendMessages(consumerA, entries -> { });

        // a normal read starts and stays in flight
        persistentDispatcher.readMoreEntries();
        Runnable completeFirstNormalRead = firstNormalRead.get(5, TimeUnit.SECONDS);
        // then the replay queue gets c's oldest entry and a's newer entry, and a replay read starts too
        for (Entry entry : List.of(oldestOfC, newerOfA)) {
            ((EntryImpl) entry).retain();
            persistentDispatcher.addEntryToReplay(entry);
        }
        persistentDispatcher.readMoreEntries();
        Runnable completeFirstReplayRead = firstReplayRead.get(5, TimeUnit.SECONDS);
        // a is removed while both reads are in flight, and the normal read completes first
        persistentDispatcher.removeConsumer(consumerA);
        completeFirstNormalRead.run();
        completeFirstReplayRead.run();

        Awaitility.await().untilAsserted(() -> assertThat(receivedByB).contains(PositionFactory.create(1, 3),
                PositionFactory.create(1, 4)));
        // exactly once each and in order: a newer entry delivered early and then again after the older one fails
        assertThat(receivedByB.stream().filter(position -> position.getEntryId() == 3 || position.getEntryId() == 4))
                .as("the key's messages in order").containsExactly(PositionFactory.create(1, 3),
                        PositionFactory.create(1, 4));
        // the record of the replay additions doesn't outlive the reads
        Awaitility.await().untilAsserted(() -> assertThat(persistentDispatcher.getReplayAdditionsHashCount())
                .isZero());
        allEntries.forEach(Entry::release);
    }

    /**
     * When filtering the entries of one consumer throws (a failing {@code BrokerInterceptor} or {@code EntryFilter}),
     * the entries of that consumer are replayed, the consumers of the other groups of the same read are still served
     * by it, and the replay read delivers the replayed entries exactly once and in order.
     */
    @Test(timeOut = 30000)
    public void testFilterFailureReplaysOnlyTheFailingConsumersEntries() throws Exception {
        doReturn(PositionFactory.create(1, 0)).when(cursorMock).getMarkDeletedPosition();
        doReturn(false).when(cursorMock).hasMoreEntries();
        doAnswer(invocationOnMock -> null)
                .when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());

        // the interceptor fails on the first entry it sees, whichever consumer's group is filtered first
        BrokerInterceptor interceptor = mock(BrokerInterceptor.class);
        AtomicBoolean failed = new AtomicBoolean();
        doAnswer(invocation -> {
            if (failed.compareAndSet(false, true)) {
                throw new IllegalStateException("interceptor failure");
            }
            return null;
        }).when(interceptor).beforeSendMessage(any(), any(Entry.class), any(), any());
        doReturn(interceptor).when(subscriptionMock).interceptor();

        List<Consumer> consumers = new ArrayList<>();
        List<List<Position>> received = new ArrayList<>();
        for (String name : List.of("a", "b", "c")) {
            Consumer consumer = createMockConsumer();
            doReturn(name).when(consumer).consumerName();
            doReturn(true).when(consumer).isWritable();
            doReturn(1000).when(consumer).getAvailablePermits();
            List<Position> receivedByConsumer = new CopyOnWriteArrayList<>();
            mockSendMessages(consumer,
                    entries -> entries.forEach(entry -> receivedByConsumer.add(entry.getPosition())));
            persistentDispatcher.addConsumer(consumer).join();
            consumers.add(consumer);
            received.add(receivedByConsumer);
        }
        persistentDispatcher.totalAvailablePermits = 3000;

        // two entries for the key of each consumer
        List<Entry> allEntries = new ArrayList<>();
        List<List<Position>> expected = new ArrayList<>();
        long entryId = 1;
        for (Consumer consumer : consumers) {
            String key = generateKeyForConsumer(persistentDispatcher.getSelector(), consumer);
            List<Position> positions = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                allEntries.add(createEntry(1, entryId, "message" + entryId, entryId, key));
                positions.add(PositionFactory.create(1, entryId));
                entryId++;
            }
            expected.add(positions);
        }

        // the replay read stays in flight until the test completes it
        CompletableFuture<Runnable> replayRead = new CompletableFuture<>();
        doAnswer(invocationOnMock -> {
            Set<Position> positions = new TreeSet<>(invocationOnMock.<Set<Position>>getArgument(0));
            List<Entry> entries = allEntries.stream().filter(entry -> positions.contains(entry.getPosition()))
                    .toList();
            AsyncCallbacks.ReadEntriesCallback callback = invocationOnMock.getArgument(1);
            Object ctx = invocationOnMock.getArgument(2);
            replayRead.complete(() -> callback.readEntriesComplete(copyEntries(entries), ctx));
            return Collections.emptySet();
        }).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        persistentDispatcher.readEntriesComplete(copyEntries(allEntries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);

        // the read served the two consumers whose filtering did not fail, and replays the entries of the failing one
        int failingConsumer = -1;
        for (int i = 0; i < consumers.size(); i++) {
            if (received.get(i).isEmpty()) {
                assertThat(failingConsumer).as("only one consumer fails").isEqualTo(-1);
                failingConsumer = i;
            } else {
                assertThat(received.get(i)).containsExactlyElementsOf(expected.get(i));
            }
        }
        assertThat(failingConsumer).as("the consumer whose filtering failed").isNotEqualTo(-1);
        assertThat(persistentDispatcher.getMessagesToReplayNow(10, Long.MAX_VALUE))
                .containsExactlyInAnyOrderElementsOf(expected.get(failingConsumer));

        // the next read is the replay of the failed entries
        replayRead.get(5, TimeUnit.SECONDS).run();
        int failedConsumerIndex = failingConsumer;
        Awaitility.await().untilAsserted(() -> assertThat(received.get(failedConsumerIndex))
                .containsExactlyElementsOf(expected.get(failedConsumerIndex)));
        for (int i = 0; i < consumers.size(); i++) {
            assertThat(received.get(i)).containsExactlyElementsOf(expected.get(i));
        }
        Awaitility.await().untilAsserted(() -> assertThat(persistentDispatcher.redeliveryMessages.isEmpty()).isTrue());
        allEntries.forEach(Entry::release);
    }

    private String generateKeyForConsumer(StickyKeyConsumerSelector selector, Consumer consumer) {
        int i = 0;
        while (!Thread.currentThread().isInterrupted()) {
            String key = "key" + i++;
            Consumer selectedConsumer = selector.select(key.getBytes(UTF_8));
            if (selectedConsumer == consumer) {
                return key;
            }
        }
        return null;
    }

    @DataProvider(name = "writableSubscriptionTypes")
    public Object[][] writableSubscriptionTypes() {
        return new Object[][] {{false}, {true}};
    }

    private PersistentDispatcherMultipleConsumers createWritableTestDispatcher(boolean keyShared) {
        if (keyShared) {
            return new PersistentStickyKeyDispatcherMultipleConsumers(
                    topicMock, cursorMock, subscriptionMock, configMock,
                    new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT));
        }
        return new PersistentDispatcherMultipleConsumers(topicMock, cursorMock, subscriptionMock);
    }

    @DataProvider(name = "writableRetryTypes")
    public Object[][] writableRetryTypes() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "writableRetryTypes", timeOut = 30000)
    public void testWritableResumesBeforeScheduledRetry(boolean keyShared, boolean exponential) throws Exception {
        persistentDispatcher.close();
        doReturn(10).when(configMock).getDispatcherRetryBackoffInitialTimeInMs();
        doReturn(50).when(configMock).getDispatcherRetryBackoffMaxTimeInMs();
        EventLoopGroup brokerExecutor = brokerMock.executor();
        ArrayDeque<Runnable> readyTasks = new ArrayDeque<>();
        List<Long> retryDelays = new ArrayList<>();
        List<Runnable> delayedTasks = new ArrayList<>();
        doAnswer(inv -> {
            readyTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).execute(any(Runnable.class));
        doAnswer(inv -> {
            retryDelays.add(inv.getArgument(1, Long.class));
            delayedTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        PersistentDispatcherMultipleConsumers dispatcher = createWritableTestDispatcher(keyShared);
        try {
            dispatcher.addConsumer(consumerMock).join();
            dispatcher.totalAvailablePermits = 1000;
            doReturn(false).when(consumerMock).isWritable();
            dispatcher.readMoreEntries();
            verify(cursorMock, never()).asyncReadEntriesWithSkipOrWait(
                    anyInt(), anyLong(), any(), any(), any(), any());

            // Leave the existing retry pending. Writability must not wait for either retry timer.
            if (exponential) {
                dispatcher.reScheduleReadWithBackoff();
                assertThat(retryDelays).hasSize(1);
                assertThat(retryDelays.get(0)).isPositive();
            } else {
                dispatcher.reScheduleRead();
                assertThat(retryDelays).containsExactly((long) PersistentTopic.MESSAGE_RATE_BACKOFF_MS);
            }
            doReturn(true).when(consumerMock).isWritable();
            dispatcher.notifyChannelWritable(consumerMock);
            dispatcher.notifyChannelWritable(consumerMock);
            assertThat(readyTasks).hasSize(1);
            verify(cursorMock, never()).asyncReadEntriesWithSkipOrWait(
                    anyInt(), anyLong(), any(), any(), any(), any());
            readyTasks.remove().run();
            verify(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
            // The old timer can still fire, but must not start a second read while one is pending.
            assertThat(delayedTasks).hasSize(1);
            delayedTasks.get(0).run();
            verify(cursorMock, times(1)).asyncReadEntriesWithSkipOrWait(
                    anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            dispatcher.close();
        }
    }

    @Test(dataProvider = "writableSubscriptionTypes", timeOut = 10000)
    public void testWritableNotificationRespectsDispatchRateLimit(boolean keyShared) throws Exception {
        persistentDispatcher.close();
        EventLoopGroup brokerExecutor = brokerMock.executor();
        ArrayDeque<Runnable> readyTasks = new ArrayDeque<>();
        doAnswer(inv -> {
            readyTasks.add(inv.getArgument(0, Runnable.class));
            return null;
        }).when(brokerExecutor).execute(any(Runnable.class));
        doReturn(5 * 1024 * 1024).when(configMock).getDispatcherMaxReadSizeBytes();
        DispatchRateLimiter limiter = mock(DispatchRateLimiter.class);
        doReturn(0L).when(limiter).getAvailableDispatchRateLimitOnMsg();
        doReturn(-1L).when(limiter).getAvailableDispatchRateLimitOnByte();
        doReturn(Optional.of(limiter)).when(topicMock).getDispatchRateLimiter();
        PersistentDispatcherMultipleConsumers dispatcher = createWritableTestDispatcher(keyShared);
        try {
            dispatcher.addConsumer(consumerMock).join();
            dispatcher.totalAvailablePermits = 1000;
            dispatcher.notifyChannelWritable(consumerMock);
            assertThat(readyTasks).hasSize(1);
            readyTasks.remove().run();
            verify(cursorMock, never()).asyncReadEntriesWithSkipOrWait(
                    anyInt(), anyLong(), any(), any(), any(), any());
            verify(limiter).getAvailableDispatchRateLimitOnMsg();

            // A later event can resume after quota replenishes, without running the pending timer.
            doReturn(100L).when(limiter).getAvailableDispatchRateLimitOnMsg();
            dispatcher.notifyChannelWritable(consumerMock);
            assertThat(readyTasks).hasSize(1);
            readyTasks.remove().run();
            verify(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            dispatcher.close();
        }
    }

    @Test(timeOut = 10000)
    public void testWritabilityLostDuringSharedSelectionDoesNotRewind() throws Exception {
        persistentDispatcher.close();
        PersistentDispatcherMultipleConsumers dispatcher = createWritableTestDispatcher(false);
        try {
            dispatcher.addConsumer(consumerMock).join();
            dispatcher.totalAvailablePermits = 1000;
            // The availability probe succeeds, but selecting the next consumer sees the changed channel.
            doReturn(true, false).when(consumerMock).isWritable();
            dispatcher.readEntriesComplete(new ArrayList<>(List.of(createEntry(1, 1, "message1", 1))),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
            assertThat(dispatcher.redeliveryMessages.size()).isEqualTo(1);
            verify(cursorMock, times(1)).rewind(); // only the initial addConsumer rewind
            verify(consumerMock, never()).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
        } finally {
            dispatcher.close();
        }
    }

    /**
     * A replay read is in flight when the subscription's last consumer disconnects and a new one connects. The
     * cursor is rewound for the new consumer, so the replay read's entry must not be dispatched as well.
     */
    @Test(dataProvider = "writableSubscriptionTypes", timeOut = 30000)
    public void testReplayReadPendingWhenAllConsumersDisconnectIsNotDispatchedAgain(boolean keyShared)
            throws Exception {
        persistentDispatcher.close();
        PersistentDispatcherMultipleConsumers dispatcher = createWritableTestDispatcher(keyShared);
        doReturn(PositionFactory.create(1, 0)).when(cursorMock).getMarkDeletedPosition();
        Entry redelivered = createEntry(1, 1, "message1", 1);
        Entry published = createEntry(1, 2, "message2", 2);

        // The cursor's entries and read position: a normal read gets the entries past the read position, or waits
        // for the next one, and a rewind moves the read position back to the first entry.
        List<Entry> ledgerEntries = new ArrayList<>(List.of(redelivered));
        AtomicInteger readIndex = new AtomicInteger();
        List<Runnable> waitingReads = new ArrayList<>();
        doAnswer(invocation -> {
            AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(2);
            Object ctx = invocation.getArgument(3);
            List<Entry> entries;
            synchronized (ledgerEntries) {
                if (readIndex.get() == ledgerEntries.size()) {
                    waitingReads.add(() -> {
                        List<Entry> newEntries;
                        synchronized (ledgerEntries) {
                            newEntries = copyEntries(ledgerEntries.subList(readIndex.get(), ledgerEntries.size()));
                            readIndex.set(ledgerEntries.size());
                        }
                        callback.readEntriesComplete(newEntries, ctx);
                    });
                    return null;
                }
                entries = copyEntries(ledgerEntries.subList(readIndex.get(), ledgerEntries.size()));
                readIndex.set(ledgerEntries.size());
            }
            callback.readEntriesComplete(entries, ctx);
            return null;
        }).when(cursorMock).asyncReadEntriesWithSkipOrWait(anyInt(), anyLong(), any(), any(), any(), any());
        doAnswer(invocation -> {
            synchronized (ledgerEntries) {
                readIndex.set(0);
            }
            return null;
        }).when(cursorMock).rewind();
        doAnswer(invocation -> {
            synchronized (ledgerEntries) {
                boolean cancelled = !waitingReads.isEmpty();
                waitingReads.clear();
                return cancelled;
            }
        }).when(cursorMock).cancelPendingReadRequest();

        // the replay read stays in flight until the test completes it
        CompletableFuture<Runnable> replayRead = new CompletableFuture<>();
        Answer<Set<Position>> replay = invocation -> {
            AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(1);
            Object ctx = invocation.getArgument(2);
            replayRead.complete(() -> callback.readEntriesComplete(copyEntries(List.of(redelivered)), ctx));
            return Collections.emptySet();
        };
        doAnswer(replay).when(cursorMock).asyncReplayEntries(anySet(), any(), any());
        doAnswer(replay).when(cursorMock).asyncReplayEntries(anySet(), any(), any(), anyBoolean());

        Consumer consumerA = createMockConsumer();
        doReturn("a").when(consumerA).consumerName();
        doReturn(true).when(consumerA).isWritable();
        doReturn(1000).when(consumerA).getAvailablePermits();
        mockSendMessages(consumerA, null);
        Consumer consumerB = createMockConsumer();
        doReturn("b").when(consumerB).consumerName();
        doReturn(true).when(consumerB).isWritable();
        doReturn(1000).when(consumerB).getAvailablePermits();
        List<Position> receivedByB = new CopyOnWriteArrayList<>();
        mockSendMessages(consumerB, entries -> entries.forEach(entry -> receivedByB.add(entry.getPosition())));

        try {
            dispatcher.addConsumer(consumerA).join();
            // a has already received the entry when it asks for its redelivery
            synchronized (ledgerEntries) {
                readIndex.set(1);
            }
            dispatcher.redeliverUnacknowledgedMessages(consumerA, List.of(redelivered.getPosition()));
            Runnable completeReplayRead = replayRead.get(5, TimeUnit.SECONDS);

            // a disconnects and b connects while the replay read is in flight
            dispatcher.removeConsumer(consumerA);
            dispatcher.addConsumer(consumerB).join();
            completeReplayRead.run();

            // a new entry completes the normal read that waits for one
            List<Runnable> readsToComplete;
            synchronized (ledgerEntries) {
                ledgerEntries.add(published);
                readsToComplete = new ArrayList<>(waitingReads);
                waitingReads.clear();
            }
            readsToComplete.forEach(Runnable::run);

            Awaitility.await().untilAsserted(() -> assertThat(receivedByB).contains(published.getPosition()));
            assertThat(receivedByB).as("each entry once, from the rewound cursor")
                    .containsExactly(redelivered.getPosition(), published.getPosition());
        } finally {
            dispatcher.close();
            redelivered.release();
            published.release();
        }
    }

    @Test(dataProvider = "writableSubscriptionTypes", timeOut = 30000)
    public void testUnwritableReadCompletionWaitsForNotification(boolean keyShared) throws Exception {
        persistentDispatcher.close();
        PersistentDispatcherMultipleConsumers dispatcher = createWritableTestDispatcher(keyShared);
        try {
            dispatcher.addConsumer(consumerMock).join();
            dispatcher.totalAvailablePermits = 1000;
            doReturn(false).when(consumerMock).isWritable();
            dispatcher.readEntriesComplete(new ArrayList<>(List.of(createEntry(1, 1, "message1", 1))),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
            verify(consumerMock, never()).sendMessages(anyList(), any(), any(), anyInt(), anyLong(), anyLong(), any());
            assertThat(dispatcher.redeliveryMessages.size()).isEqualTo(1);
            verify(brokerMock.executor(), never()).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
            verify(cursorMock, never()).asyncReadEntriesWithSkipOrWait(
                    anyInt(), anyLong(), any(), any(), any(), any());
        } finally {
            dispatcher.close();
        }
    }

    @DataProvider(name = "testBackoffDelayWhenNoMessagesDispatched")
    private Object[][] testBackoffDelayWhenNoMessagesDispatchedParams() {
        return new Object[][] { { false, true }, { true, true }, { true, false }, { false, false } };
    }

    @Test(dataProvider = "testBackoffDelayWhenNoMessagesDispatched")
    public void testBackoffDelayWhenNoMessagesDispatched(boolean dispatchMessagesInSubscriptionThread,
            boolean isKeyShared) throws Exception {
        persistentDispatcher.close();

        List<Long> retryDelays = new CopyOnWriteArrayList<>();
        doReturn(dispatchMessagesInSubscriptionThread).when(configMock)
                .isDispatcherDispatchMessagesInSubscriptionThread();

        PersistentDispatcherMultipleConsumers dispatcher;
        if (isKeyShared) {
            dispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                    topicMock, cursorMock, subscriptionMock, configMock,
                    new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    retryDelays.add(readAfterMs);
                }
            };
        } else {
            dispatcher = new PersistentDispatcherMultipleConsumers(topicMock, cursorMock, subscriptionMock) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    retryDelays.add(readAfterMs);
                }
            };
        }

        // add a consumer without permits to trigger the retry behavior
        consumerMockAvailablePermits.set(0);
        dispatcher.addConsumer(consumerMock).join();

        // call "readEntriesComplete" directly to test the retry behavior
        List<Entry> entries = List.of(createEntry(1, 1, "message1", 1));
        dispatcher.readEntriesComplete(new ArrayList<>(entries), PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 1);
                    assertEquals(retryDelays.get(0), 10, "Initial retry delay should be 10ms");
                }
        );
        // test the second retry delay
        entries = List.of(createEntry(1, 1, "message1", 1));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 2);
                    double delay = retryDelays.get(1);
                    assertEquals(delay, 20.0, 2.0, "Second retry delay should be 20ms (jitter <-10%)");
                }
        );
        // verify the max retry delay
        for (int i = 0; i < 100; i++) {
            entries = List.of(createEntry(1, 1, "message1", 1));
            dispatcher.readEntriesComplete(new ArrayList<>(entries),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
        }
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 102);
                    double delay = retryDelays.get(101);
                    assertEquals(delay, 50.0, 5.0, "Max delay should be 50ms (jitter <-10%)");
                }
        );
        // unblock to check that the retry delay is reset
        consumerMockAvailablePermits.set(1000);
        entries = List.of(createEntry(1, 2, "message2", 1, "key2"));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        // wait that the possibly async handling has completed
        Awaitility.await().untilAsserted(() -> assertFalse(dispatcher.isSendInProgress()));

        // now block again to check the next retry delay so verify it was reset
        consumerMockAvailablePermits.set(0);
        entries = List.of(createEntry(1, 3, "message3", 1, "key3"));
        dispatcher.readEntriesComplete(new ArrayList<>(entries), PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 103);
                    assertEquals(retryDelays.get(0), 10, "Resetted retry delay should be 10ms");
                }
        );
    }

    @Test(dataProvider = "testBackoffDelayWhenNoMessagesDispatched")
    public void testBackoffDelayWhenRetryDelayDisabled(boolean dispatchMessagesInSubscriptionThread,
                                                       boolean isKeyShared) throws Exception {
        persistentDispatcher.close();

        // it should be possible to disable the retry delay
        // by setting retryBackoffInitialTimeInMs and retryBackoffMaxTimeInMs to 0
        retryBackoffInitialTimeInMs = 0;
        retryBackoffMaxTimeInMs = 0;

        List<Long> retryDelays = new CopyOnWriteArrayList<>();
        doReturn(dispatchMessagesInSubscriptionThread).when(configMock)
                .isDispatcherDispatchMessagesInSubscriptionThread();

        PersistentDispatcherMultipleConsumers dispatcher;
        if (isKeyShared) {
            dispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                    topicMock, cursorMock, subscriptionMock, configMock,
                    new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    retryDelays.add(readAfterMs);
                }
            };
        } else {
            dispatcher = new PersistentDispatcherMultipleConsumers(topicMock, cursorMock, subscriptionMock) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    retryDelays.add(readAfterMs);
                }
            };
        }

        // add a consumer without permits to trigger the retry behavior
        consumerMockAvailablePermits.set(0);
        dispatcher.addConsumer(consumerMock).join();

        // call "readEntriesComplete" directly to test the retry behavior
        List<Entry> entries = List.of(createEntry(1, 1, "message1", 1));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 1);
                    assertEquals(retryDelays.get(0), 0, "Initial retry delay should be 0ms");
                }
        );
        // test the second retry delay
        entries = List.of(createEntry(1, 1, "message1", 1));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 2);
                    double delay = retryDelays.get(1);
                    assertEquals(delay, 0, 0, "Second retry delay should be 0ms");
                }
        );
        // verify the max retry delay
        for (int i = 0; i < 100; i++) {
            entries = List.of(createEntry(1, 1, "message1", 1));
            dispatcher.readEntriesComplete(new ArrayList<>(entries),
                    PersistentDispatcherMultipleConsumers.ReadType.Normal);
        }
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 102);
                    double delay = retryDelays.get(101);
                    assertEquals(delay, 0, 0, "Max delay should be 0ms");
                }
        );
        // unblock to check that the retry delay is reset
        consumerMockAvailablePermits.set(1000);
        entries = List.of(createEntry(1, 2, "message2", 1, "key2"));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        // wait that the possibly async handling has completed
        Awaitility.await().untilAsserted(() -> assertFalse(dispatcher.isSendInProgress()));

        // now block again to check the next retry delay so verify it was reset
        consumerMockAvailablePermits.set(0);
        entries = List.of(createEntry(1, 3, "message3", 1, "key3"));
        dispatcher.readEntriesComplete(new ArrayList<>(entries),
                PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
                    assertEquals(retryDelays.size(), 103);
                    assertEquals(retryDelays.get(0), 0, "Resetted retry delay should be 0ms");
                }
        );
    }


    @Test(dataProvider = "testBackoffDelayWhenNoMessagesDispatched")
    public void testNoBackoffDelayWhenDelayedMessages(boolean dispatchMessagesInSubscriptionThread, boolean isKeyShared)
            throws Exception {
        persistentDispatcher.close();

        doReturn(dispatchMessagesInSubscriptionThread).when(configMock)
                .isDispatcherDispatchMessagesInSubscriptionThread();

        AtomicInteger readMoreEntriesCalled = new AtomicInteger(0);
        AtomicInteger reScheduleReadInMsCalled = new AtomicInteger(0);
        AtomicBoolean delayAllMessages = new AtomicBoolean(true);

        AbstractPersistentDispatcherMultipleConsumers dispatcher;
        if (isKeyShared) {
            dispatcher = new PersistentStickyKeyDispatcherMultipleConsumers(
                    topicMock, cursorMock, subscriptionMock, configMock,
                    new KeySharedMeta().setKeySharedMode(KeySharedMode.AUTO_SPLIT)) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    reScheduleReadInMsCalled.incrementAndGet();
                }

                @Override
                protected synchronized void internalReadMoreEntries() {
                    readMoreEntriesCalled.incrementAndGet();
                }

                @Override
                public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
                    if (delayAllMessages.get()) {
                        // simulate delayed message
                        return true;
                    }
                    return super.trackDelayedDelivery(ledgerId, entryId, msgMetadata);
                }
            };
        } else {
            dispatcher = new PersistentDispatcherMultipleConsumers(topicMock, cursorMock, subscriptionMock) {
                @Override
                protected void reScheduleReadInMs(long readAfterMs) {
                    reScheduleReadInMsCalled.incrementAndGet();
                }

                @Override
                protected synchronized void internalReadMoreEntries() {
                    readMoreEntriesCalled.incrementAndGet();
                }

                @Override
                public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
                    if (delayAllMessages.get()) {
                        // simulate delayed message
                        return true;
                    }
                    return super.trackDelayedDelivery(ledgerId, entryId, msgMetadata);
                }
            };
        }

        // add a consumer with permits
        consumerMockAvailablePermits.set(1000);
        dispatcher.addConsumer(consumerMock).join();

        List<Entry> entries = new ArrayList<>(List.of(createEntry(1, 1, "message1", 1)));
        dispatcher.readEntriesComplete(entries, PersistentDispatcherMultipleConsumers.ReadType.Normal);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(reScheduleReadInMsCalled.get(), 0, "reScheduleReadInMs should not be called");
            assertTrue(readMoreEntriesCalled.get() >= 1);
        });
    }

    @Test
    public void testEntryBucketDispatchRoutesByStampedRange() {
        // PIP-486: the entry-bucket dispatcher routes a stamped entry as a whole by its entry-bucket
        // (entry_hash_min normalized to the bucket's canonical hash), not by the message key.
        KeySharedMeta ksm = new KeySharedMeta().setKeySharedMode(KeySharedMode.STICKY)
                .setEntryBucketDispatch(true);
        ksm.addHashRange().setStart(0x0000).setEnd(0x3FFF);
        ksm.addHashRange().setStart(0x4000).setEnd(0x7FFF);
        ksm.addHashRange().setStart(0x8000).setEnd(0xBFFF);
        ksm.addHashRange().setStart(0xC000).setEnd(0xFFFF);
        PersistentEntryBucketDispatcherMultipleConsumers bucketDispatcher =
                new PersistentEntryBucketDispatcherMultipleConsumers(topicMock, cursorMock, subscriptionMock,
                        configMock, ksm);
        EntryImpl entry = createEntry(1, 1, "msg", 1, "some-key");
        try {
            MessageMetadata stamped = new MessageMetadata()
                    .setProducerName("p").setSequenceId(1).setPublishTime(1)
                    .setEntryHashMin(0x4567).setEntryHashMax(0x4FFF);
            assertEquals(bucketDispatcher.getStickyKeyHash(
                    EntryAndMetadata.create(entry, stamped)), 0x4000);

            // Bucket 0's canonical hash is nudged to 1 (0 is the reserved "hash not set" sentinel).
            MessageMetadata zero = new MessageMetadata()
                    .setProducerName("p").setSequenceId(1).setPublishTime(1)
                    .setEntryHashMin(0).setEntryHashMax(0x3FFF);
            assertEquals(bucketDispatcher.getStickyKeyHash(
                    EntryAndMetadata.create(entry, zero)), 1);

            // Unstamped entries (non-batched messages) fall back to the message key's hash,
            // normalized to the same canonical bucket value.
            MessageMetadata unstamped = new MessageMetadata()
                    .setProducerName("p").setSequenceId(1).setPublishTime(1).setPartitionKey("some-key");
            assertEquals(bucketDispatcher.getStickyKeyHash(
                            EntryAndMetadata.create(entry, unstamped)),
                    bucketDispatcher.getSelector().makeStickyKeyHash("some-key".getBytes(UTF_8)));
        } finally {
            entry.release();
        }
    }

    @Test
    public void testStampedEntryStillRoutesByKeyWithoutEntryBucketDispatch() {
        // Without the entryBucketDispatch flag (any plain Key_Shared subscription), a stamped entry
        // keeps dispatching by the message key — the stamp is ignored.
        EntryImpl entry = createEntry(1, 1, "msg", 1, "some-key");
        try {
            MessageMetadata stamped = new MessageMetadata()
                    .setProducerName("p").setSequenceId(1).setPublishTime(1)
                    .setPartitionKey("some-key")
                    .setEntryHashMin(0x1234).setEntryHashMax(0x5678);
            assertEquals(persistentDispatcher.getStickyKeyHash(
                            EntryAndMetadata.create(entry, stamped)),
                    persistentDispatcher.getSelector().makeStickyKeyHash("some-key".getBytes(UTF_8)));
        } finally {
            entry.release();
        }
    }

    private EntryImpl createEntry(long ledgerId, long entryId, String message, long sequenceId) {
        return createEntry(ledgerId, entryId, message, sequenceId, "testKey");
    }

    private EntryImpl createEntry(long ledgerId, long entryId, String message, long sequenceId, String key) {
        ByteBuf data = createMessage(message, sequenceId, key);
        EntryImpl entry = EntryImpl.create(ledgerId, entryId, data);
        data.release();
        return entry;
    }

    private ByteBuf createMessage(String message, long sequenceId, String key) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKey(key)
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis());
        ByteBuf payload = Unpooled.copiedBuffer(message.getBytes(UTF_8));
        ByteBuf byteBuf = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c,
                messageMetadata, payload);
        payload.release();
        return byteBuf;
    }
}
