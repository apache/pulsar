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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.data.BrokerLookupData;
import org.apache.pulsar.broker.service.persistent.DispatchRateLimiter;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class AbstractBaseDispatcherTest {

    private static final int MANY_ENTRIES_COUNT = 512;

    private AbstractBaseDispatcherTestHelper helper;

    private ServiceConfiguration svcConfig;

    private PersistentSubscription subscriptionMock;

    @BeforeMethod
    public void setup() throws Exception {
        this.svcConfig = mock(ServiceConfiguration.class);
        when(svcConfig.isDispatchThrottlingForFilteredEntriesEnabled()).thenReturn(true);
        this.subscriptionMock = mock(PersistentSubscription.class);
        this.helper = new AbstractBaseDispatcherTestHelper(this.subscriptionMock, this.svcConfig, null);
    }

    @Test(dataProvider = "consumerNotificationFailures")
    public void testTopicMigrationContinuesAfterConsumerFailure(Throwable failure) {
        PersistentTopic topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        when(topic.isMigrated()).thenReturn(true);
        CompletableFuture<Optional<ClusterUrl>> lookup = new CompletableFuture<>();
        when(topic.getMigratedClusterUrlAsync()).thenReturn(lookup);
        Optional<ClusterUrl> url = Optional.of(new ClusterUrl(null, null, "pulsar://target:6650", null));
        Consumer a = mock(Consumer.class, "A");
        Consumer b = mock(Consumer.class, "B");
        Consumer c = mock(Consumer.class, "C");
        List<Consumer> attempts = new ArrayList<>();
        doAnswer(invocation -> {
            attempts.add(a);
            return null;
        }).when(a).topicMigrated(url);
        doAnswer(invocation -> {
            attempts.add(b);
            throw failure;
        }).when(b).topicMigrated(url);
        doAnswer(invocation -> {
            attempts.add(c);
            return null;
        }).when(c).topicMigrated(url);

        AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration(topic, List.of(a, b, c));
        assertThat(attempts).as("Notifications wait for the migration URL").isEmpty();
        lookup.complete(url);
        runMigrationNotification(topic);

        assertThat(attempts).as("A failed consumer must not prevent later notifications")
                .containsExactly(a, b, c);
    }

    @DataProvider
    public Object[][] consumerNotificationFailures() {
        return new Object[][]{
                {new RejectedExecutionException("B notification failed")},
                {new AssertionError("B notification failed")}
        };
    }

    @Test(dataProvider = "consumerNotificationFailures")
    public void testEndOfTopicContinuesAfterConsumerFailure(Throwable failure) {
        PersistentTopic topic = mock(PersistentTopic.class);
        Consumer a = mock(Consumer.class, "A");
        Consumer b = mock(Consumer.class, "B");
        Consumer c = mock(Consumer.class, "C");
        List<Consumer> attempts = new ArrayList<>();
        doAnswer(invocation -> {
            attempts.add(a);
            return null;
        }).when(a).reachedEndOfTopic();
        doAnswer(invocation -> {
            attempts.add(b);
            throw failure;
        }).when(b).reachedEndOfTopic();
        doAnswer(invocation -> {
            attempts.add(c);
            return null;
        }).when(c).reachedEndOfTopic();

        assertThatCode(() -> AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration(
                topic, List.of(a, b, c)))
                .as("Notification failures must allow the caller to continue")
                .doesNotThrowAnyException();

        assertThat(attempts).as("A failed consumer must not prevent later notifications")
                .containsExactly(a, b, c);
        verify(topic, never()).getMigratedClusterUrlAsync();
    }

    @Test
    public void testMigrationUrlFailureDoesNotNotifyConsumers() {
        PersistentTopic topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        when(topic.isMigrated()).thenReturn(true);
        CompletableFuture<Optional<ClusterUrl>> lookup = new CompletableFuture<>();
        when(topic.getMigratedClusterUrlAsync()).thenReturn(lookup);
        Consumer a = mock(Consumer.class, "A");
        Consumer b = mock(Consumer.class, "B");
        Consumer c = mock(Consumer.class, "C");

        AbstractBaseDispatcher.checkAndApplyReachedEndOfTopicOrTopicMigration(topic, List.of(a, b, c));
        lookup.completeExceptionally(new CompletionException(new IllegalStateException("URL lookup failed")));

        verify(topic.getBrokerService().getPulsar().getExecutor(), never()).execute(any());
        verifyNoInteractions(a, b, c);
    }

    @DataProvider
    public Object[][] successfulConsumerNotifications() {
        return new Object[][]{
                {true, Optional.of(new ClusterUrl(null, null, "pulsar://target:6650", null))},
                {true, Optional.empty()},
                {false, Optional.empty()}
        };
    }

    @Test(dataProvider = "successfulConsumerNotifications")
    public void testSuccessfulConsumerNotifications(boolean migrated, Optional<ClusterUrl> url) {
        PersistentTopic topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        when(topic.isMigrated()).thenReturn(migrated);
        when(topic.getMigratedClusterUrlAsync()).thenReturn(CompletableFuture.completedFuture(url));
        when(subscriptionMock.getTopic()).thenReturn(topic);
        List<Consumer> consumers = List.of(mock(Consumer.class), mock(Consumer.class), mock(Consumer.class));

        synchronized (helper) {
            helper.checkAndApplyReachedEndOfTopicOrTopicMigration(consumers);
        }
        if (migrated) {
            verifyNoInteractions(consumers.toArray());
            runMigrationNotification(topic);
        }

        for (Consumer consumer : consumers) {
            if (migrated) {
                verify(consumer).topicMigrated(url);
            } else {
                verify(consumer).reachedEndOfTopic();
            }
            verifyNoMoreInteractions(consumer);
        }
    }

    private static void runMigrationNotification(PersistentTopic topic) {
        ArgumentCaptor<Runnable> notification = ArgumentCaptor.forClass(Runnable.class);
        verify(topic.getBrokerService().getPulsar().getExecutor()).execute(notification.capture());
        notification.getValue().run();
    }

    @Test
    public void testApplyRateLimitsToMessagesAndBytesToReadWithBatchedMessages() {
        DispatchRateLimiter rateLimiter = mock(DispatchRateLimiter.class);
        when(rateLimiter.getAvailableDispatchRateLimitOnMsg()).thenReturn(50L);
        when(rateLimiter.getAvailableDispatchRateLimitOnByte()).thenReturn(-1L);

        PersistentTopic topicMock = mock(PersistentTopic.class);
        when(topicMock.isSystemTopic()).thenReturn(true);
        when(this.subscriptionMock.getTopic()).thenReturn(topicMock);
        when(topicMock.getBrokerDispatchRateLimiter()).thenReturn(Optional.empty());
        when(topicMock.getDispatchRateLimiter()).thenReturn(Optional.empty());

        AbstractBaseDispatcherTestHelper dispatcher =
                new AbstractBaseDispatcherTestHelper(this.subscriptionMock, this.svcConfig, rateLimiter);

        // 1. Unknown batch size (no consumers / consumers report avgMessagesPerEntry = 0):
        // Before any messages have been dispatched, the batch size is unknown, so limit the first read to 1 entry
        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsUnknownBatch =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsUnknownBatch.getLeft().intValue(), 1);

        Consumer consumerZero = mock(Consumer.class);
        when(consumerZero.getAvgMessagesPerEntry()).thenReturn(0);
        dispatcher.setConsumers(List.of(consumerZero));
        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsZeroAvg =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsZeroAvg.getLeft().intValue(), 1);

        // 2. Unbatched messages (consumer reports avgMessagesPerEntry = 1): 50 permits allow 50 entries
        Consumer consumerUnbatched = mock(Consumer.class);
        when(consumerUnbatched.getAvgMessagesPerEntry()).thenReturn(1);
        dispatcher.setConsumers(List.of(consumerUnbatched));

        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsUnbatched =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsUnbatched.getLeft().intValue(), 50);

        // 3. Batched messages (consumer reports avgMessagesPerEntry = 10):
        // 50 message permits must scale to 50 / 10 = 5 entries
        Consumer consumerBatched = mock(Consumer.class);
        when(consumerBatched.getAvgMessagesPerEntry()).thenReturn(10);
        dispatcher.setConsumers(List.of(consumerBatched));

        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsWithBatching =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsWithBatching.getLeft().intValue(), 5);

        // 4. Multiple consumers with different averages (Key_Shared: avg 2 and avg 10 -> representative avg 6):
        // 50 message permits must scale to 50 / 6 = 8 entries
        Consumer consumer1 = mock(Consumer.class);
        when(consumer1.getAvgMessagesPerEntry()).thenReturn(2);
        Consumer consumer2 = mock(Consumer.class);
        when(consumer2.getAvgMessagesPerEntry()).thenReturn(10);
        dispatcher.setConsumers(List.of(consumer1, consumer2));

        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsMultiConsumer =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsMultiConsumer.getLeft().intValue(), 8);

        // 5. Sub-batch budget (positive permits < avgMessagesPerEntry): allows at least 1 entry for forward progress
        when(rateLimiter.getAvailableDispatchRateLimitOnMsg()).thenReturn(5L);
        dispatcher.setConsumers(List.of(consumerBatched));
        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsSubBatch =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsSubBatch.getLeft().intValue(), 1);

        // 6. Exhausted permits (0 permits): defers reading (-1)
        when(rateLimiter.getAvailableDispatchRateLimitOnMsg()).thenReturn(0L);
        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsExhausted =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsExhausted.getLeft().intValue(), -1);
    }

    @Test
    public void testSingleActiveConsumerRateLimitsWithBatchedMessages() {
        DispatchRateLimiter rateLimiter = mock(DispatchRateLimiter.class);
        when(rateLimiter.getAvailableDispatchRateLimitOnMsg()).thenReturn(50L);
        when(rateLimiter.getAvailableDispatchRateLimitOnByte()).thenReturn(-1L);

        PersistentTopic topicMock = mock(PersistentTopic.class);
        when(topicMock.isSystemTopic()).thenReturn(true);
        when(this.subscriptionMock.getTopic()).thenReturn(topicMock);
        when(topicMock.getBrokerDispatchRateLimiter()).thenReturn(Optional.empty());
        when(topicMock.getDispatchRateLimiter()).thenReturn(Optional.empty());

        Consumer standbyConsumer = mock(Consumer.class);
        when(standbyConsumer.getAvgMessagesPerEntry()).thenReturn(1);

        Consumer activeConsumer = mock(Consumer.class);
        when(activeConsumer.getAvgMessagesPerEntry()).thenReturn(10);

        AbstractDispatcherSingleActiveConsumer singleActiveDispatcher =
                new AbstractDispatcherSingleActiveConsumer(
                        CommandSubscribe.SubType.Failover, 0, "test-topic",
                        this.subscriptionMock, this.svcConfig, null) {
                    private Consumer mockActiveConsumer;

                    public void setActiveConsumer(Consumer consumer) {
                        this.mockActiveConsumer = consumer;
                    }

                    @Override
                    public String getName() {
                        return "test-single-active-dispatcher";
                    }

                    @Override
                    public Consumer getActiveConsumer() {
                        return mockActiveConsumer;
                    }

                    @Override
                    protected void scheduleReadOnActiveConsumer() {}

                    @Override
                    protected void cancelPendingRead() {}

                    @Override
                    public Optional<DispatchRateLimiter> getRateLimiter() {
                        return Optional.of(rateLimiter);
                    }

                    @Override
                    protected boolean isConsumersExceededOnSubscription() {
                        return false;
                    }

                    @Override
                    public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
                        return false;
                    }

                    @Override
                    protected void reScheduleRead() {}

                    @Override
                    public CompletableFuture<Void> addConsumer(Consumer consumer) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void removeConsumer(Consumer consumer) {}

                    @Override
                    public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {}

                    @Override
                    public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {}

                    @Override
                    public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {}

                    @Override
                    public void addUnAckedMessages(int unAckMessages) {}

                    @Override
                    public RedeliveryTracker getRedeliveryTracker() {
                        return null;
                    }
                };

        // 1. Initial state (no active consumer / avg = 0): limits to 1 entry
        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsNoActive =
                singleActiveDispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsNoActive.getLeft().intValue(), 1);

        // 2. Active consumer has avg = 10: 50 permits scale to 50 / 10 = 5 entries
        // (standby consumer's avg = 1 is ignored)
        singleActiveDispatcher.getConsumers().add(standbyConsumer);
        try {
            java.lang.reflect.Method setActive =
                    singleActiveDispatcher.getClass().getMethod("setActiveConsumer", Consumer.class);
            setActive.invoke(singleActiveDispatcher, activeConsumer);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        org.apache.commons.lang3.tuple.Pair<Integer, Long> limitsWithActive =
                singleActiveDispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(limitsWithActive.getLeft().intValue(), 5);
    }

    @Test
    public void testDynamicUpdateOfDispatchThrottlingOnBatchMessageEnabledAppliesToRunningDispatcher() {
        // The broker starts with the default (false) and the dispatcher is created while the setting is false.
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDispatchThrottlingOnBatchMessageEnabled(false);

        DispatchRateLimiter topicRateLimiter = mock(DispatchRateLimiter.class);
        Topic topicMock = mock(Topic.class);
        when(topicMock.getBrokerDispatchRateLimiter()).thenReturn(Optional.empty());
        when(topicMock.getDispatchRateLimiter()).thenReturn(Optional.of(topicRateLimiter));

        // The subscription is consuming the backlog, so delivered entries are subject to dispatch throttling.
        ManagedCursor cursor = mock(ManagedCursor.class);
        when(cursor.isActive()).thenReturn(false);

        AbstractBaseDispatcherTestHelper dispatcher =
                new AbstractBaseDispatcherTestHelper(this.subscriptionMock, config, null);

        // Dynamic update on a running broker: the setting flips to true.
        config.setDispatchThrottlingOnBatchMessageEnabled(true);

        // Deliver 2 batched entries that hold 20 messages in total.
        dispatcher.acquirePermitsForDeliveredMessages(topicMock, cursor, 2, 20, 1000L);

        // Expected: the running dispatcher starts charging the dispatch rate limiter per entry (batch)
        // instead of per message inside batches right away.
        verify(topicRateLimiter).consumeDispatchQuota(2, 1000L);
    }

    @Test
    public void testFilterEntriesForConsumerOfNullElement() {
        List<Entry> entries = new ArrayList<>();
        entries.add(null);

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());

        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, null);
        assertEquals(size, 0);
    }

    @Test
    public void testFilterEntriesForConsumerKeepsNullAckSetAbsentForManyEntries() {
        when(svcConfig.isDispatchThrottlingForFilteredEntriesEnabled()).thenReturn(false);

        EntriesAndExpectedMetadata entries = createEntriesWithVaryingBatchSizes(MANY_ENTRIES_COUNT);

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.entries.size());
        EntryBatchIndexesAcks indexesAcks = EntryBatchIndexesAcks.get(entries.entries.size());
        ManagedCursor cursor = mock(ManagedCursor.class);
        when(cursor.getDeletedBatchIndexesAsLongArray(any(Position.class))).thenReturn(null);
        // Exercise the compatibility default for cursors that implement only the Position-based method.
        when(cursor.getDeletedBatchIndexesAsLongArray(anyLong(), anyLong())).thenCallRealMethod();
        try {
            int size = this.helper.filterEntriesForConsumer(entries.entries, batchSizes, sendMessageInfo,
                    indexesAcks, cursor, false, null);

            assertEquals(size, MANY_ENTRIES_COUNT);
            assertEquals(sendMessageInfo.getTotalMessages(), entries.expectedMessages);
            assertEquals(sendMessageInfo.getTotalBytes(), entries.expectedBytes);
            for (int i = 0; i < MANY_ENTRIES_COUNT; i++) {
                assertEquals(batchSizes.getBatchSize(i), batchSizeForEntry(i));
                assertNull(indexesAcks.getAckSet(i));
            }
            assertEquals(indexesAcks.getTotalAckedIndexCount(), 0);
        } finally {
            entries.release();
            indexesAcks.recycle();
            batchSizes.recyle();
        }
    }


    @Test
    public void testFilterEntriesForConsumerOfEntryFilter() throws Exception {
        Topic mockTopic = mock(Topic.class);
        when(this.subscriptionMock.getTopic()).thenReturn(mockTopic);

        final EntryFilterProvider entryFilterProvider = mock(EntryFilterProvider.class);
        final ServiceConfiguration serviceConfiguration = mock(ServiceConfiguration.class);
        when(serviceConfiguration.isAllowOverrideEntryFilters()).thenReturn(true);
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(serviceConfiguration);
        BrokerService mockBrokerService = mock(BrokerService.class);
        when(mockBrokerService.pulsar()).thenReturn(pulsar);
        when(mockBrokerService.getEntryFilterProvider()).thenReturn(entryFilterProvider);
        when(mockTopic.getBrokerService()).thenReturn(mockBrokerService);
        EntryFilter mockFilter = mock(EntryFilter.class);
        when(mockFilter.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.REJECT);
        when(mockTopic.getEntryFilters()).thenReturn(List.of(mockFilter));
        DispatchRateLimiter subscriptionDispatchRateLimiter = mock(DispatchRateLimiter.class);

        this.helper = new AbstractBaseDispatcherTestHelper(this.subscriptionMock, this.svcConfig,
                subscriptionDispatchRateLimiter);

        List<Entry> entries = new ArrayList<>();

        ByteBuf message = createMessage("message1", 1);
        Entry e = EntryImpl.create(1, 2, message);
        message.release();
        long expectedBytePermits = e.getLength();
        entries.add(e);
        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());

        ManagedCursor cursor = mock(ManagedCursor.class);

        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo,
                null, cursor, false, null);
        assertEquals(size, 0);
        verify(subscriptionDispatchRateLimiter).consumeDispatchQuota(1, expectedBytePermits);
    }

    @Test
    public void testRateLimitProgressionWithFilteredInitialBacklog() {
        Topic mockTopic = mock(Topic.class);
        when(this.subscriptionMock.getTopic()).thenReturn(mockTopic);

        final EntryFilterProvider entryFilterProvider = mock(EntryFilterProvider.class);
        final ServiceConfiguration serviceConfiguration = mock(ServiceConfiguration.class);
        when(serviceConfiguration.isAllowOverrideEntryFilters()).thenReturn(true);
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(serviceConfiguration);
        BrokerService mockBrokerService = mock(BrokerService.class);
        when(mockBrokerService.pulsar()).thenReturn(pulsar);
        when(mockBrokerService.getEntryFilterProvider()).thenReturn(entryFilterProvider);
        when(mockTopic.getBrokerService()).thenReturn(mockBrokerService);
        EntryFilter mockFilter = mock(EntryFilter.class);
        when(mockFilter.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.REJECT);
        when(mockTopic.getEntryFilters()).thenReturn(List.of(mockFilter));

        DispatchRateLimiter rateLimiter = mock(DispatchRateLimiter.class);
        when(rateLimiter.getAvailableDispatchRateLimitOnMsg()).thenReturn(50L);
        when(rateLimiter.getAvailableDispatchRateLimitOnByte()).thenReturn(-1L);

        AbstractBaseDispatcherTestHelper dispatcher =
                new AbstractBaseDispatcherTestHelper(this.subscriptionMock, this.svcConfig, rateLimiter);

        // Consumer starts with unknown average (avgMessagesPerEntry = 0)
        java.util.concurrent.atomic.AtomicInteger consumerAvg = new java.util.concurrent.atomic.AtomicInteger(0);
        Consumer consumer = mock(Consumer.class);
        when(consumer.getAvgMessagesPerEntry()).thenAnswer(inv -> consumerAvg.get());
        doAnswer(inv -> {
            int msgs = inv.getArgument(0);
            int entriesCount = inv.getArgument(1);
            consumerAvg.set(Math.round((float) msgs / entriesCount));
            return null;
        }).when(consumer).updateAvgMessagesPerEntry(anyInt(), anyInt());

        dispatcher.setConsumers(List.of(consumer));

        // 1. Initial read limit before any entries are processed: unknown average limits read to 1 entry
        org.apache.commons.lang3.tuple.Pair<Integer, Long> initialLimits =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(initialLimits.getLeft().intValue(), 1);

        // 2. Broker reads 1 entry with 10 batched messages, but EntryFilter REJECTS it
        List<Entry> entries = new ArrayList<>();
        ByteBuf batchMessage = createBatchMessage("batch-message", 1, 10);
        Entry entry = EntryImpl.create(1, 1, batchMessage);
        batchMessage.release();
        entries.add(entry);

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        ManagedCursor cursor = mock(ManagedCursor.class);

        int acceptedEntries = dispatcher.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo,
                null, cursor, false, consumer);
        assertEquals(acceptedEntries, 0);
        assertEquals(sendMessageInfo.getTotalMessages(), 0);

        // 3. Verify consumer learned batch size (10 msgs / 1 entry = 10) despite all entries being filtered
        assertEquals(consumer.getAvgMessagesPerEntry(), 10);

        // 4. Subsequent fully filtered read with a different batch size does not drift/overwrite established average
        List<Entry> subsequentFilteredEntries = new ArrayList<>();
        ByteBuf largeBatch = createBatchMessage("batch-message", 1, 100);
        Entry largeEntry = EntryImpl.create(1, 2, largeBatch);
        largeBatch.release();
        subsequentFilteredEntries.add(largeEntry);
        int acceptedAgain = dispatcher.filterEntriesForConsumer(subsequentFilteredEntries,
                EntryBatchSizes.get(subsequentFilteredEntries.size()), sendMessageInfo,
                null, cursor, false, consumer);
        assertEquals(acceptedAgain, 0);
        assertEquals(consumer.getAvgMessagesPerEntry(), 10);

        // 5. On subsequent read with 50 permits, rate limit progresses to 50 / 10 = 5 entries
        // instead of staying stuck at 1
        org.apache.commons.lang3.tuple.Pair<Integer, Long> subsequentLimits =
                dispatcher.applyRateLimitsToMessagesAndBytesToRead(100, 1000L);
        assertEquals(subsequentLimits.getLeft().intValue(), 5);
    }

    @Test
    public void testFilterEntriesForConsumerOfTxnMsgAbort() {
        List<Entry> entries = new ArrayList<>();
        ByteBuf message = createTnxAbortMessage("message1", 1);
        entries.add(EntryImpl.create(1, 1, message));
        message.release();

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, null);
        assertEquals(size, 0);
    }

    @Test
    public void testFilterEntriesForConsumerOfTxnBufferAbort() {
        PersistentTopic mockTopic = mock(PersistentTopic.class);
        when(this.subscriptionMock.getTopic()).thenReturn(mockTopic);

        when(mockTopic.isTxnAborted(any(TxnID.class), any())).thenReturn(true);

        List<Entry> entries = new ArrayList<>();
        ByteBuf message = createTnxMessage("message1", 1);
        entries.add(EntryImpl.create(1, 1, message));
        message.release();

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, null);
        assertEquals(size, 0);
    }

    @Test
    public void testFilterEntriesForConsumerOfServerOnlyMarker() {
        List<Entry> entries = new ArrayList<>();
        ByteBuf markerMessage =
                Markers.newReplicatedSubscriptionsSnapshotRequest("testSnapshotId", "testSourceCluster");
        entries.add(EntryImpl.create(1, 1, markerMessage));
        markerMessage.release();

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, null);
        assertEquals(size, 0);
    }

    @Test
    public void testFilterEntriesForConsumerOfDelayedMsg() {
        List<Entry> entries = new ArrayList<>();
        ByteBuf message = createDelayedMessage("message1", 1);
        entries.add(EntryImpl.create(1, 1, message));
        message.release();

        SendMessageInfo sendMessageInfo = SendMessageInfo.getThreadLocal();
        EntryBatchSizes batchSizes = EntryBatchSizes.get(entries.size());
        int size = this.helper.filterEntriesForConsumer(entries, batchSizes, sendMessageInfo, null, null, false, null);
        assertEquals(size, 0);
    }

    private ByteBuf createMessage(String message, int sequenceId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis());
        return serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata,
                Unpooled.copiedBuffer(message.getBytes(UTF_8)));
    }

    private ByteBuf createBatchMessage(String message, int sequenceId, int batchSize) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis())
                .setNumMessagesInBatch(batchSize);
        byte[] messageBytes = message.getBytes(UTF_8);
        // a batch payload takes at least 4 bytes per message, pad it so that the batch size is valid
        ByteBuf payload = Unpooled.buffer().writeBytes(messageBytes)
                .writeZero(Math.max(0, batchSize * 4 - messageBytes.length));
        return serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata, payload);
    }

    private EntriesAndExpectedMetadata createEntriesWithVaryingBatchSizes(int entryCount) {
        EntriesAndExpectedMetadata entries = new EntriesAndExpectedMetadata(entryCount);
        for (int i = 0; i < entryCount; i++) {
            int batchSize = batchSizeForEntry(i);
            ByteBuf message = createBatchMessage(messagePayload(i), i, batchSize);
            Entry entry = EntryImpl.create(1, i, message);
            message.release();
            entries.entries.add(entry);
            entries.expectedMessages += batchSize;
            entries.expectedBytes += entry.getLength();
        }
        return entries;
    }

    private static int batchSizeForEntry(int index) {
        return 1 + (index % 10);
    }

    private static String messagePayload(int index) {
        return "message-" + index + "-" + "x".repeat(1 + (index % 128));
    }

    private static final class EntriesAndExpectedMetadata {
        private final List<Entry> entries;
        private int expectedMessages;
        private long expectedBytes;

        private EntriesAndExpectedMetadata(int entryCount) {
            this.entries = new ArrayList<>(entryCount);
        }

        private void release() {
            entries.forEach(Entry::release);
        }
    }

    private ByteBuf createTnxMessage(String message, int sequenceId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis())
                .setTxnidMostBits(8)
                .setTxnidLeastBits(0);
        return serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata,
                Unpooled.copiedBuffer(message.getBytes(UTF_8)));
    }

    private ByteBuf createTnxAbortMessage(String message, int sequenceId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis())
                .setTxnidMostBits(8)
                .setTxnidLeastBits(0)
                .setMarkerType(MarkerType.TXN_ABORT_VALUE);
        return serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata,
                Unpooled.copiedBuffer(message.getBytes(UTF_8)));
    }

    private ByteBuf createDelayedMessage(String message, int sequenceId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis())
                .setDeliverAtTime(System.currentTimeMillis() + 5000);
        return serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata,
                Unpooled.copiedBuffer(message.getBytes(UTF_8)));
    }

    private static class AbstractBaseDispatcherTestHelper extends AbstractBaseDispatcher {

        private final Optional<DispatchRateLimiter> dispatchRateLimiter;

        protected AbstractBaseDispatcherTestHelper(Subscription subscription,
                                                   ServiceConfiguration serviceConfig,
                                                   DispatchRateLimiter rateLimiter) {
            super(subscription, serviceConfig);
            dispatchRateLimiter = Optional.ofNullable(rateLimiter);
        }

        @Override
        public Optional<DispatchRateLimiter> getRateLimiter() {
            return dispatchRateLimiter;
        }

        @Override
        protected boolean isConsumersExceededOnSubscription() {
            return false;
        }

        @Override
        public boolean trackDelayedDelivery(long ledgerId, long entryId, MessageMetadata msgMetadata) {
            return msgMetadata.hasDeliverAtTime();
        }

        @Override
        protected void reScheduleRead() {

        }

        @Override
        public String getName() {
            return "AbstractBaseDispatcherTestHelper for subscription" + subscription.getName();
        }

        @Override
        public CompletableFuture<Void> addConsumer(Consumer consumer) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void removeConsumer(Consumer consumer) throws BrokerServiceException {

        }

        @Override
        public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {

        }

        @Override
        public boolean isConsumerConnected() {
            return false;
        }

        private List<Consumer> consumers;

        public void setConsumers(List<Consumer> consumers) {
            this.consumers = consumers;
        }

        @Override
        public List<Consumer> getConsumers() {
            return consumers;
        }

        @Override
        public boolean canUnsubscribe(Consumer consumer) {
            return false;
        }

        @Override
        public CompletableFuture<Void> close(boolean disconnectConsumers,
                                             Optional<BrokerLookupData> assignedBrokerLookupData) {
            return null;
        }

        @Override
        public boolean isClosed() {
            return false;
        }

        @Override
        public CompletableFuture<Void> disconnectActiveConsumers(boolean isResetCursor) {
            return null;
        }

        @Override
        public CompletableFuture<Void> disconnectAllConsumers(boolean isResetCursor,
                                                              Optional<BrokerLookupData> assignedBrokerLookupData) {
            return null;
        }

        @Override
        public void reset() {

        }

        @Override
        public CommandSubscribe.SubType getType() {
            return null;
        }

        @Override
        public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {

        }

        @Override
        public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {

        }

        @Override
        public void addUnAckedMessages(int unAckMessages) {

        }

        @Override
        public RedeliveryTracker getRedeliveryTracker() {
            return null;
        }
    }

    @Test(timeOut = 30000)
    public void testSingleActiveRetryDoesNotHoldDispatcherMonitorWhileWaitingForSubscriptionMonitor() throws Exception {
        AbstractDispatcherSingleActiveConsumer dispatcher = new AbstractDispatcherSingleActiveConsumer(
                CommandSubscribe.SubType.Exclusive, 0, "test-topic", subscriptionMock, svcConfig, null) {
            @Override
            public String getName() {
                return "test-single-active-dispatcher";
            }

            @Override
            protected void scheduleReadOnActiveConsumer() {
            }

            @Override
            protected void cancelPendingRead() {
            }

            @Override
            protected boolean isConsumersExceededOnSubscription() {
                return false;
            }

            @Override
            protected void reScheduleRead() {
            }

            @Override
            public RedeliveryTracker getRedeliveryTracker() {
                return null;
            }

            @Override
            public void consumerFlow(Consumer consumer, int additionalNumberOfMessages) {
            }

            @Override
            public void redeliverUnacknowledgedMessages(Consumer consumer, long consumerEpoch) {
            }

            @Override
            public void redeliverUnacknowledgedMessages(Consumer consumer, List<Position> positions) {
            }

            @Override
            public void addUnAckedMessages(int unAckMessages) {
            }
        };

        ServerCnx cnx = mock(ServerCnx.class);
        CompletableFuture<Optional<Boolean>> liveness = new CompletableFuture<>();
        when(cnx.checkConnectionLiveness()).thenReturn(liveness);
        Consumer activeConsumer = mock(Consumer.class);
        when(activeConsumer.cnx()).thenReturn(cnx);
        when(activeConsumer.consumerName()).thenReturn("active");
        when(activeConsumer.getPriorityLevel()).thenReturn(0);
        dispatcher.addConsumer(activeConsumer).join();

        Consumer newConsumer = mock(Consumer.class);
        CountDownLatch disconnectCalled = new CountDownLatch(1);
        doAnswer(invocation -> {
            disconnectCalled.countDown();
            // Consumer#close takes the subscription monitor in Subscription#removeConsumer.
            synchronized (subscriptionMock) {
                return null;
            }
        }).when(newConsumer).disconnect();
        CompletableFuture<Void> addFuture = dispatcher.addConsumer(newConsumer);
        assertThat(addFuture).isNotDone();

        // Close the dispatcher before the asynchronous liveness check retries adding the consumer.
        dispatcher.close(true, Optional.empty());
        assertThat(dispatcher.isClosed()).isTrue();

        Thread retryThread = new Thread(() -> liveness.complete(Optional.of(false)), "add-consumer-retry");
        ExecutorService probeExecutor = Executors.newSingleThreadExecutor();
        Future<Boolean> probe;
        boolean dispatcherMonitorHeldByRetry = false;
        try {
            synchronized (subscriptionMock) {
                retryThread.start();
                awaitBlocked(retryThread);
                probe = probeExecutor.submit(() -> dispatcher.canUnsubscribe(activeConsumer));
                try {
                    probe.get(5, TimeUnit.SECONDS);
                } catch (TimeoutException e) {
                    dispatcherMonitorHeldByRetry = true;
                }
            }
        } finally {
            probeExecutor.shutdownNow();
        }
        retryThread.join(10_000);
        assertThat(retryThread.isAlive()).isFalse();
        assertThat(dispatcherMonitorHeldByRetry)
                .as("The retry path must not hold the dispatcher monitor while waiting for the subscription monitor")
                .isFalse();
        assertThat(disconnectCalled.await(5, TimeUnit.SECONDS)).isTrue();
        verify(newConsumer, times(1)).disconnect();
        assertThat(addFuture.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(dispatcher.getConsumers()).containsExactly(activeConsumer);
    }

    private static void awaitBlocked(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.BLOCKED) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Thread did not block: " + thread.getState());
            }
            Thread.sleep(10);
        }
    }

    @Test
    public void testHasValidNumMessagesInBatchForUncompressedEntry() {
        // each message in a batch takes at least 4 bytes, so a 400-byte payload holds at most 100 messages
        assertValidNumMessagesInBatch(batchMetadata(100), 400, true);
        assertValidNumMessagesInBatch(batchMetadata(101), 400, false);
        assertValidNumMessagesInBatch(batchMetadata(Integer.MAX_VALUE), 400, false);
        assertValidNumMessagesInBatch(batchMetadata(-1), 400, false);
        assertValidNumMessagesInBatch(batchMetadata(Integer.MIN_VALUE), 400, false);
        // counts of 0 and 1 are accepted regardless of the payload size
        assertValidNumMessagesInBatch(batchMetadata(0), 0, true);
        assertValidNumMessagesInBatch(batchMetadata(1), 0, true);
        // a non-batched entry doesn't set the field and defaults to 1
        assertValidNumMessagesInBatch(baseMetadata(), 0, true);
        // uncompressed_size doesn't extend the bound of an uncompressed and unencrypted entry
        assertValidNumMessagesInBatch(batchMetadata(101).setUncompressedSize(4000), 400, false);
    }

    @Test
    public void testHasValidNumMessagesInBatchForCompressedOrEncryptedEntry() {
        // the bound comes from the larger of the payload size and uncompressed_size
        assertValidNumMessagesInBatch(
                batchMetadata(1000).setCompression(CompressionType.LZ4).setUncompressedSize(4000), 400, true);
        assertValidNumMessagesInBatch(
                batchMetadata(1001).setCompression(CompressionType.LZ4).setUncompressedSize(4000), 400, false);
        assertValidNumMessagesInBatch(
                batchMetadata(100).setCompression(CompressionType.LZ4).setUncompressedSize(40), 400, true);
        assertValidNumMessagesInBatch(
                batchMetadata(101).setCompression(CompressionType.LZ4).setUncompressedSize(40), 400, false);
        MessageMetadata encrypted = batchMetadata(1000).setUncompressedSize(4000);
        encrypted.addEncryptionKey().setKey("key").setValue(new byte[]{1});
        assertValidNumMessagesInBatch(encrypted, 400, true);
        encrypted.setNumMessagesInBatch(1001);
        assertValidNumMessagesInBatch(encrypted, 400, false);
        // without uncompressed_size, a compressed entry has no upper bound
        assertValidNumMessagesInBatch(
                batchMetadata(Integer.MAX_VALUE).setCompression(CompressionType.ZSTD), 400, true);
        assertValidNumMessagesInBatch(batchMetadata(-1).setCompression(CompressionType.ZSTD), 400, false);
    }

    private static MessageMetadata baseMetadata() {
        return new MessageMetadata()
                .setSequenceId(1)
                .setProducerName("testProducer")
                .setPublishTime(System.currentTimeMillis());
    }

    private static MessageMetadata batchMetadata(int numMessagesInBatch) {
        return baseMetadata().setNumMessagesInBatch(numMessagesInBatch);
    }

    private static void assertValidNumMessagesInBatch(MessageMetadata metadata, int payloadSize,
                                                      boolean expected) {
        ByteBuf entryData = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata,
                Unpooled.wrappedBuffer(new byte[payloadSize]));
        try {
            int readerIndex = entryData.readerIndex();
            assertEquals(AbstractBaseDispatcher.hasValidNumMessagesInBatch(metadata, entryData), expected,
                    "numMessagesInBatch=" + metadata.getNumMessagesInBatch() + ", payloadSize=" + payloadSize);
            assertEquals(entryData.readerIndex(), readerIndex);
        } finally {
            entryData.release();
        }
    }
}
