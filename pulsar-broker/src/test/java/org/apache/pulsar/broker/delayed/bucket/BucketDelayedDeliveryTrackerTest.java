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
package org.apache.pulsar.broker.delayed.bucket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;
import static org.testng.AssertJUnit.assertFalse;
import com.google.common.collect.Range;
import io.netty.buffer.Unpooled;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.proto.MLDataFormats;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.pulsar.broker.delayed.AbstractDeliveryTrackerTest;
import org.apache.pulsar.broker.delayed.MockBucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.MockManagedCursor;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.awaitility.Awaitility;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BucketDelayedDeliveryTrackerTest extends AbstractDeliveryTrackerTest {

    private BucketSnapshotStorage bucketSnapshotStorage;

    @AfterMethod
    public void clean() throws Exception {
        if (bucketSnapshotStorage != null) {
            bucketSnapshotStorage.close();
        }
    }

    @DataProvider(name = "delayedTracker")
    public Object[][] provider(Method method) throws Exception {
        dispatcher = mock(AbstractPersistentDispatcherMultipleConsumers.class);
        clock = mock(Clock.class);
        clockTime = new AtomicLong();
        when(clock.millis()).then(x -> clockTime.get());

        bucketSnapshotStorage = new MockBucketSnapshotStorage();
        bucketSnapshotStorage.start();
        ManagedCursor cursor = new MockManagedCursor("my_test_cursor");
        doReturn(cursor).when(dispatcher).getCursor();
        doReturn("persistent://public/default/testDelay" + " / " + cursor.getName()).when(dispatcher).getName();

        final String methodName = method.getName();
        return switch (methodName) {
            case "test" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 1, clock,
                            false, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
            }};
            case "testWithTimer" -> {
                Timer timer = mock(Timer.class);

                AtomicLong clockTime = new AtomicLong();
                Clock clock = mock(Clock.class);
                when(clock.millis()).then(x -> clockTime.get());

                NavigableMap<Long, TimerTask> tasks = new TreeMap<>();

                when(timer.newTimeout(any(), anyLong(), any())).then(invocation -> {
                    TimerTask task = invocation.getArgument(0, TimerTask.class);
                    long timeout = invocation.getArgument(1, Long.class);
                    TimeUnit unit = invocation.getArgument(2, TimeUnit.class);
                    long scheduleAt = clockTime.get() + unit.toMillis(timeout);
                    tasks.put(scheduleAt, task);

                    Timeout t = mock(Timeout.class);
                    when(t.cancel()).then(i -> {
                        tasks.remove(scheduleAt, task);
                        return null;
                    });
                    return t;
                });

                yield new Object[][]{{
                        new BucketDelayedDeliveryTracker(dispatcher, timer, 1, clock,
                                false, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50),
                        tasks
                }};
            }
            case "testAddWithinTickTime" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100, clock,
                            false, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
            }};
            case "testAddMessageWithStrictDelay" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100, clock,
                            true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
            }};
            case "testAddMessageWithDeliverAtTimeAfterNowBeforeTickTimeFrequencyWithStrict" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 1000, clock,
                            true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
            }};
            case "testAddMessageWithDeliverAtTimeAfterNowAfterTickTimeFrequencyWithStrict", "testRecoverSnapshot" ->
                    new Object[][]{{
                            new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                                    true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
                    }};
            case "testAddMessageWithDeliverAtTimeAfterFullTickTimeWithStrict", "testExistDelayedMessage" ->
                    new Object[][]{{
                            new BucketDelayedDeliveryTracker(dispatcher, timer, 500, clock,
                                    true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
                    }};
            case "testMergeSnapshot", "testWithBkException", "testWithCreateFailDowngrade",
                     "testReplayAcrossRecoveredBucket" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                            true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 10)
            }};
            case "testMaxIndexesPerSegment" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                            true, bucketSnapshotStorage, 20, TimeUnit.HOURS.toMillis(1), 5, 100)
            }};
            case "testExpiredTrackedMessageReturnsFalse", "testRecoverThenExpireAddMessage",
                     "testLoadsNextSnapshotSegmentAfterCutoff",
                     "testDoesNotLoadNextSnapshotSegmentBeforeCutoff" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 1, clock,
                            true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50)
            }};
            default -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 1, clock,
                            true, bucketSnapshotStorage, 1000, TimeUnit.MILLISECONDS.toMillis(100), -1, 50)
            }};
        };
    }

    @Test(dataProvider = "delayedTracker")
    public void testContainsMessage(BucketDelayedDeliveryTracker tracker) {
        tracker.addMessage(1, 1, 10);
        tracker.addMessage(2, 2, 20);

        assertTrue(tracker.containsMessage(1, 1));
        clockTime.set(20);

        Set<Position> scheduledMessages = tracker.getScheduledMessages(1);
        assertEquals(scheduledMessages.stream().findFirst().get().getEntryId(), 1);

        tracker.addMessage(3, 3, 30);

        tracker.addMessage(4, 4, 30);

        tracker.addMessage(5, 5, 30);

        tracker.addMessage(6, 6, 30);

        assertTrue(tracker.containsMessage(3, 3));

        tracker.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testExpiredTrackedMessageReturnsFalse(BucketDelayedDeliveryTracker tracker) {
        clockTime.set(1000);
        assertTrue(tracker.addMessage(1, 1, 2000));
        assertTrue(tracker.containsMessage(1, 1));

        clockTime.set(2500);

        assertFalse(
                "Expired tracked message should return false so dispatcher delivers immediately",
                tracker.addMessage(1, 1, 2000));

        tracker.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testRecoverThenExpireAddMessage(BucketDelayedDeliveryTracker tracker) throws Exception {
        clockTime.set(0);
        for (int i = 1; i <= 6; i++) {
            tracker.addMessage(i, i, i * 1000);
        }

        Awaitility.await().untilAsserted(() ->
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

        tracker.close();

        clockTime.set(0);
        @Cleanup
        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(
                dispatcher, timer, 100000, clock, true,
                bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

        assertTrue(tracker2.containsMessage(1, 1));

        clockTime.set(10000);

        assertFalse(
                "Recovered message that is now expired should return false",
                tracker2.addMessage(1, 1, 1000));
    }

    @Test(dataProvider = "delayedTracker")
    public void testDoesNotLoadNextSnapshotSegmentBeforeCutoff(BucketDelayedDeliveryTracker tracker)
            throws Exception {
        for (int i = 1; i <= 6; i++) {
            tracker.addMessage(i, i, i * 10);
        }

        Awaitility.await().untilAsserted(() ->
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

        tracker.close();

        MockManagedCursor recoveredCursor = spy((MockManagedCursor) dispatcher.getCursor());
        doReturn(PositionFactory.create(3, 0)).when(recoveredCursor).getMarkDeletedPosition();
        doReturn(recoveredCursor).when(dispatcher).getCursor();

        clockTime.set(1);
        MockBucketSnapshotStorage localStorage = spy((MockBucketSnapshotStorage) bucketSnapshotStorage);
        @Cleanup
        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(
                dispatcher, timer, 1000, clock, true, localStorage, 4, TimeUnit.MILLISECONDS.toMillis(10), 2, 50);

        // Recovery loads segment 1; reset so the assertion observes only getScheduledMessages-driven loads.
        clearInvocations(localStorage);
        assertTrue(tracker2.getScheduledMessages(10).isEmpty());

        Awaitility.await().during(3, TimeUnit.SECONDS).untilAsserted(() ->
                verify(localStorage, never()).getBucketSnapshotSegment(anyLong(), anyLong(), anyLong()));
    }

    @Test(dataProvider = "delayedTracker")
    public void testLoadsNextSnapshotSegmentAfterCutoff(BucketDelayedDeliveryTracker tracker)
            throws Exception {
        for (int i = 1; i <= 6; i++) {
            tracker.addMessage(i, i, i * 100);
        }

        Awaitility.await().untilAsserted(() ->
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

        tracker.close();

        MockManagedCursor recoveredCursor = spy((MockManagedCursor) dispatcher.getCursor());
        doReturn(PositionFactory.create(3, 0)).when(recoveredCursor).getMarkDeletedPosition();
        doReturn(recoveredCursor).when(dispatcher).getCursor();

        clockTime.set(0);
        MockBucketSnapshotStorage localStorage = spy((MockBucketSnapshotStorage) bucketSnapshotStorage);
        @Cleanup
        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(
                dispatcher, timer, 1000, clock, true, localStorage, 4, TimeUnit.MILLISECONDS.toMillis(10), 2, 50);

        // Trigger the segment loading. Accumulate the results of every call: when the segment
        // futures complete quickly the first call can already consume (4, 4), leaving later calls
        // with an empty queue.
        clockTime.set(600);
        NavigableSet<Position> scheduledMessages = tracker2.getScheduledMessages(10);
        Awaitility.await().untilAsserted(() -> {
            scheduledMessages.addAll(tracker2.getScheduledMessages(10));
            assertTrue(scheduledMessages.contains(PositionFactory.create(4, 4)));
            verify(localStorage, atLeastOnce()).getBucketSnapshotSegment(anyLong(), anyLong(), anyLong());
        });
    }

    @Test(dataProvider = "delayedTracker", invocationCount = 10)
    public void testRecoverSnapshot(BucketDelayedDeliveryTracker tracker) throws Exception {
        for (int i = 1; i <= 100; i++) {
            tracker.addMessage(i, i, i * 10);
        }

        assertEquals(tracker.getNumberOfDelayedMessages(), 100);

        clockTime.set(1 * 10);

        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(
                    tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging
                            || !x.getSnapshotCreateFuture().get().isDone()));
        });

        assertTrue(tracker.hasMessageAvailable());
        Set<Position> scheduledMessages = new TreeSet<>();
        Awaitility.await().untilAsserted(() -> {
            scheduledMessages.addAll(tracker.getScheduledMessages(100));
            assertEquals(scheduledMessages.size(), 1);
        });

        tracker.addMessage(101, 101, 101 * 10);

        tracker.close();

        clockTime.set(30 * 10);

        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(dispatcher, timer, 1000, clock,
                true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

        assertFalse(tracker2.containsMessage(101, 101));
        assertEquals(tracker2.getNumberOfDelayedMessages(), 70);

        clockTime.set(100 * 10);

        assertTrue(tracker2.hasMessageAvailable());
        Set<Position> scheduledMessages2 = new TreeSet<>();

        Awaitility.await().untilAsserted(() -> {
            scheduledMessages2.addAll(tracker2.getScheduledMessages(70));
            assertEquals(scheduledMessages2.size(), 70);
        });

        int i = 31;
        for (Position scheduledMessage : scheduledMessages2) {
            assertEquals(scheduledMessage, PositionFactory.create(i, i));
            i++;
        }

        tracker2.close();
    }

    @Test
    public void testRoaringBitmapSerialize() {
        List<Long> data = List.of(1L, 3L, 5L, 10L, 16L, 18L, 999L, 0L);
        RoaringBitmap roaringBitmap = new RoaringBitmap();
        for (Long datum : data) {
            roaringBitmap.add(datum, datum + 1);
        }

        assertEquals(roaringBitmap.getCardinality(), data.size());
        for (Long datum : data) {
            assertTrue(roaringBitmap.contains(datum, datum + 1));
        }

        byte[] array = new byte[roaringBitmap.serializedSizeInBytes()];
        roaringBitmap.serialize(ByteBuffer.wrap(array));

        RoaringBitmap roaringBitmap2 = new ImmutableRoaringBitmap(ByteBuffer.wrap(array)).toRoaringBitmap();
        assertEquals(roaringBitmap2.getCardinality(), data.size());
        for (Long datum : data) {
            assertTrue(roaringBitmap2.contains(datum, datum + 1));
        }

        byte[] array2 = new byte[roaringBitmap2.serializedSizeInBytes()];
        roaringBitmap.serialize(ByteBuffer.wrap(array2));

        assertTrue(Arrays.equals(array, array2));
        assertNotSame(array, array2);
    }

    @Test(dataProvider = "delayedTracker")
    public void testMergeSnapshot(final BucketDelayedDeliveryTracker tracker) throws Exception {
        for (int i = 1; i <= 110; i++) {
            tracker.addMessage(i, i, i * 10);
            Awaitility.await().untilAsserted(() -> {
                Assert.assertTrue(
                        tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging));
            });
        }

        assertEquals(110, tracker.getNumberOfDelayedMessages());

        int size = tracker.getImmutableBuckets().asMapOfRanges().size();

        assertTrue(size <= 10);

        tracker.addMessage(111, 1011, 111 * 10);
        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(
                    tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging));
        });

        MutableLong delayedMessagesInSnapshot = new MutableLong();
        tracker.getImmutableBuckets().asMapOfRanges().forEach((k, v) -> {
            delayedMessagesInSnapshot.add(v.getNumberBucketDelayedMessages());
        });

        tracker.close();

        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(dispatcher, timer, 1000, clock,
                true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 10);

        assertEquals(tracker2.getNumberOfDelayedMessages(), delayedMessagesInSnapshot.getValue());

        for (int i = 1; i <= 110; i++) {
            tracker2.addMessage(i, i, i * 10);
        }

        clockTime.set(110 * 10);

        NavigableSet<Position> scheduledMessages = new TreeSet<>();
        Awaitility.await().untilAsserted(() -> {
            scheduledMessages.addAll(tracker2.getScheduledMessages(110));
            assertEquals(scheduledMessages.size(), 110);
        });
        for (int i = 1; i <= 110; i++) {
            Position position = scheduledMessages.pollFirst();
            assertEquals(position, PositionFactory.create(i, i));
        }

        tracker2.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testWithBkException(final BucketDelayedDeliveryTracker tracker) throws Exception {
        MockBucketSnapshotStorage mockBucketSnapshotStorage = (MockBucketSnapshotStorage) bucketSnapshotStorage;
        mockBucketSnapshotStorage.injectCreateException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Create entry"));
        mockBucketSnapshotStorage.injectGetMetaDataException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Get entry"));
        mockBucketSnapshotStorage.injectGetSegmentException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Get entry"));
        mockBucketSnapshotStorage.injectDeleteException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Delete entry"));

        assertEquals(1, mockBucketSnapshotStorage.createExceptionQueue.size());
        assertEquals(1, mockBucketSnapshotStorage.getMetaDataExceptionQueue.size());
        assertEquals(1, mockBucketSnapshotStorage.getSegmentExceptionQueue.size());
        assertEquals(1, mockBucketSnapshotStorage.deleteExceptionQueue.size());

        for (int i = 1; i <= 110; i++) {
            tracker.addMessage(i, i, i * 10);
            Awaitility.await().untilAsserted(() -> {
                Assert.assertTrue(
                        tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging));
            });
        }

        assertEquals(110, tracker.getNumberOfDelayedMessages());

        int size = tracker.getImmutableBuckets().asMapOfRanges().size();

        assertTrue(size <= 10);

        tracker.addMessage(111, 1011, 111 * 10);
        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(
                    tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging));
        });

        MutableLong delayedMessagesInSnapshot = new MutableLong();
        tracker.getImmutableBuckets().asMapOfRanges().forEach((k, v) -> {
            delayedMessagesInSnapshot.add(v.getNumberBucketDelayedMessages());
        });

        tracker.close();

        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(dispatcher, timer, 1000, clock,
                true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 10);

        Long delayedMessagesInSnapshotValue = delayedMessagesInSnapshot.getValue();
        assertEquals(tracker2.getNumberOfDelayedMessages(), delayedMessagesInSnapshotValue);

        clockTime.set(110 * 10);

        mockBucketSnapshotStorage.injectGetSegmentException(
                new BucketSnapshotPersistenceException("Bookie operation timeout1, op: Get entry"));
        mockBucketSnapshotStorage.injectGetSegmentException(
                new BucketSnapshotPersistenceException("Bookie operation timeout2, op: Get entry"));
        mockBucketSnapshotStorage.injectGetSegmentException(
                new BucketSnapshotPersistenceException("Bookie operation timeout3, op: Get entry"));
        mockBucketSnapshotStorage.injectGetSegmentException(
                new BucketSnapshotPersistenceException("Bookie operation timeout4, op: Get entry"));

        assertEquals(tracker2.getScheduledMessages(100).size(), 0);

        Set<Position> scheduledMessages = new TreeSet<>();
        Awaitility.await().untilAsserted(() -> {
            scheduledMessages.addAll(tracker2.getScheduledMessages(100));
            assertEquals(scheduledMessages.size(), delayedMessagesInSnapshotValue);
        });

        assertTrue(mockBucketSnapshotStorage.createExceptionQueue.isEmpty());
        assertTrue(mockBucketSnapshotStorage.getMetaDataExceptionQueue.isEmpty());
        assertTrue(mockBucketSnapshotStorage.getSegmentExceptionQueue.isEmpty());
        assertTrue(mockBucketSnapshotStorage.deleteExceptionQueue.isEmpty());

        tracker2.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testReplayAcrossRecoveredBucket(BucketDelayedDeliveryTracker tracker) throws Exception {
        // Exhaust the initial create and its retries for ledgers 1-5, then persist ledgers 6-10.
        for (int i = 0; i < 4; i++) {
            ((MockBucketSnapshotStorage) bucketSnapshotStorage).injectCreateException(
                    new BucketSnapshotPersistenceException("Snapshot creation failed"));
        }
        try (tracker) {
            for (int i = 1; i <= 11; i++) {
                tracker.addMessage(i, 0, i * 1000L);
            }
            Awaitility.await().until(() -> tracker.getImmutableBuckets().get(1L) == null
                    && tracker.getImmutableBuckets().get(6L).getSnapshotCreateFuture().orElseThrow().isDone());
        }

        // Ledger 1 is due on replay, leaving only four messages before the recovered bucket.
        clockTime.set(1000);
        try (var recovered = new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                true, bucketSnapshotStorage, 5, 10, -1, 10)) {
            assertThat(recovered.getImmutableBuckets().get(6L)).isNotNull();
            assertFalse(recovered.addMessage(1, 0, 1000));
            for (int i = 2; i <= 16; i++) {
                assertTrue(recovered.addMessage(i, 0, i * 1000L));
            }
            for (int i = 2; i <= 16; i++) {
                clockTime.set(i * 1000L);
                Position expected = PositionFactory.create(i, 0);
                var delivered = Awaitility.await().alias("delivery of " + expected)
                        .pollInterval(10, TimeUnit.MILLISECONDS)
                        .until(() -> recovered.getScheduledMessages(16), positions -> !positions.isEmpty());
                assertThat(delivered).containsExactly(expected);
            }
            assertEquals(recovered.getNumberOfDelayedMessages(), 0L);
        }
    }

    @Test(dataProvider = "delayedTracker")
    public void testWithCreateFailDowngrade(BucketDelayedDeliveryTracker tracker) {
        MockBucketSnapshotStorage mockBucketSnapshotStorage = (MockBucketSnapshotStorage) bucketSnapshotStorage;
        mockBucketSnapshotStorage.injectCreateException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Create entry"));
        mockBucketSnapshotStorage.injectCreateException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Create entry"));
        mockBucketSnapshotStorage.injectCreateException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Create entry"));
        mockBucketSnapshotStorage.injectCreateException(
                new BucketSnapshotPersistenceException("Bookie operation timeout, op: Create entry"));

        assertEquals(4, mockBucketSnapshotStorage.createExceptionQueue.size());

        for (int i = 1; i <= 6; i++) {
            tracker.addMessage(i, i, i * 10);
        }

        Awaitility.await().untilAsserted(() -> assertEquals(0, tracker.getImmutableBuckets().asMapOfRanges().size()));

        clockTime.set(5 * 10);

        assertEquals(6, tracker.getNumberOfDelayedMessages());

        NavigableSet<Position> scheduledMessages = tracker.getScheduledMessages(5);
        for (int i = 1; i <= 5; i++) {
            Position position = scheduledMessages.pollFirst();
            assertEquals(position, PositionFactory.create(i, i));
        }

        tracker.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testMaxIndexesPerSegment(BucketDelayedDeliveryTracker tracker) {
        for (int i = 1; i <= 101; i++) {
            tracker.addMessage(i, i, i * 10);
        }

        assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 5);

        tracker.getImmutableBuckets().asMapOfRanges().forEach((k, bucket) -> {
            assertEquals(bucket.getLastSegmentEntryId(), 4);
        });

        tracker.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testClear(BucketDelayedDeliveryTracker tracker)
            throws ExecutionException, InterruptedException, TimeoutException {
      for (int i = 1; i <= 1001; i++) {
          tracker.addMessage(i, i, i * 10);
      }

      assertEquals(tracker.getNumberOfDelayedMessages(), 1001);
      assertTrue(tracker.getImmutableBuckets().asMapOfRanges().size() > 0);
      assertEquals(tracker.getLastMutableBucket().size(), 1);

      tracker.clear().get(1, TimeUnit.MINUTES);

      assertEquals(tracker.getNumberOfDelayedMessages(), 0);
      assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
      assertEquals(tracker.getLastMutableBucket().size(), 0);
      assertEquals(tracker.getSharedBucketPriorityQueue().size(), 0);

      tracker.close();
    }

    private static class GateSecondSegmentLoadStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> secondSegmentGate = new CompletableFuture<>();

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                long firstSegmentEntryId, long lastSegmentEntryId) {
            if (firstSegmentEntryId == 2) {
                return secondSegmentGate.thenApply(__ -> List.of());
            }
            return super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
        }
    }

    private static void completeDeliveryRead(Position key, ReadEntryCallback callback) {
        MessageMetadata metadata = new MessageMetadata().setProducerName("test").setSequenceId(1)
                .setPublishTime(0).setDeliverAtTime(key.getEntryId() * 10);
        var buffer = Commands.serializeMetadataAndPayload(Commands.ChecksumType.None, metadata, Unpooled.EMPTY_BUFFER);
        EntryImpl entry = EntryImpl.create(key.getLedgerId(), key.getEntryId(), buffer);
        buffer.release();
        callback.readEntryComplete(entry, null);
    }

    private void startRebuild(TrackerWithStorage ts) throws Exception {
        for (int i = 1; i <= 6; i++) {
            ts.tracker.addMessage(i, i, 10L * i);
        }
        ts.tracker.getImmutableBuckets().get(1L).getSnapshotCreateFuture().orElseThrow().get(3, TimeUnit.SECONDS);
        ts.clockTime.set(100);
        ts.tracker.getScheduledMessages(10);
    }

    @Test
    public void testRebuildRetriesOnlyFailedPosition() throws Exception {
        Timer retryTimer = mock(Timer.class);
        Map<Long, TimerTask> retries = new HashMap<>();
        when(retryTimer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            retries.put(invocation.getArgument(1), invocation.getArgument(0));
            return mock(Timeout.class);
        });
        ManagedLedger ledger = mock(ManagedLedger.class);
        ManagedCursor cursor = spy(new MockManagedCursor("rebuild"));
        doReturn(ledger).when(cursor).getManagedLedger();
        doReturn(PositionFactory.create(2, 2)).when(cursor).getMarkDeletedPosition();
        doReturn(true).when(cursor).isMessageDeleted(PositionFactory.create(2, 2));
        GateSecondSegmentLoadStorage storage = new GateSecondSegmentLoadStorage();
        storage.secondSegmentGate.completeExceptionally(new BucketNotExistException("Missing snapshot"));
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, cursor, retryTimer);
        try {
            List<Long> reads = new ArrayList<>();
            doAnswer(invocation -> {
                Position key = invocation.getArgument(0);
                reads.add(key.getEntryId());
                ReadEntryCallback callback = invocation.getArgument(1);
                if (key.getEntryId() == 4 && reads.size() <= 3) {
                    callback.readEntryFailed(new ManagedLedgerException("Read failed"), null);
                } else {
                    completeDeliveryRead(key, callback);
                }
                return null;
            }).when(ledger).asyncReadEntry(any(), any(), any());
            startRebuild(ts);
            assertEquals(reads, List.of(3L, 4L));
            assertTrue(ts.tracker.getScheduledMessages(10).isEmpty());
            retries.remove(1000L).run(null);
            assertEquals(reads, List.of(3L, 4L, 4L));
            retries.remove(2000L).run(null);
            assertEquals(reads, List.of(3L, 4L, 4L, 4L, 5L));
            assertEquals(ts.tracker.getScheduledMessages(10), Set.of(PositionFactory.create(3, 3),
                    PositionFactory.create(4, 4), PositionFactory.create(5, 5), PositionFactory.create(6, 6)));
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0L);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testCancelRebuildDuringBackoff() throws Exception {
        for (boolean close : new boolean[]{false, true}) {
            Timer retryTimer = mock(Timer.class);
            Timeout retry = mock(Timeout.class);
            AtomicReference<TimerTask> task = new AtomicReference<>();
            when(retryTimer.newTimeout(any(), eq(1000L), eq(TimeUnit.MILLISECONDS))).thenAnswer(invocation -> {
                task.set(invocation.getArgument(0));
                return retry;
            });
            GateSecondSegmentLoadStorage storage = new GateSecondSegmentLoadStorage();
            storage.secondSegmentGate.completeExceptionally(new BucketNotExistException("Missing snapshot"));
            TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, null, retryTimer);
            try {
                ManagedLedger ledger = ts.cursor.getManagedLedger();
                doAnswer(invocation -> {
                    ReadEntryCallback callback = invocation.getArgument(1);
                    callback.readEntryFailed(new ManagedLedgerException("Unreadable entry"), null);
                    return null;
                }).when(ledger).asyncReadEntry(any(), any(), any());
                startRebuild(ts);
                assertTrue(ts.tracker.containsMessage(2, 2));
                if (close) {
                    ts.tracker.close();
                } else {
                    ts.tracker.clear().get(3, TimeUnit.SECONDS);
                }
                verify(retry).cancel();
                task.get().run(retry);
                verify(ledger).asyncReadEntry(any(), any(), any());
            } finally {
                if (!close) {
                    ts.tracker.close();
                }
                storage.close();
            }
        }
    }

    @Test
    public void testClearStopsRebuild() throws Exception {
        GateSecondSegmentLoadStorage storage = new GateSecondSegmentLoadStorage();
        storage.secondSegmentGate.completeExceptionally(new BucketNotExistException("Missing snapshot"));
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            ManagedLedger ledger = ts.cursor.getManagedLedger();
            AtomicReference<ReadEntryCallback> read = new AtomicReference<>();
            doAnswer(invocation -> {
                read.set(invocation.getArgument(1));
                return null;
            }).when(ledger).asyncReadEntry(any(), any(), any());
            startRebuild(ts);
            var clear = ts.tracker.clear();
            var again = ts.tracker.clear();
            completeDeliveryRead(PositionFactory.create(2, 2), read.get());
            verify(ledger).asyncReadEntry(any(), any(), any());
            CompletableFuture.allOf(clear, again).get(3, TimeUnit.SECONDS);
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0L);
        } finally {
            ts.close();
        }
    }

    @DataProvider
    public Object[][] missingSnapshots() {
        return new Object[][] {
                {new BucketNotExistException("Missing snapshot"), false},
                {new BucketSnapshotPersistenceException(
                        BKException.create(BKException.Code.NoSuchEntryException)), true}
        };
    }

    @Test(dataProvider = "missingSnapshots")
    public void testMissingSnapshotSegment(Exception failure, boolean reload) throws Exception {
        GateSecondSegmentLoadStorage storage = new GateSecondSegmentLoadStorage();
        storage.secondSegmentGate.completeExceptionally(failure);
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        TrackerWithStorage active = ts;
        try {
            doAnswer(invocation -> {
                Position key = invocation.getArgument(0);
                ReadEntryCallback callback = invocation.getArgument(1);
                completeDeliveryRead(key, callback);
                return null;
            }).when(ts.cursor.getManagedLedger()).asyncReadEntry(any(), any(), any());
            for (int i = 1; i <= 12; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() -> {
                var buckets = ts.tracker.getImmutableBuckets().asMapOfRanges().values();
                assertEquals(buckets.size(), 2);
                assertTrue(buckets.stream().allMatch(b -> b.getSnapshotCreateFuture().orElseThrow().isDone()));
            });
            if (reload) {
                ManagedCursor cursor = ts.cursor;
                ts.tracker.close();
                active = createTrackerWithMockLedger(0L, 50, storage, cursor, mock(Timer.class));
            }
            BucketDelayedDeliveryTracker tracker = active.tracker;
            for (int i = 1; i <= (reload ? 10 : 12); i++) {
                active.clockTime.set(10L * i);
                Position expected = PositionFactory.create(i, i);
                Awaitility.await().atMost(3, TimeUnit.SECONDS).untilAsserted(() ->
                        assertEquals(tracker.getScheduledMessages(12), Set.of(expected)));
                assertTrue(tracker.getScheduledMessages(12).isEmpty());
            }
            assertEquals(tracker.getNumberOfDelayedMessages(), 0L);
        } finally {
            active.close();
        }
    }

    private static class TrackerWithStorage {
        final ManagedCursor cursor;
        final BucketDelayedDeliveryTracker tracker;
        final MockBucketSnapshotStorage storage;
        final AtomicLong clockTime;

        TrackerWithStorage(BucketDelayedDeliveryTracker tracker, MockBucketSnapshotStorage storage,
                           AtomicLong clockTime, ManagedCursor cursor) {
            this.cursor = cursor;
            this.tracker = tracker;
            this.storage = storage;
            this.clockTime = clockTime;
        }

        void close() throws Exception {
            tracker.close();
            storage.close();
        }
    }

    private static class BlockingDeleteStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> firstDeleteFuture = new CompletableFuture<>();
        final AtomicLong deleteCalls = new AtomicLong();

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (deleteCalls.incrementAndGet() <= 4) {
                return firstDeleteFuture;
            }
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    private static class RecordingDeleteStorage extends MockBucketSnapshotStorage {
        final AtomicLong deleteCalls = new AtomicLong();

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            deleteCalls.incrementAndGet();
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    /**
     * Keeps every snapshot creation in flight until {@link #createGate} completes, so that bucket ids
     * are still unknown while the trim runs.
     */
    private static class BlockingCreateStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> createGate = new CompletableFuture<>();

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            CompletableFuture<Long> createFuture = super.createBucketSnapshot(snapshotMetadata,
                    bucketSnapshotSegments, bucketKey, topicName, cursorName);
            return createGate.thenCompose(__ -> createFuture);
        }
    }

    private ImmutableBucket createMergeableBucket(TrackerWithStorage trackerWithStorage, long startLedgerId,
                                                  long endLedgerId, List<Long> firstScheduleTimestamps) {
        MutableBucket mutableBucket = trackerWithStorage.tracker.getLastMutableBucket();
        ImmutableBucket bucket = new ImmutableBucket(mutableBucket.dispatcherName, mutableBucket.cursor,
                mutableBucket.sequencer, mutableBucket.bucketSnapshotStorage, startLedgerId, endLedgerId);
        bucket.setCurrentSegmentEntryId(1);
        bucket.setLastSegmentEntryId(firstScheduleTimestamps.size());
        bucket.setFirstScheduleTimestamps(firstScheduleTimestamps);
        bucket.setNumberBucketDelayedMessages(1);
        return bucket;
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, new MockBucketSnapshotStorage());
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage, null, mock(Timer.class));
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage, ManagedCursor cursor,
                                                          Timer trackerTimer) throws Exception {
        storage.start();

        ManagedLedger mockLedger = mock(ManagedLedger.class);
        NavigableMap<Long, MLDataFormats.ManagedLedgerInfo.LedgerInfo> ledgerInfo = new TreeMap<>();
        ledgerInfo.put(firstLedgerId, mock(MLDataFormats.ManagedLedgerInfo.LedgerInfo.class));
        when(mockLedger.getLedgersInfo()).thenReturn(ledgerInfo);
        when(mockLedger.getName()).thenReturn("test-ledger");

        ManagedCursor mockCursor = cursor != null ? cursor : new MockManagedCursor("test-cursor") {
            @Override
            public ManagedLedger getManagedLedger() {
                return mockLedger;
            }

            @Override
            public Position getMarkDeletedPosition() {
                return PositionFactory.create(firstLedgerId, -1);
            }
        };

        AbstractPersistentDispatcherMultipleConsumers disp =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock mockClock = mock(Clock.class);
        AtomicLong mockClockTime = new AtomicLong();
        when(mockClock.millis()).then(x -> mockClockTime.get());
        doReturn(mockCursor).when(disp).getCursor();
        doReturn("persistent://public/default/testDelay" + " / " + mockCursor.getName()).when(disp).getName();

        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(disp, trackerTimer,
                100000, mockClock, true, storage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, maxNumBuckets);
        return new TrackerWithStorage(tracker, storage, mockClockTime, mockCursor);
    }

    @DataProvider(name = "smallMaxNumBuckets")
    private Object[][] smallMaxNumBuckets() {
        return new Object[][]{{1}, {2}, {3}};
    }

    @Test(dataProvider = "smallMaxNumBuckets")
    public void testMergeSupportsSmallMaxNumBuckets(int maxNumBuckets) throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, maxNumBuckets);
        int messageCount = (maxNumBuckets + 1) * 5 + 1;
        NavigableSet<Position> expectedMessages = new TreeSet<>();
        try {
            for (int i = 1; i <= messageCount; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i % 5 == 0 ? 20L : 10L));
                expectedMessages.add(PositionFactory.create(i, i));
            }

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                synchronized (ts.tracker) {
                    List<ImmutableBucket> buckets = List.copyOf(
                            ts.tracker.getImmutableBuckets().asMapOfRanges().values());
                    assertTrue(!buckets.isEmpty());
                    assertTrue(buckets.size() <= maxNumBuckets);
                    assertTrue(buckets.stream().noneMatch(bucket -> bucket.merging
                            || bucket.getSnapshotCreateFuture()
                                    .map(future -> !future.isDone() || future.isCompletedExceptionally())
                                    .orElse(true)));
                }
            });

            ts.clockTime.set(20L);
            List<Position> scheduledMessages = new ArrayList<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                scheduledMessages.addAll(ts.tracker.getScheduledMessages(expectedMessages.size()));
                assertEquals(scheduledMessages.size(), expectedMessages.size());
            });
            assertEquals(new TreeSet<>(scheduledMessages), expectedMessages);
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0L);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testTrimRemovesOrphanedBuckets() throws Exception {
        long firstLedgerId = 31L;
        int messageCount = 36;
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 5);

        for (int i = 1; i <= messageCount; i++) {
            ts.tracker.addMessage(i, i, i * 10);
        }
        // Trim and merge run asynchronously once the bucket exceeding maxNumBuckets is sealed.
        Awaitility.await().untilAsserted(() -> {
            synchronized (ts.tracker) {
                Map<Range<Long>, ImmutableBucket> buckets = ts.tracker.getImmutableBuckets().asMapOfRanges();
                Assert.assertTrue(buckets.values().stream().noneMatch(x -> x.merging));
                assertTrue(buckets.size() <= 5,
                        "Bucket count " + buckets.size() + " should be <= maxNumBuckets=5 after trim+merge");
                buckets.forEach((range, bucket) ->
                        assertTrue(range.lowerEndpoint() >= firstLedgerId,
                                "Remaining bucket range " + range + " should be >= " + firstLedgerId));
            }
        });

        long messagesAfterTrim = ts.tracker.getNumberOfDelayedMessages();
        ts.clockTime.set(messageCount * 10);
        NavigableSet<Position> scheduledMessages = ts.tracker.getScheduledMessages(1);
        assertTrue(scheduledMessages.stream().noneMatch(position -> position.getLedgerId() < firstLedgerId),
                "Trimmed ledgers should not be returned from the loaded shared queue");
        assertEquals(ts.tracker.getNumberOfDelayedMessages(), messagesAfterTrim - scheduledMessages.size());

        ts.close();
    }

    @Test
    public void testTrimWaitsForInFlightSnapshotCreation() throws Exception {
        long firstLedgerId = 31L;
        BlockingCreateStorage storage = new BlockingCreateStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 5, storage);
        try {
            // Sealing the sixth bucket exceeds maxNumBuckets and triggers the trim while the snapshot
            // creations are still in flight, so no bucket id is known yet.
            for (int i = 1; i <= 31; i++) {
                ts.tracker.addMessage(i, i, i * 10);
            }
            synchronized (ts.tracker) {
                assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 6,
                        "No orphaned bucket can be deleted before its snapshot creation completes");
            }

            storage.createGate.complete(null);

            // All six buckets precede the first active ledger, so the trim must delete every one of them.
            Awaitility.await().untilAsserted(() -> {
                synchronized (ts.tracker) {
                    Map<Range<Long>, ImmutableBucket> buckets = ts.tracker.getImmutableBuckets().asMapOfRanges();
                    assertTrue(buckets.isEmpty(),
                            "Orphaned buckets " + buckets.keySet() + " should have been trimmed");
                }
            });
        } finally {
            ts.close();
        }
    }

    @DataProvider
    private Object[][] mergedBucketFirst() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "mergedBucketFirst")
    public void testRecoveryDeletesMergedBucketSource(boolean mergedFirst) throws Exception {
        ManagedCursor cursor = new MockManagedCursor("test-cursor") {
            @Override
            public Map<String, String> getCursorProperties() {
                // The merged key ends in _1_10 and sorts before the source key ending in _1_5.
                NavigableMap<String, String> properties = new TreeMap<>(super.getCursorProperties());
                return mergedFirst ? properties : properties.descendingMap();
            }
        };
        @Cleanup
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.injectDeleteException(new RuntimeException("Failed to delete the first source snapshot"));
        try (BucketDelayedDeliveryTracker tracker = createTrackerWithMockLedger(0L, 1, storage, cursor,
                mock(Timer.class)).tracker) {
            for (int i = 1; i <= 11; i++) {
                tracker.addMessage(i, i, i * 10L);
            }
            // The merge does not wait for the source deletions, so wait until only the failed one is left.
            Awaitility.await().untilAsserted(() -> assertThat(cursor.getCursorProperties()).containsOnlyKeys(
                    BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_10",
                    BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5"));
        }

        String mergedKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_10";
        String sourceKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5";
        assertThat(cursor.getCursorProperties()).containsOnlyKeys(mergedKey, sourceKey);
        long sourceId = Long.parseLong(cursor.getCursorProperties().get(sourceKey));
        try (BucketDelayedDeliveryTracker recovered = createTrackerWithMockLedger(0L, 1, storage, cursor,
                mock(Timer.class)).tracker) {
            // The first segment (one message) of each source was already loaded into memory when the source was
            // created, so the merged snapshot has 8 of the 10 messages.
            assertThat(recovered.getNumberOfDelayedMessages()).isEqualTo(8);
            Awaitility.await().untilAsserted(() ->
                    assertThat(cursor.getCursorProperties()).containsOnlyKeys(mergedKey));
            assertThat(storage.getBucketSnapshotMetadata(sourceId)).failsWithin(5, TimeUnit.SECONDS);
            assertThat(recovered.clear()).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(cursor.getCursorProperties()).isEmpty();
        }
    }

    @Test
    public void testSelectMergedBucketsSupportsTwoBuckets() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1);
        try {
            ImmutableBucket firstBucket = createMergeableBucket(ts, 1L, 1L, List.of(10L, 20L));
            ImmutableBucket secondBucket = createMergeableBucket(ts, 2L, 2L, List.of(10L, 20L));

            assertEquals(ts.tracker.selectMergedBuckets(List.of(firstBucket, secondBucket), 4),
                    List.of(firstBucket, secondBucket));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSelectMergedBucketsHandlesOneUnloadedSegment() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1);
        try {
            ImmutableBucket firstBucket = createMergeableBucket(ts, 1L, 1L, List.of(10L, 20L));
            ImmutableBucket secondBucket = createMergeableBucket(ts, 2L, 2L, List.of(10L, 20L));
            ImmutableBucket thirdBucket = createMergeableBucket(ts, 3L, 3L, List.of(10L, 20L));

            assertEquals(ts.tracker.selectMergedBuckets(List.of(firstBucket, secondBucket, thirdBucket), 2),
                    List.of(firstBucket, secondBucket));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSelectMergedBucketsUsesNextUnloadedSegmentTimestamp() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1);
        try {
            ImmutableBucket firstBucket = createMergeableBucket(ts, 1L, 1L, List.of(10L, 100L, 10L));
            ImmutableBucket secondBucket = createMergeableBucket(ts, 2L, 2L, List.of(10L, 100L, 10L));
            ImmutableBucket thirdBucket = createMergeableBucket(ts, 3L, 3L, List.of(10L, 50L, 1000L));

            assertEquals(ts.tracker.selectMergedBuckets(List.of(firstBucket, secondBucket, thirdBucket), 2),
                    List.of(secondBucket, thirdBucket));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testTrimDoesNotDeleteBucketOverlappingFirstActiveLedger() throws Exception {
        RecordingDeleteStorage storage = new RecordingDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(3L, 4, storage);
        try {
            for (long ledgerId = 1; ledgerId <= 6; ledgerId++) {
                ts.tracker.addMessage(ledgerId, 0L, 1000L);
            }

            Awaitility.await().untilAsserted(() -> {
                assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1);
                ImmutableBucket bucket = ts.tracker.getImmutableBuckets().asMapOfRanges()
                        .values().iterator().next();
                assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
            });

            // The fifth immutable bucket triggers trimming. All buckets have one snapshot segment,
            // so merging does not remove any snapshots during this test.
            for (long ledgerId = 7; ledgerId <= 26; ledgerId++) {
                ts.tracker.addMessage(ledgerId, 0L, 1000L);
            }
            Awaitility.await().untilAsserted(
                    () -> assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 5));

            Awaitility.await().pollDelay(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).untilAsserted(
                    () -> assertEquals(storage.deleteCalls.get(), 0L,
                            "A bucket overlapping the first active ledger must not be deleted"));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testTrimHandlesDeleteFailure() throws Exception {
        long firstLedgerId = 50L;
        int messageCount = 31;
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 5);

        // MaxRetryTimes=3 means the first trim delete attempt plus 3 retries = 4 exceptions consumed.
        for (int i = 0; i < 4; i++) {
            ts.storage.injectDeleteException(
                    new BucketSnapshotPersistenceException("Delete failed"));
        }

        for (int i = 1; i <= messageCount; i++) {
            ts.tracker.addMessage(i, i, i * 10);
        }
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        Awaitility.await().untilAsserted(() ->
                assertTrue(ts.storage.deleteExceptionQueue.isEmpty(),
                        "Delete exception should have been consumed"));

        // Trim failed on the first orphaned bucket; the sequential chain stopped, so all
        // 6 orphaned buckets remain in immutableBuckets.
        assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().size() > 0,
                "Orphaned buckets should remain when trim delete fails");
        ts.tracker.getImmutableBuckets().asMapOfRanges().forEach((range, bucket) ->
                assertTrue(range.upperEndpoint() < firstLedgerId,
                        "Remaining bucket " + range + " should be an orphaned bucket"));

        // numberDelayedMessages is unchanged because failed deletes do not decrement the count.
        assertEquals(ts.tracker.getNumberOfDelayedMessages(), messageCount);

        ts.close();
    }

    @Test
    public void testClearRunsAfterInFlightTrimFailure() throws Exception {
        long firstLedgerId = 50L;
        int messageCount = 31;
        BlockingDeleteStorage storage = new BlockingDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 5, storage);

        for (int i = 1; i <= messageCount; i++) {
            ts.tracker.addMessage(i, i, i * 10);
        }
        Awaitility.await().untilAsserted(() ->
                assertTrue(storage.deleteCalls.get() > 0, "Trim delete should be in flight"));

        CompletableFuture<Void> clearFuture = ts.tracker.clear();
        storage.firstDeleteFuture.completeExceptionally(new BucketSnapshotPersistenceException("Delete failed"));

        clearFuture.get(1, TimeUnit.MINUTES);
        assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
        assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
        assertEquals(ts.tracker.getLastMutableBucket().size(), 0);
        assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0);

        ts.close();
    }

    @Test
    public void testTrimWithNoOrphanedBuckets() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 5);

        for (int i = 1; i <= 31; i++) {
            ts.tracker.addMessage(i, i, i * 10);
        }
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        int bucketCount = ts.tracker.getImmutableBuckets().asMapOfRanges().size();
        assertTrue(bucketCount <= 5,
                "Bucket count " + bucketCount + " should be <= maxNumBuckets=5");
        assertTrue(bucketCount > 0, "Should have at least one bucket after merge");

        ts.close();
    }

    @Test
    public void testMergeEarlyReturnWhenWithinLimit() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50);

        for (int i = 1; i <= 30; i++) {
            ts.tracker.addMessage(i, i, i * 10);
        }
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        int bucketCount = ts.tracker.getImmutableBuckets().asMapOfRanges().size();
        assertTrue(bucketCount < 50,
                "Bucket count " + bucketCount + " should be well below maxNumBuckets=50");

        long msgsBefore = ts.tracker.getNumberOfDelayedMessages();
        ts.tracker.addMessage(200, 200, 200 * 10);
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        assertEquals(ts.tracker.getNumberOfDelayedMessages(), msgsBefore + 1);

        ts.close();
    }

    @Test
    public void testGetScheduledMessagesWhenAllOrphaned() throws Exception {
        // Reproduces IAE in nextDeliveryTime: when every delayed message lies below the
        // mark-delete position, the filter in getScheduledMessages pops the in-memory
        // messages without returning them. If the immutable bucket has additional messages
        // still in storage (later snapshot segments), numberDelayedMessages stays > 0
        // while both the mutable bucket and the shared priority queue are empty.
        // The trailing updateTimer -> nextDeliveryTime must not throw.
        long firstLedgerId = 50L;
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 50);

        // Five delayed messages on the same orphaned ledger (ledgerId < firstLedgerId).
        // They share a mutable bucket because seal requires a strictly greater ledgerId.
        // Timestamps are 100ms apart so each lands in its own snapshot segment
        // (timeStep=10ms); only the first segment is loaded into the shared queue at seal.
        for (int i = 1; i <= 5; i++) {
            ts.tracker.addMessage(1, i, i * 100);
        }
        // A new orphaned ledgerId triggers the seal, producing immutable bucket [1..1]
        // with 5 messages across 5 segments; shared queue holds just the first segment.
        ts.tracker.addMessage(2, 1, 600);

        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        // In strict deliver-at mode getCutoffTime() is just clock.millis(), so advancing the
        // clock past the trigger message's deliverAt (600) is enough for
        // moveScheduledMessageToSharedQueue to flush the mutable bucket into the shared queue.
        ts.clockTime.set(700);

        // Both queues end up empty (filter pops the two in-memory messages), but
        // numberDelayedMessages is still 4 (segments 2..5 remain in storage).
        NavigableSet<Position> scheduledMessages = ts.tracker.getScheduledMessages(10);
        assertTrue(scheduledMessages.isEmpty(),
                "Orphaned messages should be filtered out, not returned");
        assertTrue(ts.tracker.getNumberOfDelayedMessages() > 0,
                "Remaining storage-only messages should keep the counter > 0");

        // hasMessageAvailable calls nextDeliveryTime while numberDelayedMessages > 0;
        // it must not throw IAE.
        assertFalse(ts.tracker.hasMessageAvailable());

        ts.close();
    }
}
