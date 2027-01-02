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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.pulsar.broker.delayed.AbstractDeliveryTrackerTest;
import org.apache.pulsar.broker.delayed.DispatcherDelayedDeliveryContext;
import org.apache.pulsar.broker.delayed.MockBucketSnapshotStorage;
import org.apache.pulsar.broker.delayed.MockManagedCursor;
import org.apache.pulsar.broker.delayed.proto.SnapshotMetadata;
import org.apache.pulsar.broker.delayed.proto.SnapshotSegment;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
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
                     "testReplayAcrossRecoveredBucket", "testMergePreservesAllSnapshotSegments" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                            true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 10)
            }};
            case "testMaxIndexesPerSegment" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                            true, bucketSnapshotStorage, 20, TimeUnit.HOURS.toMillis(1), 5, 100)
            }};
            case "testClear" -> new Object[][]{{
                    new BucketDelayedDeliveryTracker(dispatcher, timer, 100000, clock,
                            true, bucketSnapshotStorage, 1000, TimeUnit.MILLISECONDS.toMillis(100), -1, 50)
            }};
            case "testExpiredTrackedMessageReturnsFalse", "testRecoverThenExpireAddMessage",
                     "testExpiredTrackedMessageDecrementsCount",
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

        tracker2.close();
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

    @Test(dataProvider = "delayedTracker")
    public void testExpiredTrackedMessageDecrementsCount(BucketDelayedDeliveryTracker tracker) {
        clockTime.set(1000);
        tracker.addMessage(1, 1, 2000);
        assertEquals(tracker.getNumberOfDelayedMessages(), 1);

        clockTime.set(2500);
        assertFalse(tracker.addMessage(1, 1, 2000));
        assertEquals(tracker.getNumberOfDelayedMessages(), 0);
        assertFalse(tracker.containsMessage(1, 1));
        tracker.close();
    }

    @Test(dataProvider = "delayedTracker")
    public void testMergePreservesAllSnapshotSegments(BucketDelayedDeliveryTracker tracker) throws Exception {
        clockTime.set(0);
        for (int i = 1; i <= 56; i++) {
            tracker.addMessage(i, i, i * 10);
        }
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));
        assertEquals(tracker.getNumberOfDelayedMessages(), 56);

        tracker.close();
        clockTime.set(0);
        BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(
                dispatcher, timer, 100000, clock,
                true, bucketSnapshotStorage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 10);

        assertEquals(tracker2.getNumberOfDelayedMessages(), 55);
        tracker2.close();
    }

    @Test(dataProvider = "delayedTracker", invocationCount = 10)
    public void testRecoverSnapshot(BucketDelayedDeliveryTracker tracker) throws Exception {
        for (int i = 1; i <= 100; i++) {
            tracker.addMessage(i, i, i * 10);
        }

        assertEquals(tracker.getNumberOfDelayedMessages(), 100);

        clockTime.set(1 * 10);

        Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1)).untilAsserted(() -> {
            Assert.assertTrue(
                    tracker.getImmutableBuckets().asMapOfRanges().values().stream().noneMatch(x -> x.merging
                            || !x.getSnapshotCreateFuture().get().isDone()));
        });

        assertTrue(tracker.hasMessageAvailable());
        Set<Position> scheduledMessages = new TreeSet<>();
        // Each call starts loading at most one snapshot segment, so poll without delay
        Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1)).untilAsserted(() -> {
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

        Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1)).untilAsserted(() -> {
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

    @SuppressWarnings("deprecation")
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
        // Each call starts loading at most one snapshot segment, so poll without delay
        Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1))
                .atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            scheduledMessages.addAll(tracker2.getScheduledMessages(110));
            assertEquals(scheduledMessages.size(), 110);
        });
        for (int i = 1; i <= 110; i++) {
            Position position = scheduledMessages.pollFirst();
            assertEquals(position, PositionFactory.create(i, i));
        }

        tracker2.close();
    }

    @SuppressWarnings("deprecation")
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
        // Each call starts loading at most one snapshot segment, so poll without delay
        Awaitility.await().pollDelay(Duration.ZERO).pollInterval(Duration.ofMillis(1))
                .atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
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

    /**
     * Storage whose snapshot creations wait for a gate, so segments are served from the resident
     * in-memory list while the create is still in flight; releasing the gate exceptionally makes
     * the create fail and downgrades the bucket to memory mode.
     */
    private static class GatedFailingCreateStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> createGate = new CompletableFuture<>();

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            return createGate.thenCompose(
                    __ -> FutureUtil.failedFuture(new BucketSnapshotPersistenceException("Create failed")));
        }
    }

    /**
     * Storage whose second snapshot segment read waits for a gate, so the first segment can be
     * loaded and delivered while the second one is still in flight.
     */
    private static class GateSecondSegmentLoadStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> secondSegmentGate = new CompletableFuture<>();

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                long firstSegmentEntryId, long lastSegmentEntryId) {
            CompletableFuture<List<SnapshotSegment>> future = super.getBucketSnapshotSegment(bucketId,
                    firstSegmentEntryId, lastSegmentEntryId);
            if (firstSegmentEntryId == 2) {
                return secondSegmentGate.thenCompose(__ -> future);
            }
            return future;
        }
    }

    @Test
    public void testCreateFailDowngradeAfterResidentDeliveryDeliversEachMessageOnce() throws Exception {
        GatedFailingCreateStorage storage = new GatedFailingCreateStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            // Everything is due while the create is still gated: the segments are served from
            // the resident list and delivered in order.
            ts.clockTime.set(60);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }

            // The create fails once the gate releases; the downgrade re-queues every segment,
            // but the delivered positions are already untracked, so nothing is delivered twice.
            storage.createGate.completeExceptionally(new IllegalStateException("release"));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(ts.tracker.getScheduledMessages(10).isEmpty(),
                        "The re-queued segments must not deliver anything twice");
                assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
            });
        } finally {
            ts.close();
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
        ts.clockTime.set(10);
        Awaitility.await().until(() -> {
            ts.tracker.getScheduledMessages(10);
            return !ts.tracker.containsMessage(1, 1);
        });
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
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, -1, 5, cursor, retryTimer);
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
            TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, -1, 5, null, retryTimer);
            try {
                ManagedLedger ledger = ts.tracker.getCtx().cursor().getManagedLedger();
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
            ManagedLedger ledger = ts.tracker.getCtx().cursor().getManagedLedger();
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
            }).when(ts.tracker.getCtx().cursor().getManagedLedger()).asyncReadEntry(any(), any(), any());
            for (int i = 1; i <= 12; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() -> {
                var buckets = ts.tracker.getImmutableBuckets().asMapOfRanges().values();
                assertEquals(buckets.size(), 2);
                assertTrue(buckets.stream().allMatch(b -> b.getSnapshotCreateFuture().orElseThrow().isDone()));
            });
            if (reload) {
                ManagedCursor cursor = ts.tracker.getCtx().cursor();
                ts.tracker.close();
                active = createTrackerWithMockLedger(0L, 50, storage, -1, cursor);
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

    @Test
    public void testProgressiveDeliveryWhileLaterSegmentLoads() throws Exception {
        // The first segment's position must be delivered while the second segment's read is still
        // in flight: a pending load only holds back positions at or after its earliest timestamp,
        // so catch-up does not serialize on the whole due window.
        GateSecondSegmentLoadStorage storage = new GateSecondSegmentLoadStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(1, ts.tracker.getImmutableBuckets().asMapOfRanges().size()));
            Awaitility.await().untilAsserted(() ->
                    ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .allMatch(bucket -> bucket.getSnapshotCreateFuture().orElseThrow().isDone()));

            ts.clockTime.set(1000);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertTrue(delivered.contains(PositionFactory.create(1, 1)),
                        "Segment 1's position must be delivered while segment 2's read is gated");
            });
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 5,
                    "Only (1,1) delivered while segment 2 is still loading");

            // Release the gate: the rest arrives in timestamp order.
            storage.secondSegmentGate.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }
        } finally {
            ts.close();
        }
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

    @Test
    public void testClearDoesNotStartNewSegmentLoadsWhileWaiting() throws Exception {
        GatedClearRaceStorage storage = new GatedClearRaceStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 0, storage);
        try {
            // Bucket A is due and gets drained; its gated delete keeps clear() waiting in phase 1.
            for (long i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 100L);
            }
            ts.clockTime.set(150);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ts.tracker.getScheduledMessages(10);
                assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
            });
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertTrue(storage.deleteCalls.get() > 0));

            // Bucket B is not due yet; it becomes due while clear() waits for the gated delete.
            for (long i = 7; i <= 12; i++) {
                ts.tracker.addMessage(i, i, 1000L);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 2));
            Awaitility.await().untilAsserted(() -> {
                for (ImmutableBucket bucket : ts.tracker.getImmutableBuckets().asMapOfRanges().values()) {
                    assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                }
            });

            storage.segmentLoadCalls.set(0);
            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            storage.segmentGate = new CompletableFuture<>();
            ts.clockTime.set(2000);
            // A dispatch round running while clear() waits must not start B's segment read: clear()
            // did not capture that load, so its completion would publish entries after the reset.
            assertEquals(ts.tracker.getScheduledMessages(10).size(), 0);
            assertEquals(storage.segmentLoadCalls.get(), 0,
                    "clear() must not let a dispatch round start a load that the reset cannot await");

            storage.deleteGate.complete(null);
            clearFuture.get(10, TimeUnit.SECONDS);
            storage.segmentGate.complete(null);
            assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0);
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSkipRecoveryWhileSnapshotReadIsPending() throws Exception {
        GatedRecoveryLengthStorage storage = new GatedRecoveryLengthStorage();
        ScheduledExecutorService timeoutExecutor = Executors.newSingleThreadScheduledExecutor();
        storage.start();
        try {
            ManagedCursor cursor = new MockManagedCursor("skip-recovery-cursor");
            AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                    mock(AbstractPersistentDispatcherMultipleConsumers.class);
            doReturn(cursor).when(testDispatcher).getCursor();
            doReturn("skip-recovery / " + cursor.getName()).when(testDispatcher).getName();
            Clock testClock = mock(Clock.class);
            when(testClock.millis()).thenReturn(0L);
            Timer testTimer = mock(Timer.class);
            try (BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                    testDispatcher, testTimer, 100000, testClock, true, storage, 5, 10, -1, 50)) {
                for (int i = 1; i <= 6; i++) {
                    assertThat(producer.addMessage(i, i, i * 100)).isTrue();
                }
                Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                    assertThat(cursor.getCursorProperties()).hasSize(1);
                    assertThat(producer.getImmutableBuckets().get(1L).getSnapshotCreateFuture().orElseThrow().isDone())
                            .isTrue();
                });
            }

            Map<String, String> properties = Map.copyOf(cursor.getCursorProperties());
            storage.gateLength = true;
            try (BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    new DispatcherDelayedDeliveryContext(testDispatcher), testTimer, 100000, testClock,
                    true, storage, 5, 10, -1, 50, false)) {
                try {
                    CompletableFuture<Void> skipRecovery = new CompletableFuture<>();
                    CompletableFuture<BucketDelayedDeliveryTracker> recovery =
                            tracker.recoverBucketSnapshotAsync(timeoutExecutor, skipRecovery);
                    // Metadata and segment reads have finished, but the final storage result is held back.
                    long snapshotLength = storage.lengthRead.get(10, TimeUnit.SECONDS);
                    assertThat(snapshotLength).isPositive();
                    assertThat(recovery).isNotDone();
                    skipRecovery.complete(null);
                    assertThat(recovery.get(3, TimeUnit.SECONDS)).isSameAs(tracker);
                    assertThat(tracker.getImmutableBuckets().asMapOfRanges()).isEmpty();
                    assertThat(tracker.getNumberOfDelayedMessages()).isZero();
                    assertThat(tracker.getSharedBucketPriorityQueue().size()).isZero();
                    assertThat(tracker.containsMessage(1, 1)).isFalse();
                    assertThat(storage.deleteCalls).as("Recovery must retain snapshots until clear()").hasValue(0);
                    assertThat(cursor.getCursorProperties()).isEqualTo(properties);

                    // Complete the last read inline so all recovery continuations settle before checking again.
                    storage.releaseLength.complete(snapshotLength);
                    assertThat(tracker.getNumberOfDelayedMessages()).isZero();
                    assertThat(tracker.getSharedBucketPriorityQueue().size()).isZero();
                    assertThat(tracker.containsMessage(1, 1)).isFalse();
                    assertThat(storage.deleteCalls).as("Late recovery must not start snapshot cleanup").hasValue(0);
                    assertThat(cursor.getCursorProperties()).isEqualTo(properties);

                    // The bucket is detached from recovery, but retained for clear() to delete.
                    tracker.clear().get(3, TimeUnit.SECONDS);
                    assertThat(storage.deleteCalls).as("clear() must delete the detached snapshot").hasValue(1);
                    assertThat(cursor.getCursorProperties()).isEmpty();
                } finally {
                    storage.releaseLength.complete(0L);
                }
            }
        } finally {
            timeoutExecutor.shutdownNow();
            storage.close();
        }
    }

    private static class TrackerWithStorage {
        final BucketDelayedDeliveryTracker tracker;
        final MockBucketSnapshotStorage storage;
        final AtomicLong clockTime;

        TrackerWithStorage(BucketDelayedDeliveryTracker tracker, MockBucketSnapshotStorage storage,
                           AtomicLong clockTime) {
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

    private static class GatedRecoveryLengthStorage extends RecordingDeleteStorage {
        final CompletableFuture<Long> lengthRead = new CompletableFuture<>();
        final CompletableFuture<Long> releaseLength = new CompletableFuture<>();
        volatile boolean gateLength;

        @Override
        public CompletableFuture<Long> getBucketSnapshotLength(long bucketId) {
            CompletableFuture<Long> read = super.getBucketSnapshotLength(bucketId);
            if (!gateLength) {
                return read;
            }
            read.whenComplete((length, ex) -> {
                if (ex == null) {
                    lengthRead.complete(length);
                } else {
                    lengthRead.completeExceptionally(ex);
                    releaseLength.completeExceptionally(ex);
                }
            });
            return releaseLength;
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

    private static class GatedSegmentLoadStorage extends MockBucketSnapshotStorage {
        volatile CompletableFuture<Void> segmentLoadGate;

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                long firstSegmentEntryId,
                                                                                long lastSegmentEntryId) {
            CompletableFuture<List<SnapshotSegment>> future =
                    super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
            CompletableFuture<Void> gate = segmentLoadGate;
            if (gate == null) {
                return future;
            }
            return gate.thenCompose(__ -> future);
        }
    }

    /**
     * Fails the snapshot delete of the configured bucket ids and counts the snapshot creations,
     * so a test can verify that no replacement snapshot is allocated while a superseded ledger
     * delete is failing.
     */
    private static class FailingDeleteForBucketIdStorage extends MockBucketSnapshotStorage {
        final Set<Long> failDeleteBucketIds = ConcurrentHashMap.newKeySet();
        // bucket id -> number of leading delete attempts that fail before succeeding
        final ConcurrentHashMap<Long, AtomicInteger> failDeleteAttemptsBucketIds = new ConcurrentHashMap<>();
        final AtomicLong createCalls = new AtomicLong();

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (failDeleteBucketIds.contains(bucketId)) {
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("delete failed"));
            }
            AtomicInteger remainingFailures = failDeleteAttemptsBucketIds.get(bucketId);
            if (remainingFailures != null && remainingFailures.getAndDecrement() > 0) {
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("transient delete failure"));
            }
            return super.deleteBucketSnapshot(bucketId);
        }

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            createCalls.incrementAndGet();
            return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey, topicName,
                    cursorName);
        }
    }

    /**
     * Blocks every attempt (initial + retries) of the first bucket snapshot creation until
     * {@link #gate} completes. Used to keep that bucket's snapshot creation pending while the trim
     * selects it, and then fail it to exercise the failed-create trim path.
     */
    private static class BlockingFirstCreateStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> gate = new CompletableFuture<>();
        final Set<String> blockedBucketKeys = ConcurrentHashMap.newKeySet();
        private final AtomicLong createCalls = new AtomicLong();

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            if (createCalls.incrementAndGet() == 1) {
                blockedBucketKeys.add(bucketKey);
            }
            if (blockedBucketKeys.contains(bucketKey)) {
                return gate.handle((__, ex) -> {
                    if (ex != null) {
                        throw new CompletionException(ex);
                    }
                    throw new CompletionException(
                            new BucketSnapshotPersistenceException("Unexpected create success"));
                });
            }
            return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments,
                    bucketKey, topicName, cursorName);
        }
    }

    private static class GatedMergeLoadStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> mergeLoadGate = new CompletableFuture<>();
        final AtomicLong mergeLoadCalls = new AtomicLong();

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                long firstSegmentEntryId,
                                                                                long lastSegmentEntryId) {
            mergeLoadCalls.incrementAndGet();
            return mergeLoadGate.thenCompose(__ ->
                    super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId));
        }
    }

    private static class GatedMergeCreateStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> mergeCreateGate = new CompletableFuture<>();
        final AtomicLong createCalls = new AtomicLong();

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            if (createCalls.incrementAndGet() <= 2) {
                return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey,
                        topicName, cursorName);
            }
            return mergeCreateGate.thenCompose(__ ->
                    super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey,
                            topicName, cursorName));
        }
    }

    private static class GatedDeleteStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> deleteGate = new CompletableFuture<>();
        final AtomicLong deleteCalls = new AtomicLong();

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (deleteCalls.incrementAndGet() <= 2) {
                return deleteGate;
            }
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    /**
     * Gates every snapshot delete, and every segment read once {@link #segmentGate} is set, so a
     * test can hold clear() in its wait phase and then make a dispatch round try to start a load.
     */
    private static class GatedClearRaceStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> deleteGate = new CompletableFuture<>();
        volatile CompletableFuture<Void> segmentGate;
        final AtomicLong deleteCalls = new AtomicLong();
        final AtomicLong segmentLoadCalls = new AtomicLong();

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            deleteCalls.incrementAndGet();
            return deleteGate.thenCompose(__ -> super.deleteBucketSnapshot(bucketId));
        }

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(
                long bucketId, long firstSegmentEntryId, long lastSegmentEntryId) {
            segmentLoadCalls.incrementAndGet();
            CompletableFuture<Void> gate = segmentGate;
            if (gate != null) {
                return gate.thenCompose(__ -> super.getBucketSnapshotSegment(
                        bucketId, firstSegmentEntryId, lastSegmentEntryId));
            }
            return super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
        }
    }

    /**
     * Holds the delete of the first merge source bucket until {@link #deleteGate} completes, then fails
     * it (retries included) while {@link #failDeletes} is set.
     */
    private static class FailingMergeDeleteStorage extends MockBucketSnapshotStorage {
        final AtomicBoolean firstMergeDeleteStarted = new AtomicBoolean();
        final CompletableFuture<Void> deleteGate = new CompletableFuture<>();
        volatile boolean failDeletes = true;
        private final AtomicLong failedBucketId = new AtomicLong(-1);

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (firstMergeDeleteStarted.compareAndSet(false, true)) {
                failedBucketId.set(bucketId);
            }
            if (bucketId == failedBucketId.get()) {
                return deleteGate.thenCompose(__ -> failDeletes
                        ? FutureUtil.failedFuture(new BucketSnapshotPersistenceException("Merge delete failed"))
                        : super.deleteBucketSnapshot(bucketId));
            }
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    /**
     * Fails every load of snapshot segments after the first one, and gates the first snapshot delete.
     */
    private static class FailingSegmentLoadGatedDeleteStorage extends MockBucketSnapshotStorage {
        final CompletableFuture<Void> firstDeleteGate = new CompletableFuture<>();
        final AtomicLong failedSegmentLoadCalls = new AtomicLong();
        final AtomicLong deleteCalls = new AtomicLong();

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                long firstSegmentEntryId,
                                                                                long lastSegmentEntryId) {
            if (firstSegmentEntryId >= 2) {
                failedSegmentLoadCalls.incrementAndGet();
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("Load failed"));
            }
            return super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
        }

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (deleteCalls.incrementAndGet() == 1) {
                return firstDeleteGate;
            }
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    /**
     * Fails the creation of the bucket [1, 10] that merges the buckets [1, 5] and [6, 10].
     */
    private static class FailingMergedCreateStorage extends MockBucketSnapshotStorage {
        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                            List<SnapshotSegment> bucketSnapshotSegments,
                                                            String bucketKey, String topicName, String cursorName) {
            if (bucketKey.endsWith("_1_10")) {
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("Merged create failed"));
            }
            return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey, topicName,
                    cursorName);
        }
    }

    private static class MissingBucketAsNotExistStorage extends MockBucketSnapshotStorage {
        @Override
        public CompletableFuture<SnapshotMetadata> getBucketSnapshotMetadata(long bucketId) {
            CompletableFuture<SnapshotMetadata> future = new CompletableFuture<>();
            super.getBucketSnapshotMetadata(bucketId).whenComplete((metadata, ex) -> {
                if (ex != null) {
                    future.completeExceptionally(
                            new BucketNotExistException("Bucket " + bucketId + " does not exist"));
                } else {
                    future.complete(metadata);
                }
            });
            return future;
        }
    }

    private static class MissingBucketMetadataStorage extends MockBucketSnapshotStorage {
        private final AtomicLong missingBucketId = new AtomicLong(-1);
        private final Set<Long> deletedBucketIds = ConcurrentHashMap.newKeySet();

        void setMissingBucketId(long bucketId) {
            missingBucketId.set(bucketId);
        }

        @Override
        public CompletableFuture<SnapshotMetadata> getBucketSnapshotMetadata(long bucketId) {
            if (bucketId == missingBucketId.get()) {
                return FutureUtil.failedFuture(
                        new BucketNotExistException("Bucket " + bucketId + " metadata entry is missing"));
            }
            return super.getBucketSnapshotMetadata(bucketId);
        }

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            return super.deleteBucketSnapshot(bucketId).whenComplete((__, ex) -> {
                if (ex == null) {
                    deletedBucketIds.add(bucketId);
                }
            });
        }
    }

    private ImmutableBucket createMergeableBucket(TrackerWithStorage trackerWithStorage, long startLedgerId,
                                                  long endLedgerId, List<Long> firstScheduleTimestamps) {
        ImmutableBucket bucket = new ImmutableBucket(trackerWithStorage.tracker.getCtx(), startLedgerId, endLedgerId);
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
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage, -1);
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage,
                                                          int maxIndexesPerSegment)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage, maxIndexesPerSegment, null);
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage,
                                                          int maxIndexesPerSegment, int minIndexCountPerBucket)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage,
                maxIndexesPerSegment, minIndexCountPerBucket, null);
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage,
                                                          int maxIndexesPerSegment,
                                                          ManagedCursor cursor)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage,
                maxIndexesPerSegment, 5, cursor);
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage,
                                                          int maxIndexesPerSegment,
                                                          int minIndexCountPerBucket,
                                                          ManagedCursor cursor)
            throws Exception {
        return createTrackerWithMockLedger(firstLedgerId, maxNumBuckets, storage, maxIndexesPerSegment,
                minIndexCountPerBucket, cursor, mock(Timer.class));
    }

    private TrackerWithStorage createTrackerWithMockLedger(long firstLedgerId, int maxNumBuckets,
                                                          MockBucketSnapshotStorage storage,
                                                          int maxIndexesPerSegment, int minIndexCountPerBucket,
                                                          ManagedCursor cursor, Timer trackerTimer) throws Exception {
        storage.start();

        ManagedLedger mockLedger = mock(ManagedLedger.class);
        NavigableMap<Long, LedgerInfo> ledgerInfo = new TreeMap<>();
        ledgerInfo.put(firstLedgerId, mock(LedgerInfo.class));
        when(mockLedger.getLedgersInfo()).thenReturn(ledgerInfo);
        when(mockLedger.getName()).thenReturn("test-ledger");

        if (cursor == null) {
            cursor = new MockManagedCursor("test-cursor") {
                @Override
                public ManagedLedger getManagedLedger() {
                    return mockLedger;
                }

                @Override
                public Position getMarkDeletedPosition() {
                    return PositionFactory.create(firstLedgerId, -1);
                }
            };
        }
        ManagedCursor mockCursor = cursor;

        AbstractPersistentDispatcherMultipleConsumers disp =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock mockClock = mock(Clock.class);
        AtomicLong mockClockTime = new AtomicLong();
        when(mockClock.millis()).then(x -> mockClockTime.get());
        doReturn(mockCursor).when(disp).getCursor();
        doReturn("persistent://public/default/testDelay" + " / " + mockCursor.getName()).when(disp).getName();

        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(disp, trackerTimer,
                100000, mockClock, true, storage, minIndexCountPerBucket, TimeUnit.MILLISECONDS.toMillis(10),
                maxIndexesPerSegment, maxNumBuckets);
        return new TrackerWithStorage(tracker, storage, mockClockTime);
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

    @Test
    public void testClearWaitsForInFlightSegmentLoad() throws Exception {
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        GatedSegmentLoadStorage storage = new GatedSegmentLoadStorage();
        storage.start();

        ManagedCursor cursor = new MockManagedCursor("test_clear_load_cursor");
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testClearLoad / " + cursor.getName())
                .when(testDispatcher).getName();

        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                testDispatcher, timer, 1000, testClock, true, storage,
                4, TimeUnit.MILLISECONDS.toMillis(10), 2, 50);
        try {
            // Two indexes per segment: reaching the first segment boundary triggers a load of the
            // next snapshot segment.
            for (int i = 1; i <= 6; i++) {
                tracker.addMessage(i, i, i * 100);
            }
            Awaitility.await().untilAsserted(() ->
                    assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

            storage.segmentLoadGate = new CompletableFuture<>();
            testClockTime.set(600);
            tracker.getScheduledMessages(10);

            CompletableFuture<Void> clearFuture = tracker.clear();
            assertFalse("clear() should wait for the in-flight segment load", clearFuture.isDone());

            storage.segmentLoadGate.complete(null);

            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));

            assertEquals(tracker.getNumberOfDelayedMessages(), 0);
            assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
            assertEquals(tracker.getLastMutableBucket().size(), 0);
            assertEquals(tracker.getSharedBucketPriorityQueue().size(), 0);
        } finally {
            tracker.close();
            storage.clean();
        }
    }

    @Test
    public void testClearStillWaitsForPendingDeletesWhenLoadFails() throws Exception {
        FailingSegmentLoadGatedDeleteStorage storage = new FailingSegmentLoadGatedDeleteStorage();
        storage.start();

        ManagedCursor cursor = new MockManagedCursor("test_failed_load_cursor");
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testFailedLoad / " + cursor.getName())
                .when(testDispatcher).getName();

        // Bucket [1..5] with already-expired timestamps and bucket [6..10] with future ones.
        BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                testDispatcher, timer, 100000, testClock, true, storage,
                5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
        try {
            for (int i = 1; i <= 11; i++) {
                producer.addMessage(i, i, i <= 5 ? 10L * i : 100L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertTrue(producer.getImmutableBuckets().asMapOfRanges().values().stream()
                            .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));
        } finally {
            producer.close();
        }

        // Recovery with cutoff 50: [1..5] is fully expired, so its recovery delete (gated) is an
        // in-flight tracked delete; [6..10] recovers with its first segment loaded.
        testClockTime.set(50);
        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                testDispatcher, timer, 100000, testClock, true, storage,
                5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
        try {
            testClockTime.set(1000);
            // With lazy segment loading the load is asynchronous and a dispatch round re-enters
            // getScheduledMessages when it completes, so poll the rounds instead of calling once.
            Awaitility.await().untilAsserted(() -> {
                tracker.getScheduledMessages(10);
                assertEquals(storage.failedSegmentLoadCalls.get(), 4,
                        "The load should have failed after initial attempt plus retries");
            });

            CompletableFuture<Void> clearFuture = tracker.clear();
            assertFalse("clear() must still wait for the in-flight tracked delete although the "
                    + "pending load already failed", clearFuture.isDone());

            storage.firstDeleteGate.complete(null);

            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));
            assertEquals(tracker.getNumberOfDelayedMessages(), 0);
            assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
        } finally {
            tracker.close();
            storage.clean();
        }
    }

    @Test
    public void testClearWaitsForTerminalSegmentLoadDelete() throws Exception {
        GatedDeleteStorage storage = new GatedDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, 2);
        try {
            for (int i = 1; i <= 6; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 100));
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

            ts.clockTime.set(600);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ts.tracker.getScheduledMessages(10);
                assertEquals(storage.deleteCalls.get(), 1,
                        "The terminal segment load should start the snapshot delete");
            });

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertFalse("clear() must wait for the terminal delete chained to segment load",
                    clearFuture.isDone());

            storage.deleteGate.complete(null);
            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));
            assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testTerminalSegmentLoadDeleteDoesNotBlockDelivery() throws Exception {
        GatedDeleteStorage storage = new GatedDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, 2);
        try {
            for (int i = 1; i <= 6; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 100));
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

            ts.clockTime.set(600);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
                // The drained bucket's snapshot delete fires on the dispatch round after the last
                // delivery, so it belongs in the polled condition.
                assertEquals(storage.deleteCalls.get(), 1,
                        "The drained bucket should start the snapshot delete");
            });
            assertFalse("The terminal delete should still be in flight", storage.deleteGate.isDone());
        } finally {
            storage.deleteGate.complete(null);
            ts.close();
        }
    }

    @Test
    public void testClearRetriesFailedTerminalSegmentLoadDelete() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, new MockBucketSnapshotStorage(), 2);
        try {
            for (int i = 1; i <= 6; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));

            for (int i = 0; i < 4; i++) {
                ts.storage.injectDeleteException(
                        new BucketSnapshotPersistenceException("Terminal delete failed"));
            }

            ts.clockTime.set(1000);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ts.tracker.getScheduledMessages(10);
                assertTrue(ts.storage.deleteExceptionQueue.isEmpty(),
                        "The terminal delete should have consumed all injected failures");
            });

            // The injected failures are used up, so the retry in clear() removes the bucket for good.
            assertThat(ts.tracker.clear()).succeedsWithin(Duration.ofSeconds(3));
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
            assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
            assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0);
            assertTrue(ts.tracker.getCtx().cursor().getCursorProperties().keySet().stream()
                    .noneMatch(key -> key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testClearDoesNotRetryFailedDeleteWithinSameClear() throws Exception {
        FailingCountingDeleteStorage storage = new FailingCountingDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, 2);
        try {
            for (int i = 1; i <= 6; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1);
                assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .allMatch(x -> x.getSnapshotCreateFuture().get().isDone()));
            });

            // The delete fails immediately, so the failed bucket reaches uncleanedBuckets while clear() is
            // still starting the deletes. The first attempt plus MaxRetryTimes retries are all it may get.
            storage.failDeletes = true;
            assertThat(ts.tracker.clear()).failsWithin(Duration.ofSeconds(3));
            assertEquals(storage.deleteCalls.get(), 1 + ImmutableBucket.MaxRetryTimes,
                    "clear() must not delete the bucket again after its delete failed in the same clear()");

            // The failed delete is kept, and the next clear() retries it.
            storage.failDeletes = false;
            assertThat(ts.tracker.clear()).succeedsWithin(Duration.ofSeconds(3));
            assertTrue(ts.tracker.getCtx().cursor().getCursorProperties().keySet().stream()
                    .noneMatch(key -> key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)));
        } finally {
            ts.close();
        }
    }

    private static class FailingCountingDeleteStorage extends MockBucketSnapshotStorage {
        final AtomicLong deleteCalls = new AtomicLong();
        volatile boolean failDeletes;

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            if (failDeletes) {
                deleteCalls.incrementAndGet();
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("delete failed"));
            }
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    @Test
    public void testRecoveryLoadsBucketWhenTerminalDeleteFailed() throws Exception {
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        try {

            ManagedCursor cursor = new MockManagedCursor("test_residual_snapshot_cursor");
            AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                    mock(AbstractPersistentDispatcherMultipleConsumers.class);
            Clock testClock = mock(Clock.class);
            AtomicLong testClockTime = new AtomicLong();
            when(testClock.millis()).then(x -> testClockTime.get());
            doReturn(cursor).when(testDispatcher).getCursor();
            doReturn("persistent://public/default/testResidualSnapshot / " + cursor.getName())
                    .when(testDispatcher).getName();

            BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                for (int i = 1; i <= 6; i++) {
                    producer.addMessage(i, i, 10L * i);
                }
                Awaitility.await().untilAsserted(() ->
                        assertTrue(producer.getImmutableBuckets().asMapOfRanges().values().stream()
                                .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));
            } finally {
                producer.close();
            }

            // The terminal delete exhausts its retries, so the snapshot and the cursor property survive
            // together as a consistent pair.
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                for (int i = 0; i < 4; i++) {
                    storage.injectDeleteException(
                            new BucketSnapshotPersistenceException("Terminal delete failed"));
                }
                testClockTime.set(1000);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    tracker.getScheduledMessages(10);
                    assertTrue(storage.deleteExceptionQueue.isEmpty());
                });
            } finally {
                tracker.close();
            }

            // A tracker recreated with the same cursor/storage recovers the bucket normally.
            testClockTime.set(0);
            BucketDelayedDeliveryTracker recovered = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                assertTrue(recovered.getImmutableBuckets().asMapOfRanges()
                        .containsKey(Range.closed(1L, 5L)));
                assertEquals(recovered.getNumberOfDelayedMessages(), 5);
            } finally {
                recovered.close();
            }
        } finally {
            storage.close();
        }
    }

    @Test
    public void testRecoveryRemovesResidualPropertyWhenSnapshotDeleted() throws Exception {
        MissingBucketAsNotExistStorage storage = new MissingBucketAsNotExistStorage();
        storage.start();
        try {

            AtomicLong propertyRemoveCalls = new AtomicLong();
            ManagedCursor cursor = new MockManagedCursor("test_residual_property_cursor") {
                @Override
                public CompletableFuture<Void> removeCursorProperty(String key) {
                    if (propertyRemoveCalls.incrementAndGet() <= 4) {
                        return FutureUtil.failedFuture(
                                new ManagedLedgerException.BadVersionException("version conflict"));
                    }
                    return super.removeCursorProperty(key);
                }
            };
            AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                    mock(AbstractPersistentDispatcherMultipleConsumers.class);
            Clock testClock = mock(Clock.class);
            AtomicLong testClockTime = new AtomicLong();
            when(testClock.millis()).then(x -> testClockTime.get());
            doReturn(cursor).when(testDispatcher).getCursor();
            doReturn("persistent://public/default/testResidualProperty / " + cursor.getName())
                    .when(testDispatcher).getName();

            BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                for (int i = 1; i <= 6; i++) {
                    producer.addMessage(i, i, 10L * i);
                }
                Awaitility.await().untilAsserted(() ->
                        assertTrue(producer.getImmutableBuckets().asMapOfRanges().values().stream()
                                .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));
            } finally {
                producer.close();
            }

            // The snapshot delete succeeds but the property-removal attempts hit BadVersion first.
            // The drained-bucket cleanup is retried from every dispatch round, so a later retry
            // consumes the failures and removes the residual property without waiting for the
            // tracker to be recreated.
            String bucketKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5";
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                testClockTime.set(1000);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    tracker.getScheduledMessages(10);
                    assertTrue(propertyRemoveCalls.get() >= 5,
                            "4 injected failures consumed plus one successful removal");
                    assertFalse(cursor.getCursorProperties().containsKey(bucketKey));
                });
                assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
            } finally {
                tracker.close();
            }

            // A tracker recreated with the same cursor/storage resolves the stale property, hits
            // BucketNotExist, and removes it.
            BucketDelayedDeliveryTracker recovered = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertFalse(cursor.getCursorProperties().containsKey(bucketKey)));
                assertEquals(recovered.getImmutableBuckets().asMapOfRanges().size(), 0);
            } finally {
                recovered.close();
            }
        } finally {
            storage.close();
        }
    }

    @Test
    public void testRecoveryDropsOnlyBucketWithMissingMetadata() throws Exception {
        MissingBucketMetadataStorage storage = new MissingBucketMetadataStorage();
        storage.start();
        try {
            ManagedCursor cursor = new MockManagedCursor("test_lost_metadata_cursor");
            AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                    mock(AbstractPersistentDispatcherMultipleConsumers.class);
            Clock testClock = mock(Clock.class);
            AtomicLong testClockTime = new AtomicLong();
            when(testClock.millis()).then(x -> testClockTime.get());
            doReturn(cursor).when(testDispatcher).getCursor();
            doReturn("persistent://public/default/testLostMetadata / " + cursor.getName())
                    .when(testDispatcher).getName();

            BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                for (int i = 1; i <= 11; i++) {
                    producer.addMessage(i, i, 1000L * i);
                }
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertTrue(producer.getImmutableBuckets().asMapOfRanges().values().stream()
                                .noneMatch(x -> x.merging || !x.getSnapshotCreateFuture().get().isDone())));
            } finally {
                producer.close();
            }

            String lostBucketKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5";
            String keptBucketKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_6_10";
            long lostBucketId = Long.parseLong(cursor.getCursorProperties().get(lostBucketKey));
            long keptBucketId = Long.parseLong(cursor.getCursorProperties().get(keptBucketKey));
            assertTrue(lostBucketId != keptBucketId);
            storage.setMissingBucketId(lostBucketId);

            testClockTime.set(0);
            BucketDelayedDeliveryTracker recovered = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                assertEquals(recovered.getImmutableBuckets().asMapOfRanges().size(), 1);
                assertTrue(recovered.getImmutableBuckets().asMapOfRanges().containsKey(Range.closed(6L, 10L)));
                assertEquals(recovered.getNumberOfDelayedMessages(), 5L);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertThat(storage.deletedBucketIds).containsExactly(lostBucketId);
                    assertThat(cursor.getCursorProperties()).doesNotContainKey(lostBucketKey)
                            .containsEntry(keptBucketKey, String.valueOf(keptBucketId));
                });
            } finally {
                recovered.close();
            }
        } finally {
            storage.close();
        }
    }

    @Test
    public void testClearWaitsForMergeSourceBucketDelete() throws Exception {
        GatedDeleteStorage storage = new GatedDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, storage);
        try {
            for (int i = 1; i <= 11; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 10));
            }

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(
                    () -> assertEquals(storage.deleteCalls.get(), 2,
                            "Merge should start deleting both source buckets"));

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertFalse("clear() must wait for merge's in-flight source-bucket deletes",
                    clearFuture.isDone());

            storage.deleteGate.complete(null);
            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));
            assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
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
        try (BucketDelayedDeliveryTracker tracker = createTrackerWithMockLedger(0L, 1, storage, -1, cursor).tracker) {
            for (int i = 1; i <= 11; i++) {
                tracker.addMessage(i, i, i * 10L);
            }
            assertThat(tracker.getTrimFuture()).failsWithin(5, TimeUnit.SECONDS);
        }

        String mergedKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_10";
        String sourceKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5";
        assertThat(cursor.getCursorProperties()).containsOnlyKeys(mergedKey, sourceKey);
        long sourceId = Long.parseLong(cursor.getCursorProperties().get(sourceKey));
        try (BucketDelayedDeliveryTracker recovered = createTrackerWithMockLedger(0L, 1, storage, -1, cursor).tracker) {
            assertThat(recovered.getNumberOfDelayedMessages()).isEqualTo(10);
            Awaitility.await().untilAsserted(() ->
                    assertThat(cursor.getCursorProperties()).containsOnlyKeys(mergedKey));
            assertThat(storage.getBucketSnapshotMetadata(sourceId)).failsWithin(5, TimeUnit.SECONDS);
            assertThat(recovered.clear()).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(cursor.getCursorProperties()).isEmpty();
        }
    }

    @Test
    public void testClearRetriesFailedMergeSourceBucketDelete() throws Exception {
        FailingMergeDeleteStorage storage = new FailingMergeDeleteStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, storage);
        try {
            for (int i = 1; i <= 11; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 10));
            }

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertTrue(storage.firstMergeDeleteStarted.get(),
                            "The first merge source-bucket delete should have started"));

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertFalse("clear() must wait for the failing merge source-bucket delete", clearFuture.isDone());

            // The delete fails again when clear() retries it, so clear() reports the failure.
            storage.deleteGate.complete(null);
            assertThat(clearFuture).failsWithin(Duration.ofSeconds(3));

            // The failed delete is kept, and the next clear() retries it.
            storage.failDeletes = false;
            assertThat(ts.tracker.clear()).succeedsWithin(Duration.ofSeconds(3));
            assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0);
            assertTrue(ts.tracker.getCtx().cursor().getCursorProperties().keySet().stream()
                    .noneMatch(key -> key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testMergeCreateFailureKeepsSourceBucketsRecoverable() throws Exception {
        MockBucketSnapshotStorage storage = new FailingMergedCreateStorage();
        storage.start();
        try {

            ManagedCursor cursor = new MockManagedCursor("test_merge_fail_cursor");
            AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                    mock(AbstractPersistentDispatcherMultipleConsumers.class);
            Clock testClock = mock(Clock.class);
            AtomicLong testClockTime = new AtomicLong();
            when(testClock.millis()).then(x -> testClockTime.get());
            doReturn(cursor).when(testDispatcher).getCursor();
            doReturn("persistent://public/default/testMergeFail / " + cursor.getName())
                    .when(testDispatcher).getName();

            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 1);
            try {
                for (int i = 1; i <= 11; i++) {
                    assertTrue(tracker.addMessage(i, i, 10L * i));
                }

                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                        assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                                .noneMatch(x -> x.merging)));
                // The source cursor properties survive the failed merged creation.
                Map<String, String> properties = cursor.getCursorProperties();
                assertTrue(properties.containsKey(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5"));
                assertTrue(properties.containsKey(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_6_10"));
            } finally {
                tracker.close();
            }

            // A tracker recreated with the same cursor/storage recovers both source buckets.
            BucketDelayedDeliveryTracker recovered = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                assertTrue(recovered.getImmutableBuckets().asMapOfRanges()
                        .containsKey(Range.closed(1L, 5L)));
                assertTrue(recovered.getImmutableBuckets().asMapOfRanges()
                        .containsKey(Range.closed(6L, 10L)));
                assertEquals(recovered.getNumberOfDelayedMessages(), 10);
            } finally {
                recovered.close();
            }
        } finally {
            storage.close();
        }
    }

    @Test
    public void testClearDeletesSourceBucketsOfFailedMerge() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, new FailingMergedCreateStorage());
        try {
            for (int i = 1; i <= 11; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                synchronized (ts.tracker) {
                    assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().isEmpty(),
                            "The failed merge should have removed the source buckets from the tracker");
                }
            });
            Map<String, String> properties = ts.tracker.getCtx().cursor().getCursorProperties();
            assertTrue(properties.containsKey(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_1_5"));
            assertTrue(properties.containsKey(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX + "_6_10"));

            // clear() also deletes the source snapshots that the failed merge left behind, so a recreated
            // tracker does not recover them.
            assertThat(ts.tracker.clear()).succeedsWithin(Duration.ofSeconds(3));
            assertTrue(ts.tracker.getCtx().cursor().getCursorProperties().keySet().stream()
                    .noneMatch(key -> key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testClearWaitsForMergeSegmentLoad() throws Exception {
        GatedMergeLoadStorage storage = new GatedMergeLoadStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, storage);
        try {
            for (int i = 1; i <= 11; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 10));
            }

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(
                    () -> assertEquals(storage.mergeLoadCalls.get(), 2));

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertFalse(clearFuture.isDone());

            storage.mergeLoadGate.complete(null);
            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testClearWaitsForMergeSnapshotCreation() throws Exception {
        GatedMergeCreateStorage storage = new GatedMergeCreateStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, storage);
        try {
            for (int i = 1; i <= 11; i++) {
                assertTrue(ts.tracker.addMessage(i, i, i * 10));
            }

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(
                    () -> assertEquals(storage.createCalls.get(), 3));

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertFalse(clearFuture.isDone());

            storage.mergeCreateGate.complete(null);
            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(3));
        } finally {
            ts.close();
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
    public void testSaveDoesNotAllocateReplacementWhenSupersededDeleteFails() throws Exception {
        FailingDeleteForBucketIdStorage storage = new FailingDeleteForBucketIdStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            ts.tracker.getCtx().cursor().putCursorProperty(bucketKey, String.valueOf(supersededId)).get();
            storage.failDeleteBucketIds.add(supersededId);

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of()))
                    .failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(BucketSnapshotPersistenceException.class);

            assertEquals(storage.createCalls.get(), 0,
                    "No replacement should be allocated when the superseded delete fails");
            assertEquals(ts.tracker.getCtx().cursor().getCursorProperties().get(bucketKey),
                    String.valueOf(supersededId));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSaveFailsWhenCursorPublicationFails() throws Exception {
        // The superseded ledger is deleted before the replacement is allocated, so durable
        // cursor publication is the success point: a swallowed failure would report success
        // while recovery can open neither snapshot — the old one is gone and the new one has
        // no durable reference.
        AtomicBoolean failPublication = new AtomicBoolean();
        MockManagedCursor cursor = new MockManagedCursor("publish-fail-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (failPublication.get()) {
                    return FutureUtil.failedFuture(
                            new ManagedLedgerException.BadVersionException("publication failed"));
                }
                return super.putCursorProperty(key, value);
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage, -1, cursor);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            assertThat(cursor.putCursorProperty(bucketKey, String.valueOf(supersededId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            failPublication.set(true);

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of()))
                    .failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().havingCause()
                    .withMessageContaining("publication failed");
            // The property still references the superseded ledger: no false success.
            assertThat(cursor.getCursorProperties()).containsEntry(bucketKey, String.valueOf(supersededId));
            // The pre-delete removed the superseded ledger, and the failed save reclaims the
            // unpublished replacement, so repeated failures cannot accumulate orphans.
            assertThat(storage.deletedBucketIds).contains(supersededId);
            assertThat(storage.createdBucketIds).hasSize(1);
            long replacementId = storage.createdBucketIds.iterator().next();
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(storage.deletedBucketIds).contains(replacementId));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testPublicationLandedDespiteFailureCompletesTheSave() throws Exception {
        // A lost response can arrive after the property was committed. The refreshed cursor
        // cache then shows the replacement id, so the save must succeed and keep the ledger.
        AtomicBoolean failAfterWrite = new AtomicBoolean();
        MockManagedCursor cursor = new MockManagedCursor("publication-landed-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                CompletableFuture<Void> write = super.putCursorProperty(key, value);
                if (failAfterWrite.get()) {
                    return write.thenCompose(__ -> FutureUtil.failedFuture(
                            new ManagedLedgerException("response lost")));
                }
                return write;
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage, -1, cursor);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            assertThat(cursor.putCursorProperty(bucketKey, String.valueOf(supersededId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            failAfterWrite.set(true);

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of())).succeedsWithin(5, TimeUnit.SECONDS);

            long replacementId = storage.createdBucketIds.iterator().next();
            assertThat(cursor.getCursorProperties()).containsEntry(bucketKey, String.valueOf(replacementId));
            assertThat(storage.deletedBucketIds).contains(supersededId).doesNotContain(replacementId);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testAmbiguousPublicationFailureKeepsReplacementLedger() throws Exception {
        // A non-version failure may have committed the replacement id. Deleting the ledger then
        // could remove the one the durable property references, so the reclaim must leave it
        // for clear() or the residual-snapshot cleanup.
        AtomicBoolean failPublication = new AtomicBoolean();
        MockManagedCursor cursor = new MockManagedCursor("ambiguous-publish-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (failPublication.get()) {
                    return FutureUtil.failedFuture(new ManagedLedgerException("publication failed"));
                }
                return super.putCursorProperty(key, value);
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage, -1, cursor);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            assertThat(cursor.putCursorProperty(bucketKey, String.valueOf(supersededId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            failPublication.set(true);

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of()))
                    .failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().havingCause()
                    .withMessageContaining("publication failed");

            long replacementId = storage.createdBucketIds.iterator().next();
            assertThat(cursor.getCursorProperties()).containsEntry(bucketKey, String.valueOf(supersededId));
            assertThat(storage.deleteAttempts).doesNotContainKey(replacementId);
            assertThat(storage.deletedBucketIds).doesNotContain(replacementId);
        } finally {
            ts.close();
        }
    }

    private static class RecordingCreatedDeletedStorage extends MockBucketSnapshotStorage {
        private final Set<Long> createdBucketIds = ConcurrentHashMap.newKeySet();
        private final Set<Long> deletedBucketIds = ConcurrentHashMap.newKeySet();
        private final Map<Long, AtomicInteger> deleteAttempts = new ConcurrentHashMap<>();
        private final AtomicInteger failNextCreatedDelete = new AtomicInteger();

        @Override
        public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                             List<SnapshotSegment> bucketSnapshotSegments,
                                                             String bucketKey, String topicName,
                                                             String cursorName) {
            return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey,
                    topicName, cursorName).thenApply(bucketId -> {
                createdBucketIds.add(bucketId);
                return bucketId;
            });
        }

        @Override
        public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
            deleteAttempts.computeIfAbsent(bucketId, id -> new AtomicInteger()).incrementAndGet();
            // Optionally fail the delete of a bucket created by this storage once — used to
            // inject a transient failure into the reclaim of an unpublished replacement.
            if (createdBucketIds.contains(bucketId) && failNextCreatedDelete.get() > 0
                    && failNextCreatedDelete.decrementAndGet() >= 0) {
                return FutureUtil.failedFuture(new BucketSnapshotPersistenceException("transient delete failure"));
            }
            deletedBucketIds.add(bucketId);
            return super.deleteBucketSnapshot(bucketId);
        }
    }

    @Test
    public void testSaveRetriesReclaimOfUnpublishedLedger() throws Exception {
        // The reclaim of an unpublished replacement ledger must retry a transient delete
        // failure, exactly like the superseded delete: without the retry, a single transient
        // error permanently leaks the allocated-but-unpublished ledger — no other path can
        // resolve it once the save failed.
        AtomicBoolean failPublication = new AtomicBoolean();
        MockManagedCursor cursor = new MockManagedCursor("reclaim-retry-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (failPublication.get()) {
                    return FutureUtil.failedFuture(
                            new ManagedLedgerException.BadVersionException("publication failed"));
                }
                return super.putCursorProperty(key, value);
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage, -1, cursor);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            assertThat(cursor.putCursorProperty(bucketKey, String.valueOf(supersededId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            failPublication.set(true);
            // The reclaim's first delete attempt fails transiently; the retry must reclaim it.
            storage.failNextCreatedDelete.set(1);

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of()))
                    .failsWithin(5, TimeUnit.SECONDS);
            long replacementId = storage.createdBucketIds.iterator().next();

            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(storage.deletedBucketIds).contains(replacementId);
            });
            assertThat(storage.deleteAttempts.get(replacementId).get()).isGreaterThanOrEqualTo(2);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testFailedSaveKeepsUnpublishedLedgerReclaimableByClear() throws Exception {
        // When the immediate reclaim of an unpublished replacement ledger fails (retries
        // exhausted), the bucket stays reachable through uncleanedBuckets so that clear()
        // retries the delete: without the tracking, the allocated-but-unpublished ledger is
        // unreachable from the cursor property and leaks forever.
        AtomicBoolean failPublication = new AtomicBoolean(true);
        MockManagedCursor cursor = new MockManagedCursor("reclaim-clear-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (failPublication.get()) {
                    return FutureUtil.failedFuture(
                            new ManagedLedgerException.BadVersionException("publication failed"));
                }
                return super.putCursorProperty(key, value);
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 50, storage, -1, cursor);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(31, i, 100L * i);
            }
            // The save fails on cursor publication and the immediate reclaim is made to fail
            // persistently, so the unpublished ledger is left for the clear() retry. Inject the
            // failure before sealing, as the save starts asynchronously from addMessage.
            storage.failNextCreatedDelete.set(Integer.MAX_VALUE);
            ts.tracker.addMessage(32, 1, 600L); // seals [31..31]

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(0, ts.tracker.getImmutableBuckets().asMapOfRanges().size()));
            long replacementId = storage.createdBucketIds.iterator().next();
            // Wait for the immediate reclaim's retries to settle, then confirm it did not delete.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(storage.deleteAttempts.get(replacementId).get()).isGreaterThanOrEqualTo(4));
            assertThat(storage.deletedBucketIds).doesNotContain(replacementId);

            // Re-enable deletes: clear() retries the uncleaned bucket and reclaims the ledger.
            storage.failNextCreatedDelete.set(0);
            assertThat(ts.tracker.clear()).succeedsWithin(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(storage.deletedBucketIds).contains(replacementId));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testPublicationCommittedThroughStoreRetryKeepsTheReplacementLedger() throws Exception {
        // The publication write commits through a store-side retry whose reply is lost, and a
        // later cursor update leaves the save's own retry conflicting on version: the save sees a
        // BadVersionException while the durable property already references the replacement. The
        // reclaim must confirm against the durable record before deleting — here it proves the
        // publication landed, the save completes with the published id, and the ledger is kept.
        // Every publication attempt reports a version conflict, yet the first attempt committed
        // through the store-side retry: the durable side carries the new id, the cached map never
        // sees it, and the save's executeWithRetry exhausts on the conflict.
        Map<String, String> committedByStoreRetry = new ConcurrentHashMap<>();
        MockManagedCursor cursor = new MockManagedCursor("committed-publication-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                committedByStoreRetry.put(key, value);
                return CompletableFuture.failedFuture(
                        new ManagedLedgerException.BadVersionException("version conflict"));
            }

            @Override
            public CompletableFuture<Void> updateCursorProperties(
                    Function<Map<String, String>, Map<String, String>> updateFunction) {
                // The probe re-evaluates against the refreshed snapshot, which carries the
                // store-side retry's committed value.
                updateFunction.apply(committedByStoreRetry);
                return CompletableFuture.completedFuture(null);
            }
        };
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, -1, cursor);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ImmutableBucket bucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().iterator().next();
                assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                assertThat(bucket.getSnapshotCreateFuture().orElseThrow())
                        .as("a confirmed publication completes the save").isNotCompletedExceptionally();
            });
            ImmutableBucket bucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().iterator().next();
            long published = bucket.getBucketId().orElseThrow();
            // The durable record references the replacement and the snapshot ledger still exists.
            assertThat(committedByStoreRetry)
                    .containsEntry(bucket.bucketKey(), String.valueOf(published));
            assertThat(storage.getBucketSnapshotMetadata(published))
                    .as("the ledger the durable property references is not reclaimed")
                    .succeedsWithin(5, TimeUnit.SECONDS);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testExplicitClearDeletesAConfirmedReferencedSnapshotLedger() throws Exception {
        // The publication commits durably but fails back with a connection error — an ambiguous
        // failure, so the immediate path keeps the ledger and fails the save. The deferred
        // confirmation through clear() then confirms the durable record references the ledger:
        // unlike the failed-save path, an explicit clear must remove that state — the snapshot
        // and its cursor property are deleted together, and clear() cannot silently skip it and
        // report the delayed-state cleanup complete. The publication is gated so the bucket is
        // captured deterministically before its failure removes it.
        Map<String, String> committedByStoreRetry = new ConcurrentHashMap<>();
        AtomicBoolean publicationStarted = new AtomicBoolean();
        CompletableFuture<Void> releasePublication = new CompletableFuture<>();
        MockManagedCursor cursor = new MockManagedCursor("confirmed-reference-clear-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                publicationStarted.set(true);
                return releasePublication.thenCompose(__ -> {
                    committedByStoreRetry.put(key, value);
                    return CompletableFuture.<Void>failedFuture(
                            new RuntimeException("write response was lost"));
                });
            }

            @Override
            public CompletableFuture<Void> updateCursorProperties(
                    Function<Map<String, String>, Map<String, String>> updateFunction) {
                // The deferred confirmation probes the refreshed snapshot; the conditional
                // property removal that follows the delete goes through the store-side view too.
                Map<String, String> updated = updateFunction.apply(new HashMap<>(committedByStoreRetry));
                committedByStoreRetry.keySet().retainAll(updated.keySet());
                committedByStoreRetry.putAll(updated);
                return CompletableFuture.completedFuture(null);
            }
        };
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, -1, cursor);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            // The publication is held at the gate: the save cannot have failed yet, so the
            // bucket is still tracked and can be captured without racing the failure path.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> publicationStarted.get());
            ImmutableBucket bucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().iterator().next();
            releasePublication.complete(null);

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(bucket.getSnapshotCreateFuture().orElseThrow())
                            .as("the ambiguous failure fails the save").isCompletedExceptionally());
            long published = bucket.getBucketId().orElseThrow();
            // The cached map never saw the write, but the durable record references the ledger.
            assertThat(cursor.getCursorProperties()).doesNotContainKey(bucket.bucketKey());
            assertThat(committedByStoreRetry)
                    .containsEntry(bucket.bucketKey(), String.valueOf(published));

            // The explicit clear deletes the confirmed state: the snapshot is gone and the
            // durable reference is removed with it.
            assertThat(ts.tracker.clear()).succeedsWithin(10, TimeUnit.SECONDS);
            assertThat(storage.getBucketSnapshotMetadata(published))
                    .as("clear() deletes the ledger the durable record references")
                    .failsWithin(5, TimeUnit.SECONDS);
            assertThat(committedByStoreRetry)
                    .as("clear() removes the cursor property with the snapshot")
                    .doesNotContainKey(bucket.bucketKey());
        } finally {
            ts.close();
        }
    }

    @Test
    public void testUnconfirmedMergePublicationKeepsTheSourceSnapshots() throws Exception {
        // A merge allocates the merged snapshot, its cursor publication conflicts on version, and
        // the confirmation probe cannot complete either. The unconfirmed publication must fail
        // the merge, so the source snapshots are retained — reporting the merge as successful
        // would retire them while the merged ledger has no durable reference, leaving a reload
        // able to recover none of them.
        String mergedKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX
                + "_1" + ImmutableBucket.DELIMITER + "10";
        MockManagedCursor cursor = new MockManagedCursor("unconfirmed-merge-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (mergedKey.equals(key)) {
                    // The merged snapshot's publication conflicts on version, every attempt.
                    return CompletableFuture.failedFuture(
                            new ManagedLedgerException.BadVersionException("version conflict"));
                }
                return super.putCursorProperty(key, value);
            }

            @Override
            public CompletableFuture<Void> updateCursorProperties(
                    Function<Map<String, String>, Map<String, String>> updateFunction) {
                // Only the merged bucket's no-change confirmation is blocked; the source buckets'
                // conditional property removals still go through, so a failing clear() can only
                // come from the unconfirmed merged bucket being retried.
                Map<String, String> before = new HashMap<>(getCursorProperties());
                if (updateFunction.apply(new HashMap<>(before)).equals(before)) {
                    return CompletableFuture.failedFuture(
                            new ManagedLedgerException.BadVersionException("confirmation conflicted"));
                }
                return super.updateCursorProperties(updateFunction);
            }
        };
        AtomicReference<Long> mergedLedgerId = new AtomicReference<>();
        List<Long> sourceLedgerIds = new CopyOnWriteArrayList<>();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                                List<SnapshotSegment> bucketSnapshotSegments,
                                                                String bucketKey, String topicName,
                                                                String cursorName) {
                return super.createBucketSnapshot(snapshotMetadata, bucketSnapshotSegments, bucketKey,
                        topicName, cursorName).whenComplete((bucketId, ex) -> {
                    if (ex != null) {
                        return;
                    }
                    if (mergedKey.equals(bucketKey)) {
                        mergedLedgerId.set(bucketId);
                    } else {
                        sourceLedgerIds.add(bucketId);
                    }
                });
            }
        };
        // maxNumBuckets=1: sealing the second bucket triggers the merge of the two.
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 1, storage, -1, cursor);
        try {
            for (int i = 1; i <= 11; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            // The merge allocates the merged replacement, and its publication stays
            // unconfirmed: the save fails, the merge settles without deleting the sources, and
            // both source snapshots and the unconfirmed replacement stay recoverable.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(mergedLedgerId.get()).as("the merged replacement was allocated").isNotNull();
                assertThat(ts.tracker.getTrimFuture()).succeedsWithin(5, TimeUnit.SECONDS);
            });
            assertThat(sourceLedgerIds).as("both source snapshots were created").hasSize(2);
            for (long sourceId : sourceLedgerIds) {
                assertThat(storage.getBucketSnapshotMetadata(sourceId))
                        .as("source snapshot %d stays recoverable", sourceId)
                        .succeedsWithin(5, TimeUnit.SECONDS);
            }
            assertThat(storage.getBucketSnapshotMetadata(mergedLedgerId.get()))
                    .as("the unconfirmed merged ledger is kept for the deferred cleanup")
                    .succeedsWithin(5, TimeUnit.SECONDS);
            // The unconfirmed merged bucket stays queued: clear() deletes the source snapshots
            // but fails on the merged confirmation instead of dropping the replacement.
            assertThat(ts.tracker.clear())
                    .as("clear() fails on the unconfirmed merged bucket").failsWithin(5, TimeUnit.SECONDS);
            for (long sourceId : sourceLedgerIds) {
                assertThat(storage.getBucketSnapshotMetadata(sourceId))
                        .as("clear() deleted source snapshot %d", sourceId)
                        .failsWithin(5, TimeUnit.SECONDS);
            }
            assertThat(storage.getBucketSnapshotMetadata(mergedLedgerId.get()))
                    .as("clear() kept the unconfirmed merged ledger")
                    .succeedsWithin(5, TimeUnit.SECONDS);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testUnconfirmablePublicationFailsTheSaveAndKeepsEverythingRetriable() throws Exception {
        // The publication conflicts on version and the confirmation probe itself keeps
        // conflicting — the refresh behind it cannot complete. An unconfirmed publication must
        // stay distinct from a successful one: the save fails (so a merge would keep its source
        // snapshots), the replacement ledger is kept, and clear() does not report the cleanup
        // complete — the bucket stays retriable.
        AtomicBoolean publicationStarted = new AtomicBoolean();
        AtomicInteger probeAttempts = new AtomicInteger();
        CompletableFuture<Void> releasePublication = new CompletableFuture<>();
        MockManagedCursor cursor = new MockManagedCursor("unconfirmable-record-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                publicationStarted.set(true);
                return releasePublication.thenCompose(__ -> CompletableFuture.<Void>failedFuture(
                        new ManagedLedgerException.BadVersionException("version conflict")));
            }

            @Override
            public CompletableFuture<Void> updateCursorProperties(
                    Function<Map<String, String>, Map<String, String>> updateFunction) {
                probeAttempts.incrementAndGet();
                updateFunction.apply(Map.of());
                return CompletableFuture.failedFuture(
                        new ManagedLedgerException.BadVersionException("confirmation conflicted"));
            }
        };
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, -1, cursor);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> publicationStarted.get());
            // Capture the bucket while the publication is gated, before the failure removes it.
            ImmutableBucket bucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().iterator().next();
            releasePublication.complete(null);

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(bucket.getSnapshotCreateFuture().orElseThrow())
                            .as("an unconfirmed publication fails the save").isCompletedExceptionally());
            long published = bucket.getBucketId().orElseThrow();
            // The replacement ledger was neither reclaimed nor retired.
            assertThat(storage.getBucketSnapshotMetadata(published))
                    .as("an unconfirmed publication keeps the replacement ledger")
                    .succeedsWithin(5, TimeUnit.SECONDS);

            // clear() cannot confirm the record either: the cleanup is not reported complete and
            // the bucket stays retriable instead of being dropped from the pending set.
            assertThat(ts.tracker.clear())
                    .as("clear() reports the unconfirmable cleanup as failed").failsWithin(5, TimeUnit.SECONDS);
            assertThat(storage.getBucketSnapshotMetadata(published))
                    .as("the replacement ledger stays for the next cleanup retry")
                    .succeedsWithin(5, TimeUnit.SECONDS);
            // The failed cleanup must keep the bucket queued: the next clear() retries the
            // confirmation instead of dropping the bucket from the pending set.
            int attemptsAfterFirstClear = probeAttempts.get();
            assertThat(ts.tracker.clear())
                    .as("the next cleanup still fails on the same unconfirmed bucket").failsWithin(5,
                            TimeUnit.SECONDS);
            assertThat(probeAttempts.get())
                    .as("the retry re-confirmed the record through the store")
                    .isGreaterThan(attemptsAfterFirstClear);
        } finally {
            ts.close();
        }
    }

    public void testSuccessfulReclaimDoesNotQueueBucketForClearRetry() throws Exception {
        // When the immediate reclaim of an unpublished replacement ledger succeeds, the cached
        // ledger id is dropped so the create-failure callback does not also queue the bucket in
        // uncleanedBuckets: clear() must not re-delete an already-reclaimed ledger.
        AtomicBoolean failPublication = new AtomicBoolean(true);
        MockManagedCursor cursor = new MockManagedCursor("reclaim-clear-ok-cursor") {
            @Override
            public CompletableFuture<Void> putCursorProperty(String key, String value) {
                if (failPublication.get()) {
                    return FutureUtil.failedFuture(
                            new ManagedLedgerException.BadVersionException("publication failed"));
                }
                return super.putCursorProperty(key, value);
            }
        };
        RecordingCreatedDeletedStorage storage = new RecordingCreatedDeletedStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 50, storage, -1, cursor);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(31, i, 100L * i);
            }
            // The save fails on cursor publication; the first reclaim attempt fails transiently
            // and the retry succeeds. Inject the failure before sealing, as the save starts
            // asynchronously from addMessage.
            storage.failNextCreatedDelete.set(1);
            ts.tracker.addMessage(32, 1, 600L); // seals [31..31]

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(0, ts.tracker.getImmutableBuckets().asMapOfRanges().size()));
            long replacementId = storage.createdBucketIds.iterator().next();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(storage.deletedBucketIds).contains(replacementId));
            int attemptsAfterReclaim = storage.deleteAttempts.get(replacementId).get();

            // The successful immediate reclaim must not leave the bucket for a clear() retry.
            assertThat(ts.tracker.clear()).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(storage.deleteAttempts.get(replacementId).get()).isEqualTo(attemptsAfterReclaim);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testMergeAbortsWhenBucketAppearsInTheGap() throws Exception {
        // A bucket sealed into a ledger gap between the selected merge inputs and the install
        // must not be displaced by the merged enclosing range: its indexes are in neither the
        // merged snapshot nor any source, so replacing the mapping would strand them.
        GatedSegmentReadStorage storage = new GatedSegmentReadStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(1L, 2, storage);
        try {
            for (int i = 1; i <= 5; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            for (int i = 11; i <= 15; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            for (int i = 16; i <= 20; i++) {
                assertTrue(ts.tracker.addMessage(i, i, 10L * i));
            }
            // The next ledger seals the third bucket, which exceeds maxNumBuckets: trim+merge
            // starts and holds on the gated segment reads, after the inputs were selected.
            assertTrue(ts.tracker.addMessage(21, 21, 210L));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> storage.segmentReads.get() > 0);

            ImmutableBucket gapBucket = createMergeableBucket(ts, 6L, 10L, List.of(1L));
            synchronized (ts.tracker) {
                ts.tracker.getImmutableBuckets().put(Range.closed(6L, 10L), gapBucket);
            }

            storage.gate.complete(null);
            // Wait for the whole trim+merge chain to settle before asserting: the gate only
            // schedules the reads, it does not wait for them.
            assertThat(ts.tracker.getTrimFuture()).succeedsWithin(10, TimeUnit.SECONDS);
            String mergeSuccessKey = BucketDelayedMessageIndexStats.OP_COUNT_NAME
                    + BucketDelayedMessageIndexStats.joinKey("state", "succeed", "type", "merge");
            assertThat(ts.tracker.genTopicMetricMap())
                    .as("aborted merge must not be counted as a successful merge")
                    .doesNotContainKey(mergeSuccessKey);

            synchronized (ts.tracker) {
                assertThat(ts.tracker.getImmutableBuckets().asMapOfRanges())
                        .containsKey(Range.closed(6L, 10L))
                        .containsKey(Range.closed(1L, 5L))
                        .containsKey(Range.closed(11L, 15L))
                        .containsKey(Range.closed(16L, 20L))
                        // The selected inputs end at ledger 20, so the merge would have
                        // installed the enclosing [1,20] range.
                        .doesNotContainKey(Range.closed(1L, 20L));
            }
        } finally {
            storage.gate.complete(null);
            ts.close();
        }
    }

    private static class GatedSegmentReadStorage extends MockBucketSnapshotStorage {
        private final CompletableFuture<Void> gate = new CompletableFuture<>();
        private final AtomicInteger segmentReads = new AtomicInteger();

        @Override
        public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId, long firstSegment,
                                                                                long lastSegment) {
            segmentReads.incrementAndGet();
            return gate.thenCompose(
                    ignored -> super.getBucketSnapshotSegment(bucketId, firstSegment, lastSegment));
        }
    }

    @Test
    public void testSaveRetriesTransientSupersededLedgerDelete() throws Exception {
        FailingDeleteForBucketIdStorage storage = new FailingDeleteForBucketIdStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5, storage);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            String bucketKey = bucket.bucketKey();
            long supersededId = 10L;
            assertThat(ts.tracker.getCtx().cursor().putCursorProperty(bucketKey, String.valueOf(supersededId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            // The first superseded-ledger delete fails transiently; the retry succeeds.
            storage.failDeleteAttemptsBucketIds.put(supersededId, new AtomicInteger(1));

            assertThat(bucket.asyncSaveBucketSnapshot(new BucketDelayedMessageIndexStats(),
                    new SnapshotMetadata(), List.of())).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(storage.createCalls.get()).isEqualTo(1);
            assertThat(ts.tracker.getCtx().cursor().getCursorProperties().get(bucketKey))
                    .isNotEqualTo(String.valueOf(supersededId));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testDeleteRemovesCursorPropertyThroughAtomicConditionalUpdate() throws Exception {
        // The delete path must remove the property through updateCursorProperties: the check that
        // the property still references the deleted ledger and the removal are one cursor update
        // (#27703), so a replacement published between the check and the removal cannot be
        // erased. A check-then-remove in two operations cannot give that guarantee.
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        ManagedLedger mockLedger = mock(ManagedLedger.class);
        NavigableMap<Long, LedgerInfo> ledgerInfo = new TreeMap<>();
        ledgerInfo.put(31L, mock(LedgerInfo.class));
        when(mockLedger.getLedgersInfo()).thenReturn(ledgerInfo);
        when(mockLedger.getName()).thenReturn("test-ledger");

        List<Function<Map<String, String>, Map<String, String>>> capturedUpdates =
                new CopyOnWriteArrayList<>();
        ManagedCursor cursor = new MockManagedCursor("atomic-delete-cursor") {
            @Override
            public ManagedLedger getManagedLedger() {
                return mockLedger;
            }

            @Override
            public Position getMarkDeletedPosition() {
                return PositionFactory.create(31L, -1);
            }

            @Override
            public CompletableFuture<Void> updateCursorProperties(
                    Function<Map<String, String>, Map<String, String>> updateFunction) {
                capturedUpdates.add(updateFunction);
                return super.updateCursorProperties(updateFunction);
            }
        };
        AbstractPersistentDispatcherMultipleConsumers disp =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock mockClock = mock(Clock.class);
        AtomicLong clockTime = new AtomicLong();
        when(mockClock.millis()).then(x -> clockTime.get());
        doReturn(cursor).when(disp).getCursor();
        doReturn("persistent://public/default/testDelay" + " / " + cursor.getName()).when(disp).getName();
        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(disp, mock(Timer.class),
                100000, mockClock, true, storage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 5);
        TrackerWithStorage ts = new TrackerWithStorage(tracker, storage, clockTime);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            long deletedId = 10L;
            bucket.setBucketId(deletedId);
            String bucketKey = bucket.bucketKey();
            assertThat(cursor.putCursorProperty(bucketKey, String.valueOf(deletedId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);
            capturedUpdates.clear();

            assertThat(bucket.asyncDeleteBucketSnapshot(new BucketDelayedMessageIndexStats()))
                    .succeedsWithin(5, TimeUnit.SECONDS);

            // The removal went through the atomic conditional update, not a bare remove.
            assertThat(capturedUpdates).hasSize(1);
            Function<Map<String, String>, Map<String, String>> conditionalRemoval = capturedUpdates.get(0);
            Map<String, String> matching = new HashMap<>(Map.of(bucketKey, String.valueOf(deletedId)));
            conditionalRemoval.apply(matching);
            assertThat(matching).doesNotContainKey(bucketKey);
            Map<String, String> replaced = new HashMap<>(Map.of(bucketKey, "11"));
            conditionalRemoval.apply(replaced);
            assertThat(replaced).containsEntry(bucketKey, "11");
            assertThat(cursor.getCursorProperties()).doesNotContainKey(bucketKey);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testDeleteDoesNotRemoveReplacementCursorProperty() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 5);
        try {
            ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
            long deletedId = 10L;
            long replacementId = 11L;
            bucket.setBucketId(deletedId);
            String bucketKey = bucket.bucketKey();
            assertThat(ts.tracker.getCtx().cursor().putCursorProperty(bucketKey, String.valueOf(replacementId)))
                    .succeedsWithin(5, TimeUnit.SECONDS);

            assertThat(bucket.asyncDeleteBucketSnapshot(new BucketDelayedMessageIndexStats()))
                    .succeedsWithin(5, TimeUnit.SECONDS);

            assertEquals(ts.tracker.getCtx().cursor().getCursorProperties().get(bucketKey),
                    String.valueOf(replacementId),
                    "A stale cleanup must not remove the replacement's cursor property");
        } finally {
            ts.close();
        }
    }

    @Test
    public void testTrimSkipsFailedSnapshotCreation() throws Exception {
        long firstLedgerId = 31L;
        BlockingFirstCreateStorage storage = new BlockingFirstCreateStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 5, storage);
        try {
            // Sealing the sixth bucket exceeds maxNumBuckets and triggers the trim while the first
            // bucket's snapshot creation is still in flight (blocked by the gate).
            for (int i = 1; i <= 31; i++) {
                ts.tracker.addMessage(i, i, i * 10);
            }

            ImmutableBucket gatedBucket;
            synchronized (ts.tracker) {
                assertEquals(storage.blockedBucketKeys.size(), 1,
                        "The first bucket snapshot creation should have been blocked");
                assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().keySet().stream()
                                .anyMatch(range -> range.lowerEndpoint() == 1L && range.upperEndpoint() == 5L),
                        "The first bucket should still be present while its snapshot creation is pending");
                // Capture the gated bucket under the lock: the trim callback removes other
                // buckets from this live range map under the same monitor.
                gatedBucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .filter(b -> storage.blockedBucketKeys.contains(b.bucketKey()))
                        .findFirst().orElseThrow();
            }

            // Fail the first bucket's snapshot creation only once a trim delete has claimed that
            // bucket, so the exercised path is a trim delete blocked on the pending create.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(gatedBucket.isDeleteStarted()).isTrue());
            storage.gate.completeExceptionally(new BucketSnapshotPersistenceException("Create failed"));

            // The trim chain must not stop on the failed create: every orphaned bucket is cleaned up.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                synchronized (ts.tracker) {
                    assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().isEmpty(),
                            "All orphaned buckets should be removed despite the failed snapshot creation");
                }
            });
        } finally {
            // Release the gate before closing, so a failed assertion cannot strand teardown on the
            // pending create.
            storage.gate.completeExceptionally(new BucketSnapshotPersistenceException("Create failed"));
            ts.close();
        }
    }

    @Test
    public void testFailedCreateDoesNotRequeueIndexesOntoADeleteClaimedBucket() throws Exception {
        BlockingFirstCreateStorage storage = new BlockingFirstCreateStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(31L, 50, storage);
        try {
            for (int i = 1; i <= 31; i++) {
                ts.tracker.addMessage(i, i, i * 10);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(storage.blockedBucketKeys.size(), 1));

            ImmutableBucket bucket;
            synchronized (ts.tracker) {
                bucket = ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .filter(b -> b.getSnapshotCreateFuture().map(future -> !future.isDone()).orElse(false))
                        .findFirst().orElseThrow();
            }

            // A delete claims the bucket and waits on the pending create.
            CompletableFuture<Void> delete = bucket.asyncDeleteBucketSnapshot(new BucketDelayedMessageIndexStats());
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(bucket.isDeleteStarted()).isTrue());
            long queueSizeBefore = ts.tracker.getSharedBucketPriorityQueue().size();

            storage.gate.completeExceptionally(new BucketSnapshotPersistenceException("Create failed"));

            assertThat(delete).succeedsWithin(5, TimeUnit.SECONDS);
            // The create-failure callback must not re-queue the claimed bucket's indexes.
            assertThat(ts.tracker.getSharedBucketPriorityQueue().size()).isEqualTo(queueSizeBefore);
        } finally {
            storage.gate.completeExceptionally(new BucketSnapshotPersistenceException("Create failed"));
            ts.close();
        }
    }

    @Test
    public void testFailedCreateClearDoesNotRemoveCursorProperty() throws Exception {
        AtomicLong propertyRemoveCalls = new AtomicLong();
        ManagedCursor cursor = new MockManagedCursor("test_failed_create_cursor") {
            @Override
            public CompletableFuture<Void> removeCursorProperty(String key) {
                propertyRemoveCalls.incrementAndGet();
                return super.removeCursorProperty(key);
            }
        };
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testFailedCreate / " + cursor.getName())
                .when(testDispatcher).getName();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        try {
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                TrackerWithStorage ts = new TrackerWithStorage(tracker, storage, testClockTime);
                ImmutableBucket bucket = createMergeableBucket(ts, 31L, 35L, List.of(1L));
                bucket.setSnapshotCreateFuture(
                        FutureUtil.failedFuture(new BucketSnapshotPersistenceException("create failed")));
                bucket.clear(new BucketDelayedMessageIndexStats()).get(5, TimeUnit.SECONDS);
                assertEquals(propertyRemoveCalls.get(), 0,
                        "A failed creation with no snapshot ID must not remove the cursor property");
            } finally {
                tracker.close();
            }
        } finally {
            storage.close();
        }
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
        // When every delayed message lies below the mark-delete position, the filter in
        // getScheduledMessages pops messages without returning them. With lazy segment
        // loading the next due segment keeps being loaded and skipped, until the bucket is
        // drained and deleted; nextDeliveryTime and hasMessageAvailable must behave throughout.
        long firstLedgerId = 50L;
        TrackerWithStorage ts = createTrackerWithMockLedger(firstLedgerId, 50);

        // Five delayed messages on the same orphaned ledger (ledgerId < firstLedgerId).
        // They share a mutable bucket because seal requires a strictly greater ledgerId.
        // Timestamps are 100ms apart so each lands in its own snapshot segment
        // (timeStep=10ms).
        for (int i = 1; i <= 5; i++) {
            ts.tracker.addMessage(1, i, i * 100);
        }
        // A new orphaned ledgerId triggers the seal, producing immutable bucket [1..1]
        // with 5 messages across 5 segments; no segment is resident after the seal.
        ts.tracker.addMessage(2, 1, 600);

        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging)));

        // In strict deliver-at mode getCutoffTime() is just clock.millis(), so advancing the
        // clock past every deliverAt makes all segments due.
        ts.clockTime.set(700);

        // Each dispatch round loads one due segment and skips its orphaned messages; driving
        // the rounds to completion drains and deletes the bucket.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            NavigableSet<Position> scheduledMessages = ts.tracker.getScheduledMessages(10);
            assertTrue(scheduledMessages.isEmpty(),
                    "Orphaned messages should be filtered out, not returned");
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0,
                    "All storage-only messages should be skipped once every segment is loaded");
        });
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            // Keep driving dispatch rounds: the drained bucket is deleted from getScheduledMessages.
            ts.tracker.getScheduledMessages(10);
            assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0,
                    "The drained bucket should be deleted");
        });

        // hasMessageAvailable calls nextDeliveryTime while numberDelayedMessages == 0;
        // it must not throw.
        assertFalse(ts.tracker.hasMessageAvailable());

        ts.close();
    }

    /**
     * Test that overlapping buckets are correctly cleaned up during recovery.
     * This verifies the fix for the subRangeMap clipped key issue where
     * putAndCleanOverlapRange would store clipped keys that couldn't be
     * removed by exact key matching in removeBucket().
     */
    @Test
    public void testOverlappingBucketsCleanupDuringRecovery() throws Exception {
        // Setup mocks
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();

        ManagedCursor cursor = new MockManagedCursor("test_overlap_cursor");
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testOverlap / " + cursor.getName())
                .when(testDispatcher).getName();

        try {
            // Create first tracker with small minIndexCountPerBucket
            BucketDelayedDeliveryTracker tracker1 = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    3, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

            // Add messages to create multiple immutable buckets
            for (int i = 1; i <= 12; i++) {
                tracker1.addMessage(i, i, i * 10);
            }

            // Wait for all bucket operations to complete
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(tracker1.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging),
                        "All buckets should finish merging");
                assertTrue(tracker1.getImmutableBuckets().asMapOfRanges().size() >= 2,
                        "Should have created multiple buckets");
            });

            int bucketCountBeforeClose = tracker1.getImmutableBuckets().asMapOfRanges().size();

            tracker1.close();

            // Create second tracker - triggers recovery with putAndCleanOverlapRange
            BucketDelayedDeliveryTracker tracker2 = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    3, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

            // Verify buckets were recovered
            int bucketCountAfterRecovery = tracker2.getImmutableBuckets().asMapOfRanges().size();
            assertTrue(bucketCountAfterRecovery > 0, "Should have recovered buckets");

            // Key assertion: verify no orphaned buckets remain
            // If clipped keys weren't fixed, removeBucket() would fail and buckets would accumulate
            assertTrue(bucketCountAfterRecovery <= bucketCountBeforeClose,
                    String.format("Orphaned buckets detected: %d after recovery > %d before close",
                            bucketCountAfterRecovery, bucketCountBeforeClose));

            // Verify messages were recovered
            assertTrue(tracker2.getNumberOfDelayedMessages() > 0,
                    "Should have recovered messages");

            // Verify snapshot length tracking is correct
            long totalSnapshotLength = tracker2.getImmutableBuckets().asMapOfRanges().values().stream()
                    .mapToLong(ImmutableBucket::getSnapshotLength)
                    .sum();
            assertTrue(totalSnapshotLength >= 0,
                    "Snapshot length tracking broken - likely due to failed removeBucket()");

            tracker2.close();
        } finally {
            storage.clean();
        }
    }

    /**
     * Test that putAndCleanOverlapRange correctly uses original keys instead of truncated keys
     * when checking if a new range encloses existing buckets.
     *
     * This prevents the bug where a truncated key from subRangeMap() would incorrectly pass
     * the encloses() check, causing a bucket to be replaced when it shouldn't be.
     */
    @Test
    public void testPutAndCleanOverlapRangeWithTruncatedKeys() throws Exception {
        // Setup mocks
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();

        ManagedCursor cursor = new MockManagedCursor("test_truncated_cursor");
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testTruncated / " + cursor.getName())
                .when(testDispatcher).getName();

        try {
            // Create tracker
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, storage,
                    3, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

            // Add messages to create a bucket [1-6]
            for (int i = 1; i <= 6; i++) {
                tracker.addMessage(i, i, i * 10);
            }

            // Wait for bucket to be created
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().size() >= 1,
                        "Should have created at least one bucket");
            });

            int initialBucketCount = tracker.getImmutableBuckets().asMapOfRanges().size();
            long initialMessageCount = tracker.getNumberOfDelayedMessages();

            // Now add messages that would create a bucket [7-9]
            // This should NOT replace the existing bucket [1-6]
            for (int i = 7; i <= 9; i++) {
                tracker.addMessage(i, i, i * 10);
            }

            // Wait for new bucket operations
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .noneMatch(x -> x.merging),
                        "All buckets should finish processing");
            });

            // Verify bucket count increased (or stayed same if they got merged)
            int finalBucketCount = tracker.getImmutableBuckets().asMapOfRanges().size();
            assertTrue(finalBucketCount >= initialBucketCount,
                    "Bucket count should not decrease when adding non-overlapping ranges");

            // Verify all messages are tracked
            long finalMessageCount = tracker.getNumberOfDelayedMessages();
            assertTrue(finalMessageCount >= initialMessageCount,
                    String.format("Message count should not decrease: initial=%d, final=%d",
                            initialMessageCount, finalMessageCount));

            // Verify no bucket was incorrectly replaced
            // If putAndCleanOverlapRange used truncated keys, it might have incorrectly
            // removed a bucket that shouldn't have been removed
            tracker.getImmutableBuckets().asMapOfRanges().forEach((range, bucket) -> {
                assertTrue(bucket.getNumberBucketDelayedMessages() > 0,
                        "All buckets should have messages - bucket " + range + " is empty");
            });

            tracker.close();
        } finally {
            storage.clean();
        }
    }

    @Test
    public void testLateSnapshotLengthUpdateAfterClearDoesNotInflateCounter() throws Exception {
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        MockBucketSnapshotStorage spyStorage = spy(storage);

        CompletableFuture<Long> blockedLength = new CompletableFuture<>();
        when(spyStorage.getBucketSnapshotLength(anyLong())).thenReturn(blockedLength);

        ManagedCursor cursor = new MockManagedCursor("test_late_update_cursor");
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testLateUpdate / " + cursor.getName())
                .when(testDispatcher).getName();

        try {
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, spyStorage,
                    3, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

            for (int i = 1; i <= 6; i++) {
                tracker.addMessage(i, i, i * 10);
            }

            Awaitility.await().untilAsserted(() ->
                    assertTrue(tracker.getBucketsCount().get() >= 1,
                            "Should have created at least one immutable bucket"));
            assertCountersConsistent(tracker);

            tracker.clear();

            assertEquals(tracker.getBucketsCount().get(), 0, "All buckets should be removed");
            assertCountersConsistent(tracker);

            blockedLength.complete(999_999L);

            Awaitility.await().untilAsserted(() -> {
                assertEquals(tracker.getTotalSnapshotLengthBytes().get(), 0,
                        "Late length update inflated totalSnapshotLengthBytes after clear");
            });

            tracker.close();
        } finally {
            storage.clean();
        }
    }

    @Test
    public void testLateSnapshotLengthUpdateAfterTrimDoesNotInflateCounter() throws Exception {
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        MockBucketSnapshotStorage spyStorage = spy(storage);

        CompletableFuture<Long> blockedLength = new CompletableFuture<>();
        when(spyStorage.getBucketSnapshotLength(anyLong())).thenReturn(blockedLength);

        ManagedCursor spyCursor = spy(new MockManagedCursor("test_late_trim_cursor"));
        AtomicLong markDeletedLedger = new AtomicLong(0);
        when(spyCursor.getMarkDeletedPosition()).thenAnswer(inv ->
                PositionFactory.create(markDeletedLedger.get(), 0));
        ManagedLedger mockLedger = mock(ManagedLedger.class);
        when(mockLedger.getName()).thenReturn("test_ledger");
        when(spyCursor.getManagedLedger()).thenReturn(mockLedger);

        doReturn(spyCursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testLateTrim / " + spyCursor.getName())
                .when(testDispatcher).getName();

        try {
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, timer, 100000, testClock, true, spyStorage,
                    3, TimeUnit.MILLISECONDS.toMillis(10), -1, 3);

            for (int i = 1; i <= 12; i++) {
                tracker.addMessage(i, i, i * 10);
            }

            Awaitility.await().untilAsserted(() ->
                    assertTrue(tracker.getBucketsCount().get() >= 3,
                            "Should have created at least 3 immutable buckets"));
            assertCountersConsistent(tracker);

            markDeletedLedger.set(5);

            for (int i = 13; i <= 15; i++) {
                tracker.addMessage(i, i, i * 10);
            }

            Awaitility.await().untilAsserted(() -> {
                boolean hasOldBucket = tracker.getImmutableBuckets().asMapOfRanges().keySet().stream()
                        .anyMatch(r -> r.upperEndpoint() < 5);
                Assert.assertFalse(hasOldBucket, "Buckets with endLedgerId < 5 should be trimmed");
            });
            assertCountersConsistent(tracker);

            blockedLength.complete(999_999L);

            Awaitility.await().untilAsserted(() ->
                    assertCountersConsistent(tracker));

            tracker.close();
        } finally {
            storage.clean();
        }
    }

    @Test
    public void testSegmentLoadTriggersDispatchWithoutWaitingForTimerTick() throws Exception {
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());

        // Snapshot segment reads wait for the test, so that the first dispatch round finds the load pending
        CompletableFuture<Void> segmentReads = new CompletableFuture<>();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                     long firstSegmentEntryId,
                                                                                     long lastSegmentEntryId) {
                return segmentReads.thenCompose(__ -> super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId,
                        lastSegmentEntryId));
            }
        };
        storage.start();

        ManagedCursor cursor = new MockManagedCursor("test_load_trigger_cursor");
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testLoadTrigger / " + cursor.getName())
                .when(testDispatcher).getName();

        try {
            // The timer never runs its tasks, as if its next tick were far away
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, mock(Timer.class), 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);

            // Ledgers 1-5 make a bucket of one-message segments once ledger 6 starts. The first segment stays in
            // memory, the next ones are loaded from the snapshot one at a time.
            for (int i = 1; i <= 6; i++) {
                tracker.addMessage(i, i, i * 10);
            }
            assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 1);
            Awaitility.await().untilAsserted(() -> assertTrue(tracker.getImmutableBuckets().asMapOfRanges().values()
                    .stream().allMatch(bucket -> bucket.getSnapshotCreateFuture().get().isDone())));

            // All messages are due. The first dispatch round loads the first snapshot segment and
            // delivers the in-memory message; the loaded segment's messages must be dispatched
            // without waiting for the timer.
            testClockTime.set(1000);
            // Triggered dispatch rounds can run at once: collect what they deliver. With batch
            // loading one round may still be starting loads for further due segments, so accumulate.
            List<Position> triggeredDeliveries = Collections.synchronizedList(new ArrayList<>());
            doAnswer(invocation -> {
                triggeredDeliveries.addAll(tracker.getScheduledMessages(10));
                return null;
            }).when(testDispatcher).readMoreEntriesAsync();
            // The snapshot segment read is still gated, so this round starts the load and delivers
            // nothing below the barrier: the mutable message's timestamp is at or after the gated
            // segment's earliest timestamp, so it waits for the load-triggered round to keep both
            // sources position-ordered.
            NavigableSet<Position> firstScheduled = tracker.getScheduledMessages(10);
            assertEquals(firstScheduled.size(), 0);
            segmentReads.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(triggeredDeliveries).contains(PositionFactory.create(1, 1));
                assertThat(triggeredDeliveries).contains(PositionFactory.create(6, 6));
            });

            tracker.close();
        } finally {
            storage.clean();
        }
    }

    @Test
    public void testSealedBucketSegmentsLoadLazily() throws Exception {
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 100L * i);
            }
            // Bucket [1..5] is sealed and message (6, 6) stays in the mutable bucket.
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));
            assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0,
                    "No segment may be resident in the shared queue after sealing");
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 6);

            // The lazy head (the first segment's earliest timestamp) must drive
            // nextDeliveryTime even though no segment is loaded.
            ts.clockTime.set(10);
            assertFalse(ts.tracker.hasMessageAvailable());
            ts.clockTime.set(100);
            assertTrue(ts.tracker.hasMessageAvailable());

            // Once everything is due, segments are loaded one per dispatch round and all
            // messages are delivered in timestamp order.
            ts.clockTime.set(1000);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);

            // The drained bucket is deleted from a subsequent dispatch round.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ts.tracker.getScheduledMessages(10);
                assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0,
                        "The drained bucket should be deleted");
            });
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSealedBucketsDoNotKeepSegmentsResident() throws Exception {
        // maxNumBuckets=0 disables trim/merge, so bucket count is the only variable and the
        // shared queue must stay empty no matter how many buckets have been sealed.
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 0);
        try {
            final int bucketCount = 40;
            final int messagesPerBucket = 5;
            final long deliverAt = 100_000L;
            // Each group of five ledger-ordered messages seals one bucket; the first message of
            // the next group performs the seal and stays mutable.
            for (long i = 1; i <= bucketCount * messagesPerBucket + 1; i++) {
                ts.tracker.addMessage(i, i, deliverAt);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), bucketCount));
            Awaitility.await().untilAsserted(() -> {
                for (ImmutableBucket bucket : ts.tracker.getImmutableBuckets().asMapOfRanges().values()) {
                    assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                }
            });

            assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0,
                    "Sealed buckets must not keep any segment resident in the shared queue");
            for (ImmutableBucket bucket : ts.tracker.getImmutableBuckets().asMapOfRanges().values()) {
                assertEquals(bucket.getCurrentSegmentEntryId(), 0,
                        "A lazy bucket starts with no resident segment");
                assertTrue(bucket.getSnapshotSegments().isEmpty(),
                        "The resident segment list is dropped once the snapshot create completes");
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), bucketCount * messagesPerBucket + 1);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testDrainingBacklogBoundsSharedQueueResidency() throws Exception {
        int buckets = 20;
        int messagesPerBucket = 25;
        int positionsPerSegment = 5;
        int totalMessages = buckets * messagesPerBucket;
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 0, new MockBucketSnapshotStorage(),
                positionsPerSegment, messagesPerBucket);
        try {
            long base = 100_000L;
            // Five segments per bucket, five positions each, with the same timestamps across
            // buckets and increasing timestamps between segments.
            for (long ledgerId = 1; ledgerId <= totalMessages; ledgerId++) {
                long bucket = (ledgerId - 1) / messagesPerBucket;
                long local = (ledgerId - 1) % messagesPerBucket;
                long segment = local / positionsPerSegment;
                long deliverAt = base + segment * 1000L + local % positionsPerSegment;
                ts.tracker.addMessage(ledgerId, ledgerId, deliverAt);
            }
            // One more message seals the last bucket and stays in the mutable tail.
            ts.tracker.addMessage(totalMessages + 1, totalMessages + 1, base + 100_000L);

            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), buckets));
            Awaitility.await().untilAsserted(() -> {
                for (ImmutableBucket bucket : ts.tracker.getImmutableBuckets().asMapOfRanges().values()) {
                    assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                }
            });

            ts.clockTime.set(base + 200_000L);
            long residencyBound = (long) buckets * positionsPerSegment + 1; // + the mutable tail
            long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            int rounds = 0;
            while (ts.tracker.getNumberOfDelayedMessages() > 0 && System.currentTimeMillis() < deadline) {
                rounds++;
                NavigableSet<Position> positions = ts.tracker.getScheduledMessages(1);
                if (positions.isEmpty()) {
                    // A round that waits for an asynchronous segment read returns empty at once;
                    // a tight loop would keep re-acquiring the tracker lock and can starve the
                    // read's completion callback instead of draining the backlog.
                    Awaitility.await().atMost(5, TimeUnit.SECONDS).pollInterval(1, TimeUnit.MILLISECONDS)
                            .until(() -> !ts.tracker.hasInFlightSegmentLoad());
                }
                assertThat(ts.tracker.getSharedBucketPriorityQueue().size())
                        .as("shared queue residency after round %d", rounds)
                        .isLessThanOrEqualTo(residencyBound);
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0,
                    "the backlog must drain without stalling on a withheld head");
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSameDeliverAtBacklogBoundsSharedQueueResidency() throws Exception {
        int buckets = 20;
        int messagesPerBucket = 25;
        int positionsPerSegment = 5;
        int totalMessages = buckets * messagesPerBucket;
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 0, new MockBucketSnapshotStorage(),
                positionsPerSegment, messagesPerBucket);
        try {
            long deliverAt = 100_000L;
            for (long ledgerId = 1; ledgerId <= totalMessages; ledgerId++) {
                ts.tracker.addMessage(ledgerId, ledgerId, deliverAt);
            }
            ts.tracker.addMessage(totalMessages + 1, totalMessages + 1, deliverAt);

            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), buckets));
            Awaitility.await().untilAsserted(() -> {
                for (ImmutableBucket bucket : ts.tracker.getImmutableBuckets().asMapOfRanges().values()) {
                    assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                }
            });

            ts.clockTime.set(deliverAt + 10_000L);
            // Positions sharing one deliverAt are delivered bucket by bucket on the position
            // boundary, so the queue must not hold the whole block: one segment per bucket.
            long residencyBound = (long) buckets * positionsPerSegment + 1; // + the mutable tail
            long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            int rounds = 0;
            while (ts.tracker.getNumberOfDelayedMessages() > 0 && System.currentTimeMillis() < deadline) {
                rounds++;
                NavigableSet<Position> positions = ts.tracker.getScheduledMessages(1);
                if (positions.isEmpty()) {
                    // See testDrainingBacklogBoundsSharedQueueResidency: wait for the async
                    // segment read instead of starving its completion callback.
                    Awaitility.await().atMost(5, TimeUnit.SECONDS).pollInterval(1, TimeUnit.MILLISECONDS)
                            .until(() -> !ts.tracker.hasInFlightSegmentLoad());
                }
                assertThat(ts.tracker.getSharedBucketPriorityQueue().size())
                        .as("shared queue residency after round %d", rounds)
                        .isLessThanOrEqualTo(residencyBound);
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0,
                    "the same-deliverAt backlog must drain without stalling on the boundary");
        } finally {
            ts.close();
        }
    }

    @Test
    public void testEmptyReturnRoundStillTriggersDelivery() throws Exception {
        // An orphan-only round can pop every position it had and return nothing. The dispatcher
        // then stops, updateTimer() cancels the due timeout without re-arming it, and no load is
        // in flight to re-trigger the read loop. The round must schedule an immediate timer so the
        // bucket that now owns the boundary gets loaded instead of stalling until an external event.
        @Cleanup
        GatedSegmentReadStorage storage = new GatedSegmentReadStorage();
        storage.start();
        ManagedLedger mockLedger = mock(ManagedLedger.class);
        NavigableMap<Long, LedgerInfo> ledgerInfo = new TreeMap<>();
        ledgerInfo.put(50L, mock(LedgerInfo.class));
        when(mockLedger.getLedgersInfo()).thenReturn(ledgerInfo);
        when(mockLedger.getName()).thenReturn("test-ledger");
        ManagedCursor cursor = new MockManagedCursor("stall-test-cursor") {
            @Override
            public ManagedLedger getManagedLedger() {
                return mockLedger;
            }

            @Override
            public Position getMarkDeletedPosition() {
                return PositionFactory.create(50L, -1);
            }
        };
        AbstractPersistentDispatcherMultipleConsumers disp =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock mockClock = mock(Clock.class);
        AtomicLong clockTime = new AtomicLong();
        when(mockClock.millis()).then(x -> clockTime.get());
        doReturn(cursor).when(disp).getCursor();
        doReturn("persistent://public/default/testDelay / stall-test-cursor").when(disp).getName();
        Timer timer = mock(Timer.class);
        BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(disp, timer,
                100000, mockClock, true, storage, 5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
        try {
            // Bucket A [1..1]: five orphaned positions (ledger 1 < mark-deleted 50).
            for (int i = 1; i <= 5; i++) {
                tracker.addMessage(1, i, 100L + (i - 1) * 100L);
            }
            // Ledger 60 seals A and starts bucket B [60..60]: five deliverable positions.
            tracker.addMessage(60, 1, 100L);
            for (int i = 2; i <= 5; i++) {
                tracker.addMessage(60, i, 100L + (i - 1) * 100L);
            }
            // Ledger 61 seals B; stays in the mutable tail far in the future.
            tracker.addMessage(61, 1, 10_000L);

            Awaitility.await().untilAsserted(() -> {
                assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 2);
                for (ImmutableBucket bucket : tracker.getImmutableBuckets().asMapOfRanges().values()) {
                    assertTrue(bucket.getSnapshotCreateFuture().orElseThrow().isDone());
                }
            });

            clockTime.set(1000L);
            // Hold A's first read until this round returns. An inline completion would let
            // the same round consume the orphan before the test can observe it.
            assertEquals(tracker.getScheduledMessages(10).size(), 0);
            storage.gate.complete(null);
            Awaitility.await().until(() -> !tracker.hasInFlightSegmentLoad());
            assertEquals(tracker.getSharedBucketPriorityQueue().size(), 1);

            // This round pops A's orphan and returns nothing; B now owns the boundary.
            clearInvocations(timer);
            assertEquals(tracker.getScheduledMessages(10).size(), 0);
            verify(timer, atLeastOnce()).newTimeout(any(), eq(0L), eq(TimeUnit.MILLISECONDS));

            // The immediate round arms B and its five positions are delivered.
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(tracker.getScheduledMessages(10));
                assertThat(delivered).containsExactly(PositionFactory.create(60, 1), PositionFactory.create(60, 2),
                        PositionFactory.create(60, 3), PositionFactory.create(60, 4), PositionFactory.create(60, 5));
            });
        } finally {
            tracker.close();
        }
    }

    @Test
    public void testRecoveryKeepsSegmentsLazy() throws Exception {
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        storage.start();
        ManagedCursor cursor = new MockManagedCursor("test_lazy_recover_cursor");
        AbstractPersistentDispatcherMultipleConsumers testDispatcher =
                mock(AbstractPersistentDispatcherMultipleConsumers.class);
        Clock testClock = mock(Clock.class);
        AtomicLong testClockTime = new AtomicLong();
        when(testClock.millis()).then(x -> testClockTime.get());
        doReturn(cursor).when(testDispatcher).getCursor();
        doReturn("persistent://public/default/testLazyRecover / " + cursor.getName())
                .when(testDispatcher).getName();
        try {
            BucketDelayedDeliveryTracker producer = new BucketDelayedDeliveryTracker(
                    testDispatcher, mock(Timer.class), 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            for (int i = 1; i <= 6; i++) {
                producer.addMessage(i, i, 100L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(producer.getImmutableBuckets().asMapOfRanges().size(), 1));
            producer.close();

            // Reopen while nothing is due: recovery restores bitmaps and per-segment timestamps
            // but must not load any segment into the shared queue.
            BucketDelayedDeliveryTracker tracker = new BucketDelayedDeliveryTracker(
                    testDispatcher, mock(Timer.class), 100000, testClock, true, storage,
                    5, TimeUnit.MILLISECONDS.toMillis(10), -1, 50);
            try {
                assertEquals(tracker.getSharedBucketPriorityQueue().size(), 0,
                        "Recovery must not load any segment eagerly");
                assertEquals(tracker.getNumberOfDelayedMessages(), 5,
                        "Only the sealed bucket's messages are recovered (the mutable one is not persisted)");

                testClockTime.set(1000);
                NavigableSet<Position> delivered = new TreeSet<>();
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    delivered.addAll(tracker.getScheduledMessages(10));
                    assertEquals(delivered.size(), 5);
                });
                for (int i = 1; i <= 5; i++) {
                    assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
                }
                Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                    tracker.getScheduledMessages(10);
                    assertEquals(tracker.getImmutableBuckets().asMapOfRanges().size(), 0,
                            "The drained bucket should be deleted");
                });
            } finally {
                tracker.close();
            }
        } finally {
            storage.clean();
        }
    }

    @Test
    public void testDrainedBucketDeletedWhileAnotherBucketHasFutureSegments() throws Exception {
        // Bucket A [1..1] (5 messages, 5 segments, all due at cutoff 550) must be deleted once
        // drained, even though buckets B [2..2] and C [3..3] still hold unloaded segments whose
        // earliest timestamp lies in the future. The loadDueSegments fast path skips the
        // per-bucket scan when the global minimum unloaded timestamp is in the future, which also
        // starves the drained-bucket cleanup.
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50);
        try {
            // Bucket A: ledger 1, 5 messages in 5 segments (100..500).
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(1, i, 100L * i);
            }
            ts.tracker.addMessage(2, 1, 600L); // seals A [1..1]
            // Bucket B: ledger 2, 5 messages in 5 segments (600..1000).
            for (int i = 2; i <= 5; i++) {
                ts.tracker.addMessage(2, i, 500L + 100L * i);
            }
            ts.tracker.addMessage(3, 1, 1100L); // seals B [2..2]
            // Bucket C: ledger 3, 5 messages in 5 segments (1100..1500).
            for (int i = 2; i <= 5; i++) {
                ts.tracker.addMessage(3, i, 1000L + 100L * i);
            }
            ts.tracker.addMessage(4, 1, 1600L); // seals C [3..3]

            Awaitility.await().untilAsserted(() ->
                    assertEquals(3, ts.tracker.getImmutableBuckets().asMapOfRanges().size()));
            Awaitility.await().untilAsserted(() ->
                    ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                            .allMatch(bucket -> bucket.getSnapshotCreateFuture().orElseThrow().isDone()));

            // Deliver everything of A; B and C stay in the future.
            ts.clockTime.set(550);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 5);
            });
            for (int i = 1; i <= 5; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(1, i));
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 11,
                    "A delivered; B (5) + C (5) + mutable (4,1) still tracked");

            // A is fully loaded and drained: further dispatch rounds must delete its snapshot even
            // while the earliest unloaded segment of B/C is still in the future.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                ts.tracker.getScheduledMessages(10);
                assertEquals(2, ts.tracker.getImmutableBuckets().asMapOfRanges().size(),
                        "Drained bucket A should be deleted");
            });
        } finally {
            ts.close();
        }
    }

    @Test
    public void testSegmentLoadFailureIsRetriedAndDeliveryResumes() throws Exception {
        // One segment read fails; the next dispatch round loads the same segment again, and once
        // the read succeeds every message is delivered.
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage();
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            // The sealed bucket's next segment read fails once; without the retry by a later
            // dispatch round its five messages would never be delivered.
            storage.injectGetSegmentException(new RuntimeException("segment read failure"));
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testPermanentlyFailedSegmentHoldsBackOnlyLaterTimestamps() throws Exception {
        // A segment whose read keeps failing is retried by every later dispatch round, and holds
        // back positions at or after its earliest timestamp — its own messages and the later
        // resident one — while earlier resident timestamps keep being delivered.
        AtomicInteger segmentReadCalls = new AtomicInteger();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                     long firstSegmentEntryId,
                                                                                     long lastSegmentEntryId) {
                segmentReadCalls.incrementAndGet();
                return CompletableFuture.failedFuture(new RuntimeException("segment read failure"));
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(i, i, 50L);
            }
            ts.tracker.addMessage(6, 6, 40L);
            ts.tracker.addMessage(6, 7, 60L);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                // The failing segment keeps being retried ...
                assertThat(segmentReadCalls.get())
                        .as("the failed segment is retried by later rounds").isGreaterThanOrEqualTo(3);
            });
            // ... but delivers only the resident position before its earliest timestamp.
            assertEquals(delivered, new TreeSet<>(Set.of(PositionFactory.create(6, 6))));
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 6,
                    "the failing segment's messages and the later resident one stay tracked");
        } finally {
            ts.close();
        }
    }

    @Test
    public void testDrainedBucketIsDeletedInTheRoundThatDeliversTheLastPosition() throws Exception {
        // The round that pops a bucket's last position is the only one that can detect the
        // drained bucket: the timer stops once nothing is due. The delete must start from that
        // round, without a later getScheduledMessages call to drive it.
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            // No further getScheduledMessages call: the last delivery round must have started
            // the drained-bucket delete itself.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testAllDueResidentSegmentsAreServedInOneRound() throws Exception {
        // While the snapshot create is in flight, a deliverAt that spans several resident
        // segments must have all of them served in the same round: serving one per round would
        // deliver nothing (the barrier holds the equal timestamps back) and start no load, and no
        // later round would be triggered.
        CompletableFuture<Void> gateCreate = new CompletableFuture<>();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                                List<SnapshotSegment> bucketSnapshotSegments,
                                                                String bucketKey, String topicName,
                                                                String cursorName) {
                return gateCreate.thenCompose(__ -> super.createBucketSnapshot(snapshotMetadata,
                        bucketSnapshotSegments, bucketKey, topicName, cursorName));
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, 3);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(i, i, 100L);
            }
            ts.tracker.addMessage(6, 6, 200L);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            // One round serves both resident segments of deliverAt 100 and delivers everything.
            NavigableSet<Position> delivered = ts.tracker.getScheduledMessages(10);
            assertEquals(delivered.size(), 6);
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);

            gateCreate.complete(null);
            // The delivery round already started the drained delete; it waits for the create,
            // then deletes the snapshot and the bucket.
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0));
        } finally {
            ts.close();
        }
    }

    @Test
    public void testFailedCreateRequeueSkipsAlreadyServedSegments() throws Exception {
        // When the create fails after resident segments were served and delivered, the
        // downgrade must re-queue only the segments that were not served: re-queueing the
        // delivered ones would leave duplicates in the shared queue that no later round removes
        // once the index is empty.
        CompletableFuture<Void> failCreate = new CompletableFuture<>();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<Long> createBucketSnapshot(SnapshotMetadata snapshotMetadata,
                                                                List<SnapshotSegment> bucketSnapshotSegments,
                                                                String bucketKey, String topicName,
                                                                String cursorName) {
                return failCreate.thenCompose(
                        __ -> CompletableFuture.<Long>failedFuture(new RuntimeException("create failure")));
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage, 3);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(i, i, 100L);
            }
            ts.tracker.addMessage(6, 6, 200L);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            // One round serves and delivers every due resident segment of the sealed bucket.
            assertEquals(ts.tracker.getScheduledMessages(10).size(), 6);

            failCreate.complete(null);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 0));
            assertEquals(ts.tracker.getSharedBucketPriorityQueue().size(), 0,
                    "the downgrade must not re-queue already served segments");
            assertEquals(ts.tracker.getNumberOfDelayedMessages(), 0);
        } finally {
            ts.close();
        }
    }

    @Test
    public void testClearWaitsForAnInFlightDrainedBucketDelete() throws Exception {
        // A drained bucket's delete runs through trackDelete, so a concurrent clear() waits for
        // it instead of issuing a second delete for the same bucket.
        CompletableFuture<Void> firstDeleteGate = new CompletableFuture<>();
        AtomicInteger deleteCalls = new AtomicInteger();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<Void> deleteBucketSnapshot(long bucketId) {
                if (deleteCalls.incrementAndGet() == 1) {
                    return firstDeleteGate;
                }
                return super.deleteBucketSnapshot(bucketId);
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 6; i++) {
                ts.tracker.addMessage(i, i, 10L * i);
            }
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            // The delivery round started the drained delete; it is gated.
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(deleteCalls.get()).isGreaterThanOrEqualTo(1));

            CompletableFuture<Void> clearFuture = ts.tracker.clear();
            assertThat(clearFuture.isDone()).as("clear waits for the in-flight drained delete").isFalse();

            firstDeleteGate.complete(null);
            assertThat(clearFuture).succeedsWithin(Duration.ofSeconds(5));
            assertEquals(deleteCalls.get(), 1, "clear must not delete the same bucket again");
        } finally {
            ts.close();
        }
    }

    @Test
    public void testPendingSegmentLoadOnlyBlocksLaterTimestamps() throws Exception {
        // An in-flight segment load holds back positions at or after its earliest timestamp,
        // while earlier timestamps that are already resident keep being delivered.
        CompletableFuture<Void> gateFirstRead = new CompletableFuture<>();
        AtomicInteger reads = new AtomicInteger();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                     long firstSegmentEntryId,
                                                                                     long lastSegmentEntryId) {
                if (reads.getAndIncrement() == 0) {
                    return gateFirstRead.thenCompose(__ ->
                            super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId));
                }
                return super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(i, i, 50L);
            }
            ts.tracker.addMessage(6, 6, 40L);
            ts.tracker.addMessage(6, 7, 60L);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            // The sealed bucket's only segment (earliest timestamp 50) is gated: the resident
            // (6,6) at 40 is delivered, the resident (6,7) at 60 waits for the segment.
            NavigableSet<Position> firstRound = ts.tracker.getScheduledMessages(10);
            assertEquals(firstRound, new TreeSet<>(Set.of(PositionFactory.create(6, 6))));

            gateFirstRead.complete(null);
            NavigableSet<Position> delivered = new TreeSet<>(firstRound);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 7);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }
        } finally {
            ts.close();
        }
    }

    @Test
    public void testLoadingFollowsPositionBoundary() throws Exception {
        // Only the bucket that owns the earliest undelivered position starts a storage read. With
        // three two-segment buckets, the first three started reads walk the three buckets in
        // ledger order as the boundary advances, rather than draining one bucket's segment chain.
        CompletableFuture<Void> gateReads = new CompletableFuture<>();
        List<Long> readBuckets = Collections.synchronizedList(new ArrayList<>());
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                     long firstSegmentEntryId,
                                                                                     long lastSegmentEntryId) {
                readBuckets.add(bucketId);
                return gateReads.thenCompose(__ ->
                        super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId));
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            // Three sealed buckets of two segments each (timestamps 10 and 20 per bucket).
            int ledger = 1;
            for (int bucket = 0; bucket < 3; bucket++) {
                for (int i = 0; i < 5; i++, ledger++) {
                    ts.tracker.addMessage(ledger, ledger, i < 3 ? 10L : 20L);
                }
            }
            ts.tracker.addMessage(ledger, ledger, 30L);
            Awaitility.await().untilAsserted(() -> {
                assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 3);
                assertTrue(ts.tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                        .allMatch(b -> b.getSnapshotCreateFuture().orElseThrow().isDone()));
            });

            ts.clockTime.set(1000);
            // Progressive loading delivers while later reads are still gated: keep every returned
            // position from the first round, not only the ones from the final drain.
            NavigableSet<Position> delivered = new TreeSet<>();
            delivered.addAll(ts.tracker.getScheduledMessages(10));
            assertEquals(readBuckets.size(), 1, "only the boundary owner starts a read");

            gateReads.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertThat(readBuckets.size()).isGreaterThanOrEqualTo(3);
            });
            assertThat(new HashSet<>(readBuckets.subList(0, 3)).size())
                    .as("the first three started reads span the three buckets").isEqualTo(3);

            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 16);
            });
        } finally {
            ts.close();
        }
    }

    @Test
    public void testEqualDeliverAtWaitsForTheSegmentBarrier() throws Exception {
        // A position whose deliverAt equals the earliest timestamp of an unloaded segment waits
        // for that segment's load, so equal timestamps keep their position order instead of the
        // resident position overtaking the segment.
        CompletableFuture<Void> gateFirstRead = new CompletableFuture<>();
        AtomicInteger reads = new AtomicInteger();
        MockBucketSnapshotStorage storage = new MockBucketSnapshotStorage() {
            @Override
            public CompletableFuture<List<SnapshotSegment>> getBucketSnapshotSegment(long bucketId,
                                                                                     long firstSegmentEntryId,
                                                                                     long lastSegmentEntryId) {
                if (reads.getAndIncrement() == 0) {
                    return gateFirstRead.thenCompose(__ ->
                            super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId));
                }
                return super.getBucketSnapshotSegment(bucketId, firstSegmentEntryId, lastSegmentEntryId);
            }
        };
        TrackerWithStorage ts = createTrackerWithMockLedger(0L, 50, storage);
        try {
            for (int i = 1; i <= 5; i++) {
                ts.tracker.addMessage(i, i, 100L);
            }
            ts.tracker.addMessage(6, 6, 100L);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ts.tracker.getImmutableBuckets().asMapOfRanges().size(), 1));

            ts.clockTime.set(1000);
            assertEquals(ts.tracker.getScheduledMessages(10).size(), 0,
                    "the equal deliverAt waits for the gated segment");

            gateFirstRead.complete(null);
            NavigableSet<Position> delivered = new TreeSet<>();
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                delivered.addAll(ts.tracker.getScheduledMessages(10));
                assertEquals(delivered.size(), 6);
            });
            for (int i = 1; i <= 6; i++) {
                assertEquals(delivered.pollFirst(), PositionFactory.create(i, i));
            }
        } finally {
            ts.close();
        }
    }

    private static void assertCountersConsistent(BucketDelayedDeliveryTracker tracker) {
        int liveBucketCount = tracker.getImmutableBuckets().asMapOfRanges().size();
        long liveSnapshotLength = tracker.getImmutableBuckets().asMapOfRanges().values().stream()
                .mapToLong(ImmutableBucket::getSnapshotLength)
                .sum();

        assertEquals(tracker.getBucketsCount().get(), liveBucketCount,
                String.format("bucketsCount drift: cached=%d live=%d",
                        tracker.getBucketsCount().get(), liveBucketCount));
        assertEquals(tracker.getTotalSnapshotLengthBytes().get(), liveSnapshotLength,
                String.format("totalSnapshotLengthBytes drift: cached=%d live=%d",
                        tracker.getTotalSnapshotLengthBytes().get(), liveSnapshotLength));
    }
}
