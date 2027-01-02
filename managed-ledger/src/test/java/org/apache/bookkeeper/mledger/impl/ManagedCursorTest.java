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
package org.apache.bookkeeper.mledger.impl;

import static org.apache.bookkeeper.mledger.impl.EntryCountEstimator.estimateEntryCountByBytesSize;
import static org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheImpl.BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.AssertionsForInterfaceTypes.assertThat;
import static org.assertj.core.groups.Tuple.tuple;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import com.google.common.collect.Lists;
import com.google.common.collect.Range;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.reflect.Field;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.LedgerEntry;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.PulsarMockReadHandleInterceptor;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.OpenBuilder;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.impl.OpenBuilderBase;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.common.util.ThreadBoundExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl.VoidCallback;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.LongListMap;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.PositionInfo;
import org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.commons.collections4.iterators.EmptyIterator;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.IntRange;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.common.util.collections.LongPairRangeSet;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class ManagedCursorTest extends MockedBookKeeperTestCase {

    private static final Charset Encoding = StandardCharsets.UTF_8;

    @DataProvider(name = "useOpenRangeSet")
    public static Object[][] useOpenRangeSet() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    @AfterMethod(alwaysRun = true)
    public void afterMethod() {
        if (bkc != null) {
            bkc.setReadHandleInterceptor(null);
        }
    }

    @Test
    public void testCloseCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxUnackedRangesToPersistInMetadataStore(0);
        config.setThrottleMarkDelete(0);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        // Write some data.
        ledger.addEntry(new byte[]{1});
        ledger.addEntry(new byte[]{2});
        ledger.addEntry(new byte[]{3});
        ledger.addEntry(new byte[]{4});
        ledger.addEntry(new byte[]{5});
        // Persistent cursor info to ledger.
        c1.delete(PositionFactory.create(c1.getReadPosition().getLedgerId(), c1.getReadPosition().getEntryId()));
        Awaitility.await().until(() ->c1.getStats().getPersistLedgerSucceed() > 0);
        // Make cursor ledger can not work.
        closeCursorLedger(c1);
        c1.delete(PositionFactory.create(c1.getReadPosition().getLedgerId(), c1.getReadPosition().getEntryId() + 2));
        ledger.close();
    }

    @Test
    public void testRepeatCloseCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxUnackedRangesToPersistInMetadataStore(0);
        config.setThrottleMarkDelete(0);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        final ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        cursor.close();
        cursor.close();
        assertEquals(cursor.getState(), ManagedCursorImpl.State.Closed.toString());
        // cleanup, "ledger.close" will trigger another "cursor.close"
        ledger.close();
        assertEquals(cursor.getState(), ManagedCursorImpl.State.Closed.toString());
    }

    @Test
    public void testOpenCursorWithNullInitialPosition() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        ManagedLedger ledger = factory.open("testOpenCursorWithNullInitialPosition", config);
        // Write some data.
        ledger.addEntry(new byte[]{1});
        ledger.addEntry(new byte[]{2});
        ledger.addEntry(new byte[]{3});
        ledger.addEntry(new byte[]{4});
        ledger.addEntry(new byte[]{5});

        ManagedCursorImpl cursor =
                (ManagedCursorImpl) ledger.openCursor("c_testOpenCursorWithNullInitialPosition", null);
        assertEquals(cursor.getMarkDeletedPosition(), ledger.getLastConfirmedEntry());
    }

    @Test
    public void testConcurrentPropertyOperationsThreadSafety() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        ManagedLedger ledger = factory.open("testConcurrentPropertyOperationsThreadSafety", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c_concurrent", null);

        int threadCount = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        // Collect all Future objects to ensure all tasks complete before verification
        List<Future<?>> allFutures = new ArrayList<>();

        // Use fixed number of operations
        int totalOperations = 10000;
        AtomicLong completedOperations = new AtomicLong(0);
        AtomicLong exceptionCount = new AtomicLong(0);
        AtomicBoolean inconsistencyDetected = new AtomicBoolean(false);

        // Submit fixed number of concurrent tasks
        for (int i = 0; i < totalOperations; i++) {
            Future<?> future = executor.submit(() -> {
                try {
                    Random random = new Random();
                    int operationType = random.nextInt(3);
                    String randomKey = "key" + random.nextInt(20);

                    switch (operationType) {
                        case 0: // Put operation
                            Long randomValue = random.nextLong();
                            cursor.putProperty(randomKey, randomValue);
                            break;

                        case 1: // Remove operation
                            cursor.removeProperty(randomKey);
                            break;

                        case 2: // Read and verify operation
                            Map<String, Long> properties = cursor.getProperties();
                            // Verify no inconsistent state (key exists but value is null)
                            if (properties.containsKey(randomKey) && properties.get(randomKey) == null) {
                                inconsistencyDetected.set(true);
                                fail("INCONSISTENT STATE DETECTED: Key '" + randomKey + "' exists but has null value");
                            }
                            break;
                    }
                    completedOperations.incrementAndGet();

                } catch (ConcurrentModificationException cme) {
                    // Record ConcurrentModificationException but don't fail immediately
                    // We'll assert at the end that no exceptions occurred
                    exceptionCount.incrementAndGet();
                } catch (Exception e) {
                    exceptionCount.incrementAndGet();
                    fail("Unexpected exception: " + e.getMessage());
                }
            });

            allFutures.add(future);
        }
        executor.shutdown();

        // Wait for each task to complete with timeou
        for (Future<?> future : allFutures) {
            try {
                future.get(30, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                fail("Task timed out after 30 seconds - possible deadlock or infinite loop");
            } catch (ExecutionException e) {
                fail("unexpected exception: " + e.getCause());
            }
        }

        // Ensure executor is fully terminated
        boolean terminated = executor.awaitTermination(10, TimeUnit.SECONDS);
        assertTrue(terminated, "Executor should be fully terminated");

        // Then: Verify test results
        // 1. No ConcurrentModificationException should occur with fixed code
        assertEquals(exceptionCount.get(), 0, "No exceptions should occur with thread-safe implementation");

        // 2. No inconsistent states detected
        assertFalse(inconsistencyDetected.get(), "No inconsistent states (key with null value) should be detected");

        // 3: Final cursor state should be internally consisten
        Map<String, Long> finalProperties = cursor.getProperties();
        try {
            for (Map.Entry<String, Long> entry : finalProperties.entrySet()) {
                String key = entry.getKey();
                Long value = entry.getValue();
                // Verify key is not null
                assertNotNull(key, "Final key should not be null");
                // Verify value is not null
                assertNotNull(value, "Final value should not be null for key: " + key);
                // Verify key follows expected pattern
                assertTrue(key.startsWith("key"),
                        "Final key should start with 'key', got: " + key);

                // Verify key format is valid (key followed by a number 0-19)
                try {
                    String numberPart = key.substring(3); // Remove "key" prefix
                    int keyNumber = Integer.parseInt(numberPart);
                    assertTrue(keyNumber >= 0 && keyNumber < 20,
                            "Key number should be between 0 and 19, got: " + keyNumber);
                } catch (NumberFormatException e) {
                    fail("Invalid key format: " + key + ". Should be 'keyX' where X is a number");
                }
            }
        } catch (Exception e) {
            fail("HashMap corruption detected in final state: " + e.getMessage());
        }
    }
    private static void closeCursorLedger(ManagedCursorImpl managedCursor) {
        Awaitility.await().until(managedCursor::closeCursorLedger);
    }

    @Test(timeOut = 20000)
    void readFromEmptyLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursor c1 = ledger.openCursor("c1");
        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);

        ledger.addEntry("test".getBytes(Encoding));
        entries = c1.readEntries(10);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        entries = c1.readEntries(10);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);

        // Test string representation
        assertEquals(c1.toString(), "ManagedCursorImpl{ledger=my_test_ledger, name=c1, ackPos=3:-1, readPos=3:1}");
    }

    @Test(timeOut = 20000)
    void readTwice() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        entries = c1.readEntries(2);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);

        entries = c2.readEntries(2);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        entries = c2.readEntries(2);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);
    }

    @Test
    void testPersistentMarkDeleteIfCreateCursorLedgerFailed() throws Exception {
        final int entryCount = 9;
        final String cursorName = "c1";
        final String mlName = "ml_test";
        // Avoid creating new empty ledger after the last ledger is full and remove fail future.
        final ManagedLedgerConfig mlConfig = defaultConfig().setMaxEntriesPerLedger(2);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, mlConfig);

        ManagedCursor cursor = ml.openCursor("c1");
        Position lastEntry = null;
        for (int i = 0; i < entryCount; i++) {
            lastEntry = ml.addEntry(("entry-" + i).getBytes(Encoding));
        }

        // Mock cursor ledger create failed.
        bkc.failNow(BKException.Code.NoBookieAvailableException);

        cursor.markDelete(lastEntry);

        // Assert persist mark deleted position to ZK was successful.
        Position slowestReadPosition = ml.getCursors().getSlowestCursorPosition();
        assertTrue(slowestReadPosition.getLedgerId() >= lastEntry.getLedgerId());
        assertTrue(slowestReadPosition.getEntryId() >= lastEntry.getEntryId());
        assertEquals(cursor.getStats().getPersistLedgerSucceed(), 0);
        assertTrue(cursor.getStats().getPersistZookeeperSucceed() > 0);
        assertEquals(cursor.getPersistentMarkDeletedPosition(), lastEntry);

        // Verify the mark delete position can be recovered properly.
        ml.close();
        ml = (ManagedLedgerImpl) factory.open(mlName, mlConfig);
        ManagedCursorImpl cursorRecovered = (ManagedCursorImpl) ml.openCursor(cursorName);
        assertThat(cursorRecovered.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(lastEntry);
        assertThat(cursorRecovered.getMarkDeletedPosition()).isGreaterThan(lastEntry);

        // cleanup.
        ml.delete();
    }

    @Test
    void testSwitchLedgerFailed() throws Exception {
        final String cursorName = "c1";
        final String mlName = UUID.randomUUID().toString().replaceAll("-", "");
        final ManagedLedgerConfig mlConfig = defaultConfig();
        mlConfig.setMaxEntriesPerLedger(1);
        mlConfig.setMetadataMaxEntriesPerLedger(1);
        mlConfig.setThrottleMarkDelete(Double.MAX_VALUE);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, mlConfig);
        ManagedCursor cursor = ml.openCursor(cursorName);

        List<Position> positionList = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positionList.add(ml.addEntry(("entry-" + i).getBytes(Encoding)));
        }

        // Inject an error when persistent at the third time.
        AtomicInteger persistentCounter = new AtomicInteger();
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("mock error"), (op, path) -> {
            if (path.equals(String.format("/managed-ledgers/%s/%s", mlName, cursorName))
                    && persistentCounter.incrementAndGet() == 3) {
                log.info("Trigger an error");
                return true;
            }
            return false;
        });

        // Verify: the cursor can be recovered after it fails once.
        int failedCount = 0;
        for (Position position : positionList) {
            try {
                cursor.markDelete(position);
            } catch (Exception ex) {
                failedCount++;
            }
        }
        assertEquals(failedCount, 1);

        // cleanup.
        ml.delete();
    }

    @Test(timeOut = 20000)
    void testPersistentMarkDeleteIfSwitchCursorLedgerFailed() throws Exception {
        final int entryCount = 10;
        final String cursorName = "c1";
        final String mlName = "ml_test";
        final ManagedLedgerConfig mlConfig = defaultConfig().setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, mlConfig);

        final ManagedCursorImpl cursor = (ManagedCursorImpl) ml.openCursor(cursorName);
        ArrayList<Position> positions = new ArrayList<>();
        for (int i = 0; i < entryCount; i++) {
            positions.add(ml.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        // Trigger the cursor ledger creating.
        cursor.markDelete(positions.get(0));
        assertTrue(cursor.getStats().getPersistLedgerSucceed() > 0);

        // Mock cursor ledger write failed.
        bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
        // Trigger a failed writing of the cursor ledger, then wait the stat of cursor to be "NoLedger".
        // This time ZK will be written due to a failure to write BK.
        cursor.markDelete(positions.get(1));
        Awaitility.await().untilAsserted(() -> {
            assertEquals(cursor.getState(), "NoLedger");
        });
        assertTrue(cursor.getStats().getPersistLedgerErrors() > 0);
        long persistZookeeperSucceed1 = cursor.getStats().getPersistZookeeperSucceed();
        assertTrue(persistZookeeperSucceed1 > 0);

        // Mock cursor ledger create failed.
        bkc.failNow(BKException.Code.NoBookieAvailableException);
        // Verify the cursor status will be persistent to ZK even if the cursor ledger creation always fails.
        // This time ZK will be written due to catch up.
        Position lastEntry = positions.get(entryCount - 1);
        cursor.markDelete(lastEntry);
        long persistZookeeperSucceed2 = cursor.getStats().getPersistZookeeperSucceed();
        assertTrue(persistZookeeperSucceed2 > persistZookeeperSucceed1);

        // Assert persist mark deleted position to ZK was successful.
        Position slowestReadPosition = ml.getCursors().getSlowestCursorPosition();
        assertThat(slowestReadPosition).isGreaterThanOrEqualTo(lastEntry);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(lastEntry);
        assertThat(cursor.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastEntry);

        // Verify the mark delete position can be recovered properly.
        ml.close();
        ml = (ManagedLedgerImpl) factory.open(mlName, mlConfig);
        ManagedCursorImpl cursorRecovered = (ManagedCursorImpl) ml.openCursor(cursorName);
        assertThat(cursorRecovered.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(lastEntry);
        // If previous ledger is trimmed, Cursor: ManagedCursorImpl{ledger=ml_test, name=c1, ackPos=12:0, readPos=15:0}
        // does not exist in the managed-ledger. Recovered cursor's position will not be moved forward.
        // TODO should be handled in ledger trim process.
        assertThat(cursorRecovered.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastEntry);

        // cleanup.
        ml.delete();
    }

    @Test(timeOut = 20000)
    void readWithCacheDisabled() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(0);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedger ledger = factory2.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 2);
        assertEquals(new String(entries.get(0).getData(), Encoding), "entry-1");
        assertEquals(new String(entries.get(1).getData(), Encoding), "entry-2");
        entries.forEach(Entry::release);

        entries = c1.readEntries(2);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);

        entries = c2.readEntries(2);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        entries = c2.readEntries(2);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void getEntryDataTwice() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry-1".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 1);

        Entry entry = entries.get(0);
        assertEquals(entry.getLength(), "entry-1".length());
        byte[] data1 = entry.getData();
        byte[] data2 = entry.getData();
        assertEquals(data1, data2);
        entry.release();
    }

    @Test(timeOut = 20000)
    void readFromClosedLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.close();

        try {
            c1.readEntries(2);
            fail("ledger is closed, should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test(timeOut = 20000)
    void testNumberOfEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));

        ManagedCursor c0 = ledger.openCursor("c0");
        assertEquals(c0.getNumberOfEntries(), 0);
        assertFalse(c0.hasMoreEntries());

        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ManagedCursor c3 = ledger.openCursor("c3");
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ManagedCursor c4 = ledger.openCursor("c4");
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ManagedCursor c5 = ledger.openCursor("c5");

        assertEquals(c1.getNumberOfEntries(), 4);
        assertTrue(c1.hasMoreEntries());

        assertEquals(c2.getNumberOfEntries(), 3);
        assertTrue(c2.hasMoreEntries());

        assertEquals(c3.getNumberOfEntries(), 2);
        assertTrue(c3.hasMoreEntries());

        assertEquals(c4.getNumberOfEntries(), 1);
        assertTrue(c4.hasMoreEntries());

        assertEquals(c5.getNumberOfEntries(), 0);
        assertFalse(c5.hasMoreEntries());

        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 2);
        c1.markDelete(entries.get(1).getPosition());
        assertEquals(c1.getNumberOfEntries(), 2);
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void testNumberOfEntriesInBacklog() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));

        ManagedCursor c1 = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ManagedCursor c3 = ledger.openCursor("c3");
        Position p3 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ManagedCursor c4 = ledger.openCursor("c4");
        Position p4 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ManagedCursor c5 = ledger.openCursor("c5");

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 4);
        assertEquals(c2.getNumberOfEntriesInBacklog(false), 3);
        assertEquals(c3.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c4.getNumberOfEntriesInBacklog(false), 1);
        assertEquals(c5.getNumberOfEntriesInBacklog(false), 0);

        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        assertEquals(c1.getNumberOfEntries(), 2);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 4);

        c1.markDelete(p1);
        assertEquals(c1.getNumberOfEntries(), 2);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);

        c1.delete(p3);

        assertEquals(c1.getNumberOfEntries(), 1);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);

        c1.markDelete(p4);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
    }

    @Test(timeOut = 20000)
    void testNumberOfEntriesInBacklogWithFallback() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));

        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ManagedCursor c3 = ledger.openCursor("c3");
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ManagedCursor c4 = ledger.openCursor("c4");
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ManagedCursor c5 = ledger.openCursor("c5");

        Field field = ManagedCursorImpl.class.getDeclaredField("messagesConsumedCounter");
        field.setAccessible(true);
        long counter = ((ManagedLedgerImpl) ledger).getEntriesAddedCounter() + 1;
        field.setLong(c1, counter);
        field.setLong(c2, counter);
        field.setLong(c3, counter);
        field.setLong(c4, counter);
        field.setLong(c5, counter);

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 4);
        assertEquals(c2.getNumberOfEntriesInBacklog(false), 3);
        assertEquals(c3.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c4.getNumberOfEntriesInBacklog(false), 1);
        assertEquals(c5.getNumberOfEntriesInBacklog(false), 0);
    }

    @Test(timeOut = 20000)
    void testNumberOfEntriesWithReopen() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ManagedCursor c3 = ledger.openCursor("c3");

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Add retry logic here to prove open operation will finally success despite race condition.
        ledger = ManagedLedgerTestUtil.retry(
                () -> factory2.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1)));


        c1 = ledger.openCursor("c1");
        c2 = ledger.openCursor("c2");
        c3 = ledger.openCursor("c3");

        assertEquals(c1.getNumberOfEntries(), 2);
        assertTrue(c1.hasMoreEntries());

        assertEquals(c2.getNumberOfEntries(), 1);
        assertTrue(c2.hasMoreEntries());

        assertEquals(c3.getNumberOfEntries(), 0);
        assertFalse(c3.hasMoreEntries());
    }

    @Test(timeOut = 20000)
    void asyncReadWithoutErrors() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        final CountDownLatch counter = new CountDownLatch(1);

        cursor.asyncReadEntries(100, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                assertNull(ctx);
                assertEquals(entries.size(), 1);
                entries.forEach(Entry::release);
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }

        }, null, PositionFactory.LATEST);

        counter.await();
    }

    @Test(timeOut = 20000)
    void asyncReadWithErrors() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        final CountDownLatch counter = new CountDownLatch(1);

        stopBookKeeper();

        cursor.asyncReadEntries(100, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                entries.forEach(Entry::release);
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail("async-call should not have failed");
            }

        }, null, PositionFactory.LATEST);

        counter.await();

        cursor.rewind();

        // Clear the cache to force reading from BK
        ledger.entryCache.clear();

        final CountDownLatch counter2 = new CountDownLatch(1);

        cursor.asyncReadEntries(100, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("async-call should have failed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                counter2.countDown();
            }

        }, null, PositionFactory.LATEST);

        counter2.await();
    }

    @Test(timeOut = 20000, expectedExceptions = IllegalArgumentException.class)
    void asyncReadWithInvalidParameter() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        final CountDownLatch counter = new CountDownLatch(1);

        stopBookKeeper();

        cursor.asyncReadEntries(0, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("async-call should have failed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }

        }, null, PositionFactory.LATEST);

        counter.await();
    }

    @Test(timeOut = 20000)
    void testAsyncReadWithMaxSizeByte() throws Exception {
        ManagedLedger ledger = factory.open("testAsyncReadWithMaxSizeByte", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        for (int i = 0; i < 100; i++) {
            ledger.addEntry(new byte[1024]);
        }

        // Since https://github.com/apache/pulsar/pull/23931 improved the performance of delivery, the consumer
        // will get more messages than before(it only receives 1 messages at the first delivery),
        int avg = (int) (BOOKKEEPER_READ_OVERHEAD_PER_ENTRY + 1024);
        readAndCheck(cursor, 10, 3 * avg, 3);
        // We should only return 3 entries, based on the max size
        readAndCheck(cursor, 20, 3 * avg, 3);
        // If maxSize is < avg, we should get 1 entry
        readAndCheck(cursor, 10, 500, 1);
    }

    private void readAndCheck(ManagedCursor cursor, int numEntriesToRead,
                              long maxSizeBytes, int expectedNumRead) throws InterruptedException {
        CountDownLatch counter = new CountDownLatch(1);
        cursor.asyncReadEntries(numEntriesToRead, maxSizeBytes, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                Assert.assertEquals(entries.size(), expectedNumRead);
                entries.forEach(Entry::release);
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }
        }, null, null);
        counter.await();
    }

    @Test(timeOut = 20000)
    void markDeleteWithErrors() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        List<Entry> entries = cursor.readEntries(100);
        assertEquals(entries.size(), 1);
        cursor.markDelete(entries.get(0).getPosition());
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        entries = cursor.readEntries(100);
        stopBookKeeper();

        // Mark-delete should succeed if BK is down
        cursor.markDelete(entries.get(0).getPosition());

        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void markDeleteWithZKErrors() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        List<Entry> entries = cursor.readEntries(100);

        assertEquals(entries.size(), 1);

        stopBookKeeper();
        metadataStore.setAlwaysFail(new MetadataStoreException("error"));

        try {
            cursor.markDelete(entries.get(0).getPosition());
            fail("Should have failed");
        } catch (Exception e) {
            // Expected
        }

        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void markDeleteAcrossLedgers() throws Exception {
        ManagedLedger ml1 = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor mc1 = ml1.openCursor("c1");

        // open ledger id 3 for ml1
        // markDeletePosition for mc1 is 3:-1
        // readPosition is 3:0

        ml1.close();
        mc1.close();

        // force removal of this ledger from the cache
        factory.close(ml1);

        ManagedLedger ml2 = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor mc2 = ml2.openCursor("c1");

        // open ledger id 5 for ml2
        // this entry is written at 5:0
        Position pos = ml2.addEntry("dummy-entry-1".getBytes(Encoding));

        List<Entry> entries = mc2.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(new String(entries.get(0).getData(), Encoding), "dummy-entry-1");
        entries.forEach(Entry::release);

        mc2.delete(pos);

        // verify if the markDeletePosition moves from 3:-1 to 5:0
        assertEquals(mc2.getMarkDeletedPosition(), pos);
        assertEquals(mc2.getMarkDeletedPosition().getNext(), mc2.getReadPosition());
    }

    @Test(timeOut = 20000)
    void testResetCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_move_cursor_ledger",
                defaultConfig().setMaxEntriesPerLedger(10));
        ManagedCursor cursor = ledger.openCursor("trc1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        final AtomicBoolean moveStatus = new AtomicBoolean(false);
        Position resetPosition = PositionFactory.create(lastPosition.getLedgerId(), lastPosition.getEntryId() - 2);
        try {
            cursor.resetCursor(resetPosition);
            moveStatus.set(true);
        } catch (Exception e) {
            log.warn().exception(e.getCause()).log("error in reset cursor");
        }

        assertTrue(moveStatus.get());
        assertEquals(resetPosition, cursor.getReadPosition());
        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testResetCursor1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_move_cursor_ledger",
                defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("trc1");
        Position actualEarliest = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position lastInPrev = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        Position firstInNext = ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));
        ledger.addEntry("dummy-entry-7".getBytes(Encoding));
        ledger.addEntry("dummy-entry-8".getBytes(Encoding));
        ledger.addEntry("dummy-entry-9".getBytes(Encoding));
        Position last = ledger.addEntry("dummy-entry-10".getBytes(Encoding));

        final AtomicBoolean moveStatus = new AtomicBoolean(false);

        // reset to earlies
        Position earliest = PositionFactory.EARLIEST;
        try {
            cursor.resetCursor(earliest);
            moveStatus.set(true);
        } catch (Exception e) {
            log.warn().exception(e.getCause()).log("error in reset cursor");
        }
        assertTrue(moveStatus.get());
        Position earliestPos = PositionFactory.create(actualEarliest.getLedgerId(), -1);
        assertEquals(cursor.getReadPosition(), earliestPos);
        moveStatus.set(false);

        // reset to one after last entry in a ledger should point to the first entry in the next ledger
        Position resetPosition = PositionFactory.create(lastInPrev.getLedgerId(), lastInPrev.getEntryId() + 1);
        try {
            cursor.resetCursor(resetPosition);
            moveStatus.set(true);
        } catch (Exception e) {
            log.warn().exception(e.getCause()).log("error in reset cursor");
        }
        assertTrue(moveStatus.get());
        assertEquals(firstInNext, cursor.getReadPosition());
        moveStatus.set(false);

        // reset to a non exist larger ledger should point to the first non-exist entry in the next ledger
        Position latest = PositionFactory.create(last.getLedgerId() + 2, 0);
        try {
            cursor.resetCursor(latest);
            moveStatus.set(true);
        } catch (Exception e) {
            log.warn().exception(e.getCause()).log("error in reset cursor");
        }
        assertTrue(moveStatus.get());
        Position lastPos = PositionFactory.create(last.getLedgerId() + 1, 0);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(lastPos, cursor.getReadPosition());
        });
        moveStatus.set(false);

        // reset to latest should point to the first non-exist entry in the next ledger
        Position anotherLast = PositionFactory.LATEST;
        try {
            cursor.resetCursor(anotherLast);
            moveStatus.set(true);
        } catch (Exception e) {
            log.warn().exception(e.getCause()).log("error in reset cursor");
        }
        assertTrue(moveStatus.get());
        assertEquals(lastPos, cursor.getReadPosition());

        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testasyncResetCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_move_cursor_ledger",
                defaultConfig().setMaxEntriesPerLedger(10));
        ManagedCursor cursor = ledger.openCursor("tarc1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        final AtomicBoolean moveStatus = new AtomicBoolean(false);
        CountDownLatch countDownLatch = new CountDownLatch(1);
        Position resetPosition = PositionFactory.create(lastPosition.getLedgerId(), lastPosition.getEntryId() - 2);

        cursor.asyncResetCursor(resetPosition, false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                moveStatus.set(true);
                countDownLatch.countDown();
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                moveStatus.set(false);
                countDownLatch.countDown();
            }
        });
        countDownLatch.await();
        assertTrue(moveStatus.get());
        assertEquals(resetPosition, cursor.getReadPosition());
        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testConcurrentResetCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_concurrent_move_ledger",
                initManagedLedgerConfig(defaultConfig()));

        final int messages = 100;
        final int consumers = 5;

        List<Future<AtomicBoolean>> futures = new ArrayList<>();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        final CyclicBarrier barrier = new CyclicBarrier(consumers + 1);

        for (int i = 0; i < messages; i++) {
            ledger.addEntry("test".getBytes());
        }
        final Position lastPosition = ledger.addEntry("dummy-entry-4".getBytes(Encoding));

        for (int i = 0; i < consumers; i++) {
            final ManagedCursor cursor = ledger.openCursor("tcrc" + i);
            final int idx = i;

            futures.add(executor.submit(new Callable<AtomicBoolean>() {
                @Override
                public AtomicBoolean call() throws Exception {
                    barrier.await();

                    final AtomicBoolean moveStatus = new AtomicBoolean(false);
                    CountDownLatch countDownLatch = new CountDownLatch(1);
                    final Position resetPosition = PositionFactory.create(lastPosition.getLedgerId(),
                            lastPosition.getEntryId() - (5 * idx));

                    cursor.asyncResetCursor(resetPosition, false, new AsyncCallbacks.ResetCursorCallback() {
                        @Override
                        public void resetComplete(Object ctx) {
                            moveStatus.set(true);
                            Position pos = (Position) ctx;
                            log.info().attr("position", pos.toString()).attr("consumer", idx).log("move completed");
                            countDownLatch.countDown();
                        }

                        @Override
                        public void resetFailed(ManagedLedgerException exception, Object ctx) {
                            moveStatus.set(false);
                            Position pos = (Position) ctx;
                            log.warn().attr("position", pos.toString()).attr("consumer", idx).log("move failed");
                            countDownLatch.countDown();
                        }
                    });
                    countDownLatch.await();
                    assertEquals(resetPosition, cursor.getReadPosition());
                    cursor.close();

                    return moveStatus;
                }
            }));
        }

        barrier.await();

        for (Future<AtomicBoolean> f : futures) {
            assertTrue(f.get().get());
        }
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testLastActiveAfterResetCursor() throws Exception {
        ManagedLedger ledger = factory.open("test_cursor_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("tla");

        Position lastPosition = null;
        for (int i = 0; i < 3; i++) {
            lastPosition = ledger.addEntry("dummy-entry".getBytes(Encoding));
        }

        final AtomicBoolean moveStatus = new AtomicBoolean(false);
        CountDownLatch countDownLatch = new CountDownLatch(1);

        long lastActive = cursor.getLastActive();

        // ensure that the next last active time will be greater than the current one
        Thread.sleep(1L);

        cursor.asyncResetCursor(lastPosition, false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                moveStatus.set(true);
                countDownLatch.countDown();
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                moveStatus.set(false);
                countDownLatch.countDown();
            }
        });

        countDownLatch.await();
        assertTrue(moveStatus.get());

        assertNotNull(lastPosition);
        assertEquals(lastPosition, cursor.getReadPosition());

        assertNotEquals(lastActive, cursor.getLastActive());

        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    void seekPosition() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(10));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("dummy-entry-4".getBytes(Encoding));

        cursor.seek(PositionFactory.create(lastPosition.getLedgerId(), lastPosition.getEntryId() - 1));
    }

    @Test(timeOut = 20000)
    void seekPosition2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position seekPosition = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        cursor.seek(PositionFactory.create(seekPosition.getLedgerId(), seekPosition.getEntryId()));
    }

    @Test(timeOut = 20000)
    void seekPosition3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position seekPosition = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        Position entry5 = ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        Position entry6 = ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        cursor.seek(PositionFactory.create(seekPosition.getLedgerId(), seekPosition.getEntryId()));

        assertEquals(cursor.getReadPosition(), seekPosition);
        List<Entry> entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(new String(entries.get(0).getData(), Encoding), "dummy-entry-4");
        entries.forEach(Entry::release);

        cursor.seek(entry5.getNext());
        assertEquals(cursor.getReadPosition(), entry6);
        entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(new String(entries.get(0).getData(), Encoding), "dummy-entry-6");
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void seekPosition4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        cursor.markDelete(p1);
        assertEquals(cursor.getMarkDeletedPosition(), p1);
        assertEquals(cursor.getReadPosition(), p2);

        List<Entry> entries = cursor.readEntries(2);
        entries.forEach(Entry::release);

        cursor.seek(p2);
        assertEquals(cursor.getMarkDeletedPosition(), p1);
        assertEquals(cursor.getReadPosition(), p2);
    }

    @Test(timeOut = 20000)
    void rewind() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor c1 = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));

        log.debug().attr("p1", p1).log("position p1");
        log.debug().attr("p2", p2).log("position p2");
        log.debug().attr("p3", p3).log("position p3");
        log.debug().attr("p4", p4).log("position p4");

        assertEquals(c1.getNumberOfEntries(), 4);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 4);
        c1.markDelete(p1);
        assertEquals(c1.getNumberOfEntries(), 3);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);

        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        c1.rewind();
        assertEquals(c1.getNumberOfEntries(), 3);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        c1.markDelete(p2);
        assertEquals(c1.getNumberOfEntries(), 2);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);

        entries = c1.readEntries(10);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);
        c1.rewind();
        assertEquals(c1.getNumberOfEntries(), 2);
        c1.markDelete(p4);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
        c1.rewind();
        assertEquals(c1.getNumberOfEntries(), 0);
        ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        assertEquals(c1.getNumberOfEntries(), 1);
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));
        assertEquals(c1.getNumberOfEntries(), 2);
    }

    @Test(timeOut = 20000)
    void markDeleteSkippingMessage() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(10));
        ManagedCursor cursor = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));

        assertEquals(cursor.getNumberOfEntries(), 4);

        cursor.markDelete(p1);
        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 3);

        assertEquals(cursor.getReadPosition(), p2);

        List<Entry> entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(new String(entries.get(0).getData(), Encoding), "dummy-entry-2");
        entries.forEach(Entry::release);

        cursor.markDelete(p4);
        assertFalse(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 0);

        assertEquals(cursor.getReadPosition(), PositionFactory.create(p4.getLedgerId(), p4.getEntryId() + 1));
    }

    @Test(timeOut = 20000)
    void removingCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        assertEquals(cursor.getNumberOfEntries(), 6);
        assertEquals(ledger.getNumberOfEntries(), 6);
        ledger.deleteCursor("c1");

        // Verify that it's a new empty cursor
        cursor = ledger.openCursor("c1");
        assertEquals(cursor.getNumberOfEntries(), 0);
        ledger.addEntry("dummy-entry-7".getBytes(Encoding));

        // Verify that GC trimming kicks in
        Awaitility.await().until(() -> ledger.getNumberOfEntries() <= 2);
    }

    @Test(timeOut = 10000)
    void testRemoveCursorFail() throws Exception {
        String mlName = UUID.randomUUID().toString().replaceAll("-", "");
        String cursorName = "c1";
        ManagedLedger ledger = factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor(cursorName);
        metadataStore.setAlwaysFail(new MetadataStoreException("123"));
        try {
            ledger.deleteCursor(cursorName);
            fail("expected delete cursor failure.");
        } catch (Exception ex) {
            assertTrue(FutureUtil.unwrapCompletionException(ex).getMessage().contains("123"));
        }
    }

    @Test(timeOut = 20000)
    void cursorPersistence() throws Exception {
        // Open cursor_persistence_ledger ledger, create ledger 3.
        ManagedLedger ledger = factory.open("cursor_persistence_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(3);
        Position p1 = entries.get(2).getPosition();
        // Mark delete, create ledger 4 due to cursor ledger state is NoLedger.
        c1.markDelete(p1);
        entries.forEach(Entry::release);

        entries = c1.readEntries(4);
        Position p2 = entries.get(2).getPosition();
        // Mark delete, create ledger 5 due to cursor ledger state is NoLedger.
        c2.markDelete(p2);
        entries.forEach(Entry::release);

        // Reopen
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Recovery open cursor_persistence_ledger ledger, create ledger 6, and move mark delete position to 6:-1.
        // See PR https://github.com/apache/pulsar/pull/25087.
        ledger = factory2.open("cursor_persistence_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");
        c2 = ledger.openCursor("c2");

        assertEquals(c1.getMarkDeletedPosition(), p1);
        ManagedCursor finalC2 = c2;
        Awaitility.await().untilAsserted(() -> assertThat(finalC2.getMarkDeletedPosition()).isGreaterThan(p2));
    }

    @Test(timeOut = 20000)
    public void cursorPersistenceWithLedgerForceRecovery() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setLedgerForceRecovery(true);

        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(2);
        Position p1 = entries.get(1).getPosition();
        c1.markDelete(p1);
        entries.forEach(Entry::release);

        entries = c1.readEntries(1);
        entries.forEach(Entry::release);

        // Reopen
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", config);
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getMarkDeletedPosition(), p1);
    }

    @Test(timeOut = 20000)
    void cursorPersistence2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig().setMetadataMaxEntriesPerLedger(1));
        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");
        ManagedCursor c3 = ledger.openCursor("c3");
        Position p0 = c3.getMarkDeletedPosition();
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c4 = ledger.openCursor("c4");
        Position p2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        Position p5 = ledger.addEntry("dummy-entry-5".getBytes(Encoding));
        ledger.addEntry("dummy-entry-6".getBytes(Encoding));

        c1.markDelete(p1);
        c1.markDelete(p2);
        c1.markDelete(p3);
        c1.markDelete(p4);
        c1.markDelete(p5);

        c2.markDelete(p1);

        // Reopen

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");
        c2 = ledger.openCursor("c2");
        c3 = ledger.openCursor("c3");
        c4 = ledger.openCursor("c4");

        assertEquals(c1.getMarkDeletedPosition(), p5);
        assertEquals(c2.getMarkDeletedPosition(), p1);
        assertEquals(c3.getMarkDeletedPosition(), p0);
        assertEquals(c4.getMarkDeletedPosition(), p1);
    }

    @Test(timeOut = 20000)
    public void asyncMarkDeleteBlocking() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMetadataMaxEntriesPerLedger(5);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        final ManagedCursor c1 = ledger.openCursor("c1");
        final AtomicReference<Position> lastPosition = new AtomicReference<Position>();

        final int num = 100;
        final CountDownLatch latch = new CountDownLatch(num);
        for (int i = 0; i < num; i++) {
            ledger.asyncAddEntry("entry".getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    lastPosition.set(position);
                    c1.asyncMarkDelete(position, new MarkDeleteCallback() {
                        @Override
                        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        }

                        @Override
                        public void markDeleteComplete(Object ctx) {
                            latch.countDown();
                        }
                    }, null);
                }
            }, null);
        }

        latch.await();
        assertEquals(c1.getNumberOfEntries(), 0);

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // flaky test case: factory2.open() may throw MetadataStoreException$BadVersionException, race condition:
        // 1. factory2.open() triggers ledger recovery, read versionA ManagedLedgerInfo of my_test_ledger ledger.
        // 2. my_test_ledger ledger rollover triggers MetaStoreImpl.asyncUpdateLedgerIds(), update versionB
        //    ManagedLedgerInfo into metaStore.
        // 3. factory2.open() triggers MetaStoreImpl.asyncUpdateLedgerIds(), update versionA ManagedLedgerInfo
        //    into metaStore, then throws BadVersionException and moves my_test_ledger ledger to fenced state.
        // Recovery open async_mark_delete_blocking_test_ledger ledger, ledgerId++
        // Add retry logic here to prove open operation will finally success despite race condition.
        ledger = ManagedLedgerTestUtil.retry(() -> factory2.open("my_test_ledger", defaultConfig()));
        ManagedCursor c2 = ledger.openCursor("c1");

        // Three cases:
        // 1. cursor recovered with lastPosition markDeletePosition
        // 2. cursor recovered with (lastPositionLedgerId+1:-1) markDeletePosition, cursor ledger not rolled over, we
        //    move markDeletePosition to (lastPositionLedgerId+2:-1)
        // 3. cursor recovered with (lastPositionLedgerId+1:-1) markDeletePosition, cursor ledger rolled over, we
        //    move markDeletePosition to (lastPositionLedgerId+3:-1)
        // See PR https://github.com/apache/pulsar/pull/25087.
        assertThat(c2.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition.get());
    }

    @Test(timeOut = 20000)
    public void asyncMarkDeleteBlockingWithOneShot() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        // open async_mark_delete_blocking_test_ledger ledger, create ledger 3.
        ManagedLedger ledger = factory.open("async_mark_delete_blocking_test_ledger", config);
        final ManagedCursor c1 = ledger.openCursor("c1");
        final AtomicReference<Position> lastPosition = new AtomicReference<>();
        // just for log debug purpose
        Deque<Position> positions = new ConcurrentLinkedDeque<>();

        // In previous flaky test, we set num=100, PR https://github.com/apache/pulsar/pull/25087 will make the tes
        // more flaky. Flaky case:
        //   1. cursor recovered with markDeletePosition 12:9, persistentMarkDeletePosition 12:9.
        //   2. cursor recovered with mark markDeletePosition 13:-1, persistentMarkDeletePosition 13:-1.
        // Here, we set num to 101, make sure the ledger 13 is created and become the active(last) ledger,
        // and cursor will always be recovered with markDeletePosition 13:0, persistentMarkDeletePosition 13:0.
        final int num = 101;
        final CountDownLatch addEntryLatch = new CountDownLatch(num);
        // 10 entries per ledger, create ledger 4~13
        for (int i = 0; i < num; i++) {
            String entryStr = "entry-" + i;
            ledger.asyncAddEntry(entryStr.getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    lastPosition.set(position);
                    positions.offer(position);
                    addEntryLatch.countDown();
                }
            }, null);
        }
        addEntryLatch.await();

        // If we set num=100, to avoid flaky test, we should add Thread.sleep(1000) here to make sure ledger rollover
        // is finished, but this sleep can not guarantee c1 always recovered with markDeletePosition 12:9.
        // Thread.sleep(1000);

        final CountDownLatch markDeleteLatch = new CountDownLatch(1);
        // Mark delete, create ledger 14 due to cursor ledger state is NoLedger.
        // The num=100 flaky test case, markDelete operation is triggered twice:
        //   1. first is triggered by c1.asyncMarkDelete(), markDeletePosition is 12:9.
        //   2. second is triggered by ManagedLedgerImpl.updateLedgersIdsComplete() due to ledger full rollover,
        //      The entries in ledger 12 are all consumed, and we move persistentMarkDeletePosition and
        //      markDeletePosition to 13:-1 due to PR https://github.com/apache/pulsar/pull/25087.
        //      Before this pr, we will not move persistentMarkDeletePosition.
        // Two markDelete operations is almost triggered at the same time without order guarantee:
        //   1. main thread triggered c1.asyncMarkDelete.
        //   2. bookkeeper-ml-scheduler-OrderedScheduler-0-0 thread triggered create ledger 13 due to ledger full
        //      rollover by OpAddEntry.
        // OpAddEntry will close and create a new ledger when closeWhenDone is true.
        // In ManagedLedgerImpl class, MetaStoreCallback cb calls maybeUpdateCursorBeforeTrimmingConsumedLedger(),
        // which calls cursor.asyncMarkDelete(), so markDelete operation in ledger rollover may execute after
        // AddEntryCallback.addComplete(). The root cause is cursor.asyncMarkDelete() does not propagate completion or
        // failure to it caller callback
        c1.asyncMarkDelete(lastPosition.get(), new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                markDeleteLatch.countDown();
            }
        }, null);
        markDeleteLatch.await();
        assertEquals(c1.getNumberOfEntries(), 0);

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Recovery open async_mark_delete_blocking_test_ledger ledger, create ledger 15.
        // When executing ManagedLedgerImpl.maybeUpdateCursorBeforeTrimmingConsumedLedger(), the curPointedLedger is 13,
        // the nextPointedLedger is 15, ledger 13 only has 1 consumed entry 13:0,
        // so we will move markDeletePosition to 15:-1, see PR https://github.com/apache/pulsar/pull/25087.
        ledger = factory2.open("async_mark_delete_blocking_test_ledger", defaultConfig());
        ManagedCursor c2 = ledger.openCursor("c1");

        log.info().attr("size", positions.size()).attr("positions", positions).log("positions info");
        // To make sure ManagedLedgerImpl.maybeUpdateCursorBeforeTrimmingConsumedLedger() is completed, we should
        // wait until c2.getMarkDeletedPosition() equals 15:-1, see PR https://github.com/apache/pulsar/pull/25087.
        Awaitility.await()
                .untilAsserted(() -> assertThat(c2.getMarkDeletedPosition()).isGreaterThan(lastPosition.get()));
    }

    @Test(timeOut = 20000)
    public void asyncMarkDeleteBlockingWithMultiShots() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMetadataMaxEntriesPerLedger(5);
        ManagedLedger ledger = factory.open("async_mark_delete_blocking_test_ledger", config);
        final ManagedCursor c1 = ledger.openCursor("c1");
        final AtomicReference<Position> lastPosition = new AtomicReference<>();

        final int num = 101;
        final CountDownLatch addEntryLatch = new CountDownLatch(num);
        for (int i = 0; i < num; i++) {
            String entryStr = "entry-" + i;
            ledger.asyncAddEntry(entryStr.getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    lastPosition.set(position);
                    c1.asyncMarkDelete(lastPosition.get(), new MarkDeleteCallback() {
                        @Override
                        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        }

                        @Override
                        public void markDeleteComplete(Object ctx) {
                            addEntryLatch.countDown();
                        }
                    }, null);

                }
            }, null);
        }
        addEntryLatch.await();
        assertEquals(c1.getNumberOfEntries(), 0);

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("async_mark_delete_blocking_test_ledger", defaultConfig());
        ManagedCursor c2 = ledger.openCursor("c1");

        // flaky test case: c2.getMarkDeletedPosition() may be equals lastPositionLedgerId+1 or lastPositionLedgerId+2,
        // the last c1.asyncMarkDelete() operation may trigger a cursor ledger rollover
        // See PR https://github.com/apache/pulsar/pull/25087.
        Awaitility.await()
                .untilAsserted(() -> assertThat(c2.getMarkDeletedPosition()).isGreaterThan(lastPosition.get()));
    }

    @Test(timeOut = 20000)
    void cursorPersistenceAsyncMarkDeleteSameThread() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig().setMetadataMaxEntriesPerLedger(5));
        final ManagedCursor c1 = ledger.openCursor("c1");

        final int num = 100;
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            Position p = ledger.addEntry("dummy-entry".getBytes(Encoding));
            positions.add(p);
        }

        Position lastPosition = positions.get(num - 1);

        final CountDownLatch latch = new CountDownLatch(num);
        for (final Position p : positions) {
            c1.asyncMarkDelete(p, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    latch.countDown();
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    log.error().exception(exception).log("Failed to markdelete");
                    latch.countDown();
                }
            }, null);
        }

        latch.await();

        // Reopen
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Add retry logic here to prove open operation will finally success despite race condition.
        ledger = ManagedLedgerTestUtil.retry(() -> factory2.open("my_test_ledger", defaultConfig()));
        ManagedCursor c2 = ledger.openCursor("c1");

        assertThat(c2.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition);
    }

    @Test(timeOut = 20000)
    void unorderedMarkDelete() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        final ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));

        c1.markDelete(p2);
        try {
            c1.markDelete(p1);
            fail("Should have thrown exception");
        } catch (ManagedLedgerException e) {
            // ok
        }

        assertEquals(c1.getMarkDeletedPosition(), p2);
    }

    @Test(timeOut = 20000)
    void unorderedAsyncMarkDelete() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        final ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));

        final CountDownLatch latch = new CountDownLatch(2);
        c1.asyncMarkDelete(p2, new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                fail();
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                latch.countDown();
            }
        }, null);

        c1.asyncMarkDelete(p1, new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                latch.countDown();
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                fail();
            }
        }, null);

        latch.await();

        assertEquals(c1.getMarkDeletedPosition(), p2);
    }

    @Test(timeOut = 20000)
    void deleteCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));

        assertEquals(c1.getNumberOfEntries(), 2);

        // Remove and recreate the same cursor
        ledger.deleteCursor("c1");

        try {
            c1.readEntries(10);
            fail("must fail, the cursor should be closed");
        } catch (ManagedLedgerException e) {
            // ok
        }

        try {
            c1.markDelete(p2);
            fail("must fail, the cursor should be closed");
        } catch (ManagedLedgerException e) {
            // ok
        }

        c1 = ledger.openCursor("c1");
        assertEquals(c1.getNumberOfEntries(), 0);

        c1.close();
        try {
            c1.readEntries(10);
            fail("must fail, the cursor should be closed");
        } catch (ManagedLedgerException e) {
            // ok
        }

        c1.close();
    }

    @Test(timeOut = 20000)
    void errorCreatingCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        bkc.failAfter(1, BKException.Code.NotEnoughBookiesException);
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger/c1")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            ledger.openCursor("c1");
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @DataProvider(name = "cursorReadFails")
    public Object[][] cursorReadFails() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "cursorReadFails", timeOut = 20000)
    void testCursorInServiceAfterFailedDeletion(boolean cursorReadFails) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedger ledger = factory.open("cursor_failed_deletion", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(Encoding));
        Position second = ledger.addEntry("entry-2".getBytes(Encoding));
        Position third = ledger.addEntry("entry-3".getBytes(Encoding));
        cursor.markDelete(first);

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/cursor_failed_deletion/c1")
                        && op == FaultInjectionMetadataStore.OperationType.DELETE
        );
        if (cursorReadFails) {
            // It is unknown then whether the cursor still exists
            metadataStore.failConditional(new MetadataStoreException("read error"), (op, path) ->
                    path.equals("/managed-ledgers/cursor_failed_deletion/c1")
                            && op == FaultInjectionMetadataStore.OperationType.GET
            );
        }
        assertThatThrownBy(() -> ledger.deleteCursor("c1"))
                .isInstanceOf(ManagedLedgerException.MetaStoreException.class)
                .hasRootCauseMessage("error");

        // The cursor still exists: it reads entries, and persists acknowledgments
        List<Entry> entries = cursor.readEntries(10);
        assertThat(entries).extracting(Entry::getPosition).contains(second, third);
        entries.forEach(Entry::release);
        cursor.markDelete(second);
        ledger.close();

        ManagedLedger reopened = factory.open("cursor_failed_deletion", config);
        assertThat(reopened.openCursor("c1").getMarkDeletedPosition()).isEqualTo(second);

        // The deletion can be retried
        reopened.deleteCursor("c1");
        assertThat(reopened.getCursors()).isEmpty();
        reopened.close();
    }

    @Test(timeOut = 20000)
    void testDeletionSucceedsWhenCursorWasRemovedDespiteFailure() throws Exception {
        ManagedLedger ledger = factory.open("cursor_removed_despite_failure", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        cursor.markDelete(ledger.addEntry("entry-1".getBytes(Encoding)));
        long cursorLedgerId = cursor.getCursorLedger();
        assertThat(bkc.getLedgers()).contains(cursorLedgerId);

        // The store removes the cursor, but its response is lost
        String cursorPath = "/managed-ledgers/cursor_removed_despite_failure/c1";
        metadataStore.delete(cursorPath, Optional.empty()).get();
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals(cursorPath) && op == FaultInjectionMetadataStore.OperationType.DELETE
        );
        ledger.deleteCursor("c1");

        assertThat(ledger.getCursors()).isEmpty();
        assertThat(cursor.isClosed()).isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(cursorLedgerId));
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testFailedDeletionKeepsCursorClosedOnFencedLedger() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cursor_failed_deletion_fenced", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) -> {
            if (op != FaultInjectionMetadataStore.OperationType.DELETE
                    || !path.equals("/managed-ledgers/cursor_failed_deletion_fenced/c1")) {
                return false;
            }
            // The delete has already been admitted. A failure must not reopen the cursor after fencing.
            ledger.setFenced();
            return true;
        });
        expectThrows(MetaStoreException.class, () -> ledger.deleteCursor("c1"));
        assertThat(cursor.getState()).isEqualTo("DeletingFailed");
    }

    @Test(timeOut = 20000)
    void testFencedLedgerRejectsCursorDeletionBeforeSubmission() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cursor_deletion_after_fence", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        String initialState = cursor.getState();
        ledger.setFenced();

        expectThrows(ManagedLedgerFencedException.class, () -> ledger.deleteCursor("c1"));
        assertThat(cursor.getState()).isEqualTo(initialState);
        assertThat(metadataStore.get("/managed-ledgers/cursor_deletion_after_fence/c1").get()).isPresent();
    }

    @Test(timeOut = 20000)
    void testAckNotFlushedDuringFailedDeletionIsFlushedLater() throws Exception {
        ManagedLedger ledger = factory.open("cursor_failed_deletion_flush", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(Encoding));
        Position second = ledger.addEntry("entry-2".getBytes(Encoding));
        Position third = ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));
        cursor.markDelete(first);
        // The second acknowledgment takes the only permit, so the third one is left to a flush
        cursor.setThrottleMarkDelete(0.001);
        cursor.markDelete(second);
        cursor.markDelete(third);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);
        assertThat(cursor.isDirty()).isTrue();
        cursor.setThrottleMarkDelete(0);

        AtomicBoolean dirtyAfterFlush = new AtomicBoolean(true);
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) -> {
            if (!path.equals("/managed-ledgers/cursor_failed_deletion_flush/c1")
                    || op != FaultInjectionMetadataStore.OperationType.DELETE) {
                return false;
            }
            // A flush while the cursor is being deleted persists nothing
            cursor.flush();
            dirtyAfterFlush.set(cursor.isDirty());
            return true;
        });
        expectThrows(ManagedLedgerException.MetaStoreException.class, () -> ledger.deleteCursor("c1"));
        assertThat(dirtyAfterFlush.get()).isFalse();
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(second);

        cursor.flush();
        Awaitility.await().untilAsserted(() ->
                assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third));
        ledger.close();
    }

    @Test(timeOut = 20000)
    void failDuringRecoveryWithEmptyLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("cursor");

        ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());

        cursor.markDelete(p2);
        // Do graceful close so snapshot is forced
        ledger.close();

        // Re-open
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        cursor = ledger.openCursor("cursor");
        // Move markDeletePosition to nextLedger:-1 since current ledger entries are consumed.
        cursor.markDelete(p3);

        // Force-reopen so the recovery will be forced to read from ledger
        bkc.returnEmptyLedgerAfter(1);
        ManagedLedgerFactoryConfig conf = new ManagedLedgerFactoryConfig();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc, conf);
        ManagedLedger newLedger = factory2.open("my_test_ledger", defaultConfig());
        cursor = newLedger.openCursor("cursor");

        // Previous empty ledger would be deleted, and create a new ledger.
        assertThat(newLedger.getLedgersInfo().size()).isEqualTo(1);

        // Cursor move to newestEmptyLedgerId:-1 since all entries are consumed.
        assertThat(cursor.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(newLedger.getLedgersInfo().lastKey(), -1));
    }

    private ManagedCursorInfo readCursorInfo(ManagedLedgerImpl ledger, String cursorName)
            throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<ManagedCursorInfo> infoRef = new AtomicReference<>();
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), cursorName, new MetaStoreCallback<ManagedCursorInfo>() {
            @Override
            public void operationComplete(ManagedCursorInfo result, Stat stat) {
                infoRef.set(result);
                latch.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                latch.countDown();
            }
        });
        latch.await();
        return infoRef.get();
    }

    @DataProvider
    public static Object[][] markDeleteOrderDuringLedgerSwitch() {
        return new Object[][] {
                // Throttled ACK first, then a queued ACK at the same position.
                {false, false, false},
                {false, false, true},
                // Queued ACK first, then a throttled ACK at the same or a later position.
                {true, false, false},
                {true, false, true},
                {true, true, false}
        };
    }

    @Test(dataProvider = "markDeleteOrderDuringLedgerSwitch", timeOut = 20000)
    public void testFlushPreservesLatestMarkDeleteDuringLedgerSwitch(
            boolean throttledLast, boolean advancePosition, boolean throttleFlush) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(throttledLast ? 0 : 0.001);
        ManagedLedger ledger = factory.open("flush-during-ledger-switch", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        ledger.addEntry(new byte[] {3});
        Position latest = advancePosition ? second : first;
        Map<String, Long> v2 = Map.of("version", 2L);
        Map<String, Long> v3 = Map.of("version", 3L);
        cursor.markDelete(first, Map.of("version", 1L));
        if (!throttledLast) {
            cursor.markDelete(first, v2);
            cursor.setThrottleMarkDelete(0);
        }
        // Give the queued ACK the only permit so the next ACK or flush can be throttled.
        cursor.setThrottleMarkDelete(0.001);

        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, first, throttledLast ? v2 : v3);
            if (throttledLast) {
                cursor.markDelete(latest, v3);
                if (advancePosition) {
                    assertPendingMarkDelete(cursor, first, v2);
                }
            }
            if (!throttleFlush) {
                cursor.setThrottleMarkDelete(0);
            }
            assertThat(cursor.isDirty()).isTrue();
            cursor.flush();
            assertThat(cursor.isDirty()).isEqualTo(throttleFlush);
            assertThat(pending).isNotDone();
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);

        assertRecoveredCheckpoint(ledger, latest, v3);
    }

    @Test(timeOut = 20000)
    public void testPropertyEditPreservesNewerThrottledAckDuringLedgerSwitch() throws Exception {
        ManagedLedger ledger = factory.open("property-edit-during-switch", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        ledger.addEntry(new byte[] {2});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);

        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, first, Map.of("version", 2L));
            cursor.markDelete(first, Map.of("version", 3L));
            assertThat(cursor.isDirty()).isTrue();
            // Editing the queued entry must preserve its link to the newer throttled ACK.
            assertThat(cursor.putProperty("flag", 1L)).isTrue();
            cursor.setThrottleMarkDelete(0);
            cursor.flush();
            assertThat(cursor.isDirty()).isFalse();
            assertThat(pending).isNotDone();
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
        assertRecoveredCheckpoint(ledger, first, Map.of("version", 3L, "flag", 1L));
    }

    private enum FlushTiming {
        BEFORE_INDIVIDUAL_ACK, AFTER_INDIVIDUAL_ACK, BOTH_THROTTLED
    }

    @DataProvider
    public static Object[][] individualAckDuringFlush() {
        return new Object[][] {
                // The individual ACK either leaves a gap, gets throttled, or advances the position.
                {FlushTiming.BEFORE_INDIVIDUAL_ACK, false, false},
                {FlushTiming.BEFORE_INDIVIDUAL_ACK, true, false},
                {FlushTiming.BEFORE_INDIVIDUAL_ACK, false, true},
                // The throttled cumulative ACK has already advanced past the queue tail.
                {FlushTiming.AFTER_INDIVIDUAL_ACK, false, false},
                {FlushTiming.AFTER_INDIVIDUAL_ACK, true, false},
                {FlushTiming.BOTH_THROTTLED, true, false}
        };
    }

    @Test(dataProvider = "individualAckDuringFlush", timeOut = 20000)
    public void testIndividualAckInheritsThrottledProperties(
            FlushTiming timing, boolean throttleIndividualAck, boolean advanceOnDelete) throws Exception {
        ManagedLedger ledger = factory.open("individual-ack-during-flush", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        ledger.addEntry(new byte[] {3});
        Position fourth = ledger.addEntry(new byte[] {4});
        Position throttled = timing == FlushTiming.AFTER_INDIVIDUAL_ACK ? second : first;
        Map<String, Long> latest = Map.of("version", 3L);
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);

        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        CompletableFuture<Void> individual;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, first, Map.of("version", 2L));
            cursor.markDelete(throttled, latest);
            assertThat(cursor.isDirty()).isTrue();
            if (timing == FlushTiming.BEFORE_INDIVIDUAL_ACK || !throttleIndividualAck) {
                cursor.setThrottleMarkDelete(0);
                if (throttleIndividualAck) {
                    // Give only the flush a permit.
                    cursor.setThrottleMarkDelete(0.001);
                }
            }
            if (timing != FlushTiming.AFTER_INDIVIDUAL_ACK) {
                cursor.flush();
                assertThat(cursor.isDirty()).isEqualTo(timing == FlushTiming.BOTH_THROTTLED);
            }
            individual = deleteAsync(cursor, advanceOnDelete ? second : fourth);
            assertThat(individual.isDone()).isEqualTo(throttleIndividualAck);
            if (timing == FlushTiming.AFTER_INDIVIDUAL_ACK) {
                cursor.setThrottleMarkDelete(0);
                cursor.flush();
            }
            assertThat(pending).isNotDone();
        } finally {
            seedResponse.complete(null);
        }
        CompletableFuture.allOf(pending, individual).get(5, TimeUnit.SECONDS);
        assertRecoveredCheckpoint(ledger, advanceOnDelete ? second : throttled, latest);
    }

    @DataProvider
    public static Object[][] markDeletePropertyEdits() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "markDeletePropertyEdits", timeOut = 20000)
    public void testFlushPreservesPropertyEditsAfterIndividualAck(boolean add) throws Exception {
        ManagedLedger ledger = factory.open("edit-during-flush", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        Map<String, Long> withoutFlag = Map.of("version", 2L);
        Map<String, Long> withFlag = Map.of("version", 2L, "flag", 1L);
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, add ? withoutFlag : withFlag);
        cursor.setThrottleMarkDelete(0);

        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        try {
            cursor.startCreatingNewMetadataLedger();
            // Leave a gap so the individual ACK inherits the properties at the first position.
            pending = deleteAsync(cursor, third);
            assertThat(add ? cursor.putProperty("flag", 1L) : cursor.removeProperty("flag")).isTrue();
            cursor.flush();
            assertThat(pending).isNotDone();
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
        assertRecoveredCheckpoint(ledger, first, add ? withFlag : withoutFlag);
    }

    @Test(dataProvider = "markDeletePropertyEdits", timeOut = 20000)
    public void testFlushPersistsPropertyEditsWithoutNewAck(boolean add) throws Exception {
        ManagedLedger ledger = factory.open("edit-without-ack", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        ledger.addEntry(new byte[] {2});
        Map<String, Long> withoutFlag = Map.of("version", 1L);
        Map<String, Long> withFlag = Map.of("version", 1L, "flag", 1L);
        cursor.markDelete(first, add ? withoutFlag : withFlag);

        assertThat(add ? cursor.putProperty("flag", 1L) : cursor.removeProperty("flag")).isTrue();
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.inProgressMarkDeletePersistPosition == null);
        assertThat(cursor.isDirty()).isFalse();
        assertRecoveredCheckpoint(ledger, first, add ? withFlag : withoutFlag);
    }

    @Test(timeOut = 20000)
    public void testUnchangedPropertiesDoNotMakeCursorDirty() throws Exception {
        ManagedLedger ledger = factory.open("edit-without-change", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        cursor.markDelete(ledger.addEntry(new byte[] {1}), Map.of("flag", 1L));

        // The broker sets the property of a replicated subscription again each time it loads the topic.
        // This must not cost a cursor ledger write.
        assertThat(cursor.putProperty("flag", 1L)).isTrue();
        assertThat(cursor.removeProperty("missing")).isTrue();
        assertThat(cursor.isDirty()).isFalse();
        assertThat(cursor.getProperties()).isEqualTo(Map.of("flag", 1L));
    }

    private ManagedLedgerImpl openLedgerForFlushDuringRollover(String name, double throttle) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(throttle);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionTime(1, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(5);
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(name, config));
        // Let the flush itself advance the cursor to the next ledger.
        Mockito.doReturn(CompletableFuture.completedFuture(null))
                .when(ledger).maybeUpdateCursorBeforeTrimmingConsumedLedger();
        return ledger;
    }

    private static Position rollDataLedgerBeforeFlush(ManagedLedgerImpl ledger, ManagedCursorImpl cursor) {
        Position first = cursor.getMarkDeletedPosition();
        ledger.getConfig().setMaxEntriesPerLedger(1);
        ledger.rollCurrentLedgerIfFull();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> ledger.getLedgersInfo().lastKey() > first.getLedgerId());
        ledger.getConfig().setMaxEntriesPerLedger(10);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
        return PositionFactory.create(ledger.getLedgersInfo().lastKey(), -1);
    }

    @Test(timeOut = 20000)
    public void testThrottledFlushRetriesAfterRolloverAndTrim() throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("retry-after-trim", 0.001);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Map<String, Long> latest = Map.of("version", 2L);
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, latest);
        assertThat(cursor.isDirty()).isTrue();

        Position next = rollDataLedgerBeforeFlush(ledger, cursor);
        cursor.flush();
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
        assertThat(cursor.isDirty()).isTrue();

        trimAndRetryFlush(ledger, cursor, first, next);
        assertRecoveredCheckpoint(ledger, next, latest);
    }

    @Test(dataProvider = "advancingAckThrottled", timeOut = 20000)
    public void testFlushPreservesAcknowledgedBoundaryMarkerWhenAckAdvancesDuringFlush(boolean pastBoundary)
            throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("flush-marker-race", 0.001);
        Thread flushing = Thread.currentThread();
        AtomicReference<Callable<Void>> racingAck = new AtomicReference<>();
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            if (Thread.currentThread() == flushing) {
                var action = racingAck.getAndSet(null);
                if (action != null) {
                    action.call();
                }
            }
            return result;
        }).when(ledger).getNextValidLedger(anyLong());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, Map.of("version", 2L));
        assertThat(cursor.isDirty()).isTrue();
        Position next = rollDataLedgerBeforeFlush(ledger, cursor);
        Position ack = pastBoundary ? ledger.addEntry(new byte[] {2}) : first;

        racingAck.set(() -> {
            // Only the flush may write the cursor ledger. The racing ACK updates the live mark.
            cursor.markDelete(ack, Map.of("version", 3L));
            cursor.setThrottleMarkDelete(0);
            return null;
        });

        cursor.flush();
        assertThat(racingAck.get()).isNull();
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(pastBoundary ? ack : next);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            PositionInfo persisted = readCursorLedgerPositionInfo(cursor);
            assertThat(persisted.getLedgerId()).isEqualTo(next.getLedgerId());
            assertThat(persisted.getEntryId()).isEqualTo(-1L);
            assertThat(persisted.isAcknowledgedLedgerBoundary()).isTrue();
        });
        ledger.close();
    }

    @Test(dataProvider = "advancingAckThrottled", timeOut = 20000)
    public void testAckValidatedBeforeRolloverSurvivesThrottledFlush(boolean throttleAck) throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("ack-before-rollover", 0.001);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, Map.of("version", 2L));
        if (!throttleAck) {
            // Give the ACK one permit. The flush behind it is still throttled.
            cursor.setThrottleMarkDelete(0);
            cursor.setThrottleMarkDelete(0.001);
        }
        long before = cursor.cursorLedger.getLastAddConfirmed();
        FutureTask<Void> ack;
        Position next;
        synchronized (cursor.pendingMarkDeleteOps) {
            ack = pauseAckBeforePublication(cursor, first);
            next = rollDataLedgerBeforeFlush(ledger, cursor);
            cursor.flush();
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
            assertThat(cursor.isDirty()).isTrue();
        }
        ack.get(5, TimeUnit.SECONDS);
        assertThat(cursor.cursorLedger.getLastAddConfirmed()).isEqualTo(throttleAck ? before : before + 1);
        trimAndRetryFlush(ledger, cursor, first, next);
        assertRecoveredCheckpoint(ledger, next, Map.of("version", 3L));
    }

    @Test(timeOut = 20000)
    public void testFlushRetryAfterRolloverAndIndividualAckPreservesQueuedProperties() throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("retry-after-individual-ack", 0.001);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, Map.of("version", 2L));
        // Give v3 the only permit so the first flush and the individual ACK are both throttled.
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.001);
        FutureTask<Void> ack;
        Position next;
        cursor.readOperationStarted();
        try {
            synchronized (cursor.pendingMarkDeleteOps) {
                ack = pauseAckBeforePublication(cursor, first);
                next = rollDataLedgerBeforeFlush(ledger, cursor);
                cursor.flush();
                assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
                // Leave a gap so the individual ACK records the new ledger's -1 position for the retry.
                ledger.addEntry(new byte[] {2});
                cursor.delete(ledger.addEntry(new byte[] {3}));
                assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
                assertThat(cursor.isDirty()).isTrue();
            }
            awaitQueuedMarkDelete(cursor);
            cursor.setThrottleMarkDelete(0);
            cursor.flush();
            assertThat(cursor.isDirty()).isFalse();
        } finally {
            cursor.readOperationCompleted();
        }
        ack.get(5, TimeUnit.SECONDS);
        assertRecoveredCheckpoint(ledger, next, Map.of("version", 3L));
    }

    @Test(timeOut = 20000)
    public void testFailedResetPreservesThrottledFlushAcrossRollover() throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("reset-during-rollover", 0.001);
        doAnswer(invocation -> spy((ManagedCursorImpl) invocation.callRealMethod()))
                .when(ledger).createCursor(any(), eq("sub"));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Map<String, Long> latest = Map.of("version", 2L);
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, latest);
        Position next = rollDataLedgerBeforeFlush(ledger, cursor);

        // Queue a rewind after the live cursor has advanced but before the flush hits the rate limiter.
        AsyncCallbacks.ResetCursorCallback reset = mock(AsyncCallbacks.ResetCursorCallback.class);
        doAnswer(invocation -> {
            Object result = invocation.callRealMethod();
            cursor.internalResetCursor(first, reset);
            return result;
        }).doCallRealMethod().when(cursor).setAcknowledgedPosition(next);
        cursor.readOperationStarted();
        try {
            cursor.flush();
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps.getLast().resetsCursor).isTrue();
            }
            bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
            metadataStore.failConditional(new MetadataStoreException("reset write failed"), (op, path) ->
                    op == FaultInjectionMetadataStore.OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledger.getName() + "/sub"));
        } finally {
            cursor.readOperationCompleted();
        }
        verify(reset, Mockito.timeout(5000)).resetFailed(any(ManagedLedgerException.class), eq(first));
        assertThat(cursor.isDirty()).isTrue();
        trimAndRetryFlush(ledger, cursor, first, next);
        assertRecoveredCheckpoint(ledger, next, latest);
    }

    private static void trimAndRetryFlush(ManagedLedgerImpl ledger, ManagedCursorImpl cursor,
                                          Position first, Position next) throws Exception {
        assertThat(ledger.addEntry(new byte[] {2}).getLedgerId()).isEqualTo(next.getLedgerId());
        ledger.getConfig().setRetentionTime(0, TimeUnit.MILLISECONDS);
        ledger.getConfig().setRetentionSizeInMB(0);
        CompletableFuture<Void> trim = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trim);
        trim.get(5, TimeUnit.SECONDS);
        assertThat(ledger.ledgerExists(first.getLedgerId())).isFalse();

        cursor.setThrottleMarkDelete(0);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(next);
            assertThat(cursor.inProgressMarkDeletePersistPosition).isNull();
        });
        assertThat(cursor.isDirty()).isFalse();
    }

    @DataProvider
    public static Object[][] markDeleteOrderDuringRollover() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "markDeleteOrderDuringRollover", timeOut = 20000)
    public void testFlushPreservesPendingPropertiesAcrossDataLedgerRollover(
            boolean throttledLast, boolean throttleFlush) throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("flush-across-rollover", throttledLast ? 0 : 0.001);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        cursor.markDelete(first, Map.of("version", 1L));
        Map<String, Long> v2 = Map.of("version", 2L);
        if (!throttledLast) {
            cursor.markDelete(first, v2);
            cursor.setThrottleMarkDelete(0);
        }
        // Give the queued ACK the only permit.
        cursor.setThrottleMarkDelete(0.001);

        Map<String, Long> latest = Map.of("version", 3L);
        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        Position next;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, first, throttledLast ? v2 : latest);
            if (throttledLast) {
                cursor.markDelete(first, latest);
            }
            if (!throttleFlush) {
                cursor.setThrottleMarkDelete(0);
            }
            next = rollDataLedgerBeforeFlush(ledger, cursor);
            cursor.flush();
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
            assertThat(cursor.isDirty()).isEqualTo(throttleFlush);
            assertThat(pending).isNotDone();
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
        assertThat(cursor.lastMarkDeleteEntry.newPosition).isEqualTo(next);
        assertThat(cursor.getProperties()).isEqualTo(latest);
        // Recovery replaces an empty ledger. Keep this one so we can check the exact position.
        assertThat(ledger.addEntry(new byte[] {2}).getLedgerId()).isEqualTo(next.getLedgerId());
        // Check the queued write before a retry can repair stale properties.
        assertRecoveredCheckpoint(ledger, next, latest);
    }

    private static CompletableFuture<Void> deleteAsync(ManagedCursor cursor, Position position) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        cursor.asyncDelete(position, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException error, Object ctx) {
                result.completeExceptionally(error);
            }
        }, null);
        return result;
    }

    private void assertRecoveredCheckpoint(ManagedLedger ledger, Position position, Map<String, Long> properties)
            throws Exception {
        // Recover before closing the original cursor can rewrite the checkpoint.
        @Cleanup("shutdown")
        ManagedLedgerFactory recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig()).openCursor("sub");
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(position);
        assertThat(recovered.getProperties()).isEqualTo(properties);
    }

    private static void assertPendingMarkDelete(ManagedCursorImpl cursor, Position position,
                                                Map<String, Long> properties) {
        synchronized (cursor.pendingMarkDeleteOps) {
            var tail = cursor.pendingMarkDeleteOps.peekLast();
            assertThat(tail).as("Queued mark-delete before the ledger switch completes").isNotNull();
            assertThat(tail.newPosition).isEqualTo(position);
            assertThat(tail.properties).isEqualTo(properties);
        }
    }

    @DataProvider
    public static Object[][] advancingAckThrottled() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "advancingAckThrottled", timeOut = 20000)
    public void testFlushCannotPairPendingPropertiesWithAnOlderPosition(boolean throttleAdvance) throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.001);
        ManagedLedger ledger = factory.open("flush-before-pending-ack", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, Map.of("version", 2L));
        cursor.setThrottleMarkDelete(0);

        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        Map<String, Long> properties = Map.of("version", 3L);
        try {
            cursor.startCreatingNewMetadataLedger();
            FutureTask<Void> flush;
            synchronized (cursor.pendingMarkDeleteOps) {
                flush = pauseFlushBeforeAdmission(cursor);
                if (throttleAdvance) {
                    // Leave the queue at first/v2 while the in-memory checkpoint advances to second/v3.
                    cursor.setThrottleMarkDelete(0.001);
                    pending = ManagedLedgerUtils.markDelete(cursor, first, Map.of("version", 2L));
                    cursor.markDelete(second, properties);
                    cursor.setThrottleMarkDelete(0);
                } else {
                    pending = ManagedLedgerUtils.markDelete(cursor, second, properties);
                }
            }
            flush.get(5, TimeUnit.SECONDS);
            if (throttleAdvance) {
                assertThat(cursor.isDirty()).isTrue();
                assertPendingMarkDelete(cursor, first, Map.of("version", 2L));
                cursor.flush();
                assertPendingMarkDelete(cursor, second, properties);
            }
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
        @Cleanup("shutdown")
        ManagedLedgerFactory recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), config).openCursor("sub");
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(second);
        assertThat(recovered.getProperties()).isEqualTo(properties);
    }

    @Test(timeOut = 20000)
    public void testThrottledIndividualAckPreservesQueuedProperties() throws Exception {
        ManagedLedger ledger = factory.open("queued-properties-individual-ack", defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        Map<String, Long> properties = Map.of("version", 2L);
        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, first, properties);
            // The gap at the second entry keeps this individual ACK at the queued position.
            cursor.delete(third);
            assertPendingMarkDelete(cursor, first, properties);
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getProperties()).isEqualTo(properties);
    }

    private static FutureTask<Void> pauseAckBeforePublication(ManagedCursorImpl cursor, Position position) {
        return pauseAckBeforePublication(() -> {
            cursor.markDelete(position, Map.of("version", 3L));
            return null;
        });
    }

    // The caller holds the queue lock so another operation can get ahead of the ACK at publication.
    private static FutureTask<Void> pauseAckBeforePublication(Callable<Void> operation) {
        FutureTask<Void> ack = new FutureTask<>(operation);
        Thread thread = new DefaultThreadFactory("ack-before-publication").newThread(ack);
        long queueOwner = Thread.currentThread().threadId();
        thread.start();
        Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> {
            ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
            return info != null && info.getThreadState() == Thread.State.BLOCKED
                    && info.getLockOwnerId() == queueOwner;
        });
        return ack;
    }

    private static void awaitQueuedMarkDelete(ManagedCursorImpl cursor) {
        awaitQueuedMarkDeletes(cursor, 1);
    }

    private static void awaitQueuedMarkDeletes(ManagedCursorImpl cursor, int count) {
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> {
            synchronized (cursor.pendingMarkDeleteOps) {
                return cursor.pendingMarkDeleteOps.size() >= count;
            }
        });
    }

    @DataProvider
    public static Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "booleans", timeOut = 20000)
    public void testLateAckCannotRewindPersistedCheckpoint(boolean resetAfterAck) throws Exception {
        ManagedLedger ledger = factory.open("late-ack-after-persist", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        ledger.addEntry(new byte[] {4});
        cursor.markDelete(first, Map.of("version", 1L));
        Map<String, Long> latest = Map.of("version", 4L);
        FutureTask<Void> lateAck;
        CompletableFuture<Void> newerAck;
        synchronized (cursor.pendingMarkDeleteOps) {
            lateAck = pauseAckBeforePublication(cursor, second);
            newerAck = ManagedLedgerUtils.markDelete(cursor, third, latest);
            // The write updates the persistent position before taking the queue lock to finish the callback.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> third.equals(cursor.getPersistentMarkDeletedPosition()));
        }
        newerAck.get(5, TimeUnit.SECONDS);
        lateAck.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(third);
        if (resetAfterAck) {
            // A reset that resumes reading at second must still be able to rewind to first.
            cursor.resetCursor(second);
        }
        assertRecoveredCheckpoint(ledger, resetAfterAck ? first : third, latest);
    }

    @Test(timeOut = 20000)
    public void testFirstIndividualAckWithoutCursorCheckpoint() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("first-individual-ack", defaultConfig().setThrottleMarkDelete(0));
        Position first = ledger.addEntry(new byte[] {1});
        ledger.addEntry(new byte[] {2});
        @Cleanup
        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        cursor.delete(first);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
    }

    private enum ImplicitCheckpoint {
        IN_PROGRESS, PERSISTED, FLUSHED
    }

    @DataProvider
    public static Object[][] implicitCheckpoints() {
        return new Object[][] {
                {ImplicitCheckpoint.IN_PROGRESS}, {ImplicitCheckpoint.PERSISTED}, {ImplicitCheckpoint.FLUSHED}
        };
    }

    @Test(dataProvider = "implicitCheckpoints", timeOut = 20000)
    public void testLateAckUpdatesPropertiesOfHigherImplicitCheckpoint(ImplicitCheckpoint checkpoint) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("late-ack-after-clear",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        if (checkpoint == ImplicitCheckpoint.FLUSHED) {
            // The delayed ACK consumes the permit so clearBacklog must wait for a flush.
            cursor.setThrottleMarkDelete(0.001);
        }
        AsyncCallbacks.ClearBacklogCallback clear = mock(AsyncCallbacks.ClearBacklogCallback.class);
        CompletableFuture<Void> gate = checkpoint == ImplicitCheckpoint.IN_PROGRESS ? bkc.addEntryResponseGate() : null;
        CompletableFuture<Void> lateAck = new CompletableFuture<>();
        try {
            FutureTask<Void> submission;
            synchronized (cursor.pendingMarkDeleteOps) {
                submission = pauseAckBeforePublication(() -> {
                    FutureUtil.completeAfter(lateAck, ManagedLedgerUtils.markDelete(cursor, second,
                            Map.of("version", 3L)));
                    return null;
                });
                cursor.asyncClearBacklog(clear, null);
                if (checkpoint == ImplicitCheckpoint.FLUSHED) {
                    assertThat(cursor.isDirty()).isTrue();
                    cursor.setThrottleMarkDelete(0);
                    cursor.flush();
                }
                if (gate != null) {
                    assertThat(cursor.inProgressMarkDeletePersistPosition).isEqualTo(third);
                } else {
                    Awaitility.await().atMost(5, TimeUnit.SECONDS)
                            .until(() -> third.equals(cursor.getPersistentMarkDeletedPosition()));
                }
            }
            submission.get(5, TimeUnit.SECONDS);
            if (gate != null) {
                // Drain any completion scheduled at admission. The late ACK must wait for the higher write.
                CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
                assertThat(lateAck).isNotDone();
            }
        } finally {
            if (gate != null) {
                gate.complete(null);
            }
        }
        lateAck.get(5, TimeUnit.SECONDS);
        verify(clear, Mockito.timeout(5000)).clearBacklogComplete(null);
        ledger.addEntry(new byte[] {4});
        // Third covers the position of the late ACK, but it still carries the properties from first.
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.inProgressMarkDeletePersistPosition == null);
        assertThat(cursor.isDirty()).isFalse();
        assertRecoveredCheckpoint(ledger, third, Map.of("version", 3L));
    }

    @Test(dataProvider = "booleans", timeOut = 20000)
    public void testLateImplicitAckDoesNotInheritFutureProperties(boolean individualAck) throws Exception {
        ManagedLedger ledger = factory.open("late-implicit-ack", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Map<String, Long> original = Map.of("version", 1L);
        Map<String, Long> latest = Map.of("version", 4L);
        cursor.markDelete(first, original);
        cursor.setThrottleMarkDelete(0.001);
        FutureTask<Void> lateAck;
        Position third;
        synchronized (cursor.pendingMarkDeleteOps) {
            lateAck = pauseAckBeforePublication(() -> {
                if (individualAck) {
                    cursor.delete(second);
                } else {
                    cursor.clearBacklog();
                }
                return null;
            });
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            third = ledger.addEntry(new byte[] {3});
            cursor.markDelete(third, latest);
            assertThat(cursor.isDirty()).isTrue();
        }
        lateAck.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
        assertThat(cursor.getProperties()).isEqualTo(latest);
        // The third entry has only been acknowledged in memory. Check the earlier write before flushing.
        assertRecoveredCheckpoint(ledger, second, original);
    }

    @Test(timeOut = 20000)
    public void testResetKeepsThrottledPropertiesAheadOfQueuedAck() throws Exception {
        ManagedLedger ledger = factory.open("reset-after-throttled-ack", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        Map<String, Long> latest = Map.of("version", 4L);
        CompletableFuture<Void> pending;
        AsyncCallbacks.ResetCursorCallback reset = mock(AsyncCallbacks.ResetCursorCallback.class);
        cursor.readOperationStarted();
        try {
            pending = ManagedLedgerUtils.markDelete(cursor, second, Map.of("version", 2L));
            awaitQueuedMarkDelete(cursor);
            cursor.markDelete(third, latest);
            assertThat(cursor.getProperties()).isEqualTo(latest);
            cursor.internalResetCursor(second, reset);
        } finally {
            cursor.readOperationCompleted();
        }
        pending.get(5, TimeUnit.SECONDS);
        verify(reset, Mockito.timeout(5000)).resetComplete(second);
        assertRecoveredCheckpoint(ledger, first, latest);
    }

    @Test(dataProvider = "booleans", timeOut = 20000)
    public void testFlushKeepsNewerPropertiesWhenQueuedAckInheritedOlderValues(boolean overtakeFlush) throws Exception {
        ManagedLedger ledger = factory.open("flush-implicit-tail", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        cursor.markDelete(first, Map.of("version", 1L));
        Map<String, Long> inherited = Map.of("version", 3L);
        Map<String, Long> latest = Map.of("version", 4L);
        AsyncCallbacks.ClearBacklogCallback clear = mock(AsyncCallbacks.ClearBacklogCallback.class);
        Position third;
        cursor.readOperationStarted();
        try {
            FutureTask<Void> ack;
            synchronized (cursor.pendingMarkDeleteOps) {
                // Queue second with first/v1 before the throttled update at first can publish v3.
                ack = pauseAckBeforePublication(cursor, first);
                cursor.setThrottleMarkDelete(0);
                cursor.setThrottleMarkDelete(0.001);
                cursor.asyncClearBacklog(clear, null);
            }
            ack.get(5, TimeUnit.SECONDS);
            awaitQueuedMarkDelete(cursor);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            assertThat(cursor.getProperties()).isEqualTo(inherited);
            third = ledger.addEntry(new byte[] {3});
            cursor.clearBacklog();
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
            assertThat(cursor.getProperties()).isEqualTo(inherited);

            Position fourth = ledger.addEntry(new byte[] {4});
            cursor.setThrottleMarkDelete(0);
            cursor.setThrottleMarkDelete(0.001);
            FutureTask<Void> flush;
            synchronized (cursor.pendingMarkDeleteOps) {
                flush = pauseFlushBeforeAdmission(cursor);
                if (overtakeFlush) {
                    assertThat(ManagedLedgerUtils.markDelete(cursor, fourth, latest)).isCompleted();
                }
            }
            flush.get(5, TimeUnit.SECONDS);
            awaitQueuedMarkDeletes(cursor, 2);
        } finally {
            cursor.readOperationCompleted();
        }
        verify(clear, Mockito.timeout(5000)).clearBacklogComplete(null);
        assertThat(cursor.isDirty()).isEqualTo(overtakeFlush);
        assertThat(cursor.getProperties()).isEqualTo(overtakeFlush ? latest : inherited);
        // The queued ACK and the flush both inherited properties from first, but the flush saw the newer value.
        assertRecoveredCheckpoint(ledger, third, inherited);
    }

    @DataProvider
    public static Object[][] lateAckWithoutPendingReads() {
        return new Object[][] {{true, false}, {false, false}, {true, true}};
    }

    @Test(dataProvider = "lateAckWithoutPendingReads", timeOut = 20000)
    public void testFlushAfterLateAckWithoutPendingReads(boolean throttleAck, boolean explicitAdvance)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(throttleAck ? 0.001 : 0);
        ManagedLedger ledger = factory.open("late-ack-without-read", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        if (!throttleAck) {
            // Give second the only permit. Advancing to third is throttled in both cases.
            cursor.setThrottleMarkDelete(0.001);
        }
        Map<String, Long> latest = Map.of("version", 4L);
        FutureTask<Void> ack;
        synchronized (cursor.pendingMarkDeleteOps) {
            ack = pauseAckBeforePublication(cursor, second);
            if (explicitAdvance) {
                cursor.markDelete(third, latest);
            } else {
                cursor.clearBacklog();
            }
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
            assertThat(cursor.isDirty()).isTrue();
        }
        ack.get(5, TimeUnit.SECONDS);
        ledger.addEntry(new byte[] {4});
        cursor.setThrottleMarkDelete(0);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> third.equals(cursor.getPersistentMarkDeletedPosition()));
        assertThat(cursor.isDirty()).isFalse();
        assertRecoveredCheckpoint(ledger, third, explicitAdvance ? latest : Map.of("version", 3L));
    }

    @Test(timeOut = 20000)
    public void testLateAckQueuedAfterFlushCannotRewindCheckpoint() throws Exception {
        ManagedLedger ledger = factory.open("late-ack-after-flush", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        ledger.addEntry(new byte[] {4});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        Map<String, Long> latest = Map.of("version", 4L);
        FutureTask<Void> ack;
        cursor.readOperationStarted();
        try {
            synchronized (cursor.pendingMarkDeleteOps) {
                ack = pauseAckBeforePublication(cursor, second);
                cursor.markDelete(third, latest);
                assertThat(cursor.getProperties()).isEqualTo(latest);
                assertThat(cursor.isDirty()).isTrue();
                cursor.setThrottleMarkDelete(0);
                cursor.flush();
            }
            // The delayed ACK at second joins the same batch behind the flush of third.
            awaitQueuedMarkDeletes(cursor, 2);
            assertThat(cursor.isDirty()).isFalse();
        } finally {
            cursor.readOperationCompleted();
        }
        ack.get(5, TimeUnit.SECONDS);
        assertRecoveredCheckpoint(ledger, third, latest);
    }

    @DataProvider
    public static Object[][] flushBeforeLateAck() {
        return new Object[][] {{false, false}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "flushBeforeLateAck", timeOut = 20000)
    public void testFlushKeepsSourceOfInheritedProperties(boolean flushEarly, boolean queueFlush) throws Exception {
        ManagedLedger ledger = factory.open("flush-inherited-properties", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        AsyncCallbacks.ClearBacklogCallback clear = mock(AsyncCallbacks.ClearBacklogCallback.class);
        FutureTask<Void> ack;
        boolean readStarted = false;
        try {
            synchronized (cursor.pendingMarkDeleteOps) {
                ack = pauseAckBeforePublication(cursor, second);
                // Advancing to third implicitly must not promote the properties from first to third.
                cursor.clearBacklog();
                assertThat(cursor.getMarkDeletedPosition()).isEqualTo(third);
                assertThat(cursor.getProperties()).isEqualTo(Map.of("version", 1L));
                cursor.setThrottleMarkDelete(0);
                if (flushEarly && !queueFlush) {
                    cursor.flush();
                }
                cursor.readOperationStarted();
                readStarted = true;
                if (queueFlush) {
                    // Keep the flush in front of the delayed ACK and throttle the next implicit update.
                    cursor.setThrottleMarkDelete(0.001);
                    cursor.flush();
                    cursor.clearBacklog();
                    cursor.setThrottleMarkDelete(0);
                }
            }
            awaitQueuedMarkDeletes(cursor, queueFlush ? 2 : 1);
            if (flushEarly) {
                cursor.asyncClearBacklog(clear, null);
            }
            cursor.flush();
            assertThat(cursor.isDirty()).isFalse();
        } finally {
            if (readStarted) {
                cursor.readOperationCompleted();
            }
        }
        ack.get(5, TimeUnit.SECONDS);
        if (flushEarly) {
            verify(clear, Mockito.timeout(5000)).clearBacklogComplete(null);
        }
        ledger.addEntry(new byte[] {4});
        assertRecoveredCheckpoint(ledger, third, Map.of("version", 3L));
    }

    @DataProvider
    public static Object[][] clearBacklogAfterLateAck() {
        return new Object[][] {{false, true}, {true, true}, {true, false}};
    }

    @Test(dataProvider = "clearBacklogAfterLateAck", timeOut = 20000)
    public void testFlushAfterLateAckPreservesThrottledProperties(boolean clearBacklog, boolean explicit)
            throws Exception {
        ManagedLedger ledger = factory.open("flush-after-late-ack", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        Map<String, Long> latest = Map.of("version", 4L);
        AsyncCallbacks.ClearBacklogCallback clear = mock(AsyncCallbacks.ClearBacklogCallback.class);
        DeleteCallback delete = mock(DeleteCallback.class);
        FutureTask<Void> ack;
        cursor.readOperationStarted();
        try {
            synchronized (cursor.pendingMarkDeleteOps) {
                // The ACK at second takes the permit but only enters the queue after third succeeds.
                ack = pauseAckBeforePublication(cursor, second);
                if (explicit) {
                    cursor.markDelete(third, latest);
                } else {
                    cursor.clearBacklog();
                }
                assertThat(cursor.isDirty()).isTrue();
            }
            awaitQueuedMarkDelete(cursor);
            cursor.setThrottleMarkDelete(0);
            // Both operations keep the mark-delete at third and inherit the cursor properties.
            if (clearBacklog) {
                cursor.asyncClearBacklog(clear, null);
            } else {
                ledger.addEntry(new byte[] {4});
                cursor.asyncDelete(ledger.addEntry(new byte[] {5}), delete, null);
            }
            assertThat(cursor.getProperties()).isEqualTo(explicit ? latest : Map.of("version", 1L));
            cursor.flush();
            assertThat(cursor.isDirty()).isFalse();
        } finally {
            cursor.readOperationCompleted();
        }
        ack.get(5, TimeUnit.SECONDS);
        if (clearBacklog) {
            verify(clear, Mockito.timeout(5000)).clearBacklogComplete(null);
        } else {
            verify(delete, Mockito.timeout(5000)).deleteComplete(null);
        }
        // Keep third away from the ledger boundary on recovery.
        ledger.addEntry(new byte[] {6});
        assertRecoveredCheckpoint(ledger, third, explicit ? latest : Map.of("version", 3L));
    }

    @Test(timeOut = 20000)
    public void testSupersededThrottledAckPreservesQueuedProperties() throws Exception {
        ManagedLedger ledger = factory.open("superseded-throttled-ack", defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.setThrottleMarkDelete(0.001);
        Map<String, Long> queued = Map.of("version", 2L);
        Map<String, Long> latest = Map.of("version", 4L);
        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> pending;
        try {
            cursor.startCreatingNewMetadataLedger();
            pending = ManagedLedgerUtils.markDelete(cursor, second, queued);
            FutureTask<Void> ack;
            synchronized (cursor.pendingMarkDeleteOps) {
                ack = pauseAckBeforePublication(cursor, second);
                // Publish third/v4 before the older ACK can update the queued second/v2.
                cursor.markDelete(third, latest);
            }
            ack.get(5, TimeUnit.SECONDS);
            assertPendingMarkDelete(cursor, second, queued);
            assertThat(cursor.getProperties()).isEqualTo(latest);
        } finally {
            seedResponse.complete(null);
        }
        pending.get(5, TimeUnit.SECONDS);
    }

    @DataProvider
    public static Object[][] queueLatestProperties() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "queueLatestProperties", timeOut = 20000)
    public void testOvertakenFlushKeepsInheritedPropertiesFromSameSource(boolean latestQueued) throws Exception {
        ManagedLedger ledger = factory.open("overtaken-inherited-flush", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        cursor.markDelete(first, Map.of("version", 1L));
        Map<String, Long> previous = Map.of("version", 2L);
        Map<String, Long> inherited = Map.of("version", 3L);
        Map<String, Long> latest = Map.of("version", 4L);
        Future<Void> pending;
        if (latestQueued) {
            cursor.markDelete(first, previous);
        }
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.001);
        cursor.readOperationStarted();
        try {
            // Both sets of properties originate at first. The newer one can be queued or throttled.
            if (latestQueued) {
                synchronized (cursor.pendingMarkDeleteOps) {
                    pending = pauseAckBeforePublication(cursor, first);
                    cursor.clearBacklog();
                }
                awaitQueuedMarkDelete(cursor);
            } else {
                pending = ManagedLedgerUtils.markDelete(cursor, first, previous);
                cursor.markDelete(first, inherited);
                cursor.clearBacklog();
            }
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            assertThat(cursor.getProperties()).isEqualTo(latestQueued ? previous : inherited);

            Position third = ledger.addEntry(new byte[] {3});
            cursor.setThrottleMarkDelete(0);
            cursor.setThrottleMarkDelete(0.001);
            FutureTask<Void> flush;
            synchronized (cursor.pendingMarkDeleteOps) {
                flush = pauseFlushBeforeAdmission(cursor);
                assertThat(ManagedLedgerUtils.markDelete(cursor, third, latest)).isCompleted();
            }
            flush.get(5, TimeUnit.SECONDS);
            assertThat(pending.isDone()).isFalse();
        } finally {
            cursor.readOperationCompleted();
        }
        pending.get(5, TimeUnit.SECONDS);
        assertThat(cursor.isDirty()).isTrue();
        assertThat(cursor.getProperties()).isEqualTo(latest);
        // Recover before the next flush can replace the checkpoint at second with third/v4.
        assertRecoveredCheckpoint(ledger, second, inherited);
    }

    @Test(timeOut = 20000)
    public void testThrottledAckDoesNotReplaceQueuedReset() throws Exception {
        ManagedLedger ledger = factory.open("queued-reset-throttled-ack", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        Position third = ledger.addEntry(new byte[] {3});
        cursor.markDelete(first, Map.of("version", 1L));
        AsyncCallbacks.ResetCursorCallback reset = mock(AsyncCallbacks.ResetCursorCallback.class);
        Map<String, Long> resetProperties;
        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        try {
            cursor.startCreatingNewMetadataLedger();
            FutureTask<Void> ack;
            synchronized (cursor.pendingMarkDeleteOps) {
                ack = pauseAckBeforePublication(cursor, second);
                // Resetting to third queues a checkpoint at second, the same position as the ACK.
                cursor.internalResetCursor(third, reset);
                resetProperties = Map.copyOf(cursor.pendingMarkDeleteOps.getLast().properties);
            }
            ack.get(5, TimeUnit.SECONDS);
            synchronized (cursor.pendingMarkDeleteOps) {
                assertThat(cursor.pendingMarkDeleteOps.getLast().resetsCursor).isTrue();
            }
        } finally {
            seedResponse.complete(null);
        }
        verify(reset, Mockito.timeout(5000)).resetComplete(third);
        assertThat(cursor.getProperties()).isEqualTo(resetProperties);
    }

    // The caller holds pendingMarkDeleteOps so the flush stops after validation, before resolving its properties.
    private static FutureTask<Void> pauseFlushBeforeAdmission(ManagedCursorImpl cursor) {
        FutureTask<Void> flush = new FutureTask<>(cursor::flush, null);
        Thread thread = new DefaultThreadFactory("cursor-flush").newThread(flush);
        thread.start();
        Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                thread.getState() == Thread.State.BLOCKED && Arrays.stream(thread.getStackTrace())
                        .anyMatch(frame -> frame.getMethodName().equals("internalAsyncMarkDelete")));
        return flush;
    }

    @DataProvider
    public static Object[][] updateAtOriginalPosition() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "updateAtOriginalPosition", timeOut = 20000)
    public void testOvertakenFlushMustPersistMatchingPositionAndPropertiesWithEmptyQueue(
            boolean atOriginalPosition) throws Exception {
        ManagedLedger ledger = factory.open("empty-queue-overlap", defaultConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        ledger.addEntry(new byte[] {3});
        Map<String, Long> v2 = Map.of("version", 2L);
        Map<String, Long> v3 = Map.of("version", 3L);
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, v2);
        // Give the flush one permit. An ACK that overtakes it will then be throttled.
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.001);
        assertThat(cursor.getState()).isEqualTo("Open");
        long initial = cursor.cursorLedger.getLastAddConfirmed();
        Position ackPosition = atOriginalPosition ? first : second;
        FutureTask<Void> flush;
        synchronized (cursor.pendingMarkDeleteOps) {
            flush = pauseFlushBeforeAdmission(cursor);
            assertThat(ManagedLedgerUtils.markDelete(cursor, ackPosition, v3)).isCompleted();
            assertThat(cursor.pendingMarkDeleteOps).isEmpty();
            assertThat(cursor.getProperties()).isEqualTo(v3);
        }
        flush.get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                cursor.cursorLedger.getLastAddConfirmed() >= initial + 1);
        assertThat(cursor.isDirty()).isTrue();
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(ackPosition);
        assertThat(cursor.getProperties()).isEqualTo(v3);
        // Recover before the next flush can repair a mismatched checkpoint.
        @Cleanup("shutdown")
        ManagedLedgerFactory recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), ledger.getConfig()).openCursor("sub");
        assertThat(recovered.getMarkDeletedPosition()).isIn(first, ackPosition);
        assertThat(recovered.getProperties()).as("checkpoint at %s", recovered.getMarkDeletedPosition())
                .isEqualTo(ackPosition.equals(recovered.getMarkDeletedPosition()) ? v3 : v2);
    }

    @Test(dataProvider = "updateAtOriginalPosition", timeOut = 20000)
    public void testOvertakenFlushRefreshesPropertiesAcrossRolloverWithEmptyQueue(
            boolean atOriginalPosition) throws Exception {
        ManagedLedgerImpl ledger = openLedgerForFlushDuringRollover("empty-queue-rollover", 0.001);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = ledger.addEntry(new byte[] {1});
        cursor.markDelete(first, Map.of("version", 1L));
        cursor.markDelete(first, Map.of("version", 2L));
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.001);

        Position next = rollDataLedgerBeforeFlush(ledger, cursor);
        assertThat(ledger.addEntry(new byte[] {2}).getLedgerId()).isEqualTo(next.getLedgerId());

        Map<String, Long> v3 = Map.of("version", 3L);
        FutureTask<Void> flush;
        synchronized (cursor.pendingMarkDeleteOps) {
            flush = pauseFlushBeforeAdmission(cursor);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(next);
            if (atOriginalPosition) {
                // A property edit keeps the original position in lastMarkDeleteEntry.
                assertThat(cursor.putProperty("version", 3L)).isTrue();
            } else {
                // A throttled ACK publishes the position after rollover instead.
                assertThat(ManagedLedgerUtils.markDelete(cursor, next, v3)).isCompleted();
            }
            assertThat(cursor.pendingMarkDeleteOps).isEmpty();
            assertThat(cursor.getProperties()).isEqualTo(v3);
        }
        flush.get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> next.equals(cursor.getPersistentMarkDeletedPosition()));
        assertThat(cursor.getProperties()).isEqualTo(v3);
        assertRecoveredCheckpoint(ledger, next, v3);
    }

    @Test(timeOut = 20000)
    void cursorLedgerSeedAndMetadataUseTheSameCheckpoint() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cursor_ledger_switch_checkpoint", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        Position checkpoint = ledger.addEntry("entry-1".getBytes(Encoding));
        Position next = ledger.addEntry("entry-2".getBytes(Encoding));
        cursor.markDelete(checkpoint, Map.of("property", 1L));

        Set<Long> existingLedgerIds = Set.copyOf(bkc.getLedgers());
        CompletableFuture<Void> seedResponse = bkc.addEntryResponseGate();
        CompletableFuture<Void> queuedMarkDelete = new CompletableFuture<>();
        try {
            cursor.startCreatingNewMetadataLedger();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> bkc.getLedgerMap().values().stream()
                    .anyMatch(handle -> !existingLedgerIds.contains(handle.getId())
                            && handle.getLastAddConfirmed() >= 0));
            cursor.asyncMarkDelete(next, Map.of("property", 3L), new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    queuedMarkDelete.complete(null);
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    queuedMarkDelete.completeExceptionally(exception);
                }
            }, null);
            assertTrue(cursor.putProperty("property", 2L));
        } finally {
            seedResponse.complete(null);
        }

        queuedMarkDelete.get(5, TimeUnit.SECONDS);
        PositionInfo seed = new PositionInfo();
        seed.parseFrom(cursor.cursorLedger.readEntries(0, 0).nextElement().getEntry());
        assertEquals(seed.getLedgerId(), checkpoint.getLedgerId());
        assertEquals(seed.getEntryId(), checkpoint.getEntryId());
        assertEquals(seed.getPropertiesCount(), 1);
        assertEquals(seed.getPropertyAt(0).getValue(), 1L);
        ManagedCursorInfo metadata = readCursorInfo(ledger, "cursor");
        assertEquals(metadata.getCursorsLedgerId(), cursor.getCursorLedger());
        assertEquals(metadata.getMarkDeleteLedgerId(), seed.getLedgerId());
        assertEquals(metadata.getMarkDeleteEntryId(), seed.getEntryId());
        assertEquals(metadata.getPropertiesCount(), 1);
        assertEquals(metadata.getPropertyAt(0).getName(), seed.getPropertyAt(0).getName());
        assertEquals(metadata.getPropertyAt(0).getValue(), seed.getPropertyAt(0).getValue());
        // putProperty came after the queued mark-delete, so it applies to the queued entry too, as it would to a
        // mark-delete that had been persisted right away
        assertEquals(cursor.getProperties(), Map.of("property", 2L));
    }

    /**
     * Regression test for https://github.com/apache/pulsar/issues/26483 : when the cursor ledger
     * cannot be opened with a non-recoverable BookKeeper error, the cursor is rebuilt from the
     * metadata-store snapshot. The properties saved in that snapshot (e.g. the compacted-topic
     * ledger pointer or the replicated-subscription marker) must survive the rollback instead
     * of being durably overwritten with an empty map.
     */
    @Test(timeOut = 20000)
    void recoverCursorPropertiesWhenCursorLedgerCannotBeOpened() throws Exception {
        String ledgerName = "recover_cursor_properties_open_failure";
        ManagedLedgerConfig config = defaultConfig();
        // Force a cursor-ledger rollover on the second persist, so that the metadata-store
        // snapshot ends up carrying the cursor properties together with a live cursor ledger id.
        config.setMetadataMaxEntriesPerLedger(1);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursor c1 = ml.openCursor("c1");
        Position p1 = ml.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ml.addEntry("entry-2".getBytes(Encoding));
        // Leave the last entry unacknowledged, so the data ledger is not fully consumed after the
        // rollback and does not get trimmed (which would advance the mark-delete position).
        ml.addEntry("entry-3".getBytes(Encoding));

        Map<String, Long> properties = Map.of("CompactedTopicLedger", 5L);
        c1.markDelete(p1, properties);
        c1.markDelete(p2, properties);

        // Wait until the rollover has snapshotted position and properties into the metadata store.
        // The snapshot must be pinned to the p2 mark-delete: the conditions would otherwise also
        // match the earlier p1 snapshot, because the p2 rollover's metadata-store update completes
        // asynchronously after the mark-delete itself.
        AtomicReference<ManagedCursorInfo> snapshotRef = new AtomicReference<>();
        Awaitility.await().untilAsserted(() -> {
            snapshotRef.set(readCursorInfo(ml, "c1"));
            assertEquals(snapshotRef.get().getPropertiesCount(), 1);
            assertNotEquals(snapshotRef.get().getCursorsLedgerId(), -1L);
            assertEquals(snapshotRef.get().getMarkDeleteLedgerId(), p2.getLedgerId());
            assertEquals(snapshotRef.get().getMarkDeleteEntryId(), p2.getEntryId());
        });
        ManagedCursorInfo snapshot = snapshotRef.get();
        assertEquals(snapshot.getPropertyAt(0).getName(), "CompactedTopicLedger");
        assertEquals(snapshot.getPropertyAt(0).getValue(), 5L);

        // Delete the cursor ledger out from under the broker: reopening the cursor will fail to
        // open it with a non-recoverable error and must fall back to the metadata-store snapshot.
        bkc.getLedgerMap().remove(snapshot.getCursorsLedgerId());

        // Reopen
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open(ledgerName, config);
        c1 = reopened.openCursor("c1");

        // The cursor was rolled back to the snapshotted position...
        assertEquals(c1.getMarkDeletedPosition(), p2);
        // ... and the properties were preserved instead of being wiped out
        assertEquals(c1.getProperties().get("CompactedTopicLedger"), 5L);

        // The recovery re-persisted the cursor info: the properties must still be there durably
        ManagedCursorInfo recoveredInfo = readCursorInfo(reopened, "c1");
        assertEquals(recoveredInfo.getPropertiesCount(), 1);
        assertEquals(recoveredInfo.getPropertyAt(0).getName(), "CompactedTopicLedger");
        assertEquals(recoveredInfo.getPropertyAt(0).getValue(), 5L);
    }

    /**
     * Same regression as {@link #recoverCursorPropertiesWhenCursorLedgerCannotBeOpened()}, for the
     * empty-cursor-ledger recovery path: the properties snapshotted in the metadata store must be
     * restored when the cursor ledger turns out to have no entries.
     */
    @Test(timeOut = 20000)
    void recoverCursorPropertiesWhenCursorLedgerIsEmpty() throws Exception {
        String ledgerName = "recover_cursor_properties_empty_ledger";

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ml.openCursor("cursor");

        ml.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ml.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ml.addEntry("entry-3".getBytes(Encoding));
        // Keep p3 from being the last entry, so marking it deleted doesn't move the cursor to the next ledger
        ml.addEntry("entry-4".getBytes(Encoding));

        Map<String, Long> properties = Map.of("CompactedTopicLedger", 5L);
        cursor.markDelete(p2, properties);
        // Do graceful close so the snapshot (with the properties) is forced
        ml.close();

        // Re-open
        ManagedLedgerImpl mlReopened = (ManagedLedgerImpl) factory.open(ledgerName,
                initManagedLedgerConfig(defaultConfig()));
        cursor = mlReopened.openCursor("cursor");
        cursor.markDelete(p3, properties);

        // Wait until the new cursor ledger is recorded in the metadata-store snapshot.
        Awaitility.await().untilAsserted(() ->
                assertNotEquals(readCursorInfo(mlReopened, "cursor").getCursorsLedgerId(), -1L));

        // Force-reopen so the recovery will be forced to read from the (empty) ledger
        bkc.returnEmptyLedgerAfter(1);
        ManagedLedgerFactoryConfig conf = new ManagedLedgerFactoryConfig();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc, conf);
        ManagedLedgerImpl mlAfterFailure = (ManagedLedgerImpl) factory2.open(ledgerName, defaultConfig());
        cursor = mlAfterFailure.openCursor("cursor");

        // Cursor was rolled back to p2 because of the ledger recovery failure
        assertEquals(cursor.getMarkDeletedPosition(), p2);
        // ... and the properties were preserved instead of being wiped out
        assertEquals(cursor.getProperties().get("CompactedTopicLedger"), 5L);
        // the recovery re-persisted them into the metadata store as well
        ManagedCursorInfo recoveredInfo = readCursorInfo(mlAfterFailure, "cursor");
        assertEquals(recoveredInfo.getPropertiesCount(), 1);
        assertEquals(recoveredInfo.getPropertyAt(0).getName(), "CompactedTopicLedger");
        assertEquals(recoveredInfo.getPropertyAt(0).getValue(), 5L);
    }

    /**
     * Same regression as {@link #recoverCursorPropertiesWhenCursorLedgerCannotBeOpened()}, for the
     * path where the cursor ledger can be opened but reading its last entry fails with a
     * non-recoverable BookKeeper error.
     */
    @Test(timeOut = 20000)
    void recoverCursorPropertiesWhenCursorLedgerReadFails() throws Exception {
        String ledgerName = "recover_cursor_properties_read_failure";
        ManagedLedgerConfig config = defaultConfig();
        // Force a cursor-ledger rollover on the second persist, so that the metadata-store
        // snapshot ends up carrying the cursor properties together with a live cursor ledger id.
        config.setMetadataMaxEntriesPerLedger(1);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        // Leave the last entry unacknowledged, so the data ledger is not fully consumed after the
        // rollback and does not get trimmed (which would advance the mark-delete position).
        ledger.addEntry("entry-3".getBytes(Encoding));

        Map<String, Long> properties = Map.of("CompactedTopicLedger", 5L);
        c1.markDelete(p1, properties);
        c1.markDelete(p2, properties);

        // Pin the snapshot to the p2 mark-delete inside the retry loop: the conditions would
        // otherwise also match the earlier p1 snapshot, since the p2 rollover's metadata-store
        // update completes asynchronously after the mark-delete itself.
        AtomicReference<ManagedCursorInfo> snapshotRef = new AtomicReference<>();
        Awaitility.await().untilAsserted(() -> {
            snapshotRef.set(readCursorInfo(ledger, "c1"));
            assertEquals(snapshotRef.get().getPropertiesCount(), 1);
            assertNotEquals(snapshotRef.get().getCursorsLedgerId(), -1L);
            assertEquals(snapshotRef.get().getMarkDeleteLedgerId(), p2.getLedgerId());
            assertEquals(snapshotRef.get().getMarkDeleteEntryId(), p2.getEntryId());
        });
        ManagedCursorInfo info = snapshotRef.get();

        // The next BookKeeper operation (opening the cursor ledger) succeeds, the one after
        // (reading its last entry) fails with a non-recoverable error.
        bkc.failAfter(1, BKException.Code.ReadException);

        MutableBoolean recovered = new MutableBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);
        c1.recoverFromLedger(info, new VoidCallback() {
            @Override
            public void operationComplete() {
                recovered.setValue(true);
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                latch.countDown();
            }
        });
        latch.await();
        assertTrue(recovered.booleanValue());

        // The cursor was rolled back to the snapshotted position with the properties preserved
        assertEquals(c1.getMarkDeletedPosition(), p2);
        assertEquals(c1.getProperties().get("CompactedTopicLedger"), 5L);
        // the recovery re-persisted them into the metadata store as well
        ManagedCursorInfo recoveredInfo = readCursorInfo(ledger, "c1");
        assertEquals(recoveredInfo.getPropertiesCount(), 1);
        assertEquals(recoveredInfo.getPropertyAt(0).getName(), "CompactedTopicLedger");
        assertEquals(recoveredInfo.getPropertyAt(0).getValue(), 5L);
    }

    /**
     * Guards the sibling recovery branch that already worked before the #26483 fix: a cursor
     * recovered from a gracefully-closed snapshot ({@code cursorsLedgerId == -1}) must restore
     * the properties persisted in the snapshot. Since the fix, this branch and the error paths
     * share the recoverProperties() decode, so this also protects that shared code.
     */
    @Test(timeOut = 20000)
    void recoverCursorPropertiesFromClosedSnapshot() throws Exception {
        String ledgerName = "recover_cursor_properties_closed_snapshot";
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ml.openCursor("c1");
        Position p1 = ml.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ml.addEntry("entry-2".getBytes(Encoding));
        // Leave the last entry unacknowledged, so the data ledger is not fully consumed and does
        // not get trimmed (which would advance the mark-delete position).
        ml.addEntry("entry-3".getBytes(Encoding));

        Map<String, Long> properties = Map.of("CompactedTopicLedger", 5L);
        cursor.markDelete(p1, properties);
        cursor.markDelete(p2, properties);
        // Graceful close: the snapshot is persisted in the cursorsLedgerId == -1 form
        ml.close();

        // Re-open: the cursor is recovered from the closed snapshot in the metadata store
        ManagedLedgerImpl mlReopened = (ManagedLedgerImpl) factory.open(ledgerName,
                initManagedLedgerConfig(defaultConfig()));
        cursor = mlReopened.openCursor("c1");

        assertEquals(cursor.getMarkDeletedPosition(), p2);
        assertEquals(cursor.getProperties().get("CompactedTopicLedger"), 5L);
    }

    /**
     * Backward-compatibility guard for the #26483 fix: when the metadata-store snapshot carries no
     * properties, a failed cursor-ledger recovery must not invent any, neither in memory nor in the
     * re-persisted cursor info.
     */
    @Test(timeOut = 20000)
    void recoverNoCursorPropertiesWhenSnapshotHasNone() throws Exception {
        String ledgerName = "recover_no_cursor_properties";
        ManagedLedgerConfig config = defaultConfig();
        config.setMetadataMaxEntriesPerLedger(1);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursor c1 = ml.openCursor("c1");
        Position p1 = ml.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ml.addEntry("entry-2".getBytes(Encoding));
        // Leave the last entry unacknowledged, so the data ledger is not fully consumed after the
        // rollback and does not get trimmed (which would advance the mark-delete position).
        ml.addEntry("entry-3".getBytes(Encoding));

        // No properties on any mark-delete.
        c1.markDelete(p1);
        c1.markDelete(p2);

        // Wait until the rollover has snapshotted the (property-less) state into the metadata store,
        // pinned to the p2 mark-delete so the wait cannot match the earlier p1 snapshot and the
        // ledger deleted below is the one referenced by the final snapshot.
        AtomicReference<ManagedCursorInfo> snapshotRef = new AtomicReference<>();
        Awaitility.await().untilAsserted(() -> {
            snapshotRef.set(readCursorInfo(ml, "c1"));
            assertNotEquals(snapshotRef.get().getCursorsLedgerId(), -1L);
            assertEquals(snapshotRef.get().getPropertiesCount(), 0);
            assertEquals(snapshotRef.get().getMarkDeleteLedgerId(), p2.getLedgerId());
            assertEquals(snapshotRef.get().getMarkDeleteEntryId(), p2.getEntryId());
        });

        // Delete the cursor ledger so that reopening falls back to the metadata-store snapshot.
        bkc.getLedgerMap().remove(snapshotRef.get().getCursorsLedgerId());

        // Reopen
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open(ledgerName, config);
        c1 = reopened.openCursor("c1");

        assertEquals(c1.getMarkDeletedPosition(), p2);
        assertTrue(c1.getProperties().isEmpty());
        assertEquals(readCursorInfo(reopened, "c1").getPropertiesCount(), 0);
    }

    @Test(timeOut = 20000)
    void errorRecoveringCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        Position p1 = ledger.addEntry("entry".getBytes());
        ledger.addEntry("entry".getBytes());
        ManagedCursor c1 = ledger.openCursor("c1");
        Position p3 = ledger.addEntry("entry".getBytes());

        assertEquals(c1.getReadPosition(), p3);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(3, BKException.Code.LedgerRecoveryException);

        ledger = factory2.open("my_test_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");

        // Verify the ManagedCursor was rewind back to the snapshotted position
        assertEquals(c1.getReadPosition(), p3);
    }

    @Test(timeOut = 20000)
    void errorRecoveringCursor2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("c1");

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(4, BKException.Code.MetadataVersionException);
        ledger = factory2.open("my_test_ledger", defaultConfig());
        ManagedCursor cursor = ledger.openCursor("c1");
        Position position = ledger.addEntry("test".getBytes());
        // Make persist zk fail once.
        AtomicInteger persistZKTimes = new AtomicInteger();
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("mock ex"), (type, path) -> {
            if (FaultInjectionMetadataStore.OperationType.PUT.equals(type)
                    && path.equals("/managed-ledgers/my_test_ledger/c1")) {
                if (persistZKTimes.incrementAndGet() == 1) {
                    return true;
                }
            }
            return false;
        });
        try {
            cursor.markDelete(position);
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test(timeOut = 20000)
    void errorRecoveringCursor3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        Position p1 = ledger.addEntry("entry".getBytes());
        ledger.addEntry("entry".getBytes());
        ManagedCursor c1 = ledger.openCursor("c1");
        Position p3 = ledger.addEntry("entry".getBytes());

        assertEquals(c1.getReadPosition(), p3);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(4, BKException.Code.ReadException);

        ledger = factory2.open("my_test_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");

        // Verify the ManagedCursor was rewind back to the snapshotted position
        assertEquals(c1.getReadPosition(), p3);
    }

    @Test(timeOut = 20000)
    void testSingleDelete() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(3));
        ManagedCursor cursor = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry1".getBytes());
        Position p2 = ledger.addEntry("entry2".getBytes());
        Position p3 = ledger.addEntry("entry3".getBytes());
        Position p4 = ledger.addEntry("entry4".getBytes());
        Position p5 = ledger.addEntry("entry5".getBytes());
        Position p6 = ledger.addEntry("entry6".getBytes());

        Position p0 = cursor.getMarkDeletedPosition();

        cursor.delete(p4);
        assertEquals(cursor.getMarkDeletedPosition(), p0);

        cursor.delete(p1);
        assertEquals(cursor.getMarkDeletedPosition(), p1);

        cursor.delete(p3);

        // Delete will silently succeed
        cursor.delete(p3);
        assertEquals(cursor.getMarkDeletedPosition(), p1);

        cursor.delete(p2);
        assertEquals(cursor.getMarkDeletedPosition(), p4);

        cursor.delete(p5);
        assertEquals(cursor.getMarkDeletedPosition(), p5);

        cursor.close();
        try {
            cursor.delete(p6);
        } catch (ManagedLedgerException e) {
            // Ok
        }
    }

    @Test(timeOut = 20000)
    void testGroupedDeleteAcrossLedgerBoundaries() throws Exception {
        ManagedLedger ledger = factory.open("grouped_delete_boundaries",
                defaultConfig().setMaxEntriesPerLedger(3));
        ManagedCursor cursor = ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        assertEquals(positions.get(3).getEntryId(), 0L);
        assertEquals(positions.get(6).getEntryId(), 0L);
        Position initialMarkDelete = cursor.getMarkDeletedPosition();
        cursor.delete(initialMarkDelete);
        cursor.delete(List.of(positions.get(3), positions.get(7), positions.get(1)));
        assertEquals(cursor.getMarkDeletedPosition(), initialMarkDelete);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 6L);

        cursor.delete(List.of(positions.get(8), positions.get(0), positions.get(2), positions.get(4),
                positions.get(5), positions.get(6), positions.get(3)));
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(8));
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 0L);
        cursor.close();
        cursor = ledger.openCursor("c1");
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(8));
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 0L);
    }

    @Test(timeOut = 20000)
    void testIndividualDeleteNegativeEntryAcrossLedgers() throws Exception {
        ManagedLedger ledger = factory.open("delete_negative_entry",
                defaultConfig().setMaxEntriesPerLedger(3));
        ManagedCursor cursor = ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        assertEquals(positions.get(3).getEntryId(), 0L);
        Position initialMarkDelete = cursor.getMarkDeletedPosition();
        Position beforeSecondLedger = PositionFactory.create(positions.get(3).getLedgerId(), -1);
        cursor.delete(beforeSecondLedger);
        // A negative entry marker must not delete the real entries on either side of the boundary.
        assertFalse(cursor.isMessageDeleted(positions.get(2)));
        assertFalse(cursor.isMessageDeleted(positions.get(3)));
        assertEquals(cursor.getMarkDeletedPosition(), initialMarkDelete);

        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    void testFilteringReadEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(3));
        ManagedCursor cursor = ledger.openCursor("c1");

        /* Position p1 = */ledger.addEntry("entry1".getBytes());
        /* Position p2 = */ledger.addEntry("entry2".getBytes());
        /* Position p3 = */ledger.addEntry("entry3".getBytes());
        /* Position p4 = */ledger.addEntry("entry4".getBytes());
        Position p5 = ledger.addEntry("entry5".getBytes());
        /* Position p6 = */ledger.addEntry("entry6".getBytes());

        assertEquals(cursor.getNumberOfEntries(), 6);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 6);

        List<Entry> entries = cursor.readEntries(3);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);

        assertEquals(cursor.getNumberOfEntries(), 3);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 6);

        log.info().attr("position", p5).log("Deleting position");
        cursor.delete(p5);

        assertEquals(cursor.getNumberOfEntries(), 2);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 5);

        entries = cursor.readEntries(3);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);
        assertEquals(cursor.getNumberOfEntries(), 0);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 5);
    }

    @Test(timeOut = 20000)
    void testReadingAllFilteredEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(3));
        ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");

        ledger.addEntry("entry1".getBytes());
        Position p2 = ledger.addEntry("entry2".getBytes());
        Position p3 = ledger.addEntry("entry3".getBytes());
        Position p4 = ledger.addEntry("entry4".getBytes());
        Position p5 = ledger.addEntry("entry5".getBytes());

        c2.readEntries(1).get(0).release();
        c2.delete(p2);
        c2.delete(p3);

        List<Entry> entries = c2.readEntries(2);
        assertEquals(entries.size(), 2);
        assertEquals(entries.get(0).getPosition(), p4);
        assertEquals(entries.get(1).getPosition(), p5);
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    void testCountingWithDeletedEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry1".getBytes());
        /* Position p2 = */ledger.addEntry("entry2".getBytes());
        /* Position p3 = */ledger.addEntry("entry3".getBytes());
        /* Position p4 = */ledger.addEntry("entry4".getBytes());
        Position p5 = ledger.addEntry("entry5".getBytes());
        Position p6 = ledger.addEntry("entry6".getBytes());
        Position p7 = ledger.addEntry("entry7".getBytes());
        Position p8 = ledger.addEntry("entry8".getBytes());

        assertEquals(cursor.getNumberOfEntries(), 8);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 8);

        cursor.delete(p8);
        assertEquals(cursor.getNumberOfEntries(), 7);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 7);

        cursor.delete(p1);
        assertEquals(cursor.getNumberOfEntries(), 6);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 6);

        cursor.delete(p7);
        cursor.delete(p6);
        cursor.delete(p5);
        assertEquals(cursor.getNumberOfEntries(), 3);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 3);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testMarkDeleteTwice(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig()
                .setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry1".getBytes());
        cursor.markDelete(p1);
        cursor.markDelete(p1);

        assertEquals(cursor.getMarkDeletedPosition(), p1);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testSkipEntries(boolean useOpenRangeSet) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", defaultConfig()
                .setMaxEntriesPerLedger(2));
        Position pos;

        ManagedCursor c1 = ledger.openCursor("c1");

        // test skip on empty ledger
        pos = c1.getReadPosition();
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getReadPosition(), pos);

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        // Wait new empty ledger created completely.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgers.size(), 2);
        });

        // skip entries in same ledger
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getNumberOfEntries(), 1);

        // skip entries until end of ledger
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getReadPosition(), PositionFactory.create(ledger.currentLedger.getId(), 0));
        assertThat(c1.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(ledger.ledgers.lastKey(), -1));

        // skip entries across ledgers
        for (int i = 0; i < 6; i++) {
            ledger.addEntry("dummy-entry".getBytes(Encoding));
        }

        // Wait new empty ledger created completely.
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfo().size()).isEqualTo(4));

        c1.skipEntries(5, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getNumberOfEntries(), 1);

        // skip more than the current set of entries
        c1.skipEntries(10, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertFalse(c1.hasMoreEntries());
        // We can not check the ledger id because a cursor leger can be created.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(c1.getReadPosition().getEntryId(), 0);
        });
        assertThat(c1.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(ledger.ledgers.lastKey(), -1));
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testSkipEntriesWithIndividualDeletedMessages(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testSkipEntriesWithIndividualDeletedMessages", defaultConfig()
                .setMaxEntriesPerLedger(5));
        ManagedCursor c1 = ledger.openCursor("c1");

        Position pos1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position pos2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position pos3 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position pos4 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        Position pos5 = ledger.addEntry("dummy-entry-5".getBytes(Encoding));

        // Wait until a new ledger is created after the previous one has been closed.
        // This happens because maxEntriesPerLedger is set to 5, so a new ledger is opened after every 5 entries.
        Awaitility.await().untilAsserted(() -> {
            assertTrue(ledger.getLedgersInfo().lastEntry().getKey() > pos5.getLedgerId());
        });

        // delete individual messages
        c1.delete(pos2);
        c1.delete(pos4);

        c1.skipEntries(3, IndividualDeletedEntries.Exclude);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getReadPosition(), PositionFactory.create(pos5.getLedgerId() + 1, 0));
        assertEquals(c1.getMarkDeletedPosition(), PositionFactory.create(pos5.getLedgerId() + 1, -1));

        Position pos6 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position pos7 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position pos8 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        Position pos9 = ledger.addEntry("dummy-entry-4".getBytes(Encoding));
        Position pos10 = ledger.addEntry("dummy-entry-5".getBytes(Encoding));

        // Wait until a new ledger is created after the previous one has been closed.
        // This happens because maxEntriesPerLedger is set to 5, so a new ledger is opened after every 5 entries.
        Awaitility.await().untilAsserted(() -> {
            assertTrue(ledger.getLedgersInfo().lastEntry().getKey() > pos10.getLedgerId());
        });

        c1.delete(pos7);
        c1.delete(pos9);

        c1.skipEntries(4, IndividualDeletedEntries.Include);
        assertEquals(c1.getNumberOfEntries(), 1);
        assertEquals(c1.getReadPosition(), pos10);
        assertEquals(c1.getMarkDeletedPosition(), pos9);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testClearBacklog(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig()
                .setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ManagedCursor c2 = ledger.openCursor("c2");
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ManagedCursor c3 = ledger.openCursor("c3");
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        assertEquals(c1.getNumberOfEntries(), 3);
        assertTrue(c1.hasMoreEntries());

        c1.clearBacklog();
        c3.clearBacklog();

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertFalse(c1.hasMoreEntries());

        assertEquals(c2.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c2.getNumberOfEntries(), 2);
        assertTrue(c2.hasMoreEntries());

        assertEquals(c3.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c3.getNumberOfEntries(), 0);
        assertFalse(c3.hasMoreEntries());

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        c1 = ledger.openCursor("c1");
        c2 = ledger.openCursor("c2");
        c3 = ledger.openCursor("c3");

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertFalse(c1.hasMoreEntries());

        assertEquals(c2.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c2.getNumberOfEntries(), 2);
        assertTrue(c2.hasMoreEntries());

        assertEquals(c3.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c3.getNumberOfEntries(), 0);
        assertFalse(c3.hasMoreEntries());
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testRateLimitMarkDelete(boolean useOpenRangeSet) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setThrottleMarkDelete(1); // Throttle to 1/s
        ManagedLedger ledger = factory.open("my_test_ledger", config);

        ManagedCursor c1 = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("dummy-entry-3".getBytes(Encoding));

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        c1.markDelete(p1);
        c1.markDelete(p2);
        c1.markDelete(p3);

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);

        // Re-open to recover from storage
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", defaultConfig());

        c1 = ledger.openCursor("c1");

        // Only the 1st mark-delete was persisted
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void deleteSingleMessageTwice(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig());

        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("entry-4".getBytes(Encoding));

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 4);
        assertEquals(c1.getNumberOfEntries(), 4);

        c1.delete(p1);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        assertEquals(c1.getNumberOfEntries(), 3);
        assertEquals(c1.getMarkDeletedPosition(), p1);
        assertEquals(c1.getReadPosition(), p2);

        // Should have not effect since p1 is already deleted
        c1.delete(p1);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 3);
        assertEquals(c1.getNumberOfEntries(), 3);
        assertEquals(c1.getMarkDeletedPosition(), p1);
        assertEquals(c1.getReadPosition(), p2);

        c1.delete(p2);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c1.getNumberOfEntries(), 2);
        assertEquals(c1.getMarkDeletedPosition(), p2);
        assertEquals(c1.getReadPosition(), p3);

        // Should have not effect since p2 is already deleted
        c1.delete(p2);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 2);
        assertEquals(c1.getNumberOfEntries(), 2);
        assertEquals(c1.getMarkDeletedPosition(), p2);
        assertEquals(c1.getReadPosition(), p3);

        c1.delete(p3);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 1);
        assertEquals(c1.getNumberOfEntries(), 1);
        assertEquals(c1.getMarkDeletedPosition(), p3);
        assertEquals(c1.getReadPosition(), p4);

        // Should have not effect since p3 is already deleted
        c1.delete(p3);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 1);
        assertEquals(c1.getNumberOfEntries(), 1);
        assertEquals(c1.getMarkDeletedPosition(), p3);
        assertEquals(c1.getReadPosition(), p4);

        c1.delete(p4);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getMarkDeletedPosition(), p4);
        assertEquals(c1.getReadPosition(), p4.getNext());

        // Should have not effect since p4 is already deleted
        c1.delete(p4);
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(c1.getNumberOfEntries(), 0);
        assertEquals(c1.getMarkDeletedPosition(), p4);
        assertEquals(c1.getReadPosition(), p4.getNext());
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogAccountsForIndividuallyDeletedMessages(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig()

                        .setMaxEntriesPerLedger(2));

        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));

        assertTrue(c1.hasBacklog());
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p1);
        c1.delete(p3);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p2);
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogReturnsFalseForEmptyAndCaughtUpCursor(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_empty_caught_up_" + useOpenRangeSet,
                defaultConfig());

        ManagedCursor c1 = ledger.openCursor("c1");

        assertHasBacklogMatchesBacklogCounts(c1);

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.markDelete(p1);
        assertHasBacklogMatchesBacklogCounts(c1);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogTracksEntriesAcrossLedgerRollovers(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_across_ledgers_" + useOpenRangeSet,
                defaultConfig()

                        .setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));

        c1.markDelete(p1);
        c1.delete(p3);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p2);
        assertHasBacklogMatchesBacklogCounts(c1);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogAccountsForPartiallyDeletedBatchEntries(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_partial_batch_" + useOpenRangeSet,
                defaultConfig());

        ManagedCursor c1 = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));

        deleteBatchIndex(c1, p1, 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(8)));
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 1);

        deleteBatchIndex(c1, p1, 10, Lists.newArrayList(new IntRange().setStart(9).setEnd(9)));
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogSkipsDeletedRangesThroughLastPosition(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_deleted_range_through_last_" + useOpenRangeSet,
                defaultConfig()

                        .setMaxEntriesPerLedger(10));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));

        c1.markDelete(p1);
        // Exercise the hasBacklog() branch that skips a deleted range through the last position.
        c1.getIndividuallyDeletedMessagesSet().addOpenClosed(
                p1.getLedgerId(), p1.getEntryId(), p3.getLedgerId(), p3.getEntryId());

        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
        assertFalse(c1.hasBacklog());
        assertFalse(c1.hasBacklog(true));
        assertTrue(c1.getIndividuallyDeletedMessagesSet().contains(p2.getLedgerId(), p2.getEntryId()));
        assertTrue(c1.getIndividuallyDeletedMessagesSet().contains(p3.getLedgerId(), p3.getEntryId()));
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogFalseFallsBackToPreciseBacklogWhenCounterIsNegative(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_negative_counter_" + useOpenRangeSet,
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));

        c1.messagesConsumedCounter = ((ManagedLedgerImpl) ledger).getEntriesAddedCounter() + 1;
        assertEquals(c1.getNumberOfEntriesInBacklog(false), c1.getNumberOfEntriesInBacklog(true));
        assertTrue(c1.hasBacklog(false));
        assertHasBacklogMatchesPreciseBacklogCount(c1);

        c1.markDelete(p2);
        c1.messagesConsumedCounter = ((ManagedLedgerImpl) ledger).getEntriesAddedCounter() + 1;
        assertEquals(c1.getNumberOfEntriesInBacklog(false), c1.getNumberOfEntriesInBacklog(true));
        assertFalse(c1.hasBacklog(false));
        assertHasBacklogMatchesPreciseBacklogCount(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogReturnsFalseWhenMarkDeletePositionIsNotInitialized(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_uninitialized_mark_delete_" + useOpenRangeSet,
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-1".getBytes(Encoding));

        c1.markDeletePosition = null;
        assertFalse(c1.hasBacklog());
        assertFalse(c1.hasBacklog(true));
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogMatchesBacklogCountsThroughMixedAcknowledgements(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_mixed_acks_" + useOpenRangeSet,
                defaultConfig()

                        .setMaxEntriesPerLedger(2));

        ManagedCursor c1 = ledger.openCursor("c1");
        assertHasBacklogMatchesBacklogCounts(c1);

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("entry-4".getBytes(Encoding));
        Position p5 = ledger.addEntry("entry-5".getBytes(Encoding));
        Position p6 = ledger.addEntry("entry-6".getBytes(Encoding));
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p2);
        c1.delete(p4);
        c1.delete(p6);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.markDelete(p1);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p5);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p3);
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogMatchesBacklogCountsAfterResetCursor(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("has_backlog_reset_" + useOpenRangeSet,
                defaultConfig()

                        .setMaxEntriesPerLedger(2));

        ManagedCursor c1 = ledger.openCursor("c1");
        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("entry-4".getBytes(Encoding));

        c1.markDelete(p4);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.resetCursor(p2);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p3);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p2);
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p4);
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);

        c1.resetCursor(p1);
        assertHasBacklogMatchesBacklogCounts(c1);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void hasBacklogMatchesBacklogCountsAfterCursorRecovery(boolean useOpenRangeSet) throws Exception {
        String ledgerName = "has_backlog_recovery_" + useOpenRangeSet;
        ManagedLedgerConfig config = defaultConfig()

                .setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open(ledgerName, config);
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));
        Position p4 = ledger.addEntry("entry-4".getBytes(Encoding));

        c1.delete(p1);
        c1.delete(p3);
        assertHasBacklogMatchesBacklogCounts(c1);

        ledger.close();
        ledger = factory.open(ledgerName, config);
        c1 = ledger.openCursor("c1");
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p2);
        assertHasBacklogMatchesBacklogCounts(c1);

        ledger.close();
        ledger = factory.open(ledgerName, config);
        c1 = ledger.openCursor("c1");
        assertHasBacklogMatchesBacklogCounts(c1);

        c1.delete(p4);
        assertHasBacklogMatchesBacklogCounts(c1);
        assertEquals(c1.getNumberOfEntriesInBacklog(true), 0);
    }

    @DataProvider(name = "cursorStateSequences")
    public Object[][] cursorStateSequences() {
        return new Object[][]{
                {false, false, 0x5EEDL, 1},
                {false, true, 0xBACC10CL, 3},
                {true, false, 0xC0FFEE42L, 7},
                {true, true, 0x1234ABCDL, 64}
        };
    }

    @Test(dataProvider = "cursorStateSequences", timeOut = 120000)
    public void testCursorStateAgainstEntryModel(boolean persistAsLongArray, boolean multipleEntriesEnabled,
                                                 long seed, int entriesPerLedger) throws Exception {
        String name = "tenant/ns/persistent/reset-model-" + persistAsLongArray
                + "-" + multipleEntriesEnabled + "-" + seed;
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(entriesPerLedger)
                .setPersistIndividualAckAsLongArray(persistAsLongArray)
                // Keep nonempty ACK ranges in the cursor ledger so reopen exercises the configured format.
                .setMaxUnackedRangesToPersistInMetadataStore(0)
                // Random resets can revisit any entry, including entries acknowledged before rollover.
                .setRetentionTime(-1, TimeUnit.MILLISECONDS)
                .setRetentionSizeInMB(-1);
        config.setPersistentUnackedRangesWithMultipleEntriesEnabled(multipleEntriesEnabled);
        ManagedLedger ledger = factory.open(name, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        EntryModel model = new EntryModel();
        Random random = new Random(seed);
        List<String> history = new ArrayList<>();
        int step = -1;
        try {
            history.add("empty initial state");
            assertStateAndReadAll(cursor, model, random, cursorStateContext(seed, step));
            appendEntries(ledger, model, 24);
            history.add("append initial 24 entries");
            assertStateAndReadAll(cursor, model, random, cursorStateContext(seed, step));
            for (step = 0; step < 160; step++) {
                int choice = random.nextInt(100);
                if (choice < 35) {
                    int count = 1 + random.nextInt(4);
                    history.add("append " + count);
                    appendEntries(ledger, model, count);
                } else if (choice < 65) {
                    List<Position> acknowledgements = new ArrayList<>();
                    List<Integer> indexes = new ArrayList<>();
                    int start = random.nextInt(model.size());
                    int count = 1 + random.nextInt(8);
                    for (int i = 0; i < count; i++) {
                        // Consecutive entries build ranges, and repeating the first position checks idempotence.
                        int index = Math.min(start + i, model.size() - 1);
                        indexes.add(index);
                        acknowledgements.add(model.positions.get(index));
                    }
                    indexes.add(start);
                    acknowledgements.add(model.positions.get(start));
                    history.add("individual ACK " + indexes);
                    cursor.delete(acknowledgements);
                    indexes.forEach(index -> model.acknowledged.set(index, true));
                } else if (choice < 80) {
                    int firstAllowed = model.acknowledgedPrefix();
                    if (firstAllowed == model.size()) {
                        // After rollover the mark-delete position can be nextLedgerId:-1.
                        // Re-ACKing the old ledger's last entry would be an invalid backward mark-delete.
                        history.add("append after all entries acknowledged");
                        appendEntries(ledger, model, 1);
                    } else {
                        int index = firstAllowed + random.nextInt(model.size() - firstAllowed);
                        history.add("cumulative ACK " + index);
                        cursor.markDelete(model.positions.get(index));
                        for (int i = 0; i <= index; i++) {
                            model.acknowledged.set(i, true);
                        }
                    }
                } else if (choice < 96) {
                    int resetKind = random.nextInt(4);
                    int resetIndex;
                    Position target;
                    if (resetKind == 0) {
                        resetIndex = 0;
                        target = PositionFactory.EARLIEST;
                    } else if (resetKind == 1) {
                        resetIndex = model.size();
                        target = PositionFactory.LATEST;
                    } else if (resetKind == 2) {
                        // Select at or before the acknowledged prefix to exercise backward resets.
                        resetIndex = random.nextInt(Math.min(model.acknowledgedPrefix() + 1, model.size()));
                        target = model.positions.get(resetIndex);
                    } else {
                        // Select after the acknowledged prefix when possible to exercise forward resets.
                        int firstAllowed = Math.min(model.acknowledgedPrefix(), model.size() - 1);
                        resetIndex = firstAllowed + random.nextInt(model.size() - firstAllowed);
                        target = model.positions.get(resetIndex);
                    }
                    history.add("reset " + target + " (index " + resetIndex + ")");
                    cursor.resetCursor(target);
                    model.reset(resetIndex);
                    assertResetState(cursor, model, target, resetIndex, cursorStateContext(seed, step));
                } else {
                    history.add("close and reopen");
                    ledger.close();
                    ledger = factory.open(name, config);
                    cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
                }
                assertStateAndReadAll(cursor, model, random, cursorStateContext(seed, step));
            }
        } catch (Exception | AssertionError error) {
            throw new AssertionError(cursorStateContext(seed, step) + ", operations=" + history, error);
        } finally {
            ledger.close();
        }
    }

    @DataProvider
    public Object[][] rolloverSequences() {
        return new Object[][]{{0xC0FFEE42L, true}, {0xBACC10CL, false}};
    }

    @Test(dataProvider = "rolloverSequences", timeOut = 60000)
    public void testConcurrentRolloverAgainstEntryModel(long seed, boolean persistAsLongArray) throws Exception {
        Random random = new Random(seed);
        int rounds = 32;
        int entriesPerLedger = 3 + random.nextInt(6);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(entriesPerLedger)
                .setPersistIndividualAckAsLongArray(persistAsLongArray)
                .setMaxUnackedRangesToPersistInMetadataStore(0);
        String name = "cursor-rollover-" + seed;
        EntryModel model = new EntryModel();
        ManagedLedger ledger = factory.open(name, config);
        int step = 0;
        try {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
            for (; step < rounds; step++) {
                // Each round starts with a partially filled ledger and ends one entry into the next.
                int start = step * entriesPerLedger;
                int prefix = 2 + random.nextInt(entriesPerLedger - 2);
                appendEntries(ledger, model, start + prefix - model.size());
                List<Position> delivered = readPositions(cursor, prefix);
                assertThat(delivered).isEqualTo(model.positions.subList(start, start + prefix));
                Collections.shuffle(delivered, random);
                boolean ackAll = random.nextBoolean();
                int count = ackAll ? prefix : 1 + random.nextInt(prefix - 1);
                List<Position> acks = delivered.subList(0, count);
                for (Position ack : acks) {
                    model.acknowledged.set(model.positions.indexOf(ack), true);
                }
                if (ackAll) {
                    cursor.delete(acks);
                }

                boolean rewind = !ackAll || random.nextBoolean();
                int batch = 1 + random.nextInt(entriesPerLedger);
                CyclicBarrier barrier = new CyclicBarrier(2);
                Future<List<Position>> read = cachedExecutor.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    if (!ackAll) {
                        cursor.delete(acks);
                    }
                    if (rewind) {
                        cursor.rewind();
                    }
                    return readPositions(cursor, batch);
                });
                barrier.await(5, TimeUnit.SECONDS);
                appendEntries(ledger, model, entriesPerLedger - prefix + 1);

                // The racing read may be empty. Drain without rewinding so a skipped tail cannot be hidden.
                List<Position> actual = read.get(10, TimeUnit.SECONDS);
                actual.addAll(readPositions(cursor, entriesPerLedger + 1));
                List<Position> expected = IntStream.range(start, model.size())
                        .filter(i -> !model.acknowledged.get(i)).mapToObj(model.positions::get).toList();
                assertThat(actual).as("ACKs %s, rewind %s, batch %s", acks, rewind, batch).isEqualTo(expected);
                assertStateAndReadAll(cursor, model, random, cursorStateContext(seed, step));
                if (step + 1 < rounds) {
                    // Leave the first entry of the next ledger for the next round. In the last round,
                    // keep the outstanding entries for the recovery check.
                    cursor.delete(model.positions.subList(start, start + entriesPerLedger));
                    model.reset(start + entriesPerLedger);
                    cursor.rewind();
                }
            }
        } catch (Exception | AssertionError error) {
            throw new AssertionError(cursorStateContext(seed, step), error);
        } finally {
            ledger.close();
        }
        @Cleanup
        ManagedLedger reopened = factory.open(name, config);
        assertStateAndReadAll((ManagedCursorImpl) reopened.openCursor("cursor"), model, random,
                cursorStateContext(seed, step));
    }

    @DataProvider
    public Object[][] failedRolloverSequences() {
        return new Object[][] {{0xC0FFEEL, 1}, {0xACCE55L, 2}, {0x5EEDL, 5}, {0xBADADD1L, 8}};
    }

    @Test(dataProvider = "failedRolloverSequences", timeOut = 60000)
    public void testNavigationAfterFailedWritesAndTermination(long seed, int entriesPerLedger) throws Exception {
        Random random = new Random(seed);
        String name = "failed-rollover-" + seed;
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1);
        EntryModel model = new EntryModel();
        ManagedLedgerImpl writer = (ManagedLedgerImpl) factory.open(name, config);
        try {
            for (int round = 0; round < 8; round++) {
                int count = 1 + random.nextInt(entriesPerLedger + 1);
                // A failed first write discards an empty ledger. A later failure closes a partial ledger.
                bkc.addEntryFailAfter(random.nextInt(count), BKException.Code.BookieHandleNotAvailableException);
                appendEntries(writer, model, count);
            }
            assertRetainedNavigation(writer, model.positions, seed);
            Position last = model.positions.get(model.size() - 1);
            Position terminal = writer.terminate();
            // A rollover can publish an empty successor before termination closes the write handle.
            if (terminal.getEntryId() == -1) {
                assertThat(writer.getLedgersInfo().higherKey(last.getLedgerId())).isEqualTo(terminal.getLedgerId());
                assertThat(writer.getPreviousPosition(terminal)).isEqualTo(last);
            } else {
                assertThat(terminal).isEqualTo(last);
            }
        } finally {
            writer.close();
        }

        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        assertRetainedNavigation(ledger, model.positions, seed);
        ManagedCursor cursor = ledger.openCursor("cursor", CommandSubscribe.InitialPosition.Earliest);
        for (int end = 0; end < model.size(); end++) {
            Position tail = model.positions.get(end);
            if (end + 1 < model.size() && tail.getLedgerId() == model.positions.get(end + 1).getLedgerId()) {
                continue;
            }
            int start = random.nextInt(end + 1);
            int count = end - start + 1;
            String context = cursorStateContext(seed, end) + ", start=" + start + ", tail=" + tail;
            // A former wait position can be below the new LAC without ever having become an entry.
            Position upper = tail.getNext();
            assertThat(ledger.isConfirmedEntry(upper)).as(context).isFalse();
            Position first = model.positions.get(start);
            assertThat(ledger.getPositionAfterN(first, count, PositionBound.startIncluded))
                    .as(context).isEqualTo(tail);
            assertThat(ledger.getPositionAfterN(first, count - 1, PositionBound.startExcluded))
                    .as(context).isEqualTo(tail);
            assertThat(ledger.getPositionAfterN(first, Long.MAX_VALUE, PositionBound.startIncluded))
                    .as(context).isEqualTo(model.positions.get(model.size() - 1));
            // A correct result alone could hide reads past the bound or visits to an entry twice.
            List<Position> visited = new ArrayList<>();
            Position match = ledger.getLastDispatchablePosition(entry -> {
                visited.add(entry.getPosition());
                return entry.getPosition().compareTo(first) <= 0;
            }, upper).get(5, TimeUnit.SECONDS);
            assertThat(match).as(context).isEqualTo(first);
            assertThat(visited).as(context).isEqualTo(model.positions.subList(start, end + 1).reversed());

            cursor.resetCursor(first);
            @Cleanup("release") Entry nth = cursor.getNthEntry(count, IndividualDeletedEntries.Exclude);
            assertThat(nth).as(context).isNotNull();
            assertThat(nth.getPosition()).as(context).isEqualTo(tail);
            List<Position> bounded = ManagedLedgerUtils.readEntries(cursor, count + 1, tail)
                    .thenApply(ManagedCursorTest::positionsAndRelease).get(5, TimeUnit.SECONDS);
            assertThat(bounded).as(context).isEqualTo(model.positions.subList(start, end + 1));

            cursor.skipEntries(count, IndividualDeletedEntries.Exclude);
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context).isEqualTo(model.size() - end - 1);
            cursor.rewind();
            List<Position> next = model.positions.subList(end + 1, Math.min(end + 2, model.size()));
            assertThat(readPositions(cursor, 1)).as(context).isEqualTo(next);
            // A non-durable cursor resumes exclusively after the supplied position.
            @Cleanup ManagedCursor reader = ledger.newNonDurableCursor(tail);
            assertThat(reader.getNumberOfEntriesInBacklog(true)).as(context).isEqualTo(model.size() - end - 1);
            assertThat(readPositions(reader, 1)).as(context).isEqualTo(next);
        }

        Position last = model.positions.get(model.size() - 1);
        cursor.resetCursor(last.getPositionAfterEntries(2 + random.nextInt(entriesPerLedger)));
        assertThat(cursor.getReadPosition()).isGreaterThan(last);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isBetween(last, ledger.getLastConfirmedEntry());
        assertThat(cursor.hasMoreEntries()).isFalse();
        assertThat(readPositions(cursor, 1)).isEmpty();
    }

    private static void assertRetainedNavigation(ManagedLedgerImpl ledger, List<Position> written, long seed) {
        for (int i = 0; i < written.size(); i++) {
            Position entry = written.get(i);
            String context = cursorStateContext(seed, i) + ", entry=" + entry;
            assertThat(ledger.isConfirmedEntry(entry)).as(context).isTrue();
            assertThat(ledger.isValidReadPosition(entry)).as(context).isTrue();
            if (i == 0) {
                continue;
            }
            Position previous = written.get(i - 1);
            assertThat(ledger.getPreviousPosition(entry)).as(context).isEqualTo(previous);
            assertThat(ledger.getNextValidPosition(previous)).as(context).isEqualTo(entry);
            if (previous.getLedgerId() != entry.getLedgerId()) {
                // Once the successor has a confirmed entry, the old wait position is no longer readable.
                Position wait = previous.getNext();
                assertThat(ledger.isValidReadPosition(wait)).as(context).isFalse();
                assertThat(ledger.isConfirmedEntry(wait)).as(context).isFalse();
                assertThat(ledger.getNextValidPosition(wait)).as(context).isEqualTo(entry);
                Position boundary = PositionFactory.create(entry.getLedgerId(), -1);
                assertThat(ledger.isConfirmedEntry(boundary)).as(context).isFalse();
                assertThat(ledger.getPreviousPosition(boundary)).as(context).isEqualTo(previous);
                assertThat(ledger.getNextValidPosition(boundary)).as(context).isEqualTo(entry);
            }
        }
    }

    @Test(dataProvider = "failedRolloverSequences", timeOut = 60000)
    public void testRolloverRetainsUnacknowledgedTailForOtherCursor(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(capacity);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("two-cursors-" + seed, config);
        ManagedCursor[] cursors = {ledger.openCursor("one"), ledger.openCursor("two")};
        EntryModel model = new EntryModel();
        for (int round = 0; round < 6; round++) {
            ManagedCursor slow = cursors[round % 2];
            ManagedCursor fast = cursors[(round + 1) % 2];
            String context = cursorStateContext(seed, round) + ", slow=" + slow.getName();
            int start = model.size();
            // Leave the reader waiting for the entry that will close this ledger.
            if (capacity > 1) {
                appendEntries(ledger, model, capacity - 1);
                assertThat(readPositions(slow, capacity)).as(context)
                        .isEqualTo(model.positions.subList(start, model.size()));
                slow.markDelete(model.positions.get(model.size() - 1));
            }
            int gap = model.size();
            appendEntries(ledger, model, 1);
            Position tail = model.positions.get(gap);
            // Each cursor should be the slow reader for both a normal rollover and a failed first write.
            if (round % 3 != 0) {
                bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            }
            appendEntries(ledger, model, capacity);
            List<Position> successor = model.positions.subList(gap + 1, model.size());
            Position last = successor.get(capacity - 1);
            Awaitility.await().pollDelay(Duration.ZERO)
                    .until(() -> ledger.getCurrentLedger().getId() > last.getLedgerId());

            // Reset the other cursor at a former wait position, then consume the entire successor.
            fast.resetCursor(tail.getNext());
            assertThat(readPositions(fast, capacity + 1)).as(context).isEqualTo(successor);
            fast.markDelete(last);
            trimConsumedLedgers(ledger);
            assertThat(ledger.isConfirmedEntry(tail)).as(context).isTrue();
            // Read without rewinding first. A rewind could hide a skipped tail.
            assertThat(readPositions(slow, capacity + 1)).as(context)
                    .isEqualTo(model.positions.subList(gap, model.size()));

            List<Position> outstanding = new ArrayList<>(model.positions.subList(gap, model.size()));
            if (capacity > 1) {
                // Keep a gap in the successor as well, so filling the old gap cannot release both ledgers.
                List<Position> shuffled = new ArrayList<>(successor);
                Collections.shuffle(shuffled, random);
                List<Position> acks = shuffled.subList(0, 1 + random.nextInt(capacity - 1));
                slow.delete(acks);
                outstanding.removeAll(acks);
            }
            slow.rewind();
            assertThat(readPositions(slow, capacity + 1)).as(context).isEqualTo(outstanding);
            assertThat(fast.getNumberOfEntriesInBacklog(true)).as(context).isZero();

            slow.delete(tail);
            trimConsumedLedgers(ledger);
            Awaitility.await().pollDelay(Duration.ZERO).until(() -> !ledger.ledgerExists(tail.getLedgerId()));
            assertThat(ledger.isConfirmedEntry(tail)).as(context).isFalse();
            assertThat(ledger.getNextValidPosition(tail)).as(context).isEqualTo(successor.get(0));
            slow.rewind();
            assertThat(readPositions(slow, capacity)).as(context)
                    .isEqualTo(outstanding.subList(1, outstanding.size()));
            slow.markDelete(last);
        }
    }

    private static void trimConsumedLedgers(ManagedLedgerImpl ledger) throws Exception {
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        trimmed.get(5, TimeUnit.SECONDS);
    }

    @Test(dataProvider = "failedRolloverSequences", timeOut = 60000)
    public void testSkipAcrossTrimmedLedgerWithAckGaps(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        String name = "trim-and-skip-" + seed;
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(capacity)
                .setMaxUnackedRangesToPersistInMetadataStore(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        EntryModel model = new EntryModel();
        List<Position> acks = new ArrayList<>();
        try {
            ManagedCursor include = ledger.openCursor("include");
            ManagedCursor exclude = ledger.openCursor("exclude");
            appendEntries(ledger, model, capacity);
            Position oldTail = model.positions.get(capacity - 1);
            bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            appendEntries(ledger, model, 4 * capacity + 3);
            Position retained = model.positions.get(capacity);
            assertThat(retained.getLedgerId()).isGreaterThan(oldTail.getLedgerId() + 1);
            include.markDelete(oldTail);
            assertThat(ledger.isConfirmedEntry(oldTail)).as("second cursor still needs the tail").isTrue();
            exclude.markDelete(oldTail);
            trimConsumedLedgers(ledger);
            Awaitility.await().until(() -> !ledger.ledgerExists(oldTail.getLedgerId()));
            assertThat(ledger.isConfirmedEntry(oldTail)).isFalse();
            assertThat(ledger.getNextValidPosition(oldTail)).isEqualTo(retained);
            assertThat(ledger.getLastDispatchablePosition(entry -> {
                throw new IllegalStateException("A trimmed upper bound cannot visit a later entry");
            }, oldTail).get(5, TimeUnit.SECONDS)).isEqualTo(oldTail);

            // Keep the first retained entry outstanding and acknowledge entries across ledger boundaries.
            for (int i = capacity + 1; i < model.size() - 1; i++) {
                if (i == capacity + 1 || i == 2 * capacity || random.nextBoolean()) {
                    acks.add(model.positions.get(i));
                }
            }
            Collections.shuffle(acks, random);
            include.delete(acks);
            exclude.delete(acks);
        } finally {
            ledger.close();
        }

        @Cleanup ManagedLedger reopened = factory.open(name, config);
        for (IndividualDeletedEntries mode : IndividualDeletedEntries.values()) {
            String cursorName = mode == IndividualDeletedEntries.Include ? "include" : "exclude";
            ManagedCursor cursor = reopened.openCursor(cursorName);
            List<Position> retained = model.positions.subList(capacity, model.size());
            int skip = capacity + 1;
            List<Position> expected = retained.stream()
                    .filter(p -> mode == IndividualDeletedEntries.Include || !acks.contains(p))
                    .skip(skip).filter(p -> !acks.contains(p)).toList();
            String context = "seed=" + seed + ", mode=" + mode + ", ACKs=" + acks;
            cursor.skipEntries(skip, mode);
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context).isEqualTo(expected.size());
            assertThat(readPositions(cursor, model.size())).as(context).isEqualTo(expected);
            cursor.rewind();
            assertThat(readPositions(cursor, model.size())).as(context).isEqualTo(expected);
            cursor.skipEntries(Integer.MAX_VALUE, mode);
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context).isZero();
            cursor.rewind();
            assertThat(readPositions(cursor, 1)).as(context).isEmpty();
        }
    }

    @DataProvider
    public Object[][] boundedReadSequences() {
        return IntStream.range(0, 3).mapToObj(i -> new Object[] {0xBD0000L + i * 104729L}).toArray(Object[][]::new);
    }

    @Test(dataProvider = "boundedReadSequences", timeOut = 30000)
    public void testRandomizedBoundedReadsWithAckGaps(long seed) throws Exception {
        Random random = new Random(seed);
        int capacity = List.of(1, 3, 7, 2, 5, 11).get((int) (seed % 6));
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(capacity)
                .setReadEntriesCallbackInline((seed / 6 & 1) == 0)
                .setRetentionTime(-1, TimeUnit.HOURS).setRetentionSizeInMB(-1);
        @Cleanup ManagedLedger ledger = factory.open("bounded-reads-" + seed, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        EntryModel model = new EntryModel();
        appendEntries(ledger, model, capacity);
        // Discard the first empty successor and also fail a write at a random offset further on.
        bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
        appendEntries(ledger, model, 2 * capacity);
        bkc.addEntryFailAfter(random.nextInt(capacity), BKException.Code.BookieHandleNotAvailableException);
        appendEntries(ledger, model, 8 * capacity + 9);
        List<Position> written = model.positions;
        assertThat(written.get(capacity).getLedgerId()).isGreaterThan(written.getFirst().getLedgerId() + 1);
        assertThat(readPositions(cursor, written.size())).containsExactlyElementsOf(written);

        // Keep the first entry outstanding. ACK a whole ledger, a random suffix and scattered entries.
        List<Position> acks = new ArrayList<>();
        List<Position> expected = new ArrayList<>();
        List<Position> bounds = new ArrayList<>();
        int density = 10 + random.nextInt(81);
        int suffix = written.size() - random.nextInt(capacity + 1);
        for (int i = 0; i < written.size(); i++) {
            Position position = written.get(i);
            boolean wholeLedger = position.getLedgerId() == written.get(capacity).getLedgerId();
            if (i > 0 && (wholeLedger || i >= suffix || random.nextInt(100) < density)) {
                acks.add(position);
            } else {
                expected.add(position);
            }
            if (i > 0 && position.getLedgerId() != written.get(i - 1).getLedgerId()) {
                Position tail = written.get(i - 1);
                Position boundary = PositionFactory.create(position.getLedgerId(), -1);
                bounds.add(List.of(tail, tail.getNext(), boundary, position).get(random.nextInt(4)));
            }
        }
        Collections.shuffle(acks, random);
        cursor.delete(acks);
        cursor.rewind();
        bounds.add(acks.getFirst());
        bounds.add(written.get(capacity - 1).getNext());
        bounds.add(written.get(capacity));
        bounds.add(written.getLast());
        bounds.add(PositionFactory.LATEST);
        Collections.sort(bounds);

        // Do not rewind again. Drain each inclusive limit, then widen it without losing the next entry.
        List<Position> actual = new ArrayList<>();
        for (Position limit : bounds) {
            int end = (int) expected.stream().filter(p -> p.compareTo(limit) <= 0).count();
            String context = "seed=" + seed + ", limit=" + limit + ", offset=" + actual.size() + ", ACKs=" + acks;
            for (int attempt = 0; attempt <= written.size(); attempt++) {
                int count = 1 + random.nextInt(capacity + 3);
                List<Position> batch = ManagedLedgerUtils.readEntries(cursor, count, limit)
                        .thenApply(ManagedCursorTest::positionsAndRelease).get(5, TimeUnit.SECONDS);
                assertThat(cursor.getPendingReadOpsCount()).as(context).isZero();
                assertThat(batch).as(context).hasSizeLessThanOrEqualTo(count);
                if (batch.isEmpty()) {
                    break;
                }
                actual.addAll(batch);
                assertThat(actual.size()).as(context).isLessThanOrEqualTo(end);
            }
            assertThat(actual).as(context).isEqualTo(expected.subList(0, end));
            if (end < expected.size()) {
                assertThat(cursor.getReadPosition()).as(context).isLessThanOrEqualTo(expected.get(end));
            }
        }
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).isEqualTo(expected.size());
        Position appended = ledger.addEntry(payload(written.size()));
        assertThat(readPositions(cursor, 2)).as("seed=%s after draining", seed).containsExactly(appended);
    }

    @Test(dataProvider = "failedRolloverSequences", timeOut = 60000)
    public void testWaitingReadsAcrossFailedRollovers(long seed, int capacity) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(capacity)
                .setReadEntriesCallbackInline(capacity % 2 == 0);
        config.setNewEntriesCheckDelayInMillis(capacity <= 2 ? 0 : 1);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("waiting-" + seed, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        EntryModel model = new EntryModel();
        // Exercise the same failure points with and without an inclusive read limit.
        int partial = capacity == 1 ? 0 : 1 + random.nextInt(capacity - 1);
        List<CompletableFuture<List<Position>>> cancelledReads = new ArrayList<>();
        for (int round = 0; round < 4; round++) {
            int first = model.size();
            long failedLedger = ledger.getCurrentLedger().getId();
            int failAt = round % 2 == 0 ? 0 : partial;
            bkc.addEntryFailAfter(failAt, BKException.Code.BookieHandleNotAvailableException);
            for (int i = 0; i < capacity + failAt; i++) {
                String context = cursorStateContext(seed, model.size()) + ", failAt=" + failAt;
                if (i == failAt || random.nextBoolean()) {
                    cancelledReads.add(registerWaitingRead(cursor, PositionFactory.LATEST));
                    assertThat(cursor.cancelPendingReadRequest()).as(context).isTrue();
                }
                // Bound half of the failed writes at the old wait position. Only widening the bound
                // should expose the entry retried on the replacement ledger.
                boolean bounded = round >= 2 && i == failAt;
                Position limit = bounded ? cursor.getReadPosition() : PositionFactory.LATEST;
                CompletableFuture<List<Position>> waiting = registerWaitingRead(cursor, limit);
                assertThat(cursor.hasPendingReadRequest()).as(context).isTrue();
                appendEntries(ledger, model, 1);
                Position written = model.positions.get(first + i);
                if (i == failAt) {
                    assertThat(written.getLedgerId()).as(context).isGreaterThan(failedLedger);
                    assertThat(written.getEntryId()).as(context).isZero();
                }
                if (bounded) {
                    assertThat(limit.compareTo(written)).as(context).isNegative();
                    assertThat(waiting.get(5, TimeUnit.SECONDS)).as(context).isEmpty();
                    assertThat(cursor.hasPendingReadRequest()).as(context).isFalse();
                    assertThat(cursor.getPendingReadOpsCount()).as(context).isZero();
                    assertThat(cursor.hasMoreEntries()).as(context).isTrue();
                    assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context).isEqualTo(i + 1);
                    waiting = registerWaitingRead(cursor, PositionFactory.LATEST);
                }
                assertThat(waiting.get(5, TimeUnit.SECONDS)).as(context).containsExactly(written);
                assertThat(cursor.hasPendingReadRequest()).as(context).isFalse();
                assertThat(cursor.getPendingReadOpsCount()).as(context).isZero();
            }
            Position tail = model.positions.get(model.size() - 1);
            Awaitility.await().until(() -> ledger.getCurrentLedger().getId() > tail.getLedgerId());
            assertThat(tail.getEntryId()).isEqualTo(capacity - 1);
            cursor.markDelete(tail);
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).isZero();
        }
        // Also check for late notifications after another wait has reused the cursor.
        assertThat(cancelledReads).as("seed=%s", seed).allSatisfy(read -> assertThat(read).isNotDone());
    }

    private static CompletableFuture<List<Position>> registerWaitingRead(ManagedCursor cursor, Position limit) {
        return ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 2, Long.MAX_VALUE, limit, null)
                .thenApply(ManagedCursorTest::positionsAndRelease);
    }

    private static List<Position> readPositions(ManagedCursor cursor, int count) throws Exception {
        return positionsAndRelease(cursor.readEntries(count));
    }

    private static List<Position> positionsAndRelease(List<Entry> entries) {
        try {
            return entries.stream().map(Entry::getPosition).collect(Collectors.toCollection(ArrayList::new));
        } finally {
            entries.forEach(Entry::release);
        }
    }

    private static void appendEntries(ManagedLedger ledger, EntryModel model, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            Position position = ledger.addEntry(payload(model.size()));
            model.positions.add(position);
            model.acknowledged.add(false);
        }
    }

    private static void assertResetState(ManagedCursorImpl cursor, EntryModel model, Position target,
                                         int resetIndex, String context) {
        Position expectedMarkDelete = resetIndex == 0
                ? PositionFactory.create(model.positions.get(0).getLedgerId(), -1)
                : model.positions.get(resetIndex - 1);
        // Read both positions before the accepted list is built. A rollover adds the next ledger before it moves
        // the cursor, so the list has nextLedgerId:-1 whenever one of these reads sees it.
        Position markDelete = cursor.getMarkDeletedPosition();
        Position persistentMarkDelete = cursor.getPersistentMarkDeletedPosition();
        List<Position> acceptedMarkDelete = acceptedMarkDeletePositions(
                (ManagedLedgerImpl) cursor.getManagedLedger(), model, resetIndex, expectedMarkDelete);
        assertThat(markDelete).as("%s: reset mark-delete position", context).isIn(acceptedMarkDelete);
        assertThat(persistentMarkDelete).as("%s: persisted reset position", context).isIn(acceptedMarkDelete);
        assertThat(cursor.getTotalNonContiguousDeletedMessagesRange()).as("%s: reset clears ACK ranges", context)
                .isZero();
        if (target.equals(PositionFactory.EARLIEST)) {
            assertThat(cursor.getReadPosition()).as("%s: earliest reset read position", context)
                    .isEqualTo(expectedMarkDelete);
        } else if (target.equals(PositionFactory.LATEST)) {
            assertThat(cursor.getReadPosition().compareTo(model.positions.get(model.size() - 1)))
                    .as("%s: latest reset read position follows all existing entries", context).isPositive();
        } else {
            assertThat(cursor.getReadPosition()).as("%s: reset read position", context).isEqualTo(target);
        }
    }

    /**
     * When the expected mark-delete position is the last entry of its ledger, {@code nextLedgerId:-1} is an
     * equivalent mark-delete position (see #25117): a rollover that completes after the reset can move the
     * cursor there.
     */
    private static List<Position> acceptedMarkDeletePositions(ManagedLedgerImpl ledger, EntryModel model,
                                                              int resetIndex, Position expected) {
        boolean lastEntryOfLedger = resetIndex > 0 && (resetIndex == model.size()
                || model.positions.get(resetIndex).getLedgerId() != expected.getLedgerId());
        Long nextLedgerId = ledger.getNextValidLedger(expected.getLedgerId());
        return lastEntryOfLedger && nextLedgerId != null
                ? List.of(expected, PositionFactory.create(nextLedgerId, -1))
                : List.of(expected);
    }

    private static void assertStateAndReadAll(ManagedCursorImpl cursor, EntryModel model, Random random,
                                             String context) throws Exception {
        int prefix = model.acknowledgedPrefix();
        List<Range<Position>> ranges = new ArrayList<>();
        Position markDelete = cursor.processIndividuallyDeletedMessagesAndGetMarkDeletedPosition(ranges::add);
        assertThat(ranges).as("%s: individual ACK ranges", context).isEqualTo(model.individualAckRanges(prefix));

        List<Position> expected = new ArrayList<>();
        for (int i = 0; i < model.size(); i++) {
            Position position = model.positions.get(i);
            // The last entry of one ledger and the next ledger's -1 can represent the same prefix.
            assertThat(position.compareTo(markDelete) <= 0).as("%s: cumulative ACK for entry %s", context, i)
                    .isEqualTo(i < prefix);
            assertThat(cursor.isMessageDeleted(position)).as("%s: ACK for entry %s", context, i)
                    .isEqualTo(model.acknowledged.get(i));
            if (!model.acknowledged.get(i)) {
                expected.add(position);
            }
        }
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("%s: precise backlog", context)
                .isEqualTo(expected.size());
        assertThat(cursor.getNumberOfEntriesInBacklog(false)).as("%s: estimated backlog", context)
                .isEqualTo(expected.size());
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) cursor.getManagedLedger();
        assertThat(ledger.getEntriesAddedCounter() - cursor.getMessagesConsumedCounter())
                .as("%s: raw backlog counters without the negative-count fallback", context)
                .isEqualTo(expected.size());
        assertThat(cursor.hasBacklog()).as("%s: hasBacklog()", context).isEqualTo(!expected.isEmpty());
        assertThat(cursor.hasBacklog(false)).as("%s: hasBacklog(false)", context).isEqualTo(!expected.isEmpty());

        // Reading must replay every unacknowledged entry in order, and must never resurrect an ACKed entry.
        // Rewind only changes the read position, leaving the model and the state under test untouched.
        cursor.rewind();
        List<Position> actual = new ArrayList<>();
        for (int read = 0; read <= model.size(); read++) {
            List<Entry> entries = cursor.readEntries(1 + random.nextInt(11));
            try {
                if (entries.isEmpty()) {
                    break;
                }
                for (Entry entry : entries) {
                    int index = model.positions.indexOf(entry.getPosition());
                    assertThat(index).as("%s: read position belongs to the generated history", context)
                            .isNotNegative();
                    assertThat(entry.getData()).as("%s: payload for entry %s", context, index)
                            .isEqualTo(payload(index));
                    actual.add(entry.getPosition());
                }
            } finally {
                entries.forEach(Entry::release);
            }
        }
        assertThat(actual).as("%s: complete read results", context).isEqualTo(expected);
        assertThat(cursor.hasMoreEntries()).as("%s: read reached the end", context).isFalse();
        assertThat(cursor.getNumberOfEntriesInBacklog(false)).as("%s: reads leave the ACK count unchanged", context)
                .isEqualTo(expected.size());
    }

    private static byte[] payload(int index) {
        return ("entry-" + index).getBytes(StandardCharsets.UTF_8);
    }

    private static String cursorStateContext(long seed, int step) {
        return "seed=0x" + Long.toHexString(seed) + ", step=" + step;
    }

    /** Deliberately tracks individual entries, independently of cursor counters and range representations. */
    private static final class EntryModel {
        private final List<Position> positions = new ArrayList<>();
        private final List<Boolean> acknowledged = new ArrayList<>();

        int size() {
            return positions.size();
        }

        int acknowledgedPrefix() {
            int prefix = 0;
            while (prefix < size() && acknowledged.get(prefix)) {
                prefix++;
            }
            return prefix;
        }

        List<Range<Position>> individualAckRanges(int prefix) {
            List<Range<Position>> ranges = new ArrayList<>();
            int i = prefix;
            while (i < size()) {
                if (!acknowledged.get(i)) {
                    i++;
                    continue;
                }
                Position first = positions.get(i++);
                // A run of consecutive ACKs splits at every ledger boundary, even without a gap.
                while (i < size() && acknowledged.get(i) && positions.get(i).getLedgerId() == first.getLedgerId()) {
                    i++;
                }
                ranges.add(Range.openClosed(PositionFactory.create(first.getLedgerId(), first.getEntryId() - 1),
                        positions.get(i - 1)));
            }
            return ranges;
        }

        void reset(int index) {
            for (int i = 0; i < size(); i++) {
                acknowledged.set(i, i < index);
            }
        }
    }

    private static void assertHasBacklogMatchesBacklogCounts(ManagedCursor cursor) {
        assertHasBacklogMatchesBacklogCounts(cursor, "");
    }

    private static void assertHasBacklogMatchesBacklogCounts(ManagedCursor cursor, String context) {
        long preciseBacklog = cursor.getNumberOfEntriesInBacklog(true);
        boolean hasPreciseBacklog = preciseBacklog > 0;
        assertEquals(cursor.hasBacklog(), hasPreciseBacklog,
                contextMessage(context, "hasBacklog() must match getNumberOfEntriesInBacklog(true) > 0"));
        assertEquals(cursor.hasBacklog(true), hasPreciseBacklog,
                contextMessage(context, "hasBacklog(true) must match getNumberOfEntriesInBacklog(true) > 0"));

        long impreciseBacklog = cursor.getNumberOfEntriesInBacklog(false);
        assertEquals(cursor.hasBacklog(false), impreciseBacklog > 0,
                contextMessage(context, "hasBacklog(false) must match getNumberOfEntriesInBacklog(false) > 0"));
    }

    private static String contextMessage(String context, String message) {
        return context.isEmpty() ? message : context + ": " + message;
    }

    private static void assertHasBacklogMatchesPreciseBacklogCount(ManagedCursor cursor) {
        boolean hasPreciseBacklog = cursor.getNumberOfEntriesInBacklog(true) > 0;
        assertEquals(cursor.hasBacklog(), hasPreciseBacklog,
                "hasBacklog() must match getNumberOfEntriesInBacklog(true) > 0");
        assertEquals(cursor.hasBacklog(true), hasPreciseBacklog,
                "hasBacklog(true) must match getNumberOfEntriesInBacklog(true) > 0");
    }

    @Test
    void hasBacklogDefaultMethodsDelegateToBacklogCount() {
        ManagedCursor cursor = mock(ManagedCursor.class);
        doCallRealMethod().when(cursor).hasBacklog();
        doCallRealMethod().when(cursor).hasBacklog(true);
        doCallRealMethod().when(cursor).hasBacklog(false);

        when(cursor.getNumberOfEntriesInBacklog(true)).thenReturn(1L);
        when(cursor.getNumberOfEntriesInBacklog(false)).thenReturn(0L);

        assertTrue(cursor.hasBacklog());
        assertFalse(cursor.hasBacklog(false));
    }

    @Test(timeOut = 10000, dataProvider = "useOpenRangeSet")
    void testReadEntriesOrWait(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig());

        final int consumers = 10;
        final CountDownLatch counter = new CountDownLatch(consumers);

        for (int i = 0; i < consumers; i++) {
            ManagedCursor c = ledger.openCursor("c" + i);

            c.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    assertEquals(entries.size(), 1);
                    entries.forEach(Entry::release);
                    counter.countDown();
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    log.error().exception(exception).log("Error reading");
                }
            }, null, PositionFactory.LATEST);
        }

        ledger.addEntry("test".getBytes());
        counter.await();
    }

    @Test(timeOut = 20000)
    void testReadEntriesOrWaitBlocking() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        final int messages = 100;
        final int consumers = 10;

        List<Future<Void>> futures = new ArrayList<>();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        final CyclicBarrier barrier = new CyclicBarrier(consumers + 1);

        for (int i = 0; i < consumers; i++) {
            final ManagedCursor cursor = ledger.openCursor("c" + i);

            futures.add(executor.submit(new Callable<Void>() {
                @Override
                public Void call() throws Exception {
                    barrier.await();

                    int toRead = messages;
                    while (toRead > 0) {
                        List<Entry> entries = cursor.readEntriesOrWait(10);
                        assertTrue(entries.size() <= 10);
                        toRead -= entries.size();
                        entries.forEach(Entry::release);
                    }

                    return null;
                }
            }));
        }

        barrier.await();
        for (int i = 0; i < messages; i++) {
            ledger.addEntry("test".getBytes());
        }

        for (Future<Void> f : futures) {
            f.get();
        }
    }

    @Test(timeOut = 20000)
    void testFindNewestMatching() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertNull(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))));
    }

    @DataProvider(name = "testScanValues")
    public static Object[][] testScanValues() {
        return new Object[][] {
                { 10, 1 }, // single entry
                { 10, 3 }, // batches with remainder
                { 10, 5 }, // batches, half
                { 10, 1000 }, // big batch size, scan whole ledger in one round
                { 0, 10 } // empty ledger
        };
    }

    @Test(timeOut = 60000)
    void testScanFromLedgerThreadOverCachedEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger_scan_inline",
                defaultConfig());
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        int numEntries = 2000;
        for (int i = 0; i < numEntries; i++) {
            ledger.addEntry(("a" + i).getBytes(Encoding));
        }

        // Drive a single-entry-batch scan from the managed ledger thread: every batch is a synchronous cache hit
        // whose completion runs inline, so without the nesting cap the stack depth seen by the last entries would
        // grow with the number of batches.
        AtomicInteger seen = new AtomicInteger();
        AtomicInteger firstDepth = new AtomicInteger(-1);
        AtomicInteger maxDepth = new AtomicInteger();
        CompletableFuture<ScanOutcome> outcome = CompletableFuture.supplyAsync(() -> c1.scan(Optional.empty(),
                entry -> {
                    int depth = Thread.currentThread().getStackTrace().length;
                    firstDepth.compareAndSet(-1, depth);
                    maxDepth.accumulateAndGet(depth, Math::max);
                    seen.incrementAndGet();
                    return true;
                }, 1, Long.MAX_VALUE, Long.MAX_VALUE), ((ManagedLedgerImpl) ledger).getExecutor())
                .thenCompose(f -> f);
        assertEquals(outcome.get(30, TimeUnit.SECONDS), ScanOutcome.COMPLETED);
        assertEquals(seen.get(), numEntries);
        // at most MAX_NESTED_INLINE_COMPLETIONS batches nest before a completion is queued, so the depth is bounded
        // by that many batches' worth of frames rather than by the number of batches
        assertTrue(maxDepth.get() - firstDepth.get() < OpReadEntry.MAX_NESTED_INLINE_COMPLETIONS * 40,
                "stack depth grew from " + firstDepth.get() + " to " + maxDepth.get() + " across batches");
    }

    @Test(timeOut = 30000)
    public void testScanWithLostLastEntry() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setAutoSkipNonRecoverableData(true);
        @Cleanup ManagedLedger ledger = factory.open("scan-lost-last-entry", config);
        // Write before opening the cursor so the reads go to BookKeeper.
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(new byte[1]));
        }
        @Cleanup ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        bkc.setReadHandleInterceptor((ledgerId, first, last, entries) -> {
            if (last == positions.getLast().getEntryId()) {
                entries.close();
                return CompletableFuture.failedFuture(new BKException.BKNoSuchEntryException());
            }
            return CompletableFuture.completedFuture(entries);
        });

        List<Position> seen = new ArrayList<>();
        var outcome = cursor.scan(Optional.empty(), entry -> seen.add(entry.getPosition()),
                2, Long.MAX_VALUE, Long.MAX_VALUE);
        assertThat(outcome.get(10, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(seen).containsExactlyElementsOf(positions.subList(0, 4));
    }

    @Test(timeOut = 30000)
    public void testScanResumesAfterLostEntriesBeforeMarkDelete() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setAutoSkipNonRecoverableData(true);
        @Cleanup ManagedLedger ledger = factory.open("scan-lost-before-mark-delete", config);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry(new byte[1]));
        }
        @Cleanup ManagedCursor cursor = ledger.newNonDurableCursor(positions.getLast());
        bkc.setReadHandleInterceptor((ledgerId, first, last, entries) -> {
            if (first == 0 && last == 1) {
                entries.close();
                return CompletableFuture.failedFuture(new BKException.BKNoSuchEntryException());
            }
            return CompletableFuture.completedFuture(entries);
        });

        List<Position> seen = new ArrayList<>();
        var outcome = cursor.scan(Optional.of(positions.getFirst()), entry -> seen.add(entry.getPosition()),
                2, Long.MAX_VALUE, Long.MAX_VALUE);
        assertThat(outcome.get(10, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(seen).containsExactlyElementsOf(positions.subList(2, 10));
    }

    @Test(dataProvider = "testScanValues", timeOut = 30000)
    void testScan(int numEntries, int batchSize) throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger_scan_" + numEntries
                + "_" + batchSize, defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < numEntries; i++) {
            positions.add(ledger.addEntry(("a" + i).getBytes(Encoding)));
        }

        List<String> contents = new CopyOnWriteArrayList<>();

        assertEquals(ScanOutcome.COMPLETED, c1.scan(Optional.empty(), (entry -> {
            contents.add(new String(entry.getData(), StandardCharsets.UTF_8));
            return true;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());
        assertEquals(c1.getPendingReadOpsCount(), 0);

        for (int i = 0; i < numEntries; i++) {
            assertEquals(contents.get(i), ("a" + i));
        }
        assertEquals(contents.size(), numEntries);

        if (numEntries <= 0) {
            return;
        }

        List<String> contentsFromHalf = new CopyOnWriteArrayList<>();
        int half = numEntries / 2;
        Position halfPosition = positions.get(half);
        assertEquals(ScanOutcome.COMPLETED, c1.scan(Optional.of(halfPosition), (entry -> {
            contentsFromHalf.add(new String(entry.getData(), StandardCharsets.UTF_8));
            return true;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());

        for (int i = half; i < numEntries; i++) {
            assertEquals(contentsFromHalf.get(i - half), ("a" + i));
        }
        assertEquals(contentsFromHalf.size(), numEntries - half);

        assertEquals(ScanOutcome.USER_INTERRUPTED, c1.scan(Optional.empty(), (entry -> {
            return false;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());

        // max entries
        assertEquals(ScanOutcome.ABORTED, c1.scan(Optional.empty(), (entry -> {
            return true;
        }), batchSize, 1, Long.MAX_VALUE).get());

        // timeou
        // please note that the timeout is verified
        // between the reads
        // so with a big batchSize this test would take too much
        // we are skipping this check if batchSize is too big
        // Each entry takes as long as the timeout, which the scan then passes after a batch or two
        if (batchSize <= 5) {
            assertEquals(ScanOutcome.ABORTED, c1.scan(Optional.empty(), (entry -> {
                try {
                    Thread.sleep(100);
                } catch (InterruptedException ie) {
                }
                return true;
            }), batchSize, Long.MAX_VALUE, 100).get());
        }
        // user code exception
        AtomicReference<Throwable> error = new AtomicReference<>();
        c1.scan(Optional.empty(), (entry -> {
            throw new RuntimeException("dummy!");
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).handle((___, err) -> {
            error.set(err);
            return null;
        }).get();
        assertTrue(error.get() instanceof ManagedLedgerException);
        assertTrue(error.get().getCause() instanceof RuntimeException);
        assertEquals(error.get().getCause().getMessage(), "dummy!");


        // test deleted entries
        positions.clear();
        assertEquals(ScanOutcome.COMPLETED, c1.scan(Optional.empty(), (entry -> {
            positions.add(entry.getPosition());
            return true;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());
        assertEquals(numEntries, positions.size());

        // delete one entry in the middle
        c1.delete(positions.get(2));

        List<Position> positionsAfterDelete = new ArrayList<>();
        assertEquals(ScanOutcome.COMPLETED, c1.scan(Optional.empty(), (entry -> {
            positionsAfterDelete.add(entry.getPosition());
            return true;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());
        assertEquals(numEntries - 1, positionsAfterDelete.size());

        // delete all the entries
        for (Position p : positionsAfterDelete) {
            c1.delete(p);
        }

        List<Position> positionsFinal = new ArrayList<>();
        assertEquals(ScanOutcome.COMPLETED, c1.scan(Optional.empty(), (entry -> {
            positionsFinal.add(entry.getPosition());
            return true;
        }), batchSize, Long.MAX_VALUE, Long.MAX_VALUE).get());
        assertEquals(0, positionsFinal.size());
        assertEquals(c1.getPendingReadOpsCount(), 0);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingOdd1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        Position p1 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p1);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingOdd2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        Position p2 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p2);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingOdd3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position p3 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p3);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingOdd4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position p4 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p4);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingOdd5() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position p5 = ledger.addEntry("expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p5);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEven1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        Position p1 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p1);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEven2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        Position p2 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p2);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEven3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position p3 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p3);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEven4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");

        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position p4 = ledger.addEntry("expired".getBytes(Encoding));

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p4);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        assertNull(c1.findNewestMatching(
                entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))));
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("expired".getBytes(Encoding));
        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p1);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p1);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p1);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase5() throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase5",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        Position p2 = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                p2);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testFindNewestMatchingEdgeCase6(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase6", defaultConfig()
                .setMaxEntriesPerLedger(3));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position newPosition = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));
        List<Entry> entries = c1.readEntries(3);
        c1.markDelete(entries.get(2).getPosition());
        entries.forEach(Entry::release);
        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                newPosition);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testFindNewestMatchingEdgeCase7(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase7",
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("expired".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.markDelete(entries.get(0).getPosition());
        c1.delete(entries.get(2).getPosition());
        entries.forEach(Entry::release);

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                lastPosition);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase8() throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase8",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(2).getPosition());
        entries.forEach(Entry::release);

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                lastPosition);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase9() throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase9",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(5);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(3).getPosition());
        entries.forEach(Entry::release);

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                lastPosition);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingEdgeCase10() throws Exception {
        ManagedLedger ledger = factory.open("testFindNewestMatchingEdgeCase10",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("expired".getBytes(Encoding));
        Position lastPosition = ledger.addEntry("expired".getBytes(Encoding));
        ledger.addEntry("not-expired".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(7);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(3).getPosition());
        c1.delete(entries.get(6).getPosition());
        entries.forEach(Entry::release);

        assertEquals(
                c1.findNewestMatching(entry -> Arrays.equals(entry.getDataAndRelease(), "expired".getBytes(Encoding))),
                lastPosition);
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testIndividuallyDeletedMessages(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testIndividuallyDeletedMessages",
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-0".getBytes(Encoding));
        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(2).getPosition());
        c1.markDelete(entries.get(3).getPosition());
        entries.forEach(Entry::release);

        assertTrue(c1.isIndividuallyDeletedEntriesEmpty());
    }

    @Test(timeOut = 20000)
    void testIndividuallyDeletedMessages1() throws Exception {
        ManagedLedger ledger = factory.open("testIndividuallyDeletedMessages1",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-0".getBytes(Encoding));
        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.delete(entries.get(1).getPosition());
        c1.markDelete(entries.get(3).getPosition());
        entries.forEach(Entry::release);

        assertTrue(c1.isIndividuallyDeletedEntriesEmpty());
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testIndividuallyDeletedMessages2(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testIndividuallyDeletedMessages2",
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-0".getBytes(Encoding));
        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(2).getPosition());
        c1.delete(entries.get(0).getPosition());
        entries.forEach(Entry::release);

        assertTrue(c1.isIndividuallyDeletedEntriesEmpty());
    }

    @Test(timeOut = 20000, dataProvider = "useOpenRangeSet")
    void testIndividuallyDeletedMessages3(boolean useOpenRangeSet) throws Exception {
        ManagedLedger ledger = factory.open("testIndividuallyDeletedMessages3",
                defaultConfig());

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-0".getBytes(Encoding));
        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));

        List<Entry> entries = c1.readEntries(4);
        c1.delete(entries.get(1).getPosition());
        c1.delete(entries.get(2).getPosition());
        c1.markDelete(entries.get(0).getPosition());
        entries.forEach(Entry::release);

        assertTrue(c1.isIndividuallyDeletedEntriesEmpty());
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingAfterLedgerRollover() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("first-expired".getBytes(Encoding));
        ledger.addEntry("second".getBytes(Encoding));
        ledger.addEntry("third".getBytes(Encoding));
        ledger.addEntry("fourth".getBytes(Encoding));
        Position last = ledger.addEntry("last-expired".getBytes(Encoding));

        // roll a new ledger
        int numLedgersBefore = ledger.getLedgersInfo().size();
        ledger.getConfig().setMaxEntriesPerLedger(1);
        Field stateUpdater = ManagedLedgerImpl.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(ledger, ManagedLedgerImpl.State.LedgerOpened);
        ledger.rollCurrentLedgerIfFull();
        Awaitility.await().atMost(20, TimeUnit.SECONDS)
                .until(() -> ledger.getLedgersInfo().size() > numLedgersBefore);

        // the algorithm looks for "expired" messages
        // starting from the first, then it moves to the last message
        // if the condition evaluates to true on the last message
        // then we are done
        // there was a bug (https://github.com/apache/pulsar/issues/9082)
        // in which if the last message was in a different ledger
        // the jump from the first message to the last message wen
        // to an invalid position and so the search stopped at the first message

        // we want to assert here that the algorithm returns the position of the
        // last message
        assertEquals(last,
                c1.findNewestMatching(entry -> {
                    byte[] data = entry.getDataAndRelease();
                    return Arrays.equals(data, "first-expired".getBytes(Encoding))
                            || Arrays.equals(data, "last-expired".getBytes(Encoding));
                }));

    }

    public static byte[] getEntryPublishTime(String msg) throws Exception {
        return Long.toString(System.currentTimeMillis()).getBytes();
    }

    public Position findPositionFromAllEntries(ManagedCursor c1, final long timestamp) throws Exception {
        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedgerException exception = null;
            Position position = null;
        }

        final Result result = new Result();
        AsyncCallbacks.FindEntryCallback findEntryCallback = new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                result.position = position;
                counter.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failedReadPosition,
                                        Object ctx) {
                result.exception = exception;
                counter.countDown();
            }
        };

        c1.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries, entry -> {

            try {
                long publishTime = Long.parseLong(new String(entry.getData()));
                return publishTime <= timestamp;
            } catch (Exception e) {
                log.error().exception(e).log("Error de-serializing message for message position find");
            } finally {
                entry.release();
            }
            return false;
        }, findEntryCallback, ManagedCursorImpl.FindPositionConstraint.SearchAllAvailableEntries);
        counter.await();
        if (result.exception != null) {
            throw result.exception;
        }
        return result.position;
    }

    void internalTestFindNewestMatchingAllEntries(final String name, final int entriesPerLedger,
                                                  final int expectedEntryId) throws Exception {
        final String ledgerAndCursorName = name;
        ManagedLedgerConfig config = defaultConfig();
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setRetentionTime(1, TimeUnit.HOURS);
        ManagedLedger ledger = factory.open(ledgerAndCursorName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        ledger.addEntry(getEntryPublishTime("retained1"));
        // space apart message publish times
        Thread.sleep(100);
        ledger.addEntry(getEntryPublishTime("retained2"));
        Thread.sleep(100);
        ledger.addEntry(getEntryPublishTime("retained3"));
        Thread.sleep(100);
        Position newPosition = ledger.addEntry(getEntryPublishTime("expectedresetposition"));
        long timestamp = System.currentTimeMillis();
        long ledgerId = newPosition.getLedgerId();
        Thread.sleep(2);

        ledger.addEntry(getEntryPublishTime("not-read"));
        List<Entry> entries = c1.readEntries(3);
        c1.markDelete(entries.get(2).getPosition());
        c1.close();
        ledger.close();
        entries.forEach(Entry::release);
        // give timed ledger trimming a chance to run
        Thread.sleep(100);

        ledger = factory.open(ledgerAndCursorName, config);
        c1 = (ManagedCursorImpl) ledger.openCursor(ledgerAndCursorName);

        Position found = findPositionFromAllEntries(c1, timestamp);
        assertEquals(found.getLedgerId(), ledgerId);
        assertEquals(found.getEntryId(), expectedEntryId);

        found = findPositionFromAllEntries(c1, 0);
        assertNull(found);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingAllEntries() throws Exception {
        final String ledgerAndCursorName = "testFindNewestMatchingAllEntries";
        // condition below assumes entries per ledger is 2
        // needs to be changed if entries per ledger is changed
        int expectedEntryId = 1;
        int entriesPerLedger = 2;
        internalTestFindNewestMatchingAllEntries(ledgerAndCursorName, entriesPerLedger, expectedEntryId);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingAllEntries2() throws Exception {
        final String ledgerAndCursorName = "testFindNewestMatchingAllEntries2";
        // condition below assumes entries per ledger is 1
        // needs to be changed if entries per ledger is changed
        int expectedEntryId = 0;
        int entriesPerLedger = 1;
        internalTestFindNewestMatchingAllEntries(ledgerAndCursorName, entriesPerLedger, expectedEntryId);
    }

    @Test(timeOut = 20000)
    void testFindNewestMatchingAllEntriesSingleLedger() throws Exception {
        final String ledgerAndCursorName = "testFindNewestMatchingAllEntriesSingleLedger";
        ManagedLedgerConfig config = defaultConfig();
        // needs to be changed if entries per ledger is changed
        int expectedEntryId = 3;
        int entriesPerLedger = config.getMaxEntriesPerLedger();
        internalTestFindNewestMatchingAllEntries(ledgerAndCursorName, entriesPerLedger, expectedEntryId);
    }

    @Test(timeOut = 20000)
    void testReplayEntries() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position p1 = ledger.addEntry("entry1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry3".getBytes(Encoding));
        ledger.addEntry("entry4".getBytes(Encoding));

        // 1. Replay empty position set should return empty entry se
        Set<Position> positions = new HashSet<>();
        assertTrue(c1.replayEntries(positions).isEmpty());

        positions.add(p1);
        positions.add(p3);

        // 2. entries 1 and 3 should be returned, but they can be in any order
        List<Entry> entries = c1.replayEntries(positions);
        assertEquals(entries.size(), 2);
        assertTrue((Arrays.equals(entries.get(0).getData(), "entry1".getBytes(Encoding))
                && Arrays.equals(entries.get(1).getData(), "entry3".getBytes(Encoding)))
                || (Arrays.equals(entries.get(0).getData(), "entry3".getBytes(Encoding))
                && Arrays.equals(entries.get(1).getData(), "entry1".getBytes(Encoding))));
        entries.forEach(Entry::release);

        // 3. Fail on reading non-existing position
        Position invalidPosition = PositionFactory.create(100, 100);
        positions.add(invalidPosition);

        try {
            c1.replayEntries(positions);
            fail("Should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }
        positions.remove(invalidPosition);

        // 4. Fail to attempt to read mark-deleted position (p1)
        c1.markDelete(p2);

        try {
            // as mark-delete is at position: p2 it should read entry : p3
            assertEquals(1, c1.replayEntries(positions).size());
        } catch (ManagedLedgerException e) {
            fail("Should have not failed");
        }
    }

    @Test(timeOut = 20000)
    void testReplayEntriesReadsRunsOfClosePositionsTogether() throws Exception {
        replayRunsOfClosePositions("test_replay_runs", false, true);
    }

    @Test(timeOut = 20000)
    void testReplayEntriesReadsCachedPositionsAndRunsOfTheOthers() throws Exception {
        replayRunsOfClosePositions("test_replay_runs_partly_cached", true, true);
    }

    @Test(timeOut = 20000)
    void testReplayEntriesReadsRunsOfClosePositionsWithReadPositionBasedEviction() throws Exception {
        replayRunsOfClosePositions("test_replay_runs_read_position_eviction", false, false);
    }

    @Test
    void testReplayRunsAreBoundedByTheGapAndTheSizeOfTheEntries() {
        List<Position> positions = new ArrayList<>();
        for (long entryId : new long[]{0, 2, 4, 12, 30, 600, 601}) {
            positions.add(PositionFactory.create(1, entryId));
        }
        positions.add(PositionFactory.create(2, 0));
        // small entries: the positions in a ledger at most 8 entries apart
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 100, ledgerId -> 100, Long.MAX_VALUE)),
                List.of(List.of(0L, 2L, 4L, 12L), List.of(30L), List.of(600L, 601L), List.of(0L)));
        // 100 KiB entries: one entry in between fits the 192 KiB gap, and 10 entries the 1 MiB span
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 100 * 1024, ledgerId -> 100 * 1024,
                        Long.MAX_VALUE)),
                List.of(List.of(0L, 2L, 4L), List.of(12L), List.of(30L), List.of(600L, 601L), List.of(0L)));
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(List.of(PositionFactory.create(1, 0),
                        PositionFactory.create(1, 3)), 100 * 1024, ledgerId -> 100 * 1024, Long.MAX_VALUE)),
                List.of(List.of(0L), List.of(3L)));
        // entries larger than the gap: only adjacent positions are read together
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 200 * 1024, ledgerId -> 200 * 1024,
                        Long.MAX_VALUE)),
                List.of(List.of(0L), List.of(2L), List.of(4L), List.of(12L), List.of(30L), List.of(600L, 601L),
                        List.of(0L)));
        // a replay's runs take at most the given bytes of entries in between in all, by the estimated entry size of
        // their ledger; adjacent positions still make a run
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 100, ledgerId -> 100, 800)),
                List.of(List.of(0L, 2L, 4L), List.of(12L), List.of(30L), List.of(600L, 601L), List.of(0L)));
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 100, ledgerId -> ledgerId == 1 ? 1000 : 100,
                        8000)),
                List.of(List.of(0L, 2L, 4L), List.of(12L), List.of(30L), List.of(600L, 601L), List.of(0L)));
        // without an estimate, no entries in between
        assertEquals(runEntryIds(ManagedCursorImpl.replayRuns(positions, 100, ledgerId -> -1, Long.MAX_VALUE)),
                List.of(List.of(0L), List.of(2L), List.of(4L), List.of(12L), List.of(30L), List.of(600L, 601L),
                        List.of(0L)));
    }

    // A range read holds its permits on the inflight reads limiter until its wanted entries are released, which the
    // replay keeps until its other reads complete. With a limit that the wanted entries' own reads fit, the replay's
    // runs of 16 KiB entries, 8 entries apart, would take more than the limit together, and the last one would time
    // out waiting for permits, if the entries in between weren't bounded by the limiter's bytes that the wanted
    // entries leave.
    @Test
    void testReplayRangeReadsFitTheInflightReadsLimit() throws Exception {
        replayUnderInflightReadsLimit("test_replay_inflight_limit", false);
    }

    // The same, with a ledger of small entries after the ledger of the replayed 16 KiB entries, which makes the
    // managed ledger's average entry size smaller than the replayed ledger's: the limiter acquires the permits by the
    // replayed ledger's own entry size.
    @Test
    void testReplayRangeReadsFitTheInflightReadsLimitWithLedgersOfDifferentEntrySizes() throws Exception {
        replayUnderInflightReadsLimit("test_replay_inflight_limit_mixed", true);
    }

    private void replayUnderInflightReadsLimit(String name, boolean smallEntriesInTheNextLedger) throws Exception {
        ManagedLedgerFactoryConfig factoryConfig = new ManagedLedgerFactoryConfig();
        factoryConfig.setMaxCacheSize(0);
        factoryConfig.setManagedLedgerMaxReadsInFlightSize(5 * 1024 * 1024);
        factoryConfig.setManagedLedgerMaxReadsInFlightPermitsAcquireTimeoutMillis(500);
        ManagedLedgerFactoryImpl limitedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc, factoryConfig);
        try {
            ManagedLedgerConfig config = defaultConfig();
            config.setMaxEntriesPerLedger(377);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) limitedFactory.open(name, config);
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
            byte[] data = new byte[16 * 1024];
            Set<Position> positions = new TreeSet<>();
            for (int i = 0; i <= 376; i++) {
                Position position = ledger.addEntry(data);
                if (i % 8 == 0) {
                    positions.add(position);
                }
            }
            if (smallEntriesInTheNextLedger) {
                for (int i = 0; i <= 376; i++) {
                    ledger.addEntry(new byte[128]);
                }
                // the full ledger rolls over to a third, empty one in the background
                Awaitility.await().untilAsserted(() -> assertEquals(ledger.getLedgersInfo().size(), 3));
            }
            CompletableFuture<List<Entry>> replayed = new CompletableFuture<>();
            cursor.asyncReplayEntries(positions, new AsyncCallbacks.ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    replayed.complete(entries);
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    replayed.completeExceptionally(exception);
                }
            }, null);
            List<Entry> entries = replayed.get(10, TimeUnit.SECONDS);
            try {
                assertEquals(entries.stream().map(Entry::getPosition).sorted().toList(), List.copyOf(positions));
            } finally {
                entries.forEach(Entry::release);
            }
        } finally {
            limitedFactory.shutdown();
        }
    }

    private static List<List<Long>> runEntryIds(List<List<Position>> runs) {
        return runs.stream().map(run -> run.stream().map(Position::getEntryId).toList()).toList();
    }

    // Replays runs of close positions whose entries aren't cached, or of which every third one is cached, which is read
    // from the cache, with some entries in between the others cached too, which their range reads take from the cache.
    // With the expected read count based eviction, it checks the expected read counts too, which the read position
    // based eviction doesn't use: it can evict a replayed entry once the cursor's read position has passed it.
    private void replayRunsOfClosePositions(String name, boolean partlyCached, boolean evictionByExpectedReadCount)
            throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setCacheEvictionByExpectedReadCount(evictionByExpectedReadCount);
        config.setMaxEntriesPerLedger(300);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> added = new ArrayList<>();
        for (int i = 0; i < 600; i++) {
            added.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        // a run of every 8th entry longer than a range read takes, positions in both ledgers, and lone positions in
        // the second ledger, further apart than a range read's gap
        Set<Position> positions = new TreeSet<>();
        for (int i = 0; i < 296; i += 8) {
            positions.add(added.get(i));
        }
        positions.add(added.get(299));
        positions.add(added.get(300));
        positions.add(added.get(590));
        // the replay reads the entries from storage, unless they're cached
        ledger.entryCache.clear();
        if (partlyCached) {
            List<Position> toCache = new ArrayList<>();
            int i = 0;
            for (Position position : positions) {
                if (i++ % 3 == 0) {
                    toCache.add(position);
                }
            }
            // entries in between the uncached positions 8 and 16, and 32 and 40, which other cursors will read
            toCache.add(added.get(12));
            toCache.add(added.get(36));
            for (Position position : toCache) {
                // the replay positions with the expected read that the dispatcher adds for the replay
                int expectedReadCount = positions.contains(position) ? 1 : 2;
                CompletableFuture<Entry> read = new CompletableFuture<>();
                ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
                    @Override
                    public void readEntryComplete(Entry entry, Object ctx) {
                        read.complete(entry);
                    }

                    @Override
                    public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                        read.completeExceptionally(exception);
                    }
                }, null);
                Entry entry = read.get(10, TimeUnit.SECONDS);
                EntryImpl toInsert = EntryImpl.create(position, entry.getDataBuffer(), expectedReadCount);
                ledger.entryCache.insert(toInsert);
                toInsert.setDecreaseReadCountOnRelease(false);
                toInsert.release();
                entry.release();
                assertEquals(cachedExpectedReadCount(ledger, position), expectedReadCount);
            }
        }
        assertFalse(ledger.entryCache.hasEntry(added.get(1)));

        CompletableFuture<List<Entry>> replayed = new CompletableFuture<>();
        cursor.asyncReplayEntries(positions, new AsyncCallbacks.ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                replayed.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                replayed.completeExceptionally(exception);
            }
        }, null, true);

        List<Entry> entries = replayed.get(10, TimeUnit.SECONDS);
        // exactly the positions, in order, with their data, each with an expected read for the replay
        assertEquals(entries.stream().map(Entry::getPosition).toList(), new ArrayList<>(positions));
        for (Entry entry : entries) {
            assertEquals(new String(entry.getData(), Encoding), "entry-" + added.indexOf(entry.getPosition()));
        }
        if (!evictionByExpectedReadCount) {
            entries.forEach(Entry::release);
            return;
        }
        for (Entry entry : entries) {
            assertEquals(entry.getReadCountHandler().getExpectedReadCount(), 1,
                    "expected read count of " + entry.getPosition());
        }
        // the dispatcher adds the position 8 to the replay queue again, and releases the entries
        entries.get(1).getReadCountHandler().incrementExpectedReadCount();
        entries.forEach(Entry::release);
        // the replay's read is done, and the position added again keeps an expected read
        assertEquals(cachedExpectedReadCount(ledger, added.get(0)), 0);
        assertEquals(cachedExpectedReadCount(ledger, added.get(8)), 1);
        assertEquals(cachedExpectedReadCount(ledger, added.get(590)), 0);
        if (partlyCached) {
            // the entries in between that the cache had keep the other cursors' expected reads
            assertEquals(cachedExpectedReadCount(ledger, added.get(12)), 2);
            assertEquals(cachedExpectedReadCount(ledger, added.get(36)), 2);
        } else {
            // the entries in between that a range read took from storage are cached without expected reads, and the
            // entries outside the ranges aren't read
            assertEquals(cachedExpectedReadCount(ledger, added.get(1)), 0);
            assertFalse(ledger.entryCache.hasEntry(added.get(589)));
            // another cursor's read of the entry 1 has no expected read to take
            CompletableFuture<Entry> read = new CompletableFuture<>();
            ledger.asyncReadEntry(added.get(1), new AsyncCallbacks.ReadEntryCallback() {
                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    read.complete(entry);
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    read.completeExceptionally(exception);
                }
            }, null);
            read.get(10, TimeUnit.SECONDS).release();
            assertEquals(cachedExpectedReadCount(ledger, added.get(1)), 0);
            // and a replay of it adds an expected read for the replay
            CompletableFuture<List<Entry>> replayedAgain = new CompletableFuture<>();
            cursor.asyncReplayEntries(Set.of(added.get(1)), new AsyncCallbacks.ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    replayedAgain.complete(entries);
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    replayedAgain.completeExceptionally(exception);
                }
            }, null, true);
            Entry entry = replayedAgain.get(10, TimeUnit.SECONDS).get(0);
            assertEquals(entry.getReadCountHandler().getExpectedReadCount(), 1);
            entry.release();
            assertEquals(cachedExpectedReadCount(ledger, added.get(1)), 0);
        }
    }

    @Test(timeOut = 20000)
    void testReplayAtReadPositionMovesReadPositionForwardOnce() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("test_replay_at_read_position");
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> added = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            added.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        assertEquals(cursor.getReadPosition(), added.get(0));

        // a replay of the read position moves it to the next position, so that a normal read doesn't read it again
        cursor.replayEntries(Set.of(added.get(0))).forEach(Entry::release);
        assertEquals(cursor.getReadPosition(), added.get(1));

        // a normal read of the entries 1 and 2 completes while a replay of the entry 1 compares it with the read
        // position: the replay must neither move the read position back to the entry 2 nor past the entry 3
        Position afterNormalRead = added.get(2).getNext();
        Position replayed = added.get(1);
        AtomicBoolean normalReadCompleted = new AtomicBoolean();
        Position racingReplayPosition = new Position() {
            @Override
            public long getLedgerId() {
                return replayed.getLedgerId();
            }

            @Override
            public long getEntryId() {
                return replayed.getEntryId();
            }

            @Override
            public int compareTo(Position that) {
                int result = replayed.compareTo(that);
                if (that == cursor.readPosition && normalReadCompleted.compareAndSet(false, true)) {
                    cursor.setReadPosition(afterNormalRead);
                }
                return result;
            }

            @Override
            public boolean equals(Object obj) {
                return replayed.equals(obj);
            }

            @Override
            public int hashCode() {
                return replayed.hashCode();
            }
        };
        List<Entry> entries = cursor.replayEntries(Set.of(racingReplayPosition));
        assertEquals(entries.size(), 1);
        assertEquals(new String(entries.get(0).getData(), Encoding), "entry-1");
        entries.forEach(Entry::release);
        assertTrue(normalReadCompleted.get());
        assertEquals(cursor.getReadPosition(), afterNormalRead);
    }

    @Test(timeOut = 20000)
    void testReadsOfAnInactiveCursorAreNotCached() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setCacheEvictionByExpectedReadCount(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("test_inactive_cursor_reads", config);
        ManagedCursorImpl active = (ManagedCursorImpl) ledger.openCursor("active");
        ManagedCursorImpl inactive = (ManagedCursorImpl) ledger.openCursor("inactive");
        List<Position> added = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            added.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        ledger.entryCache.clear();
        inactive.setInactive();
        // an active cursor's reads are cached with an expected read, and an inactive cursor's aren't cached
        assertEquals(active.getNumberOfCursorsAtSamePositionOrBefore(), 1);
        assertEquals(inactive.getNumberOfCursorsAtSamePositionOrBefore(), EntryImpl.NO_EXPECTED_READ_COUNT);

        List<Entry> entries = inactive.readEntries(10);
        assertEquals(entries.size(), 10);
        entries.forEach(Entry::release);
        for (Position position : added) {
            assertFalse(ledger.entryCache.hasEntry(position));
        }
    }

    // The expected read count of the cached entry, which reading it doesn't change
    private static int cachedExpectedReadCount(ManagedLedgerImpl ledger, Position position) throws Exception {
        assertTrue(ledger.entryCache.hasEntry(position));
        CompletableFuture<Entry> read = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                read.complete(entry);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                read.completeExceptionally(exception);
            }
        }, null);
        EntryImpl entry = (EntryImpl) read.get(10, TimeUnit.SECONDS);
        int expectedReadCount = entry.getReadCountHandler() != null
                ? entry.getReadCountHandler().getExpectedReadCount() : -1;
        entry.setDecreaseReadCountOnRelease(false);
        entry.release();
        return expectedReadCount;
    }

    @Test(timeOut = 20000)
    void testGetLastIndividualDeletedRange() throws Exception {
        ManagedLedger ledger = factory.open("test_last_individual_deleted", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position markDeletedPosition = c1.getMarkDeletedPosition();
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("entry" + i).getBytes(Encoding));
        }
        Position p1 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 1);
        Position p2 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 2);
        Position p3 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 5);
        Position p4 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 6);

        c1.delete(Lists.newArrayList(p1, p2, p3, p4));

        assertEquals(c1.getLastIndividualDeletedRange(), Range.openClosed(PositionFactory.create(p3.getLedgerId(),
                p3.getEntryId() - 1), p4));

        Position p5 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 8);
        c1.delete(p5);

        assertEquals(c1.getLastIndividualDeletedRange(), Range.openClosed(PositionFactory.create(p5.getLedgerId(),
                p5.getEntryId() - 1), p5));

    }

    @Test(timeOut = 20000)
    void testTrimDeletedEntries() throws ManagedLedgerException, InterruptedException {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position markDeletedPosition = c1.getMarkDeletedPosition();
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("entry" + i).getBytes(Encoding));
        }
        Position p1 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 1);
        Position p2 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 2);
        Position p3 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 5);
        Position p4 = PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 6);

        c1.delete(Lists.newArrayList(p1, p2, p3, p4));

        EntryImpl entry1 = createEntry(p1);
        EntryImpl entry2 = createEntry(p2);
        EntryImpl entry3 = createEntry(p3);
        EntryImpl entry4 = createEntry(p4);
        EntryImpl entry5 = createEntry(
                PositionFactory.create(markDeletedPosition.getLedgerId(), markDeletedPosition.getEntryId() + 7));
        List<Entry> entries = Lists.newArrayList(entry1, entry2, entry3, entry4, entry5);

        c1.trimDeletedEntries(entries);
        assertEquals(entries.size(), 1);
        assertEquals(entries.get(0).getPosition(), PositionFactory.create(markDeletedPosition.getLedgerId(),
                markDeletedPosition.getEntryId() + 7));

        assertEquals(entry1.refCnt(), 0);
        assertEquals(entry2.refCnt(), 0);
        assertEquals(entry3.refCnt(), 0);
        assertEquals(entry4.refCnt(), 0);

        // release remaining entry
        entries.forEach(Entry::release);
    }

    private static EntryImpl createEntry(Position p1) {
        return createEntryAndReleaseBuffer(p1, ByteBufAllocator.DEFAULT.buffer(0));
    }

    private static EntryImpl createEntryAndReleaseBuffer(Position p1, ByteBuf buffer) {
        EntryImpl entry = EntryImpl.create(p1, buffer, 0);
        buffer.release();
        return entry;
    }

    @Test(timeOut = 20000)
    void outOfOrderAcks() throws Exception {
        ManagedLedger ledger = factory.open("outOfOrderAcks", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        int num = 10;

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            positions.add(ledger.addEntry("entry".getBytes()));
        }

        assertEquals(c1.getNumberOfEntriesInBacklog(false), num);

        c1.delete(positions.get(3));
        assertEquals(c1.getNumberOfEntriesInBacklog(false), num - 1);

        c1.delete(positions.get(2));
        assertEquals(c1.getNumberOfEntriesInBacklog(false), num - 2);

        c1.delete(positions.get(1));
        assertEquals(c1.getNumberOfEntriesInBacklog(false), num - 3);

        c1.delete(positions.get(0));
        assertEquals(c1.getNumberOfEntriesInBacklog(false), num - 4);
    }

    @Test(timeOut = 20000)
    void randomOrderAcks() throws Exception {
        ManagedLedger ledger = factory.open("outOfOrderAcks", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        int num = 10;

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < num; i++) {
            positions.add(ledger.addEntry("entry".getBytes()));
        }

        assertEquals(c1.getNumberOfEntriesInBacklog(false), num);

        // Randomize the ack sequence
        Collections.shuffle(positions);

        int toDelete = num;
        for (Position p : positions) {
            assertEquals(c1.getNumberOfEntriesInBacklog(false), toDelete);
            c1.delete(p);
            --toDelete;
            assertEquals(c1.getNumberOfEntriesInBacklog(false), toDelete);
        }
    }

    @Test(timeOut = 20000)
    void testGetEntryAfterN() throws Exception {
        ManagedLedger ledger = factory.open("testGetEntryAfterN", initManagedLedgerConfig(defaultConfig()));

        ManagedCursor c1 = ledger.openCursor("c1");

        Position pos1 = ledger.addEntry("msg1".getBytes());
        Position pos2 = ledger.addEntry("msg2".getBytes());
        Position pos3 = ledger.addEntry("msg3".getBytes());
        Position pos4 = ledger.addEntry("msg4".getBytes());
        Position pos5 = ledger.addEntry("msg5".getBytes());

        List<Entry> entries = c1.readEntries(4);
        entries.forEach(Entry::release);
        long currentLedger = (c1.getMarkDeletedPosition()).getLedgerId();

        // check if the first message is returned for '0'
        Entry e = c1.getNthEntry(1, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg1".getBytes());

        // check that if we call get entry for the same position twice, it returns the same entry
        e = c1.getNthEntry(1, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg1".getBytes());

        // check for a position 'n' after md position
        e = c1.getNthEntry(3, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg3".getBytes());

        // check for the last position
        e = c1.getNthEntry(5, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg5".getBytes());

        // check for a position outside the limits of the number of entries that exists, it should return null
        e = c1.getNthEntry(10, IndividualDeletedEntries.Exclude);
        assertNull(e);

        // check that the mark delete and read positions have not been updated after all the previous operations
        assertEquals(c1.getMarkDeletedPosition(), PositionFactory.create(currentLedger, -1));
        assertEquals(c1.getReadPosition(), PositionFactory.create(currentLedger, 4));

        c1.markDelete(pos4);
        assertEquals(c1.getMarkDeletedPosition(), pos4);
        e = c1.getNthEntry(1, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg5".getBytes());

        c1.readEntries(1);
        c1.markDelete(pos5);

        e = c1.getNthEntry(1, IndividualDeletedEntries.Exclude);
        assertNull(e);
    }

    @DataProvider(name = "skipOrGetNthEntry")
    public static Object[][] skipOrGetNthEntry() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * An acknowledgment that moves the mark-delete position over the individually deleted entries must not land
     * between reading the mark-delete position and counting the individually deleted entries. Otherwise the
     * deleted entries counted from the old state get skipped again from the new mark-delete position, and entries
     * that were never acknowledged get skipped.
     */
    @Test(timeOut = 20000, dataProvider = "skipOrGetNthEntry")
    void testPositionAfterNIsComputedFromConsistentCursorState(boolean skip) throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(
                "testPositionAfterNIsComputedFromConsistentCursorState-" + skip,
                initManagedLedgerConfig(defaultConfig())));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        cursor.delete(positions.get(1));
        cursor.delete(positions.get(2));

        // While the position after N is being computed, acknowledge entry 0 from another thread. That moves the
        // mark-delete position to entry 2 and removes the individually deleted range (0, 2].
        ReentrantReadWriteLock cursorLock = (ReentrantReadWriteLock) cursor.lock;
        Thread callerThread = Thread.currentThread();
        AtomicBoolean armed = new AtomicBoolean(true);
        AtomicReference<Thread> ackThread = new AtomicReference<>();
        AtomicReference<Throwable> ackFailure = new AtomicReference<>();
        AtomicBoolean ackBlockedByCursorLock = new AtomicBoolean();
        doAnswer(invocation -> {
            if (Thread.currentThread() == callerThread && armed.compareAndSet(true, false)) {
                Thread thread = new Thread(() -> {
                    try {
                        cursor.delete(positions.get(0));
                    } catch (Throwable t) {
                        ackFailure.set(t);
                    }
                }, "concurrent-ack");
                ackThread.set(thread);
                thread.start();
                Awaitility.await().until(() -> cursorLock.hasQueuedThread(thread) || !thread.isAlive());
                ackBlockedByCursorLock.set(cursorLock.hasQueuedThread(thread));
            }
            return invocation.callRealMethod();
        }).when(ledger).getPositionAfterN(any(), anyLong(), any());

        // skip or read the 2nd entry that isn't individually deleted: entry 3
        if (skip) {
            cursor.skipEntries(2, IndividualDeletedEntries.Exclude);
        } else {
            Entry entry = cursor.getNthEntry(2, IndividualDeletedEntries.Exclude);
            assertNotNull(entry);
            assertEquals(entry.getPosition(), positions.get(3));
            entry.release();
        }
        assertNotNull(ackThread.get());
        ackThread.get().join();
        assertNull(ackFailure.get());

        assertTrue(ackBlockedByCursorLock.get(),
                "the acknowledgment should wait until the position after N has been computed");
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(skip ? 3 : 2));
        assertEquals(cursor.getNumberOfEntries(), skip ? 6 : 7);
    }

    @Test(timeOut = 20000)
    void testGetEntryAfterNWithIndividualDeletedMessages() throws Exception {
        ManagedLedger ledger = factory.open("testGetEnteryAfterNWithIndividualDeletedMessages",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursor c1 = ledger.openCursor("c1");

        Position pos1 = ledger.addEntry("msg1".getBytes());
        Position pos2 = ledger.addEntry("msg2".getBytes());
        Position pos3 = ledger.addEntry("msg3".getBytes());
        Position pos4 = ledger.addEntry("msg4".getBytes());
        Position pos5 = ledger.addEntry("msg5".getBytes());

        c1.delete(pos3);
        c1.delete(pos4);

        Entry e = c1.getNthEntry(3, IndividualDeletedEntries.Exclude);
        assertEquals(e.getDataAndRelease(), "msg5".getBytes());

        e = c1.getNthEntry(3, IndividualDeletedEntries.Include);
        assertEquals(e.getDataAndRelease(), "msg3".getBytes());
    }

    @Test(timeOut = 20000)
    void cancelReadOperation() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

        ManagedCursor c1 = ledger.openCursor("c1");

        // No read request so far
        assertFalse(c1.cancelPendingReadRequest());

        CountDownLatch counter = new CountDownLatch(1);

        c1.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                counter.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }
        }, null, PositionFactory.LATEST);

        assertTrue(c1.cancelPendingReadRequest());

        CountDownLatch counter2 = new CountDownLatch(1);

        c1.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                counter2.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                counter2.countDown();
            }
        }, null, PositionFactory.LATEST);

        ledger.addEntry("entry-1".getBytes(Encoding));

        Thread.sleep(100);

        // Read operation should have already been completed
        assertFalse(c1.cancelPendingReadRequest());

        counter2.await();
    }

    @Test(timeOut = 20000)
    public void testReopenMultipleTimes() throws Exception {
        ManagedLedger ledger = factory.open("testReopenMultipleTimes", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        Position mdPosition = c1.getMarkDeletedPosition();

        c1.close();
        ledger.close();

        ledger = factory.open("testReopenMultipleTimes", initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");

        // since the empty data ledger will be deleted, the cursor position should also be updated
        assertNotEquals(c1.getMarkDeletedPosition(), mdPosition);

        c1.close();
        ledger.close();

        ledger = factory.open("testReopenMultipleTimes", initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");
    }

    @Test(timeOut = 20000)
    public void testOutOfOrderDeletePersistenceWithClose() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig());

        ManagedCursor c1 = ledger.openCursor("c1");
        List<Position> addedPositions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Position p = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            addedPositions.add(p);
        }

        // Acknowledge few messages leaving holes
        c1.delete(addedPositions.get(2));
        c1.delete(addedPositions.get(5));
        c1.delete(addedPositions.get(7));
        c1.delete(addedPositions.get(8));
        c1.delete(addedPositions.get(9));

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 20 - 5);

        ledger.close();
        factory.shutdown();

        // Re-Open
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory.open("my_test_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 20 - 5);

        List<Entry> entries = c1.readEntries(20);
        assertEquals(entries.size(), 20 - 5);

        List<String> entriesStr = entries.stream().map(e -> new String(e.getDataAndRelease(), Encoding))
                .collect(Collectors.toList());
        assertEquals(entriesStr.get(0), "dummy-entry-0");
        assertEquals(entriesStr.get(1), "dummy-entry-1");
        // Entry-2 was deleted
        assertEquals(entriesStr.get(2), "dummy-entry-3");
        assertEquals(entriesStr.get(3), "dummy-entry-4");
        // Entry-6 was deleted
        assertEquals(entriesStr.get(4), "dummy-entry-6");

        assertFalse(c1.hasMoreEntries());
    }

    @Test(timeOut = 20000)
    public void testOutOfOrderDeletePersistenceAfterCrash() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig());

        ManagedCursor c1 = ledger.openCursor("c1");
        List<Position> addedPositions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Position p = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            addedPositions.add(p);
        }

        // Acknowledge few messages leaving holes
        c1.delete(addedPositions.get(2));
        c1.delete(addedPositions.get(5));
        c1.delete(addedPositions.get(7));
        c1.delete(addedPositions.get(8));
        c1.delete(addedPositions.get(9));

        assertEquals(c1.getNumberOfEntriesInBacklog(false), 20 - 5);

        // Re-Open
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", defaultConfig());
        c1 = ledger.openCursor("c1");
        assertEquals(c1.getNumberOfEntriesInBacklog(false), 20 - 5);

        List<Entry> entries = c1.readEntries(20);
        assertEquals(entries.size(), 20 - 5);

        List<String> entriesStr = entries.stream().map(e -> new String(e.getDataAndRelease(), Encoding))
                .collect(Collectors.toList());
        assertEquals(entriesStr.get(0), "dummy-entry-0");
        assertEquals(entriesStr.get(1), "dummy-entry-1");
        // Entry-2 was deleted
        assertEquals(entriesStr.get(2), "dummy-entry-3");
        assertEquals(entriesStr.get(3), "dummy-entry-4");
        // Entry-6 was deleted
        assertEquals(entriesStr.get(4), "dummy-entry-6");

        assertFalse(c1.hasMoreEntries());
    }

    /**
     * <pre>
     * Verifies that {@link ManagedCursorImpl#createNewMetadataLedger()} cleans up orphan ledgers if fails to switch new
     * ledger.
     * </pre>
     * @throws Exception
     */
    @Test(timeOut = 5000)
    public void testLeakFailedLedgerOfManageCursor() throws Exception {

        ManagedLedgerConfig mlConfig = defaultConfig();
        ManagedLedger ledger = factory.open("my_test_ledger", mlConfig);

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        CountDownLatch latch = new CountDownLatch(1);
        c1.createNewMetadataLedger(new VoidCallback() {
            @Override
            public void operationComplete() {
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                latch.countDown();
            }
        });

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        // Advance the version with valid native cursor bytes, still pointing to the already published ledger.
        // The next candidate is unreferenced and its old-version CAS is definitively fenced.
        String path = "/managed-ledgers/my_test_ledger/c1";
        byte[] validCursorInfo = metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getValue();
        metadataStore.put(path, validCursorInfo, Optional.empty()).get(5, TimeUnit.SECONDS);

        // The cursor's local version is stale, so publishing another candidate fails with BadVersionException.
        CountDownLatch latch2 = new CountDownLatch(1);
        Set<Long> existingLedgers = new HashSet<>(bkc.getLedgerMap().keySet());
        AtomicReference<ManagedLedgerException> publicationFailure = new AtomicReference<>();
        c1.createNewMetadataLedger(new VoidCallback() {
            @Override
            public void operationComplete() {
                latch2.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                publicationFailure.set(exception);
                latch2.countDown();
            }
        });

        assertTrue(latch2.await(5, TimeUnit.SECONDS));
        assertThat(publicationFailure.get()).isInstanceOf(MetaStoreException.BadVersionException.class);
        assertThat(bkc.getLedgerMap().keySet()).as("only the rejected candidate is removed")
                .containsExactlyInAnyOrderElementsOf(existingLedgers);
    }

    @Test(timeOut = 30000)
    public void testThrowingMarkDeleteCallbackDoesNotBlockLedgerSwitchFailure() throws Exception {
        String ledgerName = "throwing_mark_delete_callback_switch_failure";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        Position position = ledger.addEntry("entry".getBytes(Encoding));

        // Make the next cursor-ledger switch fail with a MetaStoreException (stale version).
        String path = "/managed-ledgers/" + ledgerName + "/c1";
        byte[] cursorInfo = metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getValue();
        metadataStore.put(path, cursorInfo, Optional.empty()).get(5, TimeUnit.SECONDS);

        CountDownLatch secondFailed = new CountDownLatch(1);
        MarkDeleteCallback throwing = new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                throw new IllegalStateException("callback failure");
            }
        };
        MarkDeleteCallback healthy = new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                secondFailed.countDown();
            }
        };
        synchronized (c1.pendingMarkDeleteOps) {
            c1.pendingMarkDeleteOps.add(c1.new MarkDeleteEntry(position, Map.of(), throwing, null));
            c1.pendingMarkDeleteOps.add(c1.new MarkDeleteEntry(position, Map.of(), healthy, null));
        }

        c1.startCreatingNewMetadataLedger();

        assertTrue(secondFailed.await(10, TimeUnit.SECONDS),
                "every queued mark-delete callback must be failed even if an earlier one throws");
        Field switchField = ManagedCursorImpl.class.getDeclaredField("ledgerSwitchFuture");
        switchField.setAccessible(true);
        CompletableFuture<?> switchFuture = (CompletableFuture<?>) switchField.get(c1);
        switchFuture.get(10, TimeUnit.SECONDS);
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerIsRetainedWhenMetadataCommitResponseIsLost() throws Exception {
        String ledgerName = "cursor_ledger_lost_commit_response";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        long previousLedger = cursor.getCursorLedger();

        failNextPut.set(true);
        // The store reports the node's creation timestamp, so reconciliation recognizes and adopts the committed CAS.
        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);

        assertThat(committed.get()).as("the real cursor CAS committed before its response failed").isNotNull();
        ManagedCursorInfo published = readCursorInfo(ledger, cursorName);
        assertThat(published).as("the native cursor node remains readable").isNotNull();
        assertThat(published.getCursorsLedgerId()).isNotEqualTo(previousLedger).isGreaterThanOrEqualTo(0);
        assertThat(cursor.getCursorLedger()).as("the cursor adopts the committed ledger")
                .isEqualTo(published.getCursorsLedgerId());
        assertThat(metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getStat().getVersion())
                .isEqualTo(committed.get().getVersion());
        assertThat(bkc.getLedgerMap()).as("a cursor ledger published by the committed CAS is not an orphan")
                .containsKey(published.getCursorsLedgerId());
    }

    @Test(timeOut = 20000)
    public void testAckSucceedsAfterLostFirstPublicationResponseOfNewlyCreatedCursor() throws Exception {
        String ledgerName = "cursor_lost_first_publication_response";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        reportNoCreationTimestampOnCreate(spyStore, path);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        List<Position> positions = addEntriesWithUnacknowledgedTail(ledger, 2);
        Set<Long> ledgersBeforeAcks = new HashSet<>(bkc.getLedgerMap().keySet());

        failNextPut.set(true);
        // The first ACK publishes the cursor's first ledger. The publication commits but its response is lost.
        markDeleteIgnoringFailure(cursor, positions.get(0));
        assertThat(committed.get()).as("the first publication committed before its response failed").isNotNull();

        cursor.markDelete(positions.get(1));

        assertAckStateIsPublishedWithoutRetainedCandidates(ledger, cursorName, ledgersBeforeAcks, positions.get(1));
    }

    @Test(timeOut = 20000)
    public void testAckSucceedsAfterCursorNodeReadFailureAndLostFirstPublicationResponse() throws Exception {
        String ledgerName = "cursor_node_read_failure_lost_first_publication";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicBoolean failNextRead = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        reportNoCreationTimestampOnCreate(spyStore, path);
        doAnswer(invocation -> {
            if (failNextRead.compareAndSet(true, false)) {
                return CompletableFuture.failedFuture(new MetadataStoreException("cursor node read unavailable"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).get(eq(path));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);

        // The first read of the new cursor node fails, wherever the cursor performs it.
        failNextRead.set(true);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        List<Position> positions = addEntriesWithUnacknowledgedTail(ledger, 3);
        Set<Long> ledgersBeforeAcks = new HashSet<>(bkc.getLedgerMap().keySet());

        failNextPut.set(true);
        markDeleteIgnoringFailure(cursor, positions.get(0));
        markDeleteIgnoringFailure(cursor, positions.get(1));
        assertThat(failNextRead.get()).as("the cursor node read failed once").isFalse();
        assertThat(committed.get()).as("the first publication committed before its response failed").isNotNull();

        cursor.markDelete(positions.get(2));

        assertAckStateIsPublishedWithoutRetainedCandidates(ledger, cursorName, ledgersBeforeAcks, positions.get(2));
    }

    @Test(timeOut = 20000)
    public void testAckSucceedsAfterLostCursorPropertiesResponseOfNewlyCreatedCursor() throws Exception {
        String ledgerName = "cursor_lost_properties_response";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        reportNoCreationTimestampOnCreate(spyStore, path);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        List<Position> positions = addEntriesWithUnacknowledgedTail(ledger, 2);
        Set<Long> ledgersBeforeAcks = new HashSet<>(bkc.getLedgerMap().keySet());

        // The cursor node advances past the version that the new cursor holds, but the cursor does not see it.
        failNextPut.set(true);
        cursor.setCursorProperties(Map.of("lost", "response")).handle((ignored, error) -> null)
                .get(5, TimeUnit.SECONDS);
        assertThat(committed.get()).as("the properties update committed before its response failed").isNotNull();

        markDeleteIgnoringFailure(cursor, positions.get(0));
        cursor.markDelete(positions.get(1));

        assertAckStateIsPublishedWithoutRetainedCandidates(ledger, cursorName, ledgersBeforeAcks, positions.get(1));
    }

    private void reportNoCreationTimestampOnCreate(FaultInjectionMetadataStore spyStore, String path) {
        // Like ZooKeeper, report no creation timestamp for the node that a put has just created.
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
            return real.thenApply(stat -> new Stat(stat.getPath(), stat.getVersion(), 0, 0, stat.isEphemeral(), true));
        }).when(spyStore).put(eq(path), any(byte[].class), eq(Optional.of(-1L)), anySet());
    }

    private ManagedLedgerImpl openWithOwnershipChecker(ManagedLedgerFactoryImpl factory, String ledgerName)
            throws Exception {
        return openWithOwnershipChecker(factory, ledgerName, () -> CompletableFuture.completedFuture(true));
    }

    private ManagedLedgerImpl openWithOwnershipChecker(ManagedLedgerFactoryImpl factory, String ledgerName,
            Supplier<CompletableFuture<Boolean>> ownershipChecker) throws Exception {
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        // Brokers open managed ledgers with an ownership checker.
        factory.asyncOpen(ledgerName, defaultConfig(), new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object context) {
                opened.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException error, Object context) {
                opened.completeExceptionally(error);
            }
        }, ownershipChecker, null);
        return (ManagedLedgerImpl) opened.get(5, TimeUnit.SECONDS);
    }

    private List<Position> addEntriesWithUnacknowledgedTail(ManagedLedgerImpl ledger, int acknowledged)
            throws Exception {
        List<Position> positions = new ArrayList<>();
        // One more entry stays unacknowledged, so a recovered mark-delete position is not moved to the next ledger.
        for (int index = 0; index <= acknowledged; index++) {
            positions.add(ledger.addEntry(("entry-" + index).getBytes(Encoding)));
        }
        return positions;
    }

    private static void markDeleteIgnoringFailure(ManagedCursorImpl cursor, Position position)
            throws InterruptedException {
        try {
            cursor.markDelete(position);
        } catch (ManagedLedgerException ignored) {
            // An injected metadata failure may be reported to this ACK.
        }
    }

    private void assertAckStateIsPublishedWithoutRetainedCandidates(ManagedLedgerImpl ledger, String cursorName,
            Set<Long> ledgersBeforeAcks, Position acknowledged) throws Exception {
        long published = readCursorInfo(ledger, cursorName).getCursorsLedgerId();
        Set<Long> createdLedgers = new HashSet<>(bkc.getLedgerMap().keySet());
        createdLedgers.removeAll(ledgersBeforeAcks);
        assertThat(createdLedgers).as("no unpublished candidate cursor ledger is retained").containsExactly(published);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), defaultConfig()).openCursor(cursorName);
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(acknowledged);
    }

    @Test(timeOut = 20000)
    public void testCursorAckStateSurvivesLostMetadataCommitResponse() throws Exception {
        String ledgerName = "cursor_ack_state_lost_commit_response";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        ManagedLedgerConfig config = defaultConfig();
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMetadataMaxEntriesPerLedger(Integer.MAX_VALUE);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        List<Position> positions = new ArrayList<>();
        for (int index = 0; index < 8; index++) {
            positions.add(ledger.addEntry(("entry-" + index).getBytes(Encoding)));
        }
        cursor.markDelete(positions.get(0), Map.of("checkpoint", 31L));
        cursor.delete(positions.get(2));
        deleteBatchIndex(cursor, positions.get(4), 10, List.of(new IntRange().setStart(1).setEnd(3)));
        assertThat(cursor.isMessageDeleted(positions.get(1))).isFalse();
        assertThat(cursor.isMessageDeleted(positions.get(2))).isTrue();
        long[] expectedBatchMask = cursor.getDeletedBatchIndexesAsLongArray(positions.get(4));
        assertThat(expectedBatchMask).as("the fixture contains a partial batch ACK mask").isNotNull();
        expectedBatchMask = expectedBatchMask.clone();
        long expectedBacklog = cursor.getNumberOfEntriesInBacklog(false);

        failNextPut.set(true);
        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);
        assertThat(committed.get()).as("the real cursor CAS committed before its response failed").isNotNull();
        ManagedCursorInfo published = readCursorInfo(ledger, cursorName);
        assertThat(published).isNotNull();
        assertThat(cursor.getCursorLedger()).as("the cursor adopts the committed ledger")
                .isEqualTo(published.getCursorsLedgerId());
        // Rollover puts the complete ranges and batch masks in the new ledger, not in this node.
        assertThat(published.getIndividualDeletedMessagesCount()).isZero();
        assertThat(published.getBatchedEntryDeletionIndexInfosCount()).isZero();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl recoveredLedger = (ManagedLedgerImpl) recoveryFactory.open(ledgerName, config);
        ManagedCursor recovered = recoveredLedger.openCursor(cursorName);
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(positions.get(0));
        assertThat(recovered.getProperties()).containsEntry("checkpoint", 31L);
        assertThat(recovered.isMessageDeleted(positions.get(1))).as("the original unacknowledged hole survives")
                .isFalse();
        assertThat(recovered.isMessageDeleted(positions.get(2))).as("the individual ACK survives recovery").isTrue();
        assertThat(recovered.isMessageDeleted(positions.get(3))).isFalse();
        assertThat(recovered.getDeletedBatchIndexesAsLongArray(positions.get(4)))
                .as("partial batch ACK bits survive recovery from the published cursor ledger")
                .containsExactly(expectedBatchMask);
        assertThat(recovered.getNumberOfEntriesInBacklog(false)).isEqualTo(expectedBacklog);
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerIsRetainedWhenFailedMetadataWriteCommitsAfterRead() throws Exception {
        String ledgerName = "cursor_ledger_late_metadata_commit";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<byte[]> delayedValue = new AtomicReference<>();
        AtomicReference<Optional<Long>> delayedVersion = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                delayedValue.set(((byte[]) invocation.getArgument(1)).clone());
                delayedVersion.set(invocation.getArgument(2));
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write response was lost"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        long previousLedger = cursor.getCursorLedger();

        failNextPut.set(true);
        createCursorMetadataLedger(cursor).handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
        assertThat(delayedValue.get()).as("the original CAS remains pending on the server").isNotNull();
        ManagedCursorInfo intended = ((MetaStoreImpl) ledger.getStore()).parseManagedCursorInfo(delayedValue.get());
        long candidate = intended.getCursorsLedgerId();
        assertThat(candidate).isNotEqualTo(previousLedger).isGreaterThanOrEqualTo(0);
        assertThat(readCursorInfo(ledger, cursorName).getCursorsLedgerId())
                .as("a read after the failed future can still observe the old pointer").isEqualTo(previousLedger);

        try {
            // Run the original server CAS only after the native read above, without changing its expected version.
            metadataStore.put(path, delayedValue.get(), delayedVersion.get()).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException error) {
            // A repair may explicitly fence the old CAS. In that case it must prove version advancement.
            assertThat(MetadataStoreException.unwrap(error))
                    .isInstanceOf(MetadataStoreException.BadVersionException.class);
            assertThat(metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getStat().getVersion())
                    .isGreaterThan(delayedVersion.get().orElseThrow());
            assertThat(readCursorInfo(ledger, cursorName).getCursorsLedgerId()).isNotEqualTo(candidate);
            return;
        }
        assertThat(readCursorInfo(ledger, cursorName).getCursorsLedgerId()).isEqualTo(candidate);
        assertThat(bkc.getLedgerMap()).as("a late successful CAS must not publish a deleted candidate")
                .containsKey(candidate);
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerIsRetainedWhenPublicationReconciliationReadFails() throws Exception {
        String ledgerName = "cursor_ledger_reconciliation_read_failure";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicBoolean failNextRead = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        doAnswer(invocation -> {
            if (committed.get() != null && failNextRead.compareAndSet(true, false)) {
                return CompletableFuture.failedFuture(new MetadataStoreException("reconciliation read unavailable"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).get(eq(path));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);

        failNextRead.set(true);
        failNextPut.set(true);
        CompletableFuture<Void> result = createCursorMetadataLedger(cursor);
        result.handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
        assertThat(result.isCompletedExceptionally()).isTrue();
        assertThat(committed.get()).isNotNull();
        ManagedCursorInfo published = ((MetaStoreImpl) ledger.getStore()).parseManagedCursorInfo(
                metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getValue());
        assertThat(bkc.getLedgerMap()).as("an unavailable reconciliation read cannot prove an orphan")
                .containsKey(published.getCursorsLedgerId());
        assertThat(bkc.getLedgerMap().get(published.getCursorsLedgerId()).getLedgerMetadata().isClosed()).isTrue();
        try {
            result.get(5, TimeUnit.SECONDS);
            fail("the original publication failure must still be reported");
        } catch (ExecutionException error) {
            assertThat(error.getCause()).hasMessageContaining("write response was lost");
        }
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationRequiresTheCompleteAttemptedInfo() throws Exception {
        String ledgerName = "cursor_ledger_publication_changed_info";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<MetaStoreImpl> parser = new AtomicReference<>();
        AtomicReference<ManagedCursorInfo> changedInfo = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                byte[] submitted = ((byte[]) invocation.getArgument(1)).clone();
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                ManagedCursorInfo changed = parser.get().parseManagedCursorInfo(submitted);
                changed.addCursorProperty().setName("concurrent").setValue("preserve");
                changedInfo.set(changed);
                return real.thenCompose(stat -> metadataStore.put(path, parser.get().compressCursorInfo(changed),
                                Optional.of(stat.getVersion())))
                        .thenCompose(stat -> CompletableFuture.<Stat>failedFuture(
                                new MetadataStoreException("write response was lost")));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        parser.set((MetaStoreImpl) ledger.getStore());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        long previousLedger = cursor.getCursorLedger();

        failNextPut.set(true);
        CompletableFuture<Void> result = createCursorMetadataLedger(cursor);
        result.handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
        assertThat(result.isCompletedExceptionally())
                .as("matching only the ledger ID must not turn a different publication into success").isTrue();
        assertThat(cursor.getCursorLedger()).isEqualTo(previousLedger);
        ManagedCursorInfo published = readCursorInfo(ledger, cursorName);
        assertThat(published).isEqualTo(changedInfo.get());
        assertThat(bkc.getLedgerMap()).as("the changed native node still references the candidate")
                .containsKey(published.getCursorsLedgerId());
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationReconciliationDoesNotReopenClosingCursor() throws Exception {
        String ledgerName = "cursor_ledger_publication_while_closing";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        CompletableFuture<Stat> committed = new CompletableFuture<>();
        CompletableFuture<Void> failResponse = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                return real.thenCompose(stat -> {
                    committed.complete(stat);
                    return failResponse.thenCompose(ignored -> CompletableFuture.<Stat>failedFuture(
                            new MetadataStoreException("write response was lost")));
                });
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        long previousLedger = cursor.getCursorLedger();

        failNextPut.set(true);
        CompletableFuture<Void> publication = createCursorMetadataLedger(cursor);
        try {
            committed.get(5, TimeUnit.SECONDS);
            CompletableFuture<Void> closing = new CompletableFuture<>();
            cursor.asyncClose(new AsyncCallbacks.CloseCallback() {
                @Override
                public void closeComplete(Object context) {
                    closing.complete(null);
                }

                @Override
                public void closeFailed(ManagedLedgerException error, Object context) {
                    closing.completeExceptionally(error);
                }
            }, null);
            closing.handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
            assertThat(cursor.isClosed()).isTrue();
        } finally {
            failResponse.complete(null);
        }
        publication.handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
        assertThat(publication.isCompletedExceptionally()).isTrue();
        assertThat(cursor.isClosed()).as("reconciliation cannot resume a closing cursor").isTrue();
        assertThat(cursor.getCursorLedger()).isEqualTo(previousLedger);
        ManagedCursorInfo published = readCursorInfo(ledger, cursorName);
        assertThat(bkc.getLedgerMap()).as("the committed ledger remains available to a later owner")
                .containsKey(published.getCursorsLedgerId());
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationReturnsOriginalFailureWhenExecutorRejectsReconciliation() throws Exception {
        String ledgerName = "cursor_ledger_reconciliation_executor_rejected";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = cursorStoreWithLostPutResponse(path, failNextPut, committed);
        CompletableFuture<Boolean> ownership = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Boolean>> nextOwnership = new AtomicReference<>();
        CountDownLatch ownershipEntered = new CountDownLatch(1);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        isolatedFactory.asyncOpen(ledgerName, defaultConfig(), new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object context) {
                opened.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException error, Object context) {
                opened.completeExceptionally(error);
            }
        }, () -> {
            CompletableFuture<Boolean> next = nextOwnership.get();
            if (next == null) {
                return CompletableFuture.completedFuture(true);
            }
            ownershipEntered.countDown();
            return next;
        }, null);
        // Create the cursor through the spy so that its final ledger field also names the spy.
        ManagedLedgerImpl ledgerSpy = spy((ManagedLedgerImpl) opened.get(5, TimeUnit.SECONDS));
        ThreadBoundExecutor realExecutor = ledgerSpy.getExecutor();
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledgerSpy.openCursor(cursorName);
        nextOwnership.set(ownership);
        ThreadBoundExecutor rejectingExecutor = mock(ThreadBoundExecutor.class);
        Mockito.doThrow(new RejectedExecutionException("reconciliation executor stopped"))
                .when(rejectingExecutor).execute(any(Runnable.class));
        try {
            failNextPut.set(true);
            CompletableFuture<Void> publication = createCursorMetadataLedger(cursor);
            CountDownLatch callbackCompleted = new CountDownLatch(1);
            publication.whenComplete((ignored, error) -> callbackCompleted.countDown());
            assertTrue(ownershipEntered.await(5, TimeUnit.SECONDS),
                    "native publication reconciliation must reach the controlled ownership check");
            assertThat(committed.get()).isNotNull();
            Mockito.doReturn(rejectingExecutor).when(ledgerSpy).getExecutor();
            ownership.complete(true);
            assertTrue(callbackCompleted.await(5, TimeUnit.SECONDS),
                    "executor rejection must not swallow the original publication callback");
            try {
                publication.get(5, TimeUnit.SECONDS);
                fail("the original publication error must be returned when reconciliation cannot be scheduled");
            } catch (ExecutionException error) {
                assertThat(error.getCause()).isInstanceOf(MetaStoreException.class)
                        .hasMessageContaining("write response was lost");
            }
            ManagedCursorInfo published = ((MetaStoreImpl) ledgerSpy.getStore()).parseManagedCursorInfo(
                    metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getValue());
            assertThat(bkc.getLedgerMap()).as("an executor rejection cannot prove the committed ledger is an orphan")
                    .containsKey(published.getCursorsLedgerId());
            assertThat(bkc.getLedgerMap().get(published.getCursorsLedgerId()).getLedgerMetadata().isClosed()).isTrue();
        } finally {
            Mockito.doReturn(realExecutor).when(ledgerSpy).getExecutor();
            ownership.complete(true);
        }
    }

    @Test(timeOut = 20000)
    public void testRetainedCursorLedgerIsDeletedOnceALaterPublicationMovesTheCursorNodePastIt() throws Exception {
        String ledgerName = "cursor_retained_ledger_reclaimed";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean timeOutNextPut = new AtomicBoolean();
        FaultInjectionMetadataStore spyStore = cursorStoreWithPutTimeout(path, timeOutNextPut);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        timeOutNextPut.set(true);
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .hasMessageContaining("write request timed out");
        assertThat(ledgersCreatedSince(ledgersBefore)).as("a candidate whose CAS may still commit is retained")
                .hasSize(1);

        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);
        long published = readCursorInfo(ledger, cursorName).getCursorsLedgerId();
        assertThat(cursor.getCursorLedger()).isEqualTo(published);
        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("the cursor node moved past the version that the retained CAS expected, without referencing it")
                .containsExactly(published));
    }

    @Test(timeOut = 20000)
    public void testRetainedCursorLedgerIsKeptWhileTheCursorNodeReferencesIt() throws Exception {
        String ledgerName = "cursor_retained_ledger_referenced";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean holdNextPut = new AtomicBoolean();
        AtomicReference<byte[]> heldValue = new AtomicReference<>();
        AtomicReference<Optional<Long>> heldVersion = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (holdNextPut.compareAndSet(true, false)) {
                heldValue.set(((byte[]) invocation.getArgument(1)).clone());
                heldVersion.set(invocation.getArgument(2));
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write request timed out"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        holdNextPut.set(true);
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .hasMessageContaining("write request timed out");
        long retainedLedger = ((MetaStoreImpl) ledger.getStore()).parseManagedCursorInfo(heldValue.get())
                .getCursorsLedgerId();
        // The held CAS commits after the reconciliation read, so the cursor node now references the retained ledger.
        metadataStore.put(path, heldValue.get(), heldVersion.get()).get(5, TimeUnit.SECONDS);

        // The next publication conflicts with that version and refreshes the cursor to it.
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .isInstanceOf(MetaStoreException.BadVersionException.class);
        assertThat(readCursorInfo(ledger, cursorName).getCursorsLedgerId()).isEqualTo(retainedLedger);
        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("the rejected candidate is deleted and the referenced one is kept")
                .containsExactly(retainedLedger));

        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);
        long published = readCursorInfo(ledger, cursorName).getCursorsLedgerId();
        assertThat(published).isEqualTo(cursor.getCursorLedger()).isNotEqualTo(retainedLedger);
        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("the cursor node no longer references the retained ledger").containsExactly(published));
    }

    @Test(timeOut = 20000)
    public void testRetainedCursorLedgerIsDeletedWithTheCursor() throws Exception {
        String ledgerName = "cursor_retained_ledger_deleted_cursor";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean timeOutNextPut = new AtomicBoolean();
        FaultInjectionMetadataStore spyStore = cursorStoreWithPutTimeout(path, timeOutNextPut);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        timeOutNextPut.set(true);
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .hasMessageContaining("write request timed out");
        assertThat(ledgersCreatedSince(ledgersBefore)).hasSize(1);

        ledger.deleteCursor(cursorName);

        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("no cursor node is left to reference the retained ledger").isEmpty());
    }

    @DataProvider
    public Object[][] cursorDeletedDuringPublication() {
        return new Object[][] {
                {"while the metadata write is pending", true},
                {"before the reconciliation read of a failed metadata write", false}
        };
    }

    @Test(timeOut = 20000, dataProvider = "cursorDeletedDuringPublication")
    public void testNewCursorLedgerIsDeletedWhenTheCursorIsDeletedDuringItsPublication(String description,
            boolean holdWrite) throws Exception {
        String ledgerName = "cursor_deleted_during_publication_" + holdWrite;
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean interceptNextPut = new AtomicBoolean();
        AtomicBoolean holdNextGet = new AtomicBoolean();
        CountDownLatch held = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextPut.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            if (!holdWrite) {
                holdNextGet.set(true);
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write request timed out"));
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            held.countDown();
            return release.thenCompose(ignored -> metadataStore.put(path, value, expectedVersion));
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        doAnswer(invocation -> {
            if (!holdNextGet.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            held.countDown();
            return release.thenCompose(ignored -> metadataStore.get(path));
        }).when(spyStore).get(eq(path));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) isolatedFactory.open(ledgerName, defaultConfig());
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);
        long oldLedger = cursor.getCursorLedger();

        interceptNextPut.set(true);
        CompletableFuture<Void> publication = createCursorMetadataLedger(cursor);
        assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(ledgersCreatedSince(ledgersBefore)).as("the old and the new cursor ledger")
                .hasSize(2).contains(oldLedger);

        DeleteCursorCallback delete = mock(DeleteCursorCallback.class);
        ledger.asyncDeleteCursor(cursorName, delete, null);
        try {
            if (holdWrite) {
                // The deletion waits for the pending write before it removes the cursor node.
                verify(spyStore, never()).delete(eq(path), any());
            } else {
                verify(delete, timeout(5000)).deleteCursorComplete(null);
            }
        } finally {
            release.complete(null);
        }
        verify(delete, timeout(5000)).deleteCursorComplete(null);
        verify(spyStore).delete(eq(path), any());
        assertThat(metadataStore.exists(path).get(5, TimeUnit.SECONDS)).isFalse();
        if (holdWrite) {
            // The write is applied, but the publication can complete before or after the cursor is deleted.
            publication.handle((ignored, error) -> null).get(5, TimeUnit.SECONDS);
        } else {
            assertThat(publicationFailure(publication)).isInstanceOf(MetaStoreException.class);
        }

        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("no ledger of the deleted cursor is left when it is deleted %s", description).isEmpty());
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationRecoversAfterTheCursorNodeCreationTimestampChanges() throws Exception {
        String ledgerName = "cursor_node_creation_timestamp_changed";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean migrated = new AtomicBoolean();
        AtomicBoolean failNextPut = new AtomicBoolean();
        AtomicReference<Stat> committed = new AtomicReference<>();
        long migratedCreationTimestamp = 1L;
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        // A metadata store migration keeps each node's version, but the new store reports its own creation timestamp.
        // The cursor stays open across the migration.
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Stat> real = ((CompletableFuture<Stat>) invocation.callRealMethod())
                    .thenApply(stat -> migrated.get() ? withCreationTimestamp(stat, migratedCreationTimestamp) : stat);
            if (failNextPut.compareAndSet(true, false)) {
                return real.thenCompose(stat -> {
                    committed.set(stat);
                    return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write response was lost"));
                });
            }
            return real;
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            return real.thenApply(result -> !migrated.get() ? result : result.map(found -> new GetResult(
                    found.getValue(), withCreationTimestamp(found.getStat(), migratedCreationTimestamp))));
        }).when(spyStore).get(eq(path));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        migrated.set(true);
        failNextPut.set(true);
        // The committed CAS cannot be recognized, because the node's creation timestamp no longer matches.
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .hasMessageContaining("write response was lost");
        assertThat(committed.get()).isNotNull();
        // The cursor's version is now stale, so the next publication conflicts and refreshes it.
        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .isInstanceOf(MetaStoreException.BadVersionException.class);

        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);
        long published = readCursorInfo(ledger, cursorName).getCursorsLedgerId();
        assertThat(cursor.getCursorLedger()).isEqualTo(published);
        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                .as("the candidates of both failed publications are deleted once the node moves past them")
                .containsExactly(published));
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationKeepsTheCursorPropertiesOfTheNodeItRefreshesTo() throws Exception {
        String ledgerName = "cursor_publication_keeps_node_properties";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        reportNoCreationTimestampOnCreate(spyStore, path);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        // Another writer, such as the previous owner, sets a cursor property after this cursor created the node.
        addCursorPropertyInStore(ledger, path, "written-elsewhere", "kept");

        // Without the node's creation timestamp, the cursor reads the node and refreshes to it before publishing.
        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);

        ManagedCursorInfo published = readCursorInfo(ledger, cursorName);
        assertThat(published.getCursorsLedgerId()).isEqualTo(cursor.getCursorLedger());
        assertThat(cursorPropertiesOf(published)).containsEntry("written-elsewhere", "kept");
        assertThat(cursor.getCursorProperties()).containsEntry("written-elsewhere", "kept");
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationKeepsTheCursorPropertiesOfTheNodeAfterAVersionConflict() throws Exception {
        String ledgerName = "cursor_publication_conflict_keeps_node_properties";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        addCursorPropertyInStore(ledger, path, "written-elsewhere", "kept");

        assertThat(publicationFailure(createCursorMetadataLedger(cursor)))
                .isInstanceOf(MetaStoreException.BadVersionException.class);
        createCursorMetadataLedger(cursor).get(5, TimeUnit.SECONDS);

        assertThat(cursorPropertiesOf(readCursorInfo(ledger, cursorName))).containsEntry("written-elsewhere", "kept");
        assertThat(cursor.getCursorProperties()).containsEntry("written-elsewhere", "kept");
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationKeepsTheCursorPropertiesOfTheNodeAfterAConflictingAckFallback()
            throws Exception {
        String ledgerName = "cursor_ack_fallback_conflict_keeps_node_properties";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        List<Position> positions = addEntriesWithUnacknowledgedTail(ledger, 3);
        cursor.markDelete(positions.get(0));
        addCursorPropertyInStore(ledger, path, "written-elsewhere", "kept");

        // The ACK cannot be written to the cursor ledger, and its fallback write to the cursor node conflicts.
        bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
        markDeleteIgnoringFailure(cursor, positions.get(1));
        // The next ACK publishes a new cursor ledger at the version that the conflict refreshed.
        cursor.markDelete(positions.get(2));

        assertThat(cursorPropertiesOf(readCursorInfo(ledger, cursorName))).containsEntry("written-elsewhere", "kept");
        assertThat(cursor.getCursorProperties()).containsEntry("written-elsewhere", "kept");
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationDeletesAnUnreferencedCandidateWhenTheExecutorRejectsReconciliation()
            throws Exception {
        String ledgerName = "cursor_ledger_rejected_reconciliation_unreferenced";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        CompletableFuture<Boolean> ownership = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Boolean>> nextOwnership = new AtomicReference<>();
        CountDownLatch ownershipEntered = new CountDownLatch(1);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Create the cursor through the spy so that its final ledger field also names the spy.
        ManagedLedgerImpl ledgerSpy = spy(openWithOwnershipChecker(isolatedFactory, ledgerName, () -> {
            CompletableFuture<Boolean> next = nextOwnership.get();
            if (next == null) {
                return CompletableFuture.completedFuture(true);
            }
            ownershipEntered.countDown();
            return next;
        }));
        ThreadBoundExecutor realExecutor = ledgerSpy.getExecutor();
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledgerSpy.openCursor(cursorName);
        nextOwnership.set(ownership);
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());
        // Another writer advances the cursor node, so the next publication conflicts with it.
        addCursorPropertyInStore(ledgerSpy, path, "written-elsewhere", "kept");
        ThreadBoundExecutor rejectingExecutor = mock(ThreadBoundExecutor.class);
        Mockito.doThrow(new RejectedExecutionException("reconciliation executor stopped"))
                .when(rejectingExecutor).execute(any(Runnable.class));
        try {
            CompletableFuture<Void> publication = createCursorMetadataLedger(cursor);
            assertTrue(ownershipEntered.await(5, TimeUnit.SECONDS),
                    "the version conflict must reach the controlled ownership check");
            Mockito.doReturn(rejectingExecutor).when(ledgerSpy).getExecutor();
            ownership.complete(true);

            assertThat(publicationFailure(publication)).isInstanceOf(MetaStoreException.BadVersionException.class);
            Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore))
                    .as("the read proved the candidate unreferenced before the executor rejected the completion")
                    .isEmpty());
        } finally {
            Mockito.doReturn(realExecutor).when(ledgerSpy).getExecutor();
            ownership.complete(true);
        }
    }

    @Test(timeOut = 20000)
    public void testCursorLedgerPublicationFailsWhenTheOwnershipCheckFailsDuringAConcurrentCursorUpdate()
            throws Exception {
        String ledgerName = "cursor_identity_ownership_lost";
        String cursorName = "c1";
        String path = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        AtomicBoolean alterNextRead = new AtomicBoolean();
        AtomicReference<MetaStoreImpl> parser = new AtomicReference<>();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        reportNoCreationTimestampOnCreate(spyStore, path);
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Optional<GetResult>> real =
                    (CompletableFuture<Optional<GetResult>>) invocation.callRealMethod();
            if (!alterNextRead.compareAndSet(true, false)) {
                return real;
            }
            // The read shows content that this cursor did not write, so the cursor has to check its ownership.
            return real.thenApply(result -> result.map(found -> new GetResult(
                    withCursorProperty(parser.get(), found.getValue(), "unknown", "writer"), found.getStat())));
        }).when(spyStore).get(eq(path));
        CompletableFuture<Boolean> ownership = new CompletableFuture<>();
        AtomicReference<CompletableFuture<Boolean>> nextOwnership = new AtomicReference<>();
        CountDownLatch ownershipEntered = new CountDownLatch(1);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = openWithOwnershipChecker(isolatedFactory, ledgerName, () -> {
            CompletableFuture<Boolean> next = nextOwnership.get();
            if (next == null) {
                return CompletableFuture.completedFuture(true);
            }
            ownershipEntered.countDown();
            return next;
        });
        parser.set((MetaStoreImpl) ledger.getStore());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        nextOwnership.set(ownership);
        long previousLedger = readCursorInfo(ledger, cursorName).getCursorsLedgerId();
        Set<Long> ledgersBefore = new HashSet<>(bkc.getLedgerMap().keySet());

        alterNextRead.set(true);
        CompletableFuture<Void> publication = createCursorMetadataLedger(cursor);
        assertTrue(ownershipEntered.await(5, TimeUnit.SECONDS), "the publication must check the ownership");
        // While the ownership check is in flight, a cursor properties update succeeds and changes the cursor's version.
        cursor.setCursorProperties(Map.of("concurrent", "update")).get(5, TimeUnit.SECONDS);
        ownership.complete(false);

        assertThat(publicationFailure(publication)).isInstanceOf(MetaStoreException.BadVersionException.class);
        assertThat(readCursorInfo(ledger, cursorName).getCursorsLedgerId())
                .as("a broker that does not own the ledger publishes nothing").isEqualTo(previousLedger);
        Awaitility.await().untilAsserted(() -> assertThat(ledgersCreatedSince(ledgersBefore)).isEmpty());
    }

    private FaultInjectionMetadataStore cursorStoreWithPutTimeout(String path, AtomicBoolean timeOutNextPut) {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (timeOutNextPut.compareAndSet(true, false)) {
                // The server never applies the write, but the cursor cannot tell this from a lost response.
                return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write request timed out"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        return spyStore;
    }

    private static Throwable publicationFailure(CompletableFuture<Void> publication) throws Exception {
        try {
            publication.get(5, TimeUnit.SECONDS);
        } catch (ExecutionException error) {
            return error.getCause();
        }
        throw new AssertionError("the publication must fail");
    }

    private Set<Long> ledgersCreatedSince(Set<Long> before) {
        Set<Long> created = new HashSet<>(bkc.getLedgerMap().keySet());
        created.removeAll(before);
        return created;
    }

    private static Stat withCreationTimestamp(Stat stat, long creationTimestamp) {
        return new Stat(stat.getPath(), stat.getVersion(), creationTimestamp, stat.getModificationTimestamp(),
                stat.isEphemeral(), stat.isCreatedBySelf());
    }

    private static Map<String, String> cursorPropertiesOf(ManagedCursorInfo info) {
        Map<String, String> properties = new HashMap<>();
        for (int index = 0; index < info.getCursorPropertiesCount(); index++) {
            properties.put(info.getCursorPropertyAt(index).getName(), info.getCursorPropertyAt(index).getValue());
        }
        return properties;
    }

    private static byte[] withCursorProperty(MetaStoreImpl store, byte[] cursorInfo, String name, String value) {
        try {
            ManagedCursorInfo info = store.parseManagedCursorInfo(cursorInfo);
            info.addCursorProperty().setName(name).setValue(value);
            return store.compressCursorInfo(info);
        } catch (Exception error) {
            throw new IllegalStateException(error);
        }
    }

    private void addCursorPropertyInStore(ManagedLedgerImpl ledger, String path, String name, String value)
            throws Exception {
        GetResult current = metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow();
        metadataStore.put(path, withCursorProperty((MetaStoreImpl) ledger.getStore(), current.getValue(), name, value),
                Optional.of(current.getStat().getVersion())).get(5, TimeUnit.SECONDS);
    }

    private FaultInjectionMetadataStore cursorStoreWithLostPutResponse(String path, AtomicBoolean failNextPut,
                                                                      AtomicReference<Stat> committed) {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) invocation.callRealMethod();
                return real.thenCompose(stat -> {
                    committed.set(stat);
                    return CompletableFuture.<Stat>failedFuture(new MetadataStoreException("write response was lost"));
                });
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(path), any(byte[].class), any(), anySet());
        return spyStore;
    }

    private CompletableFuture<Void> createCursorMetadataLedger(ManagedCursorImpl cursor) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        cursor.createNewMetadataLedger(new VoidCallback() {
            @Override
            public void operationComplete() {
                result.complete(null);
            }

            @Override
            public void operationFailed(ManagedLedgerException error) {
                result.completeExceptionally(error);
            }
        });
        return result;
    }

    /**
     * Verifies cursor persists individually unack range into cursor-ledger if range count is higher than
     * MaxUnackedRangesToPersistInZk.
     *
     * @throws Exception
     */
    @Test(timeOut = 20000)
    public void testOutOfOrderDeletePersistenceIntoLedgerWithClose() throws Exception {

        final int totalAddEntries = 100;
        String ledgerName = "my_test_ledger";
        String cursorName = "c1";
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        // metaStore is allowed to store only up to 10 deleted entries range
        managedLedgerConfig.setMaxUnackedRangesToPersistInMetadataStore(10);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, managedLedgerConfig);

        final ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(cursorName);

        List<Position> addedPositions = new ArrayList<>();
        for (int i = 0; i < totalAddEntries; i++) {
            Position p = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            addedPositions.add(p);
            if (i % 2 == 0) {
                // Acknowledge alternative message to create totalEntries/2 holes
                c1.delete(addedPositions.get(i));
            }
        }

        assertEquals(c1.getNumberOfEntriesInBacklog(false), totalAddEntries / 2);

        // Close ledger to persist individual-deleted positions into cursor-ledger
        ledger.close();

        // verify cursor-ledgerId is updated properly into cursor-metaStore
        CountDownLatch cursorLedgerLatch = new CountDownLatch(1);
        AtomicLong cursorLedgerId = new AtomicLong(0);
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), cursorName, new MetaStoreCallback<ManagedCursorInfo>() {
            @Override
            public void operationComplete(ManagedCursorInfo result, Stat stat) {
                cursorLedgerId.set(result.getCursorsLedgerId());
                cursorLedgerLatch.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                cursorLedgerLatch.countDown();
            }
        });
        cursorLedgerLatch.await();
        assertEquals(cursorLedgerId.get(), c1.getCursorLedger());

        // verify cursor-ledger's last entry has individual-deleted positions
        final CountDownLatch latch = new CountDownLatch(1);
        final AtomicInteger individualDeletedMessagesCount = new AtomicInteger(0);
        bkc.asyncOpenLedger(c1.getCursorLedger(), DigestType.CRC32C, "".getBytes(), (rc, lh, ctx) -> {
            if (rc == BKException.Code.OK) {
                long lastEntry = lh.getLastAddConfirmed();
                lh.asyncReadEntries(lastEntry, lastEntry, (rc1, lh1, seq, ctx1) -> {
                    try {
                        LedgerEntry entry = seq.nextElement();
                        PositionInfo positionInfo = new PositionInfo();
                        positionInfo.parseFrom(entry.getEntry());
                        c1.recoverIndividualDeletedMessages(positionInfo);
                        individualDeletedMessagesCount.set(c1.getIndividuallyDeletedMessagesSet().asRanges().size());
                    } catch (Exception e) {
                    }
                    latch.countDown();
                }, null);
            } else {
                latch.countDown();
            }
        }, null);

        latch.await();
        assertEquals(individualDeletedMessagesCount.get(), totalAddEntries / 2 - 1);

        // Re-Open
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = (ManagedLedgerImpl) factory2.open(ledgerName, managedLedgerConfig);
        ManagedCursorImpl reopenCursor = (ManagedCursorImpl) ledger.openCursor("c1");
        // verify cursor has been recovered
        assertEquals(reopenCursor.getNumberOfEntriesInBacklog(false), totalAddEntries / 2);

        // try to read entries which should only read non-deleted positions
        List<Entry> entries = reopenCursor.readEntries(totalAddEntries);
        assertEquals(entries.size(), totalAddEntries / 2);
    }

    /**
     * Close Cursor without MaxUnackedRangesToPersistInZK: It should store individually unack range into Zk.
     *
     * @throws Exception
     */
    @Test(timeOut = 20000)
    public void testOutOfOrderDeletePersistenceIntoZkWithClose() throws Exception {
        final int totalAddEntries = 100;
        String ledgerName = "my_test_ledger_zk";
        String cursorName = "c1";
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, managedLedgerConfig);

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(cursorName);

        List<Position> addedPositions = new ArrayList<>();
        for (int i = 0; i < totalAddEntries; i++) {
            Position p = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            addedPositions.add(p);
            if (i % 2 == 0) {
                // Acknowledge alternative message to create totalEntries/2 holes
                c1.delete(addedPositions.get(i));
            }
        }

        assertEquals(c1.getNumberOfEntriesInBacklog(false), totalAddEntries / 2);

        // Close ledger to persist individual-deleted positions into cursor-ledger
        ledger.close();

        // verify cursor-ledgerId is updated as -1 into cursor-metaStore
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger individualDeletedMessagesCount = new AtomicInteger(0);
        ledger.getStore().asyncGetCursorInfo(ledger.getName(), cursorName, new MetaStoreCallback<ManagedCursorInfo>() {
            @Override
            public void operationComplete(ManagedCursorInfo result, Stat stat) {
                individualDeletedMessagesCount.set(result.getIndividualDeletedMessagesCount());
                latch.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                latch.countDown();
            }
        });
        latch.await();
        assertEquals(individualDeletedMessagesCount.get(), totalAddEntries / 2 - 1);

        // Re-Open
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = (ManagedLedgerImpl) factory2.open(ledgerName, managedLedgerConfig);
        c1 = (ManagedCursorImpl) ledger.openCursor(cursorName);
        // verify cursor has been recovered
        assertEquals(c1.getNumberOfEntriesInBacklog(false), totalAddEntries / 2);

        // try to read entries which should only read non-deleted positions
        List<Entry> entries = c1.readEntries(totalAddEntries);
        assertEquals(entries.size(), totalAddEntries / 2);
    }

    @Test
    public void testInvalidMarkDelete() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig());

        ManagedCursor cursor = ledger.openCursor("c1");
        Position readPosition = cursor.getReadPosition();
        Position markDeletePosition = cursor.getMarkDeletedPosition();

        List<Position> addedPositions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            Position p = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            addedPositions.add(p);
        }

        // validate: cursor.asyncMarkDelete(..)
        CountDownLatch markDeleteCallbackLatch = new CountDownLatch(1);
        Position position = PositionFactory.create(100, 100);
        AtomicBoolean markDeleteCallFailed = new AtomicBoolean(false);
        cursor.asyncMarkDelete(position, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                markDeleteCallbackLatch.countDown();
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                markDeleteCallFailed.set(true);
                markDeleteCallbackLatch.countDown();
            }
        }, null);
        markDeleteCallbackLatch.await();
        assertEquals(readPosition, cursor.getReadPosition());
        assertEquals(markDeletePosition, cursor.getMarkDeletedPosition());

        // validate : cursor.asyncDelete(..)
        CountDownLatch deleteCallbackLatch = new CountDownLatch(1);
        markDeleteCallFailed.set(false);
        cursor.asyncDelete(position, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                deleteCallbackLatch.countDown();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                markDeleteCallFailed.set(true);
                deleteCallbackLatch.countDown();
            }
        }, null);

        deleteCallbackLatch.await();
        assertEquals(readPosition, cursor.getReadPosition());
        assertEquals(markDeletePosition, cursor.getMarkDeletedPosition());
    }

    @Test(timeOut = 30000)
    public void testMarkDeleteFailureCallbackRunsOutsideCursorLock() throws Exception {
        ManagedLedger ledger = factory.open("testMarkDeleteFailureCallbackRunsOutsideCursorLock", defaultConfig());
        ManagedCursor cursor = ledger.openCursor("c1");
        Position first = ledger.addEntry("entry1".getBytes(Encoding));
        Position second = ledger.addEntry("entry2".getBytes(Encoding));
        cursor.markDelete(second);

        ExecutorService executor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("mark-delete-callback"));
        CompletableFuture<Void> callbackCompleted = new CompletableFuture<>();
        try {
            cursor.asyncMarkDelete(first, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    callbackCompleted.completeExceptionally(new AssertionError("Expected mark-delete to fail"));
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    try {
                        assertThat(exception.getCause()).isInstanceOf(IllegalArgumentException.class);
                        // A non-empty replay acquires the cursor read lock even when every position is acknowledged.
                        Future<Set<? extends Position>> replay = executor.submit(() -> cursor.asyncReplayEntries(
                                Set.of(first), mock(ReadEntriesCallback.class), null));
                        assertEquals(replay.get(10, TimeUnit.SECONDS), Set.of(first));
                        callbackCompleted.complete(null);
                    } catch (Exception | AssertionError e) {
                        callbackCompleted.completeExceptionally(e);
                    }
                }
            }, null);
            callbackCompleted.get(10, TimeUnit.SECONDS);
            assertEquals(cursor.getMarkDeletedPosition(), second);
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    public void testEstimatedUnackedSize() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig());

        ManagedCursor cursor = ledger.openCursor("c1");

        byte[] entryData = new byte[5];

        // write 15 entries, saving position of 5th
        for (int i = 0; i < 4; i++) {
            ledger.addEntry(entryData);
        }
        Position deleteAt = ledger.addEntry(entryData);
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(entryData);
        }

        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 15 * entryData.length);

        cursor.markDelete(deleteAt);

        // it's not an estimate if all entries are the same size
        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 10 * entryData.length);
    }

    @Test
    public void testEstimatedUnackedSizeWhenLatestLedgerIsEmpty() throws Exception {
        ManagedLedger ledger = factory.open("test_estimated_unacked_size_empty_latest_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 0);
    }

    @Test
    public void testEstimatedUnackedSizeWhenCursorCaughtUpWithLastPosition() throws Exception {
        ManagedLedger ledger = factory.open("test_estimated_unacked_size_cursor_caught_up",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        Position lastPosition = ledger.addEntry("entry".getBytes(Encoding));
        cursor.markDelete(lastPosition);

        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 0);
    }

    @Test
    public void testScheduleReadCallbackUsesManagedLedgerExecutionContext() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        when(ledger.getConfig()).thenReturn(defaultConfig());
        when(ledger.getLogger()).thenReturn(log);
        OrderedScheduler scheduledExecutor = mock(OrderedScheduler.class);
        ThreadBoundExecutor executor = mock(ThreadBoundExecutor.class);
        when(ledger.getScheduledExecutor()).thenReturn(scheduledExecutor);
        when(ledger.getExecutor()).thenReturn(executor);
        ManagedCursorImpl cursor = new ManagedCursorImpl(mock(BookKeeper.class), ledger, "c1");
        Runnable callback = mock(Runnable.class);
        ArgumentCaptor<Runnable> scheduledTask = ArgumentCaptor.forClass(Runnable.class);

        cursor.scheduleReadCallback(callback, 100, TimeUnit.MILLISECONDS);

        verify(scheduledExecutor).schedule(scheduledTask.capture(), eq(100L), eq(TimeUnit.MILLISECONDS));
        scheduledTask.getValue().run();
        verify(executor).execute(callback);
    }

    @Test
    public void testDefaultScheduleReadCallback() throws InterruptedException {
        ManagedCursor cursor = mock(ManagedCursor.class, Mockito.CALLS_REAL_METHODS);
        CountDownLatch callbackExecuted = new CountDownLatch(1);

        cursor.scheduleReadCallback(callbackExecuted::countDown, 0, TimeUnit.MILLISECONDS);

        assertTrue(callbackExecuted.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testEstimatedUnackedSizeWhenCursorAdvancedToEmptyCurrentLedger() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        when(ledger.getName()).thenReturn("test_estimated_unacked_size_empty_current_ledger");
        when(ledger.getConfig()).thenReturn(defaultConfig());
        when(ledger.getLogger()).thenReturn(log);

        long currentLedgerId = 4;
        Position lastPosition = PositionFactory.create(3, 9);
        Position markDeletePosition = PositionFactory.create(currentLedgerId, -1);
        when(ledger.getLastPosition()).thenReturn(lastPosition);
        when(ledger.ledgerExists(lastPosition.getLedgerId())).thenReturn(true);

        LedgerHandle currentLedger = mock(LedgerHandle.class);
        when(currentLedger.getId()).thenReturn(currentLedgerId);
        ledger.currentLedger = currentLedger;
        ledger.currentLedgerEntries = 0;

        ManagedCursorImpl cursor = new ManagedCursorImpl(mock(BookKeeper.class), ledger, "c1");
        cursor.markDeletePosition = markDeletePosition;

        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 0);
        assertEquals(cursor.getNumberOfEntriesInStorage(), 0L);
        verify(ledger, never()).estimateBacklogFromPosition(any());
    }

    @Test
    public void testEstimatedUnackedSizeWhenLastPositionLedgerIsNoLongerInLedgerList() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        when(ledger.getName()).thenReturn("test_estimated_unacked_size_last_position_ledger_removed");
        when(ledger.getConfig()).thenReturn(defaultConfig());
        when(ledger.getLogger()).thenReturn(log);

        Position lastPosition = PositionFactory.create(3, 0);
        Position markDeletePosition = PositionFactory.create(4, -1);
        when(ledger.getLastPosition()).thenReturn(lastPosition);
        when(ledger.ledgerExists(lastPosition.getLedgerId())).thenReturn(false);

        ManagedCursorImpl cursor = new ManagedCursorImpl(mock(BookKeeper.class), ledger, "c1");
        cursor.markDeletePosition = markDeletePosition;

        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 0);
        assertEquals(cursor.getNumberOfEntriesInStorage(), 0L);
    }

    @Test
    public void testEstimatedUnackedSizeFailsWhenCursorIsUnexpectedlyAheadOfLastPosition() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        when(ledger.getName()).thenReturn("test_estimated_unacked_size_unexpected_position");
        when(ledger.getConfig()).thenReturn(defaultConfig());
        when(ledger.getLogger()).thenReturn(log);

        Position lastPosition = PositionFactory.create(1, 10);
        Position markDeletePosition = PositionFactory.create(2, -1);
        when(ledger.getLastPosition()).thenReturn(lastPosition);
        when(ledger.ledgerExists(lastPosition.getLedgerId())).thenReturn(true);
        when(ledger.ledgerExists(markDeletePosition.getLedgerId())).thenReturn(true);

        ManagedCursorImpl cursor = new ManagedCursorImpl(mock(BookKeeper.class), ledger, "c1");
        cursor.markDeletePosition = markDeletePosition;

        IllegalArgumentException exception = Assert.expectThrows(IllegalArgumentException.class,
                cursor::getEstimatedSizeSinceMarkDeletePosition);
        assertTrue(exception.getMessage().contains("is ahead of the last position"));
        Assert.expectThrows(IllegalArgumentException.class, cursor::getNumberOfEntriesInStorage);
    }

    /**
     * Test that cursor.getEstimatedSizeSinceMarkDeletePosition() correctly accounts for individual
     * message deletions (asyncDelete/individual ack).
     *
     * This verifies the fix: when messages are acknowledged out of order using asyncDelete,
     * the backlog size is now correctly adjusted to reflect the individually deleted messages.
     */
    @Test(timeOut = 20000)
    public void testEstimatedSizeWithIndividualAcks() throws Exception {
        ManagedLedger ledger = factory.open("test_cursor_backlog_size_individual_acks",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        // Each entry is 100 bytes
        byte[] entryData = new byte[100];

        // Add 5 entries: positions should be 0:0, 0:1, 0:2, 0:3, 0:4
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(entryData));
        }

        // Initial state: 5 entries * 100 bytes = 500 bytes
        assertEquals(cursor.getEstimatedSizeSinceMarkDeletePosition(), 500);

        // Read all entries so they can be acknowledged
        List<Entry> entries = cursor.readEntries(5);
        assertEquals(entries.size(), 5);
        entries.forEach(Entry::release);

        // Individual acknowledge positions 1, 3, 4 (leaving 0:0 and 0:2 unacknowledged)
        AtomicInteger callbackCount = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(3);

        DeleteCallback callback = new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                callbackCount.incrementAndGet();
                latch.countDown();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                latch.countDown();
            }
        };

        cursor.asyncDelete(positions.get(1), callback, null);
        cursor.asyncDelete(positions.get(3), callback, null);
        cursor.asyncDelete(positions.get(4), callback, null);

        // Wait for async operations to complete
        assertTrue(latch.await(5, TimeUnit.SECONDS), "Deletes should complete");
        assertEquals(callbackCount.get(), 3, "All 3 deletes should succeed");

        // Get current state
        // After fix: should now account for individual deleted messages
        long expectedBacklogSize = 200;  // 2 remaining entries (0:0, 0:2) * 100 bytes
        long actualBacklogSize = cursor.getEstimatedSizeSinceMarkDeletePosition();
        Position markDeletePos = cursor.getMarkDeletedPosition();

        log.info("Backlog size after individual acks");
        log.info().attr("expected", expectedBacklogSize).attr("actual", actualBacklogSize)
                .log("Backlog size comparison");
        log.info().attr("markDeletePosition", markDeletePos).log("Mark delete position");
        log.info().attr("individualDeleted",
                ((ManagedCursorImpl) cursor).getIndividuallyDeletedMessagesSet())
                .log("Individual deleted messages");

        // After fix: backlog size should now correctly account for individual deletions
        assertEquals(actualBacklogSize, expectedBacklogSize,
                "Backlog size should account for individual deletions");

        // Verify both count and size are correc
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 2, "Backlog count should be 2");

        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testRecoverCursorAheadOfLastPosition() throws Exception {
        final String mlName = "my_test_ledger";
        final Position lastPosition = PositionFactory.create(1L, 10L);
        final Position nextPosition = PositionFactory.create(3L, -1L);

        final String cursorName = "my_test_cursor";
        final long cursorsLedgerId = -1L;
        final long markDeleteLedgerId = 2L;
        final long markDeleteEntryId = -1L;

        MetaStore mockMetaStore = mock(MetaStore.class);
        doAnswer(new Answer<Object>() {
            public Object answer(InvocationOnMock invocation) {
                ManagedCursorInfo info = new ManagedCursorInfo().setCursorsLedgerId(cursorsLedgerId)
                        .setMarkDeleteLedgerId(markDeleteLedgerId).setMarkDeleteEntryId(markDeleteEntryId)
                        .setLastActive(0L);
                Stat stat = mock(Stat.class);
                @SuppressWarnings("unchecked")
                MetaStoreCallback<ManagedCursorInfo> callback = (MetaStoreCallback<ManagedCursorInfo>) invocation
                        .getArguments()[2];
                callback.operationComplete(info, stat);
                return null;
            }
        }).when(mockMetaStore).asyncGetCursorInfo(eq(mlName), eq(cursorName), any());

        ManagedLedgerImpl ml = mock(ManagedLedgerImpl.class);
        when(ml.getName()).thenReturn(mlName);
        when(ml.getStore()).thenReturn(mockMetaStore);
        when(ml.getLastPosition()).thenReturn(lastPosition);
        when(ml.getLastPositionAndCounter()).thenReturn(Pair.of(lastPosition, 0L));
        when(ml.getNextValidLedger(markDeleteLedgerId)).thenReturn(3L);
        when(ml.getNextValidPosition(lastPosition)).thenReturn(nextPosition);
        when(ml.ledgerExists(markDeleteLedgerId)).thenReturn(false);
        when(ml.getConfig()).thenReturn(defaultConfig());

        BookKeeper mockBookKeeper = mock(BookKeeper.class);
        final ManagedCursorImpl cursor = new ManagedCursorImpl(mockBookKeeper, ml, cursorName);

        cursor.recover(new VoidCallback() {
            @Override
            public void operationComplete() {
                assertEquals(cursor.getMarkDeletedPosition(), lastPosition);
                assertEquals(cursor.getReadPosition(), nextPosition);
                assertEquals(cursor.getNumberOfEntries(), 0L);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                fail("Cursor recovery should not fail");
            }
        });
    }

    @Test(timeOut = 20000)
    public void testRecoverCursorAfterResetToLatestForNewEntry() throws Exception {
        ManagedLedger ml = factory.open("testRecoverCursorAfterResetToLatestForNewEntry",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl c = (ManagedCursorImpl) ml.openCursor("sub", CommandSubscribe.InitialPosition.Latest);

        // A new cursor starts out with these values. The rest of the test assumes this, so we assert it here.
        assertEquals(c.getMarkDeletedPosition().getEntryId(), -1);
        assertEquals(c.getReadPosition().getEntryId(), 0);
        assertEquals(ml.getLastConfirmedEntry().getEntryId(), -1);

        c.resetCursor(PositionFactory.LATEST);

        // A reset cursor starts out with these values. The rest of the test assumes this, so we assert it here.
        assertEquals(c.getMarkDeletedPosition().getEntryId(), -1);
        assertEquals(c.getReadPosition().getEntryId(), 0);
        assertEquals(ml.getLastConfirmedEntry().getEntryId(), -1);

        final Position markDeleteBeforeRecover = c.getMarkDeletedPosition();
        final Position readPositionBeforeRecover = c.getReadPosition();

        // Trigger the lastConfirmedEntry to move forward
        ml.addEntry(new byte[1]);

        ManagedCursorInfo info = new ManagedCursorInfo()
                .setCursorsLedgerId(c.getCursorLedger())
                .setMarkDeleteLedgerId(markDeleteBeforeRecover.getLedgerId())
                .setMarkDeleteEntryId(markDeleteBeforeRecover.getEntryId())
                .setLastActive(0L);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean failed = new AtomicBoolean(false);
        c.recoverFromLedger(info, new VoidCallback() {
            @Override
            public void operationComplete() {
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                failed.set(true);
                latch.countDown();
            }
        });

        latch.await();
        if (failed.get()) {
            fail("Cursor recovery should not fail");
        }
        assertEquals(c.getMarkDeletedPosition(), markDeleteBeforeRecover);
        assertEquals(c.getReadPosition(), readPositionBeforeRecover);
        assertEquals(c.getNumberOfEntries(), 1L);
    }

    @Test(timeOut = 20000)
    public void testRecoverCursorAfterResetToLatestForMultipleEntries() throws Exception {
        ManagedLedger ml = factory.open("testRecoverCursorAfterResetToLatestForMultipleEntries",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl c = (ManagedCursorImpl) ml.openCursor("sub", CommandSubscribe.InitialPosition.Latest);

        // A new cursor starts out with these values. The rest of the test assumes this, so we assert it here.
        assertEquals(c.getMarkDeletedPosition().getEntryId(), -1);
        assertEquals(c.getReadPosition().getEntryId(), 0);
        assertEquals(ml.getLastConfirmedEntry().getEntryId(), -1);

        c.resetCursor(PositionFactory.LATEST);

        // A reset cursor starts out with these values. The rest of the test assumes this, so we assert it here.
        assertEquals(c.getMarkDeletedPosition().getEntryId(), -1);
        assertEquals(c.getReadPosition().getEntryId(), 0);
        assertEquals(ml.getLastConfirmedEntry().getEntryId(), -1);

        // Trigger the lastConfirmedEntry to move forward
        ml.addEntry(new byte[1]);
        ml.addEntry(new byte[1]);
        ml.addEntry(new byte[1]);
        ml.addEntry(new byte[1]);

        c.resetCursor(PositionFactory.LATEST);

        assertEquals(c.getMarkDeletedPosition().getEntryId(), 3);
        assertEquals(c.getReadPosition().getEntryId(), 4);
        assertEquals(ml.getLastConfirmedEntry().getEntryId(), 3);

        // Publish messages to move the lastConfirmedEntry field forward
        ml.addEntry(new byte[1]);
        ml.addEntry(new byte[1]);

        final Position markDeleteBeforeRecover = c.getMarkDeletedPosition();
        final Position readPositionBeforeRecover = c.getReadPosition();

        ManagedCursorInfo info = new ManagedCursorInfo()
                .setCursorsLedgerId(c.getCursorLedger())
                .setMarkDeleteLedgerId(markDeleteBeforeRecover.getLedgerId())
                .setMarkDeleteEntryId(markDeleteBeforeRecover.getEntryId())
                .setLastActive(0L);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean failed = new AtomicBoolean(false);
        c.recoverFromLedger(info, new VoidCallback() {
            @Override
            public void operationComplete() {
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                failed.set(true);
                latch.countDown();
            }
        });

        latch.await();
        if (failed.get()) {
            fail("Cursor recovery should not fail");
        }
        assertEquals(c.getMarkDeletedPosition(), markDeleteBeforeRecover);
        assertEquals(c.getReadPosition(), readPositionBeforeRecover);
        assertEquals(c.getNumberOfEntries(), 2L);
    }
    @Test
    void testAlwaysInactive() throws Exception {
        ManagedLedger ml = factory.open("testAlwaysInactive", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ml.openCursor("c1");

        assertTrue(cursor.isActive());

        cursor.setAlwaysInactive();

        assertFalse(cursor.isActive());

        cursor.setActive();
        assertFalse(cursor.isActive());
    }

    @Test
    void testNonDurableCursorActive() throws Exception {
        ManagedLedger ml = factory.open("testInactive", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ml.newNonDurableCursor(PositionFactory.LATEST, "c1");

        assertTrue(cursor.isActive());

        cursor.setInactive();
        assertFalse(cursor.isActive());
    }

    @Test
    public void deleteMessagesCheckhMarkDelete() throws Exception {
        // The mock BookKeeper sleeps 1 ms for each add by default
        bkc.setDefaultAddEntryDelayMillis(0);
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        final int totalEntries = 1000;
        final Position[] positions = new Position[totalEntries];
        for (int i = 0; i < totalEntries; i++) {
            // add entry
            positions[i] = ledger.addEntry(("entry-" + i).getBytes(Encoding));
        }
        assertEquals(c1.getNumberOfEntries(), totalEntries);
        int totalDeletedMessages = 0;
        for (int i = 0; i < totalEntries; i++) {
            // delete entry
            if ((i % 3) == 0) {
                c1.delete(positions[i]);
                totalDeletedMessages += 1;
            }
        }
        assertEquals(c1.getNumberOfEntriesInBacklog(false), totalEntries - totalDeletedMessages);
        assertEquals(c1.getNumberOfEntries(), totalEntries - totalDeletedMessages);
        assertEquals(c1.getMarkDeletedPosition(), positions[0]);
        assertEquals(c1.getReadPosition(), positions[1]);

        // delete 1/2 of the messags
        for (int i = 0; i < totalEntries / 2; i++) {
            // delete entry
            if ((i % 3) != 0) {
                c1.delete(positions[i]);
                totalDeletedMessages += 1;
            }
        }
        int markDelete = totalEntries / 2 - 1;
        assertEquals(c1.getNumberOfEntriesInBacklog(false), totalEntries - totalDeletedMessages);
        assertEquals(c1.getNumberOfEntries(), totalEntries - totalDeletedMessages);
        assertEquals(c1.getMarkDeletedPosition(), positions[markDelete]);
        assertEquals(c1.getReadPosition(), positions[markDelete + 1]);
    }

    @Test
    public void testBatchIndexMarkdelete() throws ManagedLedgerException, InterruptedException {
        ManagedLedger ledger = factory.open("test_batch_index_delete", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        final int totalEntries = 100;
        final Position[] positions = new Position[totalEntries];
        for (int i = 0; i < totalEntries; i++) {
            // add entry
            positions[i] = ledger.addEntry(("entry-" + i).getBytes(Encoding));
        }
        assertEquals(cursor.getNumberOfEntries(), totalEntries);
        markDeleteBatchIndex(cursor, positions[0], 10, 3);
        List<IntRange> deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(1, deletedIndexes.size());
        Assert.assertEquals(0, deletedIndexes.get(0).getStart());
        Assert.assertEquals(3, deletedIndexes.get(0).getEnd());

        markDeleteBatchIndex(cursor, positions[0], 10, 4);
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(1, deletedIndexes.size());
        Assert.assertEquals(0, deletedIndexes.get(0).getStart());
        Assert.assertEquals(4, deletedIndexes.get(0).getEnd());

        markDeleteBatchIndex(cursor, positions[0], 10, 2);
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(1, deletedIndexes.size());
        Assert.assertEquals(0, deletedIndexes.get(0).getStart());
        Assert.assertEquals(4, deletedIndexes.get(0).getEnd());
    }

    @Test
    public void testBatchIndexLookupByIdsPreservesSubclassOverride() {
        ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        when(ledger.getConfig()).thenReturn(defaultConfig());
        when(ledger.getLogger()).thenReturn(log);
        long[] expected = {7};
        ManagedCursorImpl cursor = new ManagedCursorImpl(mock(BookKeeper.class), ledger, "c1") {
            @Override
            public long[] getDeletedBatchIndexesAsLongArray(Position position) {
                assertEquals(position.getLedgerId(), 12L);
                assertEquals(position.getEntryId(), 34L);
                return expected;
            }
        };
        assertEquals(cursor.getDeletedBatchIndexesAsLongArray(12, 34), expected);
    }

    @Test
    public void testBatchIndexLookupByIdsDefaultImplementation() {
        ManagedCursor cursor = mock(ManagedCursor.class, Mockito.CALLS_REAL_METHODS);
        Position position = PositionFactory.create(12, 34);
        long[] expected = {7};
        when(cursor.getDeletedBatchIndexesAsLongArray(position)).thenReturn(expected);
        assertEquals(cursor.getDeletedBatchIndexesAsLongArray(12, 34), expected);
        verify(cursor).getDeletedBatchIndexesAsLongArray(position);
    }

    @Test
    public void testBatchIndexLookupByLedgerAndEntryIds() throws Exception {
        ManagedLedger ledger = factory.open("batch_index_lookup_ids", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");
        Position position = ledger.addEntry("entry".getBytes(Encoding));
        long ledgerId = position.getLedgerId();
        long entryId = position.getEntryId();
        assertNull(cursor.getDeletedBatchIndexesAsLongArray(ledgerId, entryId));

        deleteBatchIndex(cursor, position, 10, Lists.newArrayList(new IntRange().setStart(2).setEnd(4)));
        long[] snapshot = cursor.getDeletedBatchIndexesAsLongArray(ledgerId, entryId);
        assertEquals(snapshot, cursor.getDeletedBatchIndexesAsLongArray(position));
        assertNull(cursor.getDeletedBatchIndexesAsLongArray(ledgerId, entryId + 1));
        snapshot[0] = 0;
        assertNotEquals(cursor.getDeletedBatchIndexesAsLongArray(ledgerId, entryId)[0], 0L);

        cursor.delete(position);
        assertNull(cursor.getDeletedBatchIndexesAsLongArray(ledgerId, entryId));
    }

    @Test
    public void testBatchIndexDelete() throws ManagedLedgerException, InterruptedException {
        ManagedLedger ledger = factory.open("test_batch_index_delete", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        final int totalEntries = 100;
        final Position[] positions = new Position[totalEntries];
        for (int i = 0; i < totalEntries; i++) {
            // add entry
            positions[i] = ledger.addEntry(("entry-" + i).getBytes(Encoding));
        }
        assertEquals(cursor.getNumberOfEntries(), totalEntries);
        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(2).setEnd(4)));
        List<IntRange> deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(1, deletedIndexes.size());
        Assert.assertEquals(2, deletedIndexes.get(0).getStart());
        Assert.assertEquals(4, deletedIndexes.get(0).getEnd());

        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(3).setEnd(8)));
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(1, deletedIndexes.size());
        Assert.assertEquals(2, deletedIndexes.get(0).getStart());
        Assert.assertEquals(8, deletedIndexes.get(0).getEnd());

        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(0)));
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertEquals(2, deletedIndexes.size());
        Assert.assertEquals(0, deletedIndexes.get(0).getStart());
        Assert.assertEquals(0, deletedIndexes.get(0).getEnd());
        Assert.assertEquals(2, deletedIndexes.get(1).getStart());
        Assert.assertEquals(8, deletedIndexes.get(1).getEnd());

        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(1).setEnd(1)));
        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(9).setEnd(9)));
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[0]), 10);
        Assert.assertNull(deletedIndexes);
        Assert.assertEquals(positions[0], cursor.getMarkDeletedPosition());

        deleteBatchIndex(cursor, positions[1], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(5)));
        cursor.delete(positions[1]);
        deleteBatchIndex(cursor, positions[1], 10, Lists.newArrayList(new IntRange().setStart(6).setEnd(8)));
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[1]), 10);
        Assert.assertNull(deletedIndexes);

        deleteBatchIndex(cursor, positions[2], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(5)));
        cursor.markDelete(positions[3]);
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[2]), 10);
        Assert.assertNull(deletedIndexes);

        deleteBatchIndex(cursor, positions[3], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(5)));
        cursor.resetCursor(positions[0]);
        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[3]), 10);
        Assert.assertNull(deletedIndexes);
    }

    @Test
    public void testBatchIndexesDeletionPersistAndRecover() throws ManagedLedgerException, InterruptedException {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        // Make sure the cursor metadata updated by the cursor ledger ID.
        managedLedgerConfig.setMaxUnackedRangesToPersistInMetadataStore(-1);
        ManagedLedger ledger = factory.open("test_batch_indexes_deletion_persistent", managedLedgerConfig);
        ManagedCursor cursor = ledger.openCursor("c1");

        final int totalEntries = 100;
        final Position[] positions = new Position[totalEntries];
        for (int i = 0; i < totalEntries; i++) {
            // add entry
            positions[i] = ledger.addEntry(("entry-" + i).getBytes(Encoding));
        }
        assertEquals(cursor.getNumberOfEntries(), totalEntries);
        deleteBatchIndex(cursor, positions[6], 10, Lists.newArrayList(new IntRange().setStart(1).setEnd(3)));
        deleteBatchIndex(cursor, positions[5], 10, Lists.newArrayList(new IntRange().setStart(3).setEnd(6)));
        deleteBatchIndex(cursor, positions[0], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));
        deleteBatchIndex(cursor, positions[1], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));
        deleteBatchIndex(cursor, positions[2], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));
        deleteBatchIndex(cursor, positions[3], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));
        deleteBatchIndex(cursor, positions[4], 10, Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));

        ManagedCursor finalCursor = cursor;
        Awaitility.await().untilAsserted(() -> {
            assertEquals(finalCursor.getMarkDeletedPosition(), positions[4]);
        });

        cursor.close();
        ledger.close();
        ledger = factory.open("test_batch_indexes_deletion_persistent", managedLedgerConfig);
        cursor = ledger.openCursor("c1");

        List<IntRange> deletedIndexes =
                getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[5]), 10);
        Assert.assertEquals(deletedIndexes.size(), 1);
        Assert.assertEquals(deletedIndexes.get(0).getStart(), 3);
        Assert.assertEquals(deletedIndexes.get(0).getEnd(), 6);
        Assert.assertEquals(cursor.getMarkDeletedPosition(), positions[4]);
        deleteBatchIndex(cursor, positions[5], 10,
                Lists.newArrayList(new IntRange().setStart(0).setEnd(9)));
        deletedIndexes =
                getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[5]), 10);
        Assert.assertNull(deletedIndexes);
        Assert.assertEquals(cursor.getMarkDeletedPosition(), positions[5]);

        deletedIndexes = getAckedIndexRange(cursor.getDeletedBatchIndexesAsLongArray(positions[6]), 10);
        Assert.assertEquals(deletedIndexes.size(), 1);
        Assert.assertEquals(deletedIndexes.get(0).getStart(), 1);
        Assert.assertEquals(deletedIndexes.get(0).getEnd(), 3);
    }

    private void deleteBatchIndex(ManagedCursor cursor, Position position, int batchSize,
                                  List<IntRange> deleteIndexes) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        BitSet bitSet = new BitSet(batchSize);
        bitSet.set(0, batchSize);
        deleteIndexes.forEach(intRange -> {
            bitSet.clear(intRange.getStart(), intRange.getEnd() + 1);
        });
        Position pos = AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(),
                bitSet.toLongArray());

        cursor.asyncDelete(pos,
                new DeleteCallback() {
                    @Override
                    public void deleteComplete(Object ctx) {
                        latch.countDown();
                    }

                    @Override
                    public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                        latch.countDown();
                    }
                }, null);
        latch.await();
    }

    private void markDeleteBatchIndex(ManagedCursor cursor, Position position, int batchSize, int batchIndex
    ) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        BitSetRecyclable bitSet = new BitSetRecyclable();
        bitSet.set(0, batchSize);
        bitSet.clear(0, batchIndex + 1);

        Position pos = AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(),
                bitSet.toLongArray());

        cursor.asyncMarkDelete(pos, new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                latch.countDown();
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                latch.countDown();
            }
        }, null);
        latch.await();
    }

    private List<IntRange> getAckedIndexRange(long[] bitSetLongArray, int batchSize) {
        if (bitSetLongArray == null) {
            return null;
        }
        List<IntRange> result = new ArrayList<>();
        BitSet bitSet = BitSet.valueOf(bitSetLongArray);
        int nextClearBit = bitSet.nextClearBit(0);
        while (nextClearBit != -1 && nextClearBit <= batchSize) {
            int nextSetBit = bitSet.nextSetBit(nextClearBit);
            if (nextSetBit == -1) {
                break;
            }
            result.add(new IntRange().setStart(nextClearBit).setEnd(nextSetBit - 1));
            nextClearBit = bitSet.nextClearBit(nextSetBit);
        }
        return result;
    }

    @Test
    public void testReadEntriesOrWaitWithMaxSize() throws Exception {
        ManagedLedger ledger = factory.open("testReadEntriesOrWaitWithMaxSize",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c = ledger.openCursor("c");

        for (int i = 0; i < 20; i++) {
            ledger.addEntry(new byte[1024]);
        }

        // Since https://github.com/apache/pulsar/pull/23931 improved the performance of delivery, the consumer
        // will get more messages than before(it only receives 1 messages at the first delivery),
        int avg = (int) (1024 + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY);
        List<Entry> entries = c.readEntriesOrWait(10, 3 * avg);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);

        // We should only return 3 entries, based on the max size
        entries = c.readEntriesOrWait(10, 3 * avg);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);

        // If maxSize is < avg, we should get 1 entry
        entries = c.readEntriesOrWait(10, 5);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 30000)
    public void testReadEntriesOrWaitWithMaxPosition() throws Exception {
        int capacity = 7;
        @Cleanup ManagedLedger ledger = factory.open("testReadEntriesOrWaitWithMaxPosition",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(capacity));
        ManagedCursor cursor = ledger.openCursor("c");
        List<Position> written = new ArrayList<>();
        for (int i = 0; i < capacity + 4; i++) {
            written.add(ledger.addEntry(new byte[1024]));
        }
        Position tail = written.get(capacity - 1);
        Position successor = written.get(capacity);
        assertThat(successor.getLedgerId()).isGreaterThan(tail.getLedgerId());
        // Widen the limit without rewinding between reads. A former wait position is not an entry.
        for (Position limit : List.of(written.get(capacity - 2), tail, tail.getNext(), successor)) {
            cursor.rewind();
            int split = (int) written.stream().filter(p -> p.compareTo(limit) <= 0).count();
            assertThat(readUpTo(cursor, written.size(), limit)).as("limit=%s", limit)
                    .isEqualTo(written.subList(0, split));
            assertThat(readUpTo(cursor, written.size(), written.getLast())).as("after limit=%s", limit)
                    .isEqualTo(written.subList(split, written.size()));
        }
    }

    private static List<Position> readUpTo(ManagedCursor cursor, int count, Position limit) throws Exception {
        CompletableFuture<List<Entry>> result = new CompletableFuture<>();
        cursor.asyncReadEntriesOrWait(count, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                result.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null, limit);
        return result.thenApply(ManagedCursorTest::positionsAndRelease).get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testFlushCursorAfterInactivity() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setThrottleMarkDelete(1.0);

        ManagedLedgerFactoryConfig factoryConfig = new ManagedLedgerFactoryConfig();
        factoryConfig.setCursorPositionFlushSeconds(1);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc, factoryConfig);
        ManagedLedger ledger1 = factory1.open("testFlushCursorAfterInactivity", config);
        ManagedCursor c1 = ledger1.openCursor("c");
        List<Position> positions = new ArrayList<Position>();

        for (int i = 0; i < 20; i++) {
            positions.add(ledger1.addEntry(new byte[1024]));
        }

        CountDownLatch latch = new CountDownLatch(positions.size());

        positions.forEach(p -> c1.asyncMarkDelete(p, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                latch.countDown();
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                throw new RuntimeException(exception);
            }
        }, null));

        latch.await();

        assertEquals(c1.getMarkDeletedPosition(), positions.get(positions.size() - 1));

        Awaitility.await()
                // Give chance to the flush to be automatically triggered.
                // NOTE: this can't be set too low, or it causes issues with ZK thread pool rejecting
                .pollDelay(Duration.ofMillis(2000))
                .untilAsserted(() -> {
                    // Abruptly re-open the managed ledger without graceful close
                    @Cleanup("shutdown")
                    ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
                    ManagedLedger ledger2 = factory2.open("testFlushCursorAfterInactivity", config);
                    ManagedCursor c2 = ledger2.openCursor("c");

                    assertThat(c2.getMarkDeletedPosition()).isGreaterThan(positions.get(positions.size() - 1));
                });
    }

    @Test
    public void testFlushCursorAfterIndividualDeleteInactivity() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setThrottleMarkDelete(1.0);

        ManagedLedgerFactoryConfig factoryConfig = new ManagedLedgerFactoryConfig();
        factoryConfig.setCursorPositionFlushSeconds(1);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc, factoryConfig);
        ManagedLedger ledger1 = factory1.open("testFlushCursorAfterIndDelInactivity", config);
        ManagedCursor c1 = ledger1.openCursor("c");
        List<Position> positions = new ArrayList<Position>();

        for (int i = 0; i < 20; i++) {
            positions.add(ledger1.addEntry(new byte[1024]));
        }

        CountDownLatch latch = new CountDownLatch(positions.size());

        positions.forEach(p -> c1.asyncDelete(p, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                latch.countDown();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                throw new RuntimeException(exception);
            }
        }, null));

        latch.await();

        assertEquals(c1.getMarkDeletedPosition(), positions.get(positions.size() - 1));

        // reopen the cursor and we should see entries not be flushed
        @Cleanup("shutdown")
        ManagedLedgerFactory dirtyFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger ledgerDirty = dirtyFactory.open("testFlushCursorAfterIndDelInactivity", config);
        ManagedCursor dirtyCursor = ledgerDirty.openCursor("c");

        assertNotEquals(dirtyCursor.getMarkDeletedPosition(), positions.get(positions.size() - 1));

        Awaitility.await()
                // Give chance to the flush to be automatically triggered.
                // NOTE: this can't be set too low, or it causes issues with ZK thread pool rejecting
                .pollDelay(Duration.ofMillis(2000))
                .untilAsserted(() -> {
                    // Abruptly re-open the managed ledger without graceful close
                    @Cleanup("shutdown")
                    ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
                    ManagedLedger ledger2 = factory2.open("testFlushCursorAfterIndDelInactivity", config);
                    ManagedCursor c2 = ledger2.openCursor("c");

                    assertThat(c2.getMarkDeletedPosition()).isGreaterThan(positions.get(positions.size() - 1));
                });
    }



    @Test
    public void testFlushCursorAfterError() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setThrottleMarkDelete(1.0);

        ManagedLedgerFactoryConfig factoryConfig = new ManagedLedgerFactoryConfig();
        factoryConfig.setCursorPositionFlushSeconds(1);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc, factoryConfig);
        ManagedLedger ledger1 = factory1.open("testFlushCursorAfterInactivity", config);
        ManagedCursor c1 = ledger1.openCursor("c");
        List<Position> positions = new ArrayList<>();

        for (int i = 0; i < 20; i++) {
            positions.add(ledger1.addEntry(new byte[1024]));
        }

        c1.markDelete(positions.get(0));
        // Mark-deletes are limited to 1 per second: wait for the next one to be persisted, so that it fails
        Thread.sleep(1500);
        // Simulate BK write error
        bkc.failNow(BKException.Code.NotEnoughBookiesException);
        metadataStore.setAlwaysFail(new MetadataStoreException.BadVersionException(""));
        try {
            c1.markDelete(positions.get(positions.size() - 1));
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // Expected
        }

        metadataStore.unsetAlwaysFail();

        // In memory position is updated
        assertEquals(c1.getMarkDeletedPosition(), positions.get(positions.size() - 1));

        Awaitility.await()
                // Give chance to the flush to be automatically triggered.
                // NOTE: this can't be set too low, or it causes issues with ZK thread pool rejecting
                .pollDelay(Duration.ofMillis(2000))
                .untilAsserted(() -> {
                    // Abruptly re-open the managed ledger without graceful close
                    @Cleanup("shutdown")
                    ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
                    ManagedLedger ledger2 = factory2.open("testFlushCursorAfterInactivity", config);
                    ManagedCursor c2 = ledger2.openCursor("c");

                    assertThat(c2.getMarkDeletedPosition()).isGreaterThan(positions.get(positions.size() - 1));
                });
    }

    @Test
    public void testConsistencyOfIndividualMessages() throws Exception {
        ManagedLedger ledger1 = factory.open("testConsistencyOfIndividualMessages",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger1.openCursor("c");

        Position p1 = ledger1.addEntry(new byte[1024]);
        c1.markDelete(p1);

        // Artificially add a position that is before the current mark-delete position
        LongPairRangeSet<Position> idm = c1.getIndividuallyDeletedMessagesSet();
        idm.addOpenClosed(p1.getLedgerId() - 1, 0, p1.getLedgerId() - 1, 10);

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            positions.add(ledger1.addEntry(new byte[1024]));
        }

        for (int i = 0; i < 20; i++) {
            c1.delete(positions.get(i));
        }

        assertEquals(c1.getTotalNonContiguousDeletedMessagesRange(), 0);
        assertEquals(c1.getMarkDeletedPosition(), positions.get(positions.size() - 1));
    }

    @Test
    public void testCursorCheckReadPositionChanged() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        // check empty ledger
        assertTrue(c1.checkAndUpdateReadPositionChanged());
        assertTrue(c1.checkAndUpdateReadPositionChanged());

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        // read-position has not been moved
        assertFalse(c1.checkAndUpdateReadPositionChanged());

        List<Entry> entries = c1.readEntries(2);
        entries.forEach(e -> {
            try {
                c1.markDelete(e.getPosition());
                e.release();
            } catch (Exception e1) {
                // Ok
            }
        });

        // read-position is moved
        assertTrue(c1.checkAndUpdateReadPositionChanged());
        // read-position has not been moved since last read
        assertFalse(c1.checkAndUpdateReadPositionChanged());

        c1.close();
        ledger.close();

        ledger = factory.open("my_test_ledger", defaultConfig());
        // recover cursor
        ManagedCursor c2 = ledger.openCursor("c1");
        assertTrue(c2.checkAndUpdateReadPositionChanged());
        assertFalse(c2.checkAndUpdateReadPositionChanged());

        entries = c2.readEntries(2);
        entries.forEach(e -> {
            try {
                c2.markDelete(e.getPosition());
                e.release();
            } catch (Exception e1) {
                // Ok
            }
        });

        assertTrue(c2.checkAndUpdateReadPositionChanged());
        // returns true because read-position is on tail
        assertTrue(c2.checkAndUpdateReadPositionChanged());
        assertTrue(c2.checkAndUpdateReadPositionChanged());

        ledger.close();
    }


    @Test
    public void testCursorGetBacklog() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(2);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("get-backlog", managedLedgerConfig);
        ManagedCursor managedCursor = ledger.openCursor("test");

        Position position = ledger.addEntry("test".getBytes(Encoding));
        ledger.addEntry("test".getBytes(Encoding));
        Position position1 = ledger.addEntry("test".getBytes(Encoding));
        ledger.addEntry("test".getBytes(Encoding));

        Assert.assertEquals(managedCursor.getNumberOfEntriesInBacklog(true), 4);
        Assert.assertEquals(managedCursor.getNumberOfEntriesInBacklog(false), 4);
        Field field = ManagedLedgerImpl.class.getDeclaredField("ledgers");
        field.setAccessible(true);

        @SuppressWarnings("unchecked")
        ConcurrentSkipListMap<Long, ManagedLedgerInfo.LedgerInfo> ledgers =
                (ConcurrentSkipListMap<Long, ManagedLedgerInfo.LedgerInfo>) field.get(ledger);
        ledgers.remove(position.getLedgerId());
        field = ManagedCursorImpl.class.getDeclaredField("markDeletePosition");
        field.setAccessible(true);
        field.set(managedCursor, PositionFactory.create(position1.getLedgerId(), -1));


        Assert.assertEquals(managedCursor.getNumberOfEntriesInBacklog(true), 2);
        Assert.assertEquals(managedCursor.getNumberOfEntriesInBacklog(false), 4);
    }

    @Test
    public void testCursorNoRolloverIfNoMetadataSession() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(2);
        managedLedgerConfig.setMetadataMaxEntriesPerLedger(2);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        managedLedgerConfig.setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testCursorNoRolloverIfNoMetadataSession", managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry("test".getBytes(Encoding)));
        }

        cursor.delete(positions.get(0));

        Awaitility.await().untilAsserted(() -> {
            assertEquals(cursor.getMarkDeletedPosition(), positions.get(0));
        });

        long initialLedgerId = cursor.getCursorLedger();

        metadataStore.triggerSessionEvent(SessionEvent.SessionLost);

        for (int i = 1; i < 10; i++) {
            cursor.delete(positions.get(i));
        }

        Awaitility.await().untilAsserted(() -> {
            assertEquals(cursor.getMarkDeletedPosition(), positions.get(positions.size() - 1));
        });

        assertEquals(cursor.getCursorLedger(), initialLedgerId);

        // After the session gets reestablished, the rollover should restar
        metadataStore.triggerSessionEvent(SessionEvent.SessionReestablished);

        for (int i = 0; i < 10; i++) {
            Position p = ledger.addEntry("test".getBytes(Encoding));
            cursor.delete(p);
        }

        assertNotEquals(cursor.getCursorLedger(), initialLedgerId);
    }

    @Test
    public void testShouldCloseLedgerObservesUpdatedMetadataMaxEntriesPerLedger() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMetadataMaxEntriesPerLedger(10_000);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testShouldCloseLedgerObservesUpdatedMetadataMaxEntriesPerLedger", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        LedgerHandle lh = mock(LedgerHandle.class);
        when(lh.getLastAddConfirmed()).thenReturn(1L);

        // Cursor was created with a large rollover threshold, so a single persisted entry is not enough.
        assertFalse(cursor.shouldCloseLedger(lh));

        ManagedLedgerConfig updated = new ManagedLedgerConfig();
        updated.setMetadataMaxEntriesPerLedger(1);
        ledger.setConfig(updated);

        // shouldCloseLedger must read the live config, not a cached derived threshold.
        assertTrue(cursor.shouldCloseLedger(lh));
    }

    @Test
    public void testShouldCloseLedgerObservesUpdatedLedgerRolloverTimeout() throws Exception {
        MockClock clock = new MockClock();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setClock(clock);
        config.setLedgerRolloverTimeout(14400);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testShouldCloseLedgerObservesUpdatedLedgerRolloverTimeout", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        LedgerHandle lh = mock(LedgerHandle.class);
        // Keep lastAddConfirmed below the entries threshold so only the time check can close.
        when(lh.getLastAddConfirmed()).thenReturn(0L);

        assertFalse(cursor.shouldCloseLedger(lh));

        // 2s is far below 14400s, but past the 1s timeout even with 5% jitter.
        clock.advance(2, TimeUnit.SECONDS);
        assertFalse(cursor.shouldCloseLedger(lh));

        ManagedLedgerConfig updated = new ManagedLedgerConfig();
        updated.setClock(clock);
        updated.setLedgerRolloverTimeout(1);
        ledger.setConfig(updated);

        assertTrue(cursor.shouldCloseLedger(lh));
    }

    @Test
    public void testShouldCloseLedgerEntriesJitterStaysWithinConfiguredMax() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMetadataMaxEntriesPerLedger(1000);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testShouldCloseLedgerEntriesJitterStaysWithinConfiguredMax", config);

        LedgerHandle belowJitterRange = mock(LedgerHandle.class);
        when(belowJitterRange.getLastAddConfirmed()).thenReturn(949L);
        LedgerHandle atConfiguredMax = mock(LedgerHandle.class);
        when(atConfiguredMax.getLastAddConfirmed()).thenReturn(1000L);

        // Every cursor draws its own jitter: none may roll over before 95% of the limit or go past the limit.
        for (int i = 0; i < 50; i++) {
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c" + i);
            assertFalse(cursor.shouldCloseLedger(belowJitterRange));
            assertTrue(cursor.shouldCloseLedger(atConfiguredMax));
        }
    }

    @Test
    public void testReadEmptyEntryList() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(1);
        managedLedgerConfig.setMetadataMaxEntriesPerLedger(1);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testReadEmptyEntryList", managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test");

        Position lastPosition = ledger.addEntry("test".getBytes(Encoding));
        ledger.rollCurrentLedgerIfFull();

        AtomicBoolean flag = new AtomicBoolean();
        flag.set(false);
        ReadEntriesCallback callback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                if (entries.size() == 0) {
                    flag.set(true);
                }
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {

            }
        };

        // op readPosition is bigger than maxReadPosition
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, ledger.lastConfirmedEntry, 10, NO_MAX_SIZE_LIMIT, callback,
                null, PositionFactory.create(lastPosition.getLedgerId(), -1), null, true);
        Field field = ManagedCursorImpl.class.getDeclaredField("readPosition");
        field.setAccessible(true);
        field.set(cursor, PositionFactory.EARLIEST);
        ledger.asyncReadEntries(opReadEntry);

        // when readPosition is bigger than maxReadPosition, should complete the opReadEntry
        Awaitility.await().untilAsserted(() -> assertTrue(flag.get()));
    }

    @Test
    public void testOpReadEntryRecycle() throws Exception {
        final Map<OpReadEntry, AtomicInteger> opReadEntryToRecycleCount = new ConcurrentHashMap<>();
        final Supplier<OpReadEntry> createOpReadEntry = () -> {
            final OpReadEntry mockedOpReadEntry = mock(OpReadEntry.class);
            doAnswer(__ -> opReadEntryToRecycleCount.computeIfAbsent(mockedOpReadEntry,
                    ignored -> new AtomicInteger(0)).getAndIncrement()
            ).when(mockedOpReadEntry).recycle();
            return mockedOpReadEntry;
        };

        @Cleanup final MockedStatic<OpReadEntry> mockedStaticOpReadEntry = Mockito.mockStatic(OpReadEntry.class);
        mockedStaticOpReadEntry.when(() -> OpReadEntry.create(any(), any(), anyInt(), anyLong(), any(),
                        any(), any(), any(), anyBoolean())).thenAnswer(__ -> createOpReadEntry.get());

        final ManagedLedgerConfig ledgerConfig = defaultConfig();
        ledgerConfig.setNewEntriesCheckDelayInMillis(10);
        final ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", ledgerConfig);
        final ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("my_cursor");
        final List<ManagedLedgerException> exceptions = new ArrayList<>();
        final AtomicBoolean readEntriesSuccess = new AtomicBoolean(false);
        final ReadEntriesCallback callback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntriesSuccess.set(true);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                exceptions.add(exception);
            }
        };

        final int numReadRequests = 3;
        for (int i = 0; i < numReadRequests; i++) {
            cursor.asyncReadEntriesOrWait(1, callback, null, PositionFactory.create(0, 0));
        }
        Awaitility.await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertEquals(ledger.waitingCursors.size(), 1));
        assertTrue(cursor.cancelPendingReadRequest());

        ledger.addEntry(new byte[1]);
        Awaitility.await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> assertTrue(ledger.waitingCursors.isEmpty()));
        assertFalse(readEntriesSuccess.get());

        assertEquals(exceptions.size(), numReadRequests - 1);
        exceptions.forEach(e -> assertEquals(e.getMessage(), "We can only have a single waiting callback"));
        assertEquals(opReadEntryToRecycleCount.size(), 3);
        assertEquals(opReadEntryToRecycleCount.entrySet().stream()
                        .map(Map.Entry::getValue)
                        .map(AtomicInteger::get)
                        .collect(Collectors.toList()),
                Arrays.asList(1, 1, 1));
    }

    @Test
    public void testEagerCursorLedgerCreation() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testLazyCursorLedgerCreation", managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test");
        assertEquals(cursor.getState(), "NoLedger");
        assertEquals(cursor.getMarkDeletedPosition(), ledger.getLastPosition());
        Position lastPosition = null;
        for (int i = 0; i < 10; i++) {
            lastPosition = ledger.addEntry("test".getBytes(Encoding));
        }
        cursor.markDelete(lastPosition);
        Position finalLastPosition = lastPosition;
        Awaitility.await().untilAsserted(() -> {
            assertEquals(cursor.getState(), "Open");
            assertEquals(cursor.getMarkDeletedPosition(), finalLastPosition);
            assertEquals(cursor.getPersistentMarkDeletedPosition(), finalLastPosition);
        });

        // Make sure the recovered mark delete position is correct.
        cursor.close();
        ledger.close();
        ledger = (ManagedLedgerImpl) factory
                .open("testLazyCursorLedgerCreation", managedLedgerConfig);
        ManagedCursorImpl cursor1 = (ManagedCursorImpl) ledger.openCursor("test");
        assertEquals(cursor1.getState(), "Open");
        assertThat(cursor1.getMarkDeletedPosition()).isGreaterThan(finalLastPosition);

        // Verify the recovered cursor can work with new mark delete.
        lastPosition = null;
        for (int i = 0; i < 10; i++) {
            lastPosition = ledger.addEntry("test".getBytes(Encoding));
        }
        cursor1.markDelete(lastPosition);
        Position finalLastPosition2 = lastPosition;
        Awaitility.await().untilAsserted(() -> {
            assertEquals(cursor1.getState(), "Open");
            assertEquals(cursor1.getMarkDeletedPosition(), finalLastPosition2);
            assertEquals(cursor1.getPersistentMarkDeletedPosition(), finalLastPosition2);
        });
        cursor1.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testLazyCursorLedgerCreationForSubscriptionCreation() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testLazyCursorLedgerCreation", managedLedgerConfig);
        Position p1 = ledger.addEntry("test".getBytes());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test");
        assertEquals(cursor.getMarkDeletedPosition(), p1);
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = (ManagedLedgerImpl) factory2.open("testLazyCursorLedgerCreation", managedLedgerConfig);
        assertNotNull(ledger.getCursors().get("test"));
        ManagedCursorImpl cursor1 = (ManagedCursorImpl) ledger.openCursor("test");
        // Reopen ledger may move cursor to next position. See PR https://github.com/apache/pulsar/pull/25087.
        assertThat(cursor1.getMarkDeletedPosition()).isGreaterThanOrEqualTo(p1);
        factory2.shutdown();
    }

    @Test
    public void testReadEntriesWithSkip() throws ManagedLedgerException, InterruptedException, ExecutionException {
        int readMaxNumber = 10;
        int sendNumber = 20;
        ManagedLedger ledger = factory.open("testReadEntriesWithSkip", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c");
        Position position = PositionFactory.EARLIEST;
        Position maxCanReadPosition = PositionFactory.EARLIEST;
        for (int i = 0; i < sendNumber; i++) {
            if (i == readMaxNumber - 1) {
                position = ledger.addEntry(new byte[1024]);
            } else if (i == sendNumber - 1) {
                maxCanReadPosition = ledger.addEntry(new byte[1024]);
            } else {
                ledger.addEntry(new byte[1024]);
            }

        }
        CompletableFuture<Integer> completableFuture = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkipOrWait(sendNumber, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                try {
                    entries.forEach(entry -> {
                        assertEquals(entry.getEntryId() % 2, 0L);
                    });
                    completableFuture.complete(entries.size());
                } catch (Throwable e) {
                    completableFuture.completeExceptionally(e);
                }
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                completableFuture.completeExceptionally(exception);
            }
        }, null, position, pos -> {
            return pos.getEntryId() % 2 != 0;
        });

        int number = completableFuture.get();
        assertEquals(number, readMaxNumber / 2);

        assertEquals(cursor.getReadPosition().getEntryId(), 10L);

        CompletableFuture<Integer> completableFuture2 = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkipOrWait(sendNumber, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                try {
                    entries.forEach(entry -> {
                        assertEquals(entry.getEntryId() % 2, 0L);
                    });
                    completableFuture2.complete(entries.size());
                } catch (Throwable e) {
                    completableFuture2.completeExceptionally(e);
                }
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                completableFuture2.completeExceptionally(exception);
            }
        }, null, maxCanReadPosition, pos -> {
            return pos.getEntryId() % 2 != 0;
        });

        int number2 = completableFuture2.get();
        assertEquals(number2, readMaxNumber / 2);

        assertEquals(cursor.getReadPosition().getEntryId(), 20L);

        cursor.seek(PositionFactory.EARLIEST);
        CompletableFuture<Integer> completableFuture3 = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkipOrWait(sendNumber, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                completableFuture3.complete(entries.size());
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                completableFuture3.completeExceptionally(exception);
            }
        }, null, maxCanReadPosition, pos -> false);

        int number3 = completableFuture3.get();
        assertEquals(number3, sendNumber);
        assertEquals(cursor.getReadPosition().getEntryId(), 20L);

        cursor.seek(PositionFactory.EARLIEST);
        CompletableFuture<Integer> completableFuture4 = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkipOrWait(sendNumber, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                completableFuture4.complete(entries.size());
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                completableFuture4.completeExceptionally(exception);
            }
        }, null, maxCanReadPosition, pos -> true);

        int number4 = completableFuture4.get();
        assertEquals(number4, 0);
        assertEquals(cursor.getReadPosition().getEntryId(), 20L);

        cursor.close();
        ledger.close();
    }

    @Test
    public void testFilterReadEntriesSkipsFilteringForGapBetweenIndividualAcks() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testFilterReadEntriesSkipsFilteringForGapBetweenIndividualAcks", defaultConfig());
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i <= 100; i++) {
            positions.add(ledger.addEntry(new byte[]{1}));
        }
        cursor.delete(Set.of(positions.get(1), positions.get(100)));

        List<Entry> entries = new ArrayList<>();
        for (int i = 40; i < 50; i++) {
            Position position = positions.get(i);
            Entry entry = mock(Entry.class);
            when(entry.getPosition()).thenReturn(position);
            when(entry.getLedgerId()).thenReturn(position.getLedgerId());
            when(entry.getEntryId()).thenReturn(position.getEntryId());
            entries.add(entry);
        }

        Range<Position> entriesRange = Range.closed(entries.get(0).getPosition(),
                entries.get(entries.size() - 1).getPosition());
        assertThat(entriesRange.isConnected(cursor.getIndividuallyDeletedMessagesSet().span())).isTrue();
        for (Entry entry : entries) {
            assertThat(cursor.getIndividuallyDeletedMessagesSet()
                    .contains(entry.getLedgerId(), entry.getEntryId())).isFalse();
        }

        List<Entry> filteredEntries = cursor.filterReadEntries(entries);

        assertThat(filteredEntries).isSameAs(entries);
        for (Entry entry : entries) {
            verify(entry, never()).release();
        }
    }

    @Test
    public void testFilterReadEntriesFallsBackForCrossLedgerBatch() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testFilterReadEntriesFallsBackForCrossLedgerBatch", defaultConfig());
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c");

        // Production read paths currently return ordered batches from a single ledger, so this cross-ledger batch
        // is not expected in normal operation. If one is ever passed in, the conservative fallback must inspect
        // every entry, remove and release the acknowledged entry, and retain the unacknowledged entries.
        Position firstPosition = PositionFactory.create(1, 0);
        Position deletedPosition = PositionFactory.create(2, 0);
        Position lastPosition = PositionFactory.create(2, 1);
        cursor.lock.writeLock().lock();
        try {
            cursor.getIndividuallyDeletedMessagesSet().addOpenClosed(
                    deletedPosition.getLedgerId(), deletedPosition.getEntryId() - 1,
                    deletedPosition.getLedgerId(), deletedPosition.getEntryId());
        } finally {
            cursor.lock.writeLock().unlock();
        }

        Entry firstEntry = mock(Entry.class);
        when(firstEntry.getPosition()).thenReturn(firstPosition);
        when(firstEntry.getLedgerId()).thenReturn(firstPosition.getLedgerId());
        when(firstEntry.getEntryId()).thenReturn(firstPosition.getEntryId());
        Entry deletedEntry = mock(Entry.class);
        when(deletedEntry.getPosition()).thenReturn(deletedPosition);
        when(deletedEntry.getLedgerId()).thenReturn(deletedPosition.getLedgerId());
        when(deletedEntry.getEntryId()).thenReturn(deletedPosition.getEntryId());
        Entry lastEntry = mock(Entry.class);
        when(lastEntry.getPosition()).thenReturn(lastPosition);
        when(lastEntry.getLedgerId()).thenReturn(lastPosition.getLedgerId());
        when(lastEntry.getEntryId()).thenReturn(lastPosition.getEntryId());

        List<Entry> filteredEntries = cursor.filterReadEntries(List.of(firstEntry, deletedEntry, lastEntry));

        assertThat(filteredEntries).containsExactly(firstEntry, lastEntry);
        verify(firstEntry, never()).release();
        verify(deletedEntry).release();
        verify(lastEntry, never()).release();
    }

    @Test
    public void testFilterReadEntriesFallsBackForDescendingBatch() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testFilterReadEntriesFallsBackForDescendingBatch", defaultConfig());
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c");

        // Production read paths currently return ordered batches, so this descending batch is not expected in
        // normal operation. If one is ever passed in, the conservative fallback must inspect every entry, remove
        // and release the acknowledged entry, and retain the unacknowledged entries.
        Position firstPosition = PositionFactory.create(1, 10);
        Position deletedPosition = PositionFactory.create(1, 5);
        Position lastPosition = PositionFactory.create(1, 1);
        cursor.lock.writeLock().lock();
        try {
            cursor.getIndividuallyDeletedMessagesSet().addOpenClosed(
                    deletedPosition.getLedgerId(), deletedPosition.getEntryId() - 1,
                    deletedPosition.getLedgerId(), deletedPosition.getEntryId());
        } finally {
            cursor.lock.writeLock().unlock();
        }

        Entry firstEntry = mock(Entry.class);
        when(firstEntry.getPosition()).thenReturn(firstPosition);
        when(firstEntry.getLedgerId()).thenReturn(firstPosition.getLedgerId());
        when(firstEntry.getEntryId()).thenReturn(firstPosition.getEntryId());
        Entry deletedEntry = mock(Entry.class);
        when(deletedEntry.getPosition()).thenReturn(deletedPosition);
        when(deletedEntry.getLedgerId()).thenReturn(deletedPosition.getLedgerId());
        when(deletedEntry.getEntryId()).thenReturn(deletedPosition.getEntryId());
        Entry lastEntry = mock(Entry.class);
        when(lastEntry.getPosition()).thenReturn(lastPosition);
        when(lastEntry.getLedgerId()).thenReturn(lastPosition.getLedgerId());
        when(lastEntry.getEntryId()).thenReturn(lastPosition.getEntryId());

        List<Entry> filteredEntries = cursor.filterReadEntries(List.of(firstEntry, deletedEntry, lastEntry));

        assertThat(filteredEntries).containsExactly(firstEntry, lastEntry);
        verify(firstEntry, never()).release();
        verify(deletedEntry).release();
        verify(lastEntry, never()).release();
    }

    /**
     * Records the entry ids of every range read issued through the batched and the sequential
     * {@code asyncReadEntry} overloads of the given spied ledger, delegating to the real reads.
     */
    private static List<Long> recordActualReadEntryIds(ManagedLedgerImpl ledger) {
        List<Long> actualReadEntryIds = new ArrayList<>();
        Mockito.doAnswer(inv -> {
                    long start = inv.getArgument(1);
                    long end = inv.getArgument(2);
                    for (long i = start; i <= end; i++) {
                        actualReadEntryIds.add(i);
                    }
                    return inv.callRealMethod();
                })
                .when(ledger)
                .asyncReadEntry(Mockito.any(ReadHandle.class), Mockito.anyLong(),
                        Mockito.anyLong(), Mockito.anyLong(), Mockito.any(), Mockito.any(), Mockito.any(),
                        Mockito.anyBoolean());
        // Reads with a single contiguous range take the sequential read overload instead of the
        // batched one, record those reads as well.
        Mockito.doAnswer(inv -> {
                    long start = inv.getArgument(1);
                    long end = inv.getArgument(2);
                    for (long i = start; i <= end; i++) {
                        actualReadEntryIds.add(i);
                    }
                    return inv.callRealMethod();
                })
                .when(ledger)
                .asyncReadEntry(Mockito.any(ReadHandle.class), Mockito.anyLong(),
                        Mockito.anyLong(), Mockito.any(OpReadEntry.class), Mockito.any());
        return actualReadEntryIds;
    }

    @Test
    public void testReadEntriesWithSkipDeletedEntries() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadEntriesWithSkipDeletedEntries",
                initManagedLedgerConfig(defaultConfig()));
        ledger = Mockito.spy(ledger);
        List<Long> actualReadEntryIds = recordActualReadEntryIds(ledger);
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("c");

        int entries = 20;
        Position maxReadPosition = null;
        Map<Integer, Position> map = new HashMap<>();
        for (int i = 0; i < entries; i++) {
            maxReadPosition = ledger.addEntry(new byte[1024]);
            map.put(i, maxReadPosition);
        }


        Set<Position> deletedPositions = new HashSet<>();
        deletedPositions.add(map.get(1));
        deletedPositions.add(map.get(4));
        deletedPositions.add(map.get(5));
        deletedPositions.add(map.get(8));
        deletedPositions.add(map.get(9));
        deletedPositions.add(map.get(10));
        deletedPositions.add(map.get(15));
        deletedPositions.add(map.get(17));
        deletedPositions.add(map.get(19));
        cursor.delete(deletedPositions);

        CompletableFuture<Void> f0 = new CompletableFuture<>();
        List<Entry> readEntries = new ArrayList<>();
        cursor.asyncReadEntries(5, -1L, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntries.addAll(entries);
                f0.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                f0.completeExceptionally(exception);
            }
        }, null, PositionFactory.create(maxReadPosition.getLedgerId(), maxReadPosition.getEntryId()).getNext());

        f0.get();

        CompletableFuture<Void> f1 = new CompletableFuture<>();
        cursor.asyncReadEntries(5, -1L, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntries.addAll(entries);
                f1.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                f1.completeExceptionally(exception);
            }
        }, null, PositionFactory.create(maxReadPosition.getLedgerId(), maxReadPosition.getEntryId()).getNext());


        f1.get();
        CompletableFuture<Void> f2 = new CompletableFuture<>();
        cursor.asyncReadEntries(100, -1L, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntries.addAll(entries);
                f2.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                f2.completeExceptionally(exception);
            }
        }, null, PositionFactory.create(maxReadPosition.getLedgerId(), maxReadPosition.getEntryId()).getNext());

        f2.get();

        Position cursorReadPosition = cursor.getReadPosition();
        Position expectReadPosition = maxReadPosition.getNext();
        assertTrue(cursorReadPosition.getLedgerId() == expectReadPosition.getLedgerId()
                && cursorReadPosition.getEntryId() == expectReadPosition.getEntryId());

        // Small holes of deleted entries are read through instead of splitting the range when
        // batch reads are enabled, so the bookie reads include the deleted entries inside the
        // merged holes while those entries are filtered out before delivery.
        assertEquals(entries - deletedPositions.size(), readEntries.size());
        Set<Long> deliveredEntryIds = new HashSet<>();
        for (Entry entry : readEntries) {
            deliveredEntryIds.add(entry.getEntryId());
        }
        // no entry is delivered twice
        assertEquals(readEntries.size(), deliveredEntryIds.size());
        // every fetched entry is either delivered or a deleted entry read through a merged hole
        for (long actualReadEntryId : actualReadEntryIds) {
            assertTrue(deliveredEntryIds.contains(actualReadEntryId)
                    || deletedPositions.contains(map.get((int) actualReadEntryId)));
        }
        for (Entry entry : readEntries) {
            long entryId = entry.getEntryId();
            assertTrue(actualReadEntryIds.contains(entryId));
        }
    }


    @Test
    public void testReadEntriesWithSkipDeletedEntriesAndWithSkipConditions() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl)
                factory.open("testReadEntriesWithSkipDeletedEntriesAndWithSkipConditions",
                        initManagedLedgerConfig(defaultConfig()));
        ledger = Mockito.spy(ledger);

        List<Long> actualReadEntryIds = recordActualReadEntryIds(ledger);
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("c");

        int entries = 20;
        Position maxReadPosition0 = null;
        Map<Integer, Position> map = new HashMap<>();
        for (int i = 0; i < entries; i++) {
            maxReadPosition0 = ledger.addEntry(new byte[1024]);
            map.put(i, maxReadPosition0);
        }

        Position maxReadPosition =
                PositionFactory.create(maxReadPosition0.getLedgerId(), maxReadPosition0.getEntryId()).getNext();

        Set<Position> deletedPositions = new HashSet<>();
        deletedPositions.add(map.get(1));
        deletedPositions.add(map.get(3));
        deletedPositions.add(map.get(5));
        cursor.delete(deletedPositions);

        Set<Long> skippedPositions = new HashSet<>();
        skippedPositions.add(map.get(6).getEntryId());
        skippedPositions.add(map.get(7).getEntryId());
        skippedPositions.add(map.get(8).getEntryId());
        skippedPositions.add(map.get(11).getEntryId());
        skippedPositions.add(map.get(15).getEntryId());
        skippedPositions.add(map.get(16).getEntryId());

        Predicate<Position> skipCondition = position -> skippedPositions.contains(position.getEntryId());
        List<Entry> readEntries = new ArrayList<>();

        CompletableFuture<Void> f0 = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkip(10, -1L, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntries.addAll(entries);
                f0.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                f0.completeExceptionally(exception);
            }
        }, null, maxReadPosition, skipCondition);

        f0.get();
        CompletableFuture<Void> f1 = new CompletableFuture<>();
        cursor.asyncReadEntriesWithSkip(100, -1L, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readEntries.addAll(entries);
                f1.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                f1.completeExceptionally(exception);
            }
        }, null, maxReadPosition, skipCondition);
        f1.get();


        // Small holes of deleted or skipped entries are read through instead of splitting the
        // range when batch reads are enabled, so the bookie reads include the deleted and
        // skipped entries inside the merged holes while those entries are filtered out before
        // delivery.
        assertEquals(entries - deletedPositions.size() - skippedPositions.size(), readEntries.size());
        Set<Long> deliveredEntryIds = new HashSet<>();
        for (Entry entry : readEntries) {
            deliveredEntryIds.add(entry.getEntryId());
        }
        // no entry is delivered twice
        assertEquals(readEntries.size(), deliveredEntryIds.size());
        // every fetched entry is delivered or read through a merged hole
        for (long actualReadEntryId : actualReadEntryIds) {
            assertTrue(deliveredEntryIds.contains(actualReadEntryId)
                    || deletedPositions.contains(map.get((int) actualReadEntryId))
                    || skippedPositions.contains(actualReadEntryId));
        }
        for (Entry entry : readEntries) {
            long entryId = entry.getEntryId();
            assertTrue(actualReadEntryIds.contains(entryId));
        }

        Position cursorReadPosition = cursor.getReadPosition();
        Position expectReadPosition = maxReadPosition;
        assertTrue(cursorReadPosition.getLedgerId() == expectReadPosition.getLedgerId()
                && cursorReadPosition.getEntryId() == expectReadPosition.getEntryId());
    }

    @Test
    public void testSkipNonRecoverableEntries() throws ManagedLedgerException, InterruptedException {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        int maxMessagePerLedger = 10;
        managedLedgerConfig.setMaxEntriesPerLedger(maxMessagePerLedger);
        ManagedLedger ledger = factory.open("testSkipNonRecoverableEntries", managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("my-cursor");

        Position lacPosition = ledger.getLastConfirmedEntry();
        long ledgerId = lacPosition.getLedgerId();
        assertEquals(PositionFactory.create(ledgerId, -1), cursor.getMarkDeletedPosition());

        // Mock add 10 entry
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(String.valueOf(i).getBytes());
        }

        // read 2 entry and delete these entries, MarkDeletedPosition move forward
        List<Entry> entries = cursor.readEntries(2);
        for (Entry entry : entries) {
            cursor.delete(entry.getPosition());
        }
        assertEquals(PositionFactory.create(ledgerId, 1), cursor.getMarkDeletedPosition());

        // read the next 6 entry and not delete, MarkDeletedPosition not move forward
        entries = cursor.readEntries(6);
        assertEquals(PositionFactory.create(ledgerId, 1), cursor.getMarkDeletedPosition());

        // delete last read entry, MarkDeletedPosition not move forward
        Entry lastEntry = entries.get(entries.size() - 1);
        cursor.delete(lastEntry.getPosition());
        assertEquals(PositionFactory.create(ledgerId, 1), cursor.getMarkDeletedPosition());

        // call skip entries, MarkDeletedPosition move forward
        cursor.skipNonRecoverableEntries(cursor.getMarkDeletedPosition(),
                PositionFactory.create(ledgerId, lastEntry.getEntryId()));
        assertEquals(PositionFactory.create(ledgerId, lastEntry.getEntryId()), cursor.getMarkDeletedPosition());

        // repeat call skip entries, MarkDeletedPosition not change
        cursor.skipNonRecoverableEntries(cursor.getMarkDeletedPosition(),
                PositionFactory.create(ledgerId, lastEntry.getEntryId()));
        assertEquals(PositionFactory.create(ledgerId, lastEntry.getEntryId()), cursor.getMarkDeletedPosition());

        cursor.close();
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testSkipNonRecoverableEntriesDoesNotHoldCursorLockWhilePersisting() throws Exception {
        ManagedLedger ledger = factory.open("testSkipNonRecoverableEntriesDoesNotHoldCursorLockWhilePersisting",
                defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("my-cursor");
        Position firstPosition = ledger.addEntry("entry-0".getBytes(Encoding));
        Position nextPosition = ledger.addEntry("entry-1".getBytes(Encoding));

        AtomicBoolean readLockAvailable = new AtomicBoolean();
        Thread skipThread = new Thread(
                () -> cursor.skipNonRecoverableEntries(firstPosition, nextPosition),
                "skip-non-recoverable-entries");
        synchronized (cursor.pendingMarkDeleteOps) {
            skipThread.start();
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> skipThread.getState() == Thread.State.BLOCKED
                            && Arrays.stream(skipThread.getStackTrace())
                                    .anyMatch(frame -> frame.getMethodName().equals("internalAsyncMarkDelete")));
            if (cursor.lock.readLock().tryLock()) {
                try {
                    readLockAvailable.set(true);
                } finally {
                    cursor.lock.readLock().unlock();
                }
            }
        }

        skipThread.join(TimeUnit.SECONDS.toMillis(5));
        assertFalse(skipThread.isAlive(), "skip thread did not finish");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> cursor.getStats().getPersistLedgerSucceed() > 0);
        assertTrue(readLockAvailable.get(),
                "skipNonRecoverableEntries must not hold the cursor lock while waiting to persist mark-delete");

        cursor.close();
        ledger.close();
    }

    @Test
    public void testRecoverCursorWithTerminateManagedLedger() throws Exception {
        String mlName = "my_test_ledger";
        String cursorName = "c1";

        ManagedLedgerConfig config = defaultConfig();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(mlName, config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor(cursorName);

        // Write some data.
        Position p0 = ledger.addEntry("entry-0".getBytes());
        Position p1 = ledger.addEntry("entry-1".getBytes());

        // Read message.
        List<Entry> entries = c1.readEntries(2);
        assertEquals(entries.size(), 2);
        assertEquals(entries.get(0).getPosition(), p0);
        assertEquals(entries.get(1).getPosition(), p1);
        entries.forEach(Entry::release);

        // Mark delete the last message.
        c1.markDelete(p1);
        Position markDeletedPosition = c1.getMarkDeletedPosition();
        Assert.assertEquals(markDeletedPosition, p1);

        // Terminate the managed ledger.
        Position lastPosition = ledger.terminate();
        assertEquals(lastPosition, p1);

        // Close the ledger.
        ledger.close();

        // Reopen the ledger.
        ledger = (ManagedLedgerImpl) factory.open(mlName, config);
        BookKeeper mockBookKeeper = mock(BookKeeper.class);
        final ManagedCursorImpl cursor = new ManagedCursorImpl(mockBookKeeper, ledger, cursorName);

        CompletableFuture<Void> recoverFuture = new CompletableFuture<>();
        // Recover the cursor.
        cursor.recover(new VoidCallback() {
            @Override
            public void operationComplete() {
                recoverFuture.complete(null);
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                recoverFuture.completeExceptionally(exception);
            }
        });

        recoverFuture.join();
        assertTrue(recoverFuture.isDone());
        assertFalse(recoverFuture.isCompletedExceptionally());

        // Verify the cursor state.
        assertEquals(cursor.getMarkDeletedPosition(), markDeletedPosition);
        assertEquals(cursor.getReadPosition(), markDeletedPosition.getNext());
    }

    @Test
    public void testFindNewestMatching_SearchAllAvailableEntries_ByStartAndEnd() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(2);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testFindNewestMatching_SearchAllAvailableEntries_ByStartAndEnd", managedLedgerConfig);
        @Cleanup
        ManagedCursor managedCursor = ledger.openCursor("test");

        Position position = ledger.addEntry("test".getBytes(Encoding));
        Position position1 = ledger.addEntry("test1".getBytes(Encoding));
        Position position2 = ledger.addEntry("test2".getBytes(Encoding));
        Position position3 = ledger.addEntry("test3".getBytes(Encoding));

        Predicate<Entry> condition = entry -> {
            try {
                Position p = entry.getPosition();
                return p.compareTo(position1) <= 0;
            } finally {
                entry.release();
            }
        };

        // find the newest entry with start and end position
        AtomicBoolean failed = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Position> positionRef = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                condition, position, position2, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef.set(position);
                latch.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed.set(true);
                latch.countDown();
            }
        }, null, true);

        latch.await();
        assertFalse(failed.get());
        assertNotNull(positionRef.get());
        assertEquals(positionRef.get(), position1);

        // find the newest entry with star
        AtomicBoolean failed1 = new AtomicBoolean(false);
        CountDownLatch latch1 = new CountDownLatch(1);
        AtomicReference<Position> positionRef1 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                condition, position, null, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef1.set(position);
                latch1.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed1.set(true);
                latch1.countDown();
            }
        }, null, true);
        latch1.await();
        assertFalse(failed1.get());
        assertNotNull(positionRef1.get());
        assertEquals(positionRef1.get(), position1);

        // find the newest entry with end
        AtomicBoolean failed2 = new AtomicBoolean(false);
        CountDownLatch latch2 = new CountDownLatch(1);
        AtomicReference<Position> positionRef2 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                condition, null, position2, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef2.set(position);
                latch2.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed2.set(true);
                latch2.countDown();
            }
        }, null, true);
        latch2.await();
        assertFalse(failed2.get());
        assertNotNull(positionRef2.get());
        assertEquals(positionRef2.get(), position1);

        // find the newest entry without start and end position
        AtomicBoolean failed3 = new AtomicBoolean(false);
        CountDownLatch latch3 = new CountDownLatch(1);
        AtomicReference<Position> positionRef3 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                condition, null, null, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef3.set(position);
                latch3.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed3.set(true);
                latch3.countDown();
            }
        }, null, true);
        latch3.await();
        assertFalse(failed3.get());
        assertNotNull(positionRef3.get());
        assertEquals(positionRef3.get(), position1);

        // find position3
        AtomicBoolean failed4 = new AtomicBoolean(false);
        CountDownLatch latch4 = new CountDownLatch(1);
        AtomicReference<Position> positionRef4 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchAllAvailableEntries,
                entry -> {
            try {
                Position p = entry.getPosition();
                return p.compareTo(position3) <= 0;
            } finally {
                entry.release();
            }
        }, position3, position3, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef4.set(position);
                latch4.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed4.set(true);
                latch4.countDown();
            }
        }, null, true);
        latch4.await();
        assertFalse(failed4.get());
        assertNotNull(positionRef4.get());
        assertEquals(positionRef4.get(), position3);
    }


    @Test
    public void testFindNewestMatching_SearchActiveEntries_ByStartAndEnd() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(2);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testFindNewestMatching_SearchActiveEntries_ByStartAndEnd", managedLedgerConfig);
        @Cleanup
        ManagedCursorImpl managedCursor = (ManagedCursorImpl) ledger.openCursor("test");

        Position position = ledger.addEntry("test".getBytes(Encoding));
        Position position1 = ledger.addEntry("test1".getBytes(Encoding));
        Position position2 = ledger.addEntry("test2".getBytes(Encoding));
        Position position3 = ledger.addEntry("test3".getBytes(Encoding));
        Position position4 = ledger.addEntry("test4".getBytes(Encoding));
        managedCursor.markDelete(position1);
        assertEquals(managedCursor.getNumberOfEntries(), 3);

        Predicate<Entry> condition = entry -> {
            try {
                Position p = entry.getPosition();
                return p.compareTo(position3) <= 0;
            } finally {
                entry.release();
            }
        };

        // find the newest entry with start and end position
        AtomicBoolean failed = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Position> positionRef = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchActiveEntries,
                condition, position2, position4, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef.set(position);
                latch.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed.set(true);
                latch.countDown();
            }
        }, null, true);
        latch.await();
        assertFalse(failed.get());
        assertNotNull(positionRef.get());
        assertEquals(positionRef.get(), position3);

        // find the newest entry with star
        AtomicBoolean failed1 = new AtomicBoolean(false);
        CountDownLatch latch1 = new CountDownLatch(1);
        AtomicReference<Position> positionRef1 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchActiveEntries,
                condition, position2, null, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef1.set(position);
                latch1.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed1.set(true);
                latch1.countDown();
            }
        }, null, true);

        latch1.await();
        assertFalse(failed1.get());
        assertNotNull(positionRef1.get());
        assertEquals(positionRef1.get(), position3);

        // find the newest entry with end
        AtomicBoolean failed2 = new AtomicBoolean(false);
        CountDownLatch latch2 = new CountDownLatch(1);
        AtomicReference<Position> positionRef2 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchActiveEntries,
                condition, null, position4, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef2.set(position);
                latch2.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed2.set(true);
                latch2.countDown();
            }
        }, null, true);

        latch2.await();
        assertFalse(failed2.get());
        assertNotNull(positionRef2.get());
        assertEquals(positionRef2.get(), position3);

        // find the newest entry without start and end position
        AtomicBoolean failed3 = new AtomicBoolean(false);
        CountDownLatch latch3 = new CountDownLatch(1);
        AtomicReference<Position> positionRef3 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchActiveEntries,
                condition, null, null, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef3.set(position);
                latch3.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed3.set(true);
                latch3.countDown();
            }
        }, null, true);
        latch3.await();
        assertFalse(failed3.get());
        assertNotNull(positionRef3.get());
        assertEquals(positionRef3.get(), position3);

        // find position4
        AtomicBoolean failed4 = new AtomicBoolean(false);
        CountDownLatch latch4 = new CountDownLatch(1);
        AtomicReference<Position> positionRef4 = new AtomicReference<>();
        managedCursor.asyncFindNewestMatching(ManagedCursor.FindPositionConstraint.SearchActiveEntries,
                entry -> {
            try {
                Position p = entry.getPosition();
                return p.compareTo(position4) <= 0;
            } finally {
                entry.release();
            }
        }, position4, position4, new AsyncCallbacks.FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                positionRef4.set(position);
                latch4.countDown();
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception,
                                        Optional<Position> failedReadPosition, Object ctx) {
                failed4.set(true);
                latch4.countDown();
            }
        }, null, true);
        latch4.await();
        assertFalse(failed4.get());
        assertNotNull(positionRef4.get());
        assertEquals(positionRef4.get(), position4);
    }

    @Test
    public void testDeleteBatchedMessageWithEmptyAckSet() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setDeletionAtBatchIndexLevelEnabled(false);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("testDeleteBatchedMessageWithEmptyAckSet",
            managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.openCursor("c1");
        Position position = ml.addEntry(new byte[1]);
        Position positionWithEmptyAckSet =
                AckSetStateUtil.createPositionWithAckSet(position.getLedgerId(), position.getEntryId(), new long[]{});
        cursor.delete(positionWithEmptyAckSet);
        assertEquals(cursor.markDeletePosition, position);
        ml.delete();
    }

    @Test
    public void testDeleteWholeEntryOnce() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("testDeleteWholeEntryOnce", managedLedgerConfig);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            positions.add(ml.addEntry(new byte[1]));
        }
        long consumed = cursor.getMessagesConsumedCounter();

        // Deleting an entry twice counts it once and leaves the deleted messages as they were
        cursor.delete(positions.get(2));
        assertEquals(cursor.getMessagesConsumedCounter(), consumed + 1);
        String deleted = cursor.getIndividuallyDeletedMessagesSet().toString();
        cursor.delete(positions.get(2));
        assertEquals(cursor.getMessagesConsumedCounter(), consumed + 1);
        assertEquals(cursor.getIndividuallyDeletedMessagesSet().toString(), deleted);

        // A batch acknowledged in part, and then as a whole
        Position batch = positions.get(1);
        cursor.delete(AckSetStateUtil.createPositionWithAckSet(batch.getLedgerId(), batch.getEntryId(),
                new long[]{0b1110L}));
        assertNotNull(cursor.getBatchPositionAckSet(batch));
        assertFalse(cursor.isMessageDeleted(batch));
        cursor.delete(batch);
        assertNull(cursor.getBatchPositionAckSet(batch));
        assertTrue(cursor.isMessageDeleted(batch));
        assertEquals(cursor.getMessagesConsumedCounter(), consumed + 2);

        // An entry at or before the mark-delete position was deleted already
        cursor.markDelete(positions.get(0));
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(2));
        long consumedBeforeDeletingAgain = cursor.getMessagesConsumedCounter();
        cursor.delete(positions.get(1));
        cursor.delete(positions.get(2));
        assertEquals(cursor.getMessagesConsumedCounter(), consumedBeforeDeletingAgain);
        assertTrue(cursor.getIndividuallyDeletedMessagesSet().isEmpty());

        // In one call: an entry twice and one before the mark-delete position count once
        cursor.delete(List.of(positions.get(3), positions.get(3), positions.get(1)));
        assertEquals(cursor.getMessagesConsumedCounter(), consumedBeforeDeletingAgain + 1);
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(3));
        ml.delete();
    }

    @Test
    public void testEstimateEntryCountBySize() throws Exception {
        final String mlName = "ml-" + UUID.randomUUID().toString().replaceAll("-", "");
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        int maxEntries = Integer.MAX_VALUE;
        long entryCount0 =
                estimateEntryCountByBytesSize(maxEntries, 16,
                        PositionFactory.create(ml.getCurrentLedger().getId(), 0), ml);
        assertEquals(entryCount0, 1);
        // Avoid trimming ledgers.
        ml.openCursor("c1");

        // Build data.
        for (int i = 0; i < 100; i++) {
            ml.addEntry(new byte[]{1});
        }
        long ledger1 = ml.getCurrentLedger().getId();
        ml.getCurrentLedger().close();
        ml.ledgerClosed(ml.getCurrentLedger());
        for (int i = 0; i < 100; i++) {
            ml.addEntry(new byte[]{1, 2});
        }
        long ledger2 = ml.getCurrentLedger().getId();
        ml.getCurrentLedger().close();
        ml.ledgerClosed(ml.getCurrentLedger());
        for (int i = 0; i < 100; i++) {
            ml.addEntry(new byte[]{1, 2, 3, 4});
        }
        long ledger3 = ml.getCurrentLedger().getId();
        ManagedLedgerInfo.LedgerInfo ledgerInfo1 = ml.getLedgersInfo().get(ledger1);
        ManagedLedgerInfo.LedgerInfo ledgerInfo2 = ml.getLedgersInfo().get(ledger2);
        long average1 = ledgerInfo1.getSize() / ledgerInfo1.getEntries() + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        long average2 = ledgerInfo2.getSize() / ledgerInfo2.getEntries() + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        long average3 = ml.getCurrentLedgerSize() / ml.getCurrentLedgerEntries() + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY;
        assertEquals(average1, 1 + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY);
        assertEquals(average2, 2 + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY);
        assertEquals(average3, 4 + BOOKKEEPER_READ_OVERHEAD_PER_ENTRY);

        // Test: the individual ledgers.
        int entryCount1 =
                estimateEntryCountByBytesSize(maxEntries, average1 * 16, PositionFactory.create(ledger1, 0),
                        ml);
        assertEquals(entryCount1, 16);
        int entryCount2 =
                estimateEntryCountByBytesSize(maxEntries, average2 * 8, PositionFactory.create(ledger2, 0), ml);
        assertEquals(entryCount2, 8);
        int entryCount3 =
                estimateEntryCountByBytesSize(maxEntries, average3 * 4, PositionFactory.create(ledger3, 0), ml);
        assertEquals(entryCount3, 4);

        // Test: across ledgers.
        int entryCount4 =
                estimateEntryCountByBytesSize(maxEntries, (average1 * 100) + (average2 * 8),
                        PositionFactory.create(ledger1, 0), ml);
        assertEquals(entryCount4, 108);
        int entryCount5 =
                estimateEntryCountByBytesSize(maxEntries, (average2 * 100) + (average3 * 4),
                        PositionFactory.create(ledger2, 0), ml);
        assertEquals(entryCount5, 104);
        int entryCount6 =
                estimateEntryCountByBytesSize(maxEntries, (average1 * 100) + (average2 * 100) + (average3 * 4),
                        PositionFactory.create(ledger1, 0), ml);
        assertEquals(entryCount6, 204);

        int entryCount7 =
                estimateEntryCountByBytesSize(maxEntries, (average1 * 20) + (average2 * 8),
                        PositionFactory.create(ledger1, 80), ml);
        assertEquals(entryCount7, 28);
        int entryCount8 =
                estimateEntryCountByBytesSize(maxEntries, (average2 * 20) + (average3 * 4),
                        PositionFactory.create(ledger2, 80), ml);
        assertEquals(entryCount8, 24);
        int entryCount9 =
                estimateEntryCountByBytesSize(maxEntries, (average1 * 20) + (average2 * 100) + (average3 * 4),
                        PositionFactory.create(ledger1, 80), ml);
        assertEquals(entryCount9, 124);

        // Test: read more than entries written.
        int entryCount10 =
                estimateEntryCountByBytesSize(
                        maxEntries, (average1 * 100) + (average2 * 100) + (average3 * 100) + (average3 * 4),
                        PositionFactory.create(ledger1, 0), ml);
        assertEquals(entryCount10, 304);

        // cleanup.
        ml.delete();
    }

    @Test
    public void testApplyMaxSizeCap() throws Exception {
        var ml = factory.open("testApplyMaxSizeCap", initManagedLedgerConfig(defaultConfig()));
        var cursor = ml.openCursor("c1");
        ml.addEntry(new byte[1000]);
        assertEquals(cursor.applyMaxSizeCap(200, Long.MAX_VALUE), 200);
        ml.deleteCursor("c1");
        ml.delete();
    }

    @Test
    public void testCallbackTimes() throws Exception {
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("testCallbackTimes",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.openCursor("c1");
        Position position1 = ml.addEntry(new byte[1]);
        Position position2 = ml.addEntry(new byte[2]);
        AtomicInteger executedCallbackTimes = new AtomicInteger();
        cursor.asyncDelete(Arrays.asList(position1, position2), new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                executedCallbackTimes.incrementAndGet();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                executedCallbackTimes.incrementAndGet();
            }
        }, new Object());
        // Verify that the executed count of callback is "1".
        Awaitility.await().untilAsserted(() -> {
            assertTrue(executedCallbackTimes.get() > 0);
        });
        Thread.sleep(2000);
        assertEquals(executedCallbackTimes.get(), 1);
        // cleanup.
        ml.delete();
    }

    @Test
    void testForceCursorRecovery() throws Exception {
        TestPulsarMockBookKeeper bk = new TestPulsarMockBookKeeper(bkExecutor);
        factory.shutdown();
        factory = new ManagedLedgerFactoryImpl(metadataStore, bk);
        ManagedLedgerConfig config = defaultConfig();
        config.setLedgerForceRecovery(true);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry("entry-1".getBytes(Encoding));
        long invalidLedger = -1L;
        bk.setErrorCodeMap(invalidLedger, BKException.Code.BookieHandleNotAvailableException);
        ManagedCursorInfo info = new ManagedCursorInfo().setCursorsLedgerId(invalidLedger);
        CountDownLatch latch = new CountDownLatch(1);
        MutableBoolean recovered = new MutableBoolean(false);
        VoidCallback callback = new VoidCallback() {
            @Override
            public void operationComplete() {
                recovered.setValue(true);
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                recovered.setValue(false);
                latch.countDown();
            }
        };
        c1.recoverFromLedger(info, callback);
        latch.await();
        assertTrue(recovered.booleanValue());
    }

    @Test(timeOut = 10000)
    public void testReadNoEntries() throws Exception {
        final var firstRead = new AtomicBoolean(true);
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry, long lastEntry,
                                                                       LedgerEntries entries) {
                if (firstRead.compareAndSet(true, false)) {
                    // LedgerEntriesImpl doesn't allow empty entries list.
                    // Implementing a dummy LedgerEntries that returns an empty list.
                    return CompletableFuture.completedFuture(new LedgerEntries() {
                        @Override
                        public org.apache.bookkeeper.client.api.LedgerEntry getEntry(long entryId) {
                            return null;
                        }

                        @Override
                        public Iterator<org.apache.bookkeeper.client.api.LedgerEntry> iterator() {
                            return EmptyIterator.emptyIterator();
                        }

                        @Override
                        public void close() {

                        }
                    });
                } else {
                    return CompletableFuture.completedFuture(entries);
                }
            }
        });
        final var ml = factory.open("testReadNoEntries", initManagedLedgerConfig(defaultConfig()));
        final var cursor = ml.openCursor("cursor");
        cursor.setInactive(); // disable caching when adding entries
        for (int i = 0; i < 10; i++) {
            ml.addEntry(("msg-" + i).getBytes(StandardCharsets.UTF_8));
        }
        final var entries = cursor.readEntries(10);
        assertEquals(entries.stream().map(e -> {
            final var buffer = e.getDataBuffer();
            final var bytes = new byte[buffer.readableBytes()];
            buffer.readBytes(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }).toList(), IntStream.range(0, 10).mapToObj(i -> "msg-" + i).toList());
    }

    @Test
    public void testSkipOpenLedgerFullyAcked() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        managedLedgerConfig.setMaxEntriesPerLedger(10);
        managedLedgerConfig.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ManagedLedger ledger = factory.open("testSkipOpenLedgerFullyAcked", managedLedgerConfig);
        ManagedCursor cursor = ledger.openCursor("cursor");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            Position pos = ledger.addEntry(("entry-" + i).getBytes());
            positions.add(pos);
        }

        ((ManagedLedgerImpl) ledger).rollCurrentLedgerIfFull();

        for (int i = 10; i < 20; i++) {
            Position pos = ledger.addEntry(("entry-" + i).getBytes());
            positions.add(pos);
        }

        ManagedLedgerImpl ledgerImpl = (ManagedLedgerImpl) ledger;
        ManagedCursorImpl cursorImpl = (ManagedCursorImpl) cursor;

        for (int i = 0; i < 5; i++) {
            cursor.markDelete(positions.get(i));
        }

        for (int i = 5; i < 10; i++) {
            cursor.delete(positions.get(i));
        }

        long firstLedgerId = positions.get(0).getLedgerId();
        long secondLedgerId = positions.get(10).getLedgerId();
        log.info().attr("firstLedgerId", firstLedgerId).attr("secondLedgerId", secondLedgerId).log("Ledger IDs");

        ManagedLedgerImpl spyLedger = spy(ledgerImpl);

        Position readPosition = PositionFactory.create(firstLedgerId, 0);
        CountDownLatch readLatch = new CountDownLatch(1);

        ReadEntriesCallback callback = new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                try {
                    if (!entries.isEmpty()) {
                        entries.forEach(Entry::release);
                    }
                } finally {
                    readLatch.countDown();
                }
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                log.error().exception(exception).log("Read failed");
                readLatch.countDown();
            }
        };

        OpReadEntry opReadEntry = OpReadEntry.create(cursorImpl, readPosition, 5, NO_MAX_SIZE_LIMIT, callback, null,
                null, null, true);

        spyLedger.asyncReadEntries(opReadEntry);

        assertTrue(readLatch.await(10, TimeUnit.SECONDS));

        verify(spyLedger, never()).getLedgerHandle(firstLedgerId);

        ledger.close();
    }

    @Test
    public void testConcurrentRead() throws Exception {
        final var config = defaultConfig();
        config.setReadEntryTimeoutSeconds(0);
        config.setNewEntriesCheckDelayInMillis(1000);
        @Cleanup final var ledger = factory.open("testConcurrentRead", config);
        final var cursor = ledger.openCursor("cursor");
        final var future1 = ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 10, Integer.MAX_VALUE,
                PositionFactory.LATEST, null);
        final var future2 = ManagedLedgerUtils.readEntriesWithSkipOrWait(cursor, 10, Integer.MAX_VALUE,
                PositionFactory.LATEST, null);
        assertTrue(future2.isCompletedExceptionally());
        try {
            future2.get();
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException.ConcurrentWaitCallbackException);
        }
        ledger.addEntry("msg".getBytes());
        assertEquals(future1.get(2, TimeUnit.SECONDS).get(0).getData(), "msg".getBytes());
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteMoveToNextLedgerInNonRolloverScenario() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        int maxEntriesPerLedger = 10;
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        ManagedLedger ledger = factory.open("async_mark_delete_move_to_next_ledger_in_non_rollover_test", config);
        final ManagedCursor c1 = ledger.openCursor("c1");

        final int addEntryNum = 101;
        final CountDownLatch addEntryLatch = new CountDownLatch(addEntryNum);
        AtomicReference<Position> secondLastPosition = new AtomicReference<>();
        AtomicReference<Position> lastPosition = new AtomicReference<>();
        for (int i = 0; i < addEntryNum; i++) {
            String entryStr = "entry-" + i;
            int index = i;
            ledger.asyncAddEntry(entryStr.getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    if (index == addEntryNum - 2) {
                        secondLastPosition.set(position);
                    }
                    lastPosition.set(position);
                    addEntryLatch.countDown();
                }
            }, null);
        }
        addEntryLatch.await();

        assertEquals(ledger.getNumberOfEntries(), addEntryNum);
        assertEquals(secondLastPosition.get().getEntryId(), maxEntriesPerLedger - 1);
        assertEquals(lastPosition.get().getEntryId(), addEntryNum % maxEntriesPerLedger - 1);

        final CountDownLatch c1MarkDeleteLatch = new CountDownLatch(1);
        c1.asyncMarkDelete(secondLastPosition.get(), new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                c1MarkDeleteLatch.countDown();
            }
        }, null);
        c1MarkDeleteLatch.await();

        assertEquals(c1.getNumberOfEntries(), 1);
        // Should move to lastPositionLedgerId:-1 since entries in secondLastPositionLedger are all consumed.
        assertEquals(c1.getMarkDeletedPosition(),
                PositionFactory.create(lastPosition.get().getLedgerId(), -1));

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("async_mark_delete_move_to_next_ledger_in_non_rollover_test");
        ManagedCursor c2 = ledger.openCursor("c1");

        assertEquals(c2.getNumberOfEntries(), 1);
        assertEquals(c2.getMarkDeletedPosition(),
                PositionFactory.create(lastPosition.get().getLedgerId(), -1));

        final CountDownLatch c2MarkDeleteLatch = new CountDownLatch(1);
        c2.asyncMarkDelete(lastPosition.get(), new MarkDeleteCallback() {
            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
            }

            @Override
            public void markDeleteComplete(Object ctx) {
                c2MarkDeleteLatch.countDown();
            }
        }, null);
        c2MarkDeleteLatch.await();

        assertEquals(c2.getNumberOfEntries(), 0);
        // Should move to nextLedgerId:-1 since entries in lastPositionLedger are all consumed.
        // Here we can guarantee next ledger is created since the asyncOpenLedger guarantees this order.
        assertThat(c2.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(ledger.getLedgersInfo().lastKey(), -1));
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteMayMoveToNextLedgerInRolloverScenario() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        // Make sure acked ledgers will never be trimmed in this test.
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(1, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(5);
        ManagedLedger ledger = factory.open("async_mark_delete_may_move_to_next_ledger_in_non_rollover_test", config);
        final ManagedCursor c1 = ledger.openCursor("c1");
        final AtomicReference<Position> lastPosition = new AtomicReference<>();

        final int num = 100;
        final CountDownLatch addEntryLatch = new CountDownLatch(num);
        for (int i = 0; i < num; i++) {
            ledger.asyncAddEntry("entry".getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    lastPosition.set(position);
                    c1.asyncMarkDelete(position, new MarkDeleteCallback() {
                        @Override
                        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                        }

                        @Override
                        public void markDeleteComplete(Object ctx) {
                            addEntryLatch.countDown();
                        }
                    }, null);
                }
            }, null);
        }
        addEntryLatch.await();

        assertEquals(c1.getNumberOfEntries(), 0);
        assertThat(c1.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition.get());

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger newLedger = ManagedLedgerTestUtil.retry(
                () -> factory2.open("async_mark_delete_may_move_to_next_ledger_in_non_rollover_test"));
        ManagedCursor c2 = newLedger.openCursor("c1");

        assertEquals(c2.getNumberOfEntries(), 0);
        assertThat(c2.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(newLedger.getLedgersInfo().lastKey(), -1));
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteMoveToNextLedgerOneByOne() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        int maxEntriesPerLedger = 10;
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        ManagedLedger ledger = factory.open("async_mark_delete_move_to_next_ledger_one_by_one_test", config);
        final ManagedCursor c1 = ledger.openCursor("c1");
        final AtomicReference<Position> lastPosition = new AtomicReference<>();

        final int entryNum = 101;
        final CountDownLatch addEntryLatch = new CountDownLatch(entryNum);
        Deque<Position> positions = new ConcurrentLinkedDeque<>();
        for (int i = 0; i < entryNum; i++) {
            ledger.asyncAddEntry("entry".getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    lastPosition.set(position);
                    positions.offer(position);
                    addEntryLatch.countDown();
                }
            }, null);
        }
        addEntryLatch.await();

        for (int i = 0; i < entryNum; i++) {
            CountDownLatch markDeleteLatch = new CountDownLatch(1);
            Position position = positions.poll();
            c1.asyncMarkDelete(position, new MarkDeleteCallback() {
                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void markDeleteComplete(Object ctx) {
                    markDeleteLatch.countDown();
                }
            }, null);
            markDeleteLatch.await();
            assertEquals(c1.getNumberOfEntries(), entryNum - i - 1);
            if ((i + 1) % maxEntriesPerLedger == 0) {
                assertThat(c1.getMarkDeletedPosition()).isGreaterThan(position);
            } else {
                assertThat(c1.getMarkDeletedPosition()).isEqualByComparingTo(position);
            }
        }

        // Reopen
        @Cleanup("shutdown") ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger newLedger = ManagedLedgerTestUtil.retry(
                () -> factory2.open("async_mark_delete_move_to_next_ledger_one_by_one_test"));
        ManagedCursor c2 = newLedger.openCursor("c1");
        assertEquals(c2.getNumberOfEntries(), 0);
        assertThat(c2.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(newLedger.getLedgersInfo().lastKey(), -1));
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteNextLedgerMinusOneEntryIdPosition() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        int maxEntriesPerLedger = 10;
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        ManagedLedger ledger = factory.open("async_mark_delete_next_ledger_minus_one_entry_id_test", config);
        final ManagedCursor c1 = ledger.openCursor("c1");

        final int entryNum = 100;
        for (int i = 0; i < entryNum / maxEntriesPerLedger; i++) {
            final CountDownLatch addEntryLatch = new CountDownLatch(maxEntriesPerLedger);
            for (int j = 0; j < maxEntriesPerLedger; j++) {
                ledger.asyncAddEntry("entry".getBytes(Encoding), new AddEntryCallback() {
                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                    }

                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                        addEntryLatch.countDown();
                    }
                }, null);
            }
            addEntryLatch.await();

            // Wait for new ledger creation completed.
            Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfo().size()).isEqualTo(2));

            long ledgerId = ledger.getLedgersInfo().firstEntry().getValue().getLedgerId();
            Position firstEntryPosition = PositionFactory.create(ledgerId, 0);
            c1.markDelete(firstEntryPosition);
            assertThat(c1.getMarkDeletedPosition()).isEqualTo(firstEntryPosition);

            Long nextLedgerId = ledger.getLedgersInfo().lastEntry().getKey();
            Position markDeletePosition = PositionFactory.create(nextLedgerId, -1);
            CountDownLatch markDeleteLatch = new CountDownLatch(1);
            c1.asyncMarkDelete(markDeletePosition, new MarkDeleteCallback() {
                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void markDeleteComplete(Object ctx) {
                    markDeleteLatch.countDown();
                }
            }, null);
            markDeleteLatch.await();
            assertEquals(c1.getNumberOfEntries(), 0);
            assertThat(c1.getMarkDeletedPosition()).isEqualByComparingTo(markDeletePosition);
        }
    }

    @Test(timeOut = 20000)
    void testMarkDeletePreviousLacManyTimesInRolloverScenario() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(1);
        // Set retention in order to not trim ledger.
        config.setRetentionTime(20, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(1);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testMarkDeletePreviousLacManyTimesInRolloverScenario", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        Position position = ledger.addEntry("entry1".getBytes(Encoding));
        cursor.markDelete(position);

        // Wait for new ledger created.
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfo().size()).isEqualTo(2));

        int markDeleteTimes = 10;
        for (int i = 0; i < markDeleteTimes; i++) {
            cursor.markDelete(position);
        }

        assertThat(cursor.getMarkDeletedPosition()).isEqualByComparingTo(
                PositionFactory.create(ledger.getLedgersInfo().lastKey(), -1));
    }

    @Test
    void testMarkDeletePositionNeverExceedLacOrNextLedgerMinusOneEntryIdPos() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        int maxEntriesPerLedger = 1;
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        config.setRetentionTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionSizeInMB(0);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testMarkDeletePositionNeverExceedLacOrNextLedgerMinusOneEntryIdPos",
                        config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));
        Position p3 = ledger.addEntry("entry-3".getBytes(Encoding));

        // Wait for new ledger created.
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfo().size()).isEqualTo(4));
        long emptyLedgerId = ledger.getLedgersInfo().lastEntry().getValue().getLedgerId();

        cursor.markDelete(p1);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(PositionFactory.create(p2.getLedgerId(), -1));

        // If requestMarkDeleteLedgerId < lacLedgerId and the requested entryId is one past the last entry,
        // we move markDeletePosition to nextLedgerId:-1.
        Position lastEntryPlusOnePos = PositionFactory.create(p2.getLedgerId(), p2.getEntryId() + 1);
        cursor.markDelete(lastEntryPlusOnePos);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(PositionFactory.create(p3.getLedgerId(), -1));

        // But we can not mark delete emptyLedgerId:1, since it is a valid entry position.
        Position invalidMarkDeletePos = PositionFactory.create(emptyLedgerId, 1);
        Throwable thrown = expectThrows(ManagedLedgerException.class, () -> {
            cursor.markDelete(invalidMarkDeletePos);
        });
        assertThat(thrown.getMessage()).contains("Invalid mark deleted position");
    }

    @Test(timeOut = 20000)
    public void testMarkDeleteOnePastEndWithEmptyNextLedger() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("onePastEndWithEmptyNextLedger", config);
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("entry-0".getBytes(Encoding));
        Position lastInA = ledger.addEntry("entry-1".getBytes(Encoding));
        Awaitility.await().untilAsserted(() -> {
            assertThat(ledger.getLedgersInfo()).hasSize(2);
            assertThat(ledger.getCurrentLedgerEntries()).isZero();
        });
        assertThat(lastInA.getEntryId()).isEqualTo(1L);
        assertThat(ledger.getLastConfirmedEntry()).isEqualTo(lastInA);
        long nextLedgerId = ledger.getLedgersInfo().lastKey();

        cursor.markDelete(PositionFactory.create(lastInA.getLedgerId(), 2));
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(PositionFactory.create(nextLedgerId, -1));
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteBatchOnLastEntryOfRolledOverLedger() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        // Set retention in order to not trim ledger.
        config.setRetentionTime(20, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(1);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testAsyncMarkDeleteBatchOnLastEntryOfRolledOverLedger", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry-1".getBytes(Encoding));
        Position p2 = ledger.addEntry("entry-2".getBytes(Encoding));

        // Wait for new ledger created.
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfo().size()).isEqualTo(2));
        long nextLedgerId = ledger.getLedgersInfo().lastKey();

        // The last entry of the rolled-over ledger is a batch of 10 with indexes 5..9 not acked yet.
        int batchSize = 10;
        BitSet unackedIndexes = new BitSet(batchSize);
        unackedIndexes.set(5, batchSize);
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(p2.getLedgerId(), p2.getEntryId(),
                unackedIndexes.toLongArray()));
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(p1);
        assertThat(cursor.getDeletedBatchIndexesAsLongArray(p2)).isNotNull();

        // Once the whole batch is acked, the ledger is fully consumed.
        cursor.markDelete(AckSetStateUtil.createPositionWithAckSet(p2.getLedgerId(), p2.getEntryId(),
                new long[0]));
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(PositionFactory.create(nextLedgerId, -1));
    }

    @Test(timeOut = 20000)
    public void testAsyncMarkDeleteNeverLoseProperties() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(3);
        config.setRetentionTime(20, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(5);

        @Cleanup ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testAsyncMarkDeleteNeverLoseProperties", config);
        @Cleanup ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        int numMessages = 20;
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Position pos = ledger.addEntry("entry-1".getBytes(Encoding));
            positions.add(pos);
        }

        String propertyKey = "test-property";
        CountDownLatch latch = new CountDownLatch(numMessages);
        for (int i = 0; i < numMessages; i++) {
            Map<String, Long> properties = new HashMap<>();
            properties.put(propertyKey, (long) i);
            cursor.asyncMarkDelete(positions.get(i), properties, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    latch.countDown();
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    fail("Mark delete should succeed");
                }
            }, null);
        }

        latch.await();

        int lastIndex = numMessages - 1;
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(lastIndex));
        Map<String, Long> properties = cursor.getProperties();
        assertEquals(properties.size(), 1);
        assertEquals(properties.get(propertyKey), lastIndex);
    }

    @Test(timeOut = 20000)
    public void testAsyncDeleteNeverLoseMarkDeleteProperties() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(11);

        @Cleanup ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testAsyncDeleteNeverLoseMarkDeleteProperty", config);
        @Cleanup ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        int numMessages = 10;
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < numMessages; i++) {
            Position pos = ledger.addEntry("entry-1".getBytes(Encoding));
            positions.add(pos);
        }

        String propertyKey = "test-property";
        CountDownLatch latch = new CountDownLatch(numMessages);
        for (int i = 0; i < numMessages - 1; i++) {
            Map<String, Long> properties = new HashMap<>();
            properties.put(propertyKey, (long) i);
            cursor.asyncMarkDelete(positions.get(i), properties, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    latch.countDown();
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    fail("Mark delete should succeed");
                }
            }, null);
        }

        int lastIndex = numMessages - 1;
        cursor.asyncDelete(positions.get(lastIndex), new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                latch.countDown();
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                fail("Delete should succeed");
            }
        }, null);

        latch.await();

        assertEquals(cursor.getMarkDeletedPosition(), positions.get(lastIndex));
        Map<String, Long> properties = cursor.getProperties();
        assertEquals(properties.size(), 1);
        assertEquals(properties.get(propertyKey), lastIndex - 1);
    }

    @DataProvider(name = "rangesTruncationScenarios")
    public static Object[][] rangesTruncationScenarios() {
        // maxRanges, totalEntries, shouldTruncate, persistIndividualAckAsLongArray.
        return new Object[][] {
                { 5, 16, true, false },   // 8 ack holes, above limit 5 → truncation
                { 10, 6, false, false },  // 3 ack holes, limit 10 → no truncation
                { 5, 6, false, false },   // 3 ack holes, limit 5 → no truncation
                { 5, 16, true, true },
                { 10, 6, false, true },
                { 5, 6, false, true },
        };
    }

    @Test(timeOut = 20000, dataProvider = "rangesTruncationScenarios")
    public void testPersistUnackedRangesTruncatedCounter(int maxRanges, int totalEntries, boolean shouldTruncate,
                                                       boolean persistIndividualAckAsLongArray) throws Exception {
        @Cleanup
        InMemoryMetricReader metricReader = InMemoryMetricReader.create();
        @Cleanup
        var openTelemetry = AutoConfiguredOpenTelemetrySdk.builder()
                .disableShutdownHook()
                .addPropertiesSupplier(() -> Map.of("otel.metrics.exporter", "none",
                        "otel.traces.exporter", "none",
                        "otel.logs.exporter", "none"))
                .addMeterProviderCustomizer((builder, __) -> builder.registerMetricReader(metricReader))
                .build()
                .getOpenTelemetrySdk();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl otelFactory = new ManagedLedgerFactoryImpl(
                metadataStore,
                (policyConfig) -> CompletableFuture.completedFuture(bkc),
                new ManagedLedgerFactoryConfig(), NullStatsLogger.INSTANCE, openTelemetry);

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxUnackedRangesToPersist(maxRanges);
        config.setPersistIndividualAckAsLongArray(persistIndividualAckAsLongArray);
        // Spread the eight holes over four ledgers to expose a partial bitmap on the old implementation.
        config.setMaxEntriesPerLedger(4);
        // Force persistence through the ledger path (not metadata store).
        config.setMaxUnackedRangesToPersistInMetadataStore(0);

        String ledgerName = "my-tenant/my-ns/persistent/test-persist-unacked-ranges-truncated-" + UUID.randomUUID();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) otelFactory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        EntryModel model = new EntryModel();
        appendEntries(ledger, model, totalEntries);
        // Ack alternating positions to create ack holes in the cursor.
        for (int i = 1; i < model.size(); i += 2) {
            cursor.delete(model.positions.get(i));
        }

        ledger.close();

        long truncationCount = metricReader.collectAllMetrics().stream()
                .filter(m -> OpenTelemetryManagedCursorStats.PERSIST_UNACKED_RANGES_TRUNCATED.equals(m.getName()))
                .flatMap(m -> m.getLongSumData().getPoints().stream())
                .mapToLong(point -> point.getValue())
                .sum();

        // Direction only: persist cadence during close() is not a stable contract.
        if (shouldTruncate) {
            assertTrue(truncationCount >= 1, "expected truncation, was " + truncationCount);

            ManagedLedgerImpl reopened = (ManagedLedgerImpl) otelFactory.open(ledgerName, config);
            ManagedCursorImpl recovered = (ManagedCursorImpl) reopened.openCursor("c1");
            assertEquals(recovered.getTotalNonContiguousDeletedMessagesRange(), maxRanges,
                    "persisted range count must equal maxRanges");
            // Only the first maxRanges odd-numbered entries retain their ACKs after reopening.
            for (int i = 0; i < maxRanges; i++) {
                model.acknowledged.set(2 * i + 1, true);
            }
            assertStateAndReadAll(recovered, model, new Random(0), "recovered truncated ACKs");
        } else {
            assertEquals(truncationCount, 0L, "expected no truncation, was " + truncationCount);
        }
    }

    @Test(timeOut = 20000)
    public void testLargeBitmapFallsBackToCompleteMessageRangesAndRecoversThem() throws Exception {
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(1024)
                .setMaxUnackedRangesToPersist(3)
                .setMaxUnackedRangesToPersistInMetadataStore(0)
                .setPersistIndividualAckAsLongArray(true)
                .setThrottleMarkDelete(0);
        String ledgerName = "large_bitmap_falls_back_to_complete_message_ranges";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 2048; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        // Leave the first message unacknowledged to pin mark-delete across both ledgers.
        cursor.delete(positions.subList(1, positions.size()));
        assertEquals(cursor.getIndividuallyDeletedMessagesSet().size(), 2);
        assertTrue(cursor.isCursorDataFullyPersistable());

        long lastCursorEntry = cursor.cursorLedger.getLastAddConfirmed();
        byte[] data = cursor.cursorLedger.readEntries(lastCursorEntry, lastCursorEntry).nextElement().getEntry();
        PositionInfo persisted = new PositionInfo();
        persisted.parseFrom(data);
        assertEquals(persisted.getIndividualDeletedMessageRangesCount(), 0);
        assertEquals(persisted.getIndividualDeletedMessagesCount(), 2,
                "large bitmaps must fall back to complete, untruncated message ranges");
        assertTrue(data.length < 1024, "the snapshot should contain endpoints rather than dense arrays");
        ledger.close();

        ManagedLedgerImpl recoveredLedger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl recovered = (ManagedCursorImpl) recoveredLedger.openCursor("c1");
        assertFalse(recovered.isMessageDeleted(positions.get(0)));
        for (Position position : positions.subList(1, positions.size())) {
            assertTrue(recovered.isMessageDeleted(position));
        }
        assertEquals(recovered.getNumberOfEntriesInBacklog(true), 1L);
        recoveredLedger.close();
    }

    @Test(timeOut = 20000)
    public void testRecoverIndividualAcksIgnoresEmptyBitmaps() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("recover-empty-ack-bitmaps", defaultConfig().setMaxEntriesPerLedger(2));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(new byte[]{(byte) i}));
        }

        // Only entry 1 in the middle ledger is acknowledged. Both a zero word and no words mean no ACKs.
        PositionInfo snapshot = new PositionInfo().setLedgerId(positions.getFirst().getLedgerId()).setEntryId(-1);
        snapshot.addIndividualDeletedMessageRange().setKey(positions.get(0).getLedgerId()).addValue(0L);
        snapshot.addIndividualDeletedMessageRange().setKey(positions.get(2).getLedgerId()).addValue(0b10L);
        snapshot.addIndividualDeletedMessageRange().setKey(positions.get(4).getLedgerId());
        PositionInfo parsed = new PositionInfo();
        parsed.parseFrom(snapshot.toByteArray());
        cursor.recoverIndividualDeletedMessages(parsed);

        Range<Position> onlyAck = Range.openClosed(positions.get(2), positions.get(3));
        LongPairRangeSet<Position> recovered = cursor.getIndividuallyDeletedMessagesSet();
        assertThat(recovered.asRanges()).containsExactly(onlyAck);
        assertThat(recovered.firstRange()).isEqualTo(onlyAck);
        assertThat(cursor.getLastIndividualDeletedRange()).isEqualTo(onlyAck);
        assertThat(recovered.span()).isEqualTo(onlyAck);
    }

    private static PositionInfo lastPersistedCursorPosition(ManagedCursorImpl cursor) throws Exception {
        LedgerHandle ledger = cursor.cursorLedger;
        long lastEntry = ledger.getLastAddConfirmed();
        PositionInfo persisted = new PositionInfo();
        persisted.parseFrom(ledger.readEntries(lastEntry, lastEntry).nextElement().getEntry());
        return persisted;
    }

    @Test(timeOut = 20000)
    public void testAckSnapshotSwitchesBetweenBitmapAndTruncatedRanges() throws Exception {
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(4)
                .setMaxUnackedRangesToPersist(2)
                .setMaxUnackedRangesToPersistInMetadataStore(0)
                .setPersistIndividualAckAsLongArray(true)
                .setThrottleMarkDelete(0);
        String ledgerName = "my-tenant/my-ns/persistent/ack-snapshot-switches-encoding";
        ManagedLedger ledger = factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            positions.add(ledger.addEntry(new byte[]{(byte) i}));
        }

        // Leave entry 0 unacknowledged so later ACKs stay in the individual ranges.
        cursor.delete(List.of(positions.get(1), positions.get(3)));
        PositionInfo bitmap = lastPersistedCursorPosition(cursor);
        assertThat(bitmap.getIndividualDeletedMessagesCount()).isZero();
        assertThat(bitmap.getIndividualDeletedMessageRangesList())
                .extracting(LongListMap::getKey, LongListMap::getValuesCount, range -> range.getValueAt(0))
                .containsExactly(tuple(positions.get(1).getLedgerId(), 1, 0b1010L));
        assertThat(cursor.isCursorDataFullyPersistable()).isTrue();

        // The first entry of the next ledger creates a third range. Only the first two fit.
        cursor.delete(positions.get(4));
        PositionInfo truncated = lastPersistedCursorPosition(cursor);
        assertThat(truncated.getIndividualDeletedMessageRangesCount()).isZero();
        assertThat(truncated.getIndividualDeletedMessagesCount()).isEqualTo(2);
        assertThat(truncated.getIndividualDeletedMessageAt(0).getUpperEndpoint().getEntryId()).isEqualTo(1);
        assertThat(truncated.getIndividualDeletedMessageAt(1).getUpperEndpoint().getEntryId()).isEqualTo(3);
        assertThat(cursor.isCursorDataFullyPersistable()).isFalse();

        // Bridging the gap makes both ledgers fit. Old MessageRanges would take precedence on recovery.
        cursor.delete(positions.get(2));
        PositionInfo complete = lastPersistedCursorPosition(cursor);
        assertThat(complete.getIndividualDeletedMessagesCount()).isZero();
        // Check the actual words before close can write another snapshot.
        assertThat(complete.getIndividualDeletedMessageRangesList())
                .extracting(LongListMap::getKey, LongListMap::getValuesCount, range -> range.getValueAt(0))
                .containsExactlyInAnyOrder(tuple(positions.get(1).getLedgerId(), 1, 0b1110L),
                        tuple(positions.get(4).getLedgerId(), 1, 0b1L));
        assertThat(cursor.isCursorDataFullyPersistable()).isTrue();
        ledger.close();

        @Cleanup
        ManagedLedger reopened = factory.open(ledgerName, config);
        ManagedCursorImpl recovered = (ManagedCursorImpl) reopened.openCursor("c1");
        for (int i = 0; i < positions.size(); i++) {
            assertThat(recovered.isMessageDeleted(positions.get(i))).as("ACK at %s", positions.get(i))
                    .isEqualTo(i >= 1 && i <= 4);
        }
        assertThat(recovered.getNumberOfEntriesInBacklog(true)).isEqualTo(2);
    }

    @Test(timeOut = 20000)
    public void testBitmapRangeBudgetPersistsAllAckRangesAndRecoversThem() throws Exception {
        String ledgerName = "bitmap_range_budget_preserves_all_ack_ranges";
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(4)
                .setMaxUnackedRangesToPersist(3)
                .setMaxUnackedRangesToPersistInMetadataStore(0)
                .setPersistIndividualAckAsLongArray(true)
                .setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        assertNotEquals(positions.get(1).getLedgerId(), positions.get(4).getLedgerId());

        // Keep entry 1 unacknowledged so that later ACKs remain in individualDeletedMessages.
        // Entry 2 is one ACK range and entries 4-6 are a second range: two ranges, four set bits.
        cursor.markDelete(positions.get(0));
        cursor.delete(List.of(positions.get(2), positions.get(4), positions.get(5), positions.get(6)));
        assertEquals(cursor.getIndividuallyDeletedMessagesSet().size(), 2);
        assertTrue(cursor.isMessageDeleted(positions.get(2)));
        assertTrue(cursor.isMessageDeleted(positions.get(6)));
        assertFalse(cursor.isMessageDeleted(positions.get(1)));
        assertTrue(cursor.isCursorDataFullyPersistable());

        PositionInfo persisted = lastPersistedCursorPosition(cursor);
        assertEquals(persisted.getIndividualDeletedMessagesCount(), 0,
                "ACK ranges that fit the configured limit should use the complete bitmap snapshot");
        assertEquals(persisted.getIndividualDeletedMessageRangesCount(), 2,
                "both ledgers should be represented in the persisted bitmap snapshot");

        long expectedBacklog = cursor.getNumberOfEntriesInBacklog(true);
        assertEquals(expectedBacklog, 3L);
        ledger.close();

        ManagedLedgerImpl recoveredLedger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl recovered = (ManagedCursorImpl) recoveredLedger.openCursor("c1");
        assertTrue(recovered.isMessageDeleted(positions.get(2)));
        assertTrue(recovered.isMessageDeleted(positions.get(4)));
        assertTrue(recovered.isMessageDeleted(positions.get(5)));
        assertTrue(recovered.isMessageDeleted(positions.get(6)));
        assertFalse(recovered.isMessageDeleted(positions.get(1)));
        assertEquals(recovered.getIndividuallyDeletedMessagesSet().size(), 2);
        assertEquals(recovered.getNumberOfEntriesInBacklog(true), expectedBacklog);
        recoveredLedger.close();
    }

    @DataProvider(name = "batchIndexesTruncationScenarios")
    public static Object[][] batchIndexesTruncationScenarios() {
        // maxBatchIndexes, totalEntries, shouldTruncate.
        return new Object[][] {
                { 5, 16, true },   // 16 batch entries, above limit 5 → truncation
                { 10, 6, false },  // 6 batch entries, limit 10 → no truncation
                { 5, 5, false },   // 5 batch entries at exact limit → no truncation
        };
    }

    @Test(timeOut = 20000, dataProvider = "batchIndexesTruncationScenarios")
    public void testPersistBatchDeletedIndexesTruncatedCounter(int maxBatchIndexes, int totalEntries,
            boolean shouldTruncate) throws Exception {
        @Cleanup
        InMemoryMetricReader metricReader = InMemoryMetricReader.create();
        @Cleanup
        var openTelemetry = AutoConfiguredOpenTelemetrySdk.builder()
                .disableShutdownHook()
                .addPropertiesSupplier(() -> Map.of("otel.metrics.exporter", "none",
                        "otel.traces.exporter", "none",
                        "otel.logs.exporter", "none"))
                .addMeterProviderCustomizer((builder, __) -> builder.registerMetricReader(metricReader))
                .build()
                .getOpenTelemetrySdk();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl otelFactory = new ManagedLedgerFactoryImpl(
                metadataStore,
                (policyConfig) -> CompletableFuture.completedFuture(bkc),
                new ManagedLedgerFactoryConfig(), NullStatsLogger.INSTANCE, openTelemetry);

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxBatchDeletedIndexToPersist(maxBatchIndexes);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        config.setMaxUnackedRangesToPersistInMetadataStore(0);

        String ledgerName = "my-tenant/my-ns/persistent/test-persist-batch-deleted-indexes-truncated-"
                + UUID.randomUUID();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) otelFactory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < totalEntries; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        // Partial-ack each position so it lands in batchDeletedIndexes rather than individualDeletedMessages.
        for (Position position : positions) {
            BitSet ackSet = new BitSet(10);
            ackSet.set(0, 10);
            ackSet.clear(0);
            cursor.delete(AckSetStateUtil.createPositionWithAckSet(
                    position.getLedgerId(), position.getEntryId(), ackSet.toLongArray()));
        }

        ledger.close();

        long truncationCount = metricReader.collectAllMetrics().stream()
                .filter(m -> OpenTelemetryManagedCursorStats.PERSIST_BATCH_DELETED_INDEXES_TRUNCATED
                        .equals(m.getName()))
                .flatMap(m -> m.getLongSumData().getPoints().stream())
                .mapToLong(point -> point.getValue())
                .sum();

        // Direction only: persist cadence during close() is not a stable contract.
        if (shouldTruncate) {
            assertTrue(truncationCount >= 1, "expected truncation, was " + truncationCount);
        } else {
            assertEquals(truncationCount, 0L, "expected no truncation, was " + truncationCount);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCompactionCursorResetNeverLoseMarkDeleteProperties() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testCompactionCursorResetNeverLoseMarkDeleteProperties",
                defaultConfig().setMaxEntriesPerLedger(10));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("__compaction");
        ManagedCursorImpl spyCursor = spy(cursor);
        ledger.getCursors().removeCursor(cursor.getName());
        ledger.getCursors().add(spyCursor, null);

        ledger.addEntry("entry-1".getBytes(Encoding));
        Position markDeletePosition = ledger.addEntry("entry-2".getBytes(Encoding));

        String compactedLedgerProperty = "CompactedTopicLedger";
        Map<String, Long> properties = Map.of(compactedLedgerProperty, 123456L);

        CountDownLatch markDeleteEntered = new CountDownLatch(1);
        CountDownLatch resetEntered = new CountDownLatch(1);
        CountDownLatch markDeleteReturned = new CountDownLatch(1);
        CountDownLatch markDeleteCompleted = new CountDownLatch(1);
        CountDownLatch resetCompleted = new CountDownLatch(1);

        doAnswer(invocation -> {
            Map<String, Long> invocationProperties = invocation.getArgument(1);
            if (invocationProperties != null && invocationProperties.containsKey(compactedLedgerProperty)) {
                // Hold the compaction mark-delete after it enters internalAsyncMarkDelete, but before its
                // properties can update lastMarkDeleteEntry.
                markDeleteEntered.countDown();
                assertTrue(resetEntered.await(5, TimeUnit.SECONDS));
                try {
                    return invocation.callRealMethod();
                } finally {
                    markDeleteReturned.countDown();
                }
            }

            if (invocationProperties == null || invocationProperties.isEmpty()) {
                // Let reset capture its properties argument first, then persist it only after the compaction
                // mark-delete has completed the real internalAsyncMarkDelete call.
                resetEntered.countDown();
                assertTrue(markDeleteReturned.await(5, TimeUnit.SECONDS));
                return invocation.callRealMethod();
            }

            return invocation.callRealMethod();
        }).when(spyCursor).internalAsyncMarkDelete(any(Position.class), nullable(Map.class),
                any(MarkDeleteCallback.class), nullable(Object.class), nullable(Runnable.class));

        // Start compaction mark-delete from another thread because the spy intentionally blocks it.
        CompletableFuture.runAsync(() -> spyCursor.asyncMarkDelete(
                markDeletePosition, properties, new MarkDeleteCallback() {
                    @Override
                    public void markDeleteComplete(Object ctx) {
                        markDeleteCompleted.countDown();
                    }

                    @Override
                    public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    }
                }, null), cachedExecutor);

        assertTrue(markDeleteEntered.await(5, TimeUnit.SECONDS));
        // Reset the compaction cursor while the previous mark-delete with properties is still in progress.
        spyCursor.asyncResetCursor(markDeletePosition, false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetCompleted.countDown();
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
            }
        });

        assertTrue(markDeleteCompleted.await(5, TimeUnit.SECONDS));
        assertTrue(resetCompleted.await(5, TimeUnit.SECONDS));

        assertEquals(spyCursor.getMarkDeletedPosition(), markDeletePosition);
        assertEquals(spyCursor.getProperties(), properties);
    }

    @Test(timeOut = 30000)
    public void testResetCursorIsNotDroppedByAckQueuedBehindIt() throws Exception {
        CompletableFuture<Void> releaseReads = new CompletableFuture<>();
        AtomicBoolean holdReads = new AtomicBoolean(false);
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) ->
                holdReads.get() ? releaseReads.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries));

        String ledgerName = "testResetCursorIsNotDroppedByAckQueuedBehindIt";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        cursor.setInactive(); // disable caching when adding entries, so reads go to the bookie
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        cursor.markDelete(positions.get(4));

        // Keep a read in flight, so mark-delete requests are queued
        holdReads.set(true);
        CompletableFuture<List<Entry>> readFuture = new CompletableFuture<>();
        cursor.asyncReadEntries(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readFuture.complete(entries);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                readFuture.completeExceptionally(exception);
            }
        }, null, PositionFactory.LATEST);
        Awaitility.await().until(() -> cursor.getPendingReadOpsCount() == 1);

        // Queue a reset, then an ack that advances the mark-delete position behind it
        CompletableFuture<Void> resetFuture = new CompletableFuture<>();
        cursor.asyncResetCursor(positions.get(0), false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetFuture.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetFuture.completeExceptionally(exception);
            }
        });
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);
        cursor.asyncDelete(positions.get(5), new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);
        assertEquals(cursor.pendingMarkDeleteOps.size(), 2);
        assertEquals(cursor.pendingMarkDeleteOps.getLast().newPosition, positions.get(5));

        // Completing the read flushes the queued mark-delete requests
        releaseReads.complete(null);
        readFuture.get(10, TimeUnit.SECONDS).forEach(Entry::release);
        resetFuture.get(10, TimeUnit.SECONDS);

        Position resetMarkDeletePosition = ((ManagedLedgerImpl) ledger).getPreviousPosition(positions.get(0));
        assertEquals(cursor.getReadPosition(), positions.get(0));
        assertEquals(cursor.getMarkDeletedPosition(), resetMarkDeletePosition);
        assertEquals(cursor.getPersistentMarkDeletedPosition(), resetMarkDeletePosition);
        assertFalse(cursor.isMessageDeleted(positions.get(5)));

        // Acknowledgments after the reset are persisted
        holdReads.set(false);
        cursor.markDelete(positions.get(2));
        ledger.close();

        ManagedLedger reopenedLedger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("c1");
        assertEquals(reopenedCursor.getMarkDeletedPosition(), positions.get(2));
        assertFalse(reopenedCursor.isMessageDeleted(positions.get(5)));
        reopenedLedger.close();
    }

    @Test(timeOut = 60000)
    public void testPutPropertyIsNotLostByQueuedMarkDeleteFlush() throws Exception {
        String ledgerName = "testPutPropertyIsNotLostByQueuedMarkDeleteFlush";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }

        // A mark-delete with properties is persisted immediately while no read is in flight, and its
        // properties become the cursor's current properties.
        Position firstPosition = positions.get(1);
        Map<String, Long> properties = new HashMap<>();
        properties.put("a", 1L);
        cursor.markDelete(firstPosition, properties);
        assertEquals(cursor.getProperties(), properties);

        // Keep a read in flight, so the next mark-deletes are queued instead of persisted immediately.
        cursor.readOperationStarted();

        // A mark-delete queued behind the read captures the current properties {a=1} at admission time.
        Position queuedPosition = positions.get(3);
        CompletableFuture<Void> queuedMarkDeletePersisted = new CompletableFuture<>();
        cursor.asyncMarkDelete(queuedPosition, null, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                queuedMarkDeletePersisted.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                queuedMarkDeletePersisted.completeExceptionally(exception);
            }
        }, null);
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);

        // putProperty applies to the in-memory lastMarkDeleteEntry and to the queued entry.
        assertTrue(cursor.putProperty("rs", 1L));
        Map<String, Long> expectedProperties = new HashMap<>(properties);
        expectedProperties.put("rs", 1L);
        assertEquals(cursor.getProperties(), expectedProperties);

        // Completing the read flushes the queued mark-delete, which now carries the new property.
        cursor.readOperationCompleted();
        queuedMarkDeletePersisted.get(10, TimeUnit.SECONDS);

        // The property set by putProperty must be part of the next persisted cursor state, not be
        // overwritten by the properties the queued entry captured at admission time.
        assertEquals(cursor.getProperties().get("rs"), 1L);

        // The property must also survive in the persisted (recovered) cursor state.
        ledger.close();
        ManagedLedger reopenedLedger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("c1");
        assertEquals(reopenedCursor.getMarkDeletedPosition(), queuedPosition);
        assertEquals(reopenedCursor.getProperties().get("rs"), 1L);
        reopenedLedger.close();
    }

    @Test(timeOut = 60000)
    public void testRemovePropertyIsNotUndoneByQueuedMarkDeleteFlush() throws Exception {
        String ledgerName = "testRemovePropertyIsNotUndoneByQueuedMarkDeleteFlush";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }

        Map<String, Long> properties = new HashMap<>();
        properties.put("a", 1L);
        properties.put("rs", 1L);
        cursor.markDelete(positions.get(1), properties);
        assertEquals(cursor.getProperties(), properties);

        cursor.readOperationStarted();

        Position queuedPosition = positions.get(3);
        CompletableFuture<Void> queuedMarkDeletePersisted = new CompletableFuture<>();
        cursor.asyncMarkDelete(queuedPosition, null, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                queuedMarkDeletePersisted.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                queuedMarkDeletePersisted.completeExceptionally(exception);
            }
        }, null);
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);

        assertTrue(cursor.removeProperty("rs"));
        assertEquals(cursor.getProperties(), Map.of("a", 1L));

        cursor.readOperationCompleted();
        queuedMarkDeletePersisted.get(10, TimeUnit.SECONDS);

        // The removed property must not be written back by the entry queued before the removal.
        assertEquals(cursor.getProperties(), Map.of("a", 1L));

        ledger.close();
        ManagedLedger reopenedLedger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("c1");
        assertEquals(reopenedCursor.getMarkDeletedPosition(), queuedPosition);
        assertEquals(reopenedCursor.getProperties(), Map.of("a", 1L));
        reopenedLedger.close();
    }

    @Test(timeOut = 60000)
    public void testPutPropertyDoesNotChangeQueuedCursorReset() throws Exception {
        String ledgerName = "testPutPropertyDoesNotChangeQueuedCursorReset";
        ManagedLedger ledger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }

        cursor.markDelete(positions.get(3), Map.of("a", 1L));

        // With a read in flight, the reset is queued instead of persisted immediately.
        cursor.readOperationStarted();
        CompletableFuture<Void> resetDone = new CompletableFuture<>();
        cursor.asyncResetCursor(positions.get(1), false, new AsyncCallbacks.ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetDone.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetDone.completeExceptionally(exception);
            }
        });
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);

        assertTrue(cursor.putProperty("rs", 1L));

        // The queued reset entry itself must stay as admitted. Checking it here, before the flush, matters: once the
        // reset is persisted, a clean close writes the aligned in-memory state again and hides a diverged entry.
        synchronized (cursor.pendingMarkDeleteOps) {
            assertEquals(cursor.pendingMarkDeleteOps.size(), 1);
            ManagedCursorImpl.MarkDeleteEntry queuedReset = cursor.pendingMarkDeleteOps.getFirst();
            assertTrue(queuedReset.resetsCursor);
            assertEquals(queuedReset.properties, Map.of("a", 1L));
        }

        cursor.readOperationCompleted();
        resetDone.get(10, TimeUnit.SECONDS);

        // Reset retains the properties at admission, without the later putProperty change.
        assertEquals(cursor.getProperties(), Map.of("a", 1L));

        ledger.close();
        ManagedLedger reopenedLedger = factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor("c1");
        assertEquals(reopenedCursor.getProperties(), Map.of("a", 1L));
        reopenedLedger.close();
    }

    private PositionInfo readCursorLedgerPositionInfo(ManagedCursorImpl cursor) throws Exception {
        long lastCursorEntry = cursor.cursorLedger.getLastAddConfirmed();
        PositionInfo persisted = new PositionInfo();
        persisted.parseFrom(cursor.cursorLedger.readEntries(lastCursorEntry, lastCursorEntry).nextElement().getEntry());
        return persisted;
    }

    private void markEntriesAndAssertAcknowledgedLedgerBoundary(ManagedLedgerImpl ledger, ManagedCursorImpl cursor,
                                                                 int entriesToAck) throws Exception {
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        for (Position position : positions.subList(0, entriesToAck)) {
            cursor.markDelete(position);
        }
        Awaitility.await().untilAsserted(() -> {
            Position markDelete = cursor.getMarkDeletedPosition();
            assertEquals(markDelete.getEntryId(), -1L);
            assertTrue(markDelete.isAcknowledgedLedgerBoundary());
            PositionInfo persisted = readCursorLedgerPositionInfo(cursor);
            assertEquals(persisted.getEntryId(), -1L);
            assertTrue(persisted.isAcknowledgedLedgerBoundary());
        });
    }

    @Test(timeOut = 30000)
    public void testAcknowledgedLedgerBoundaryRecoveredFromCursorLedger() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(1);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setMaxUnackedRangesToPersistInMetadataStore(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testAcknowledgedLedgerBoundaryRecoveredFromCursorLedger", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        markEntriesAndAssertAcknowledgedLedgerBoundary(ledger, cursor, 3);

        PositionInfo persisted = readCursorLedgerPositionInfo(cursor);
        ManagedCursorInfo info = new ManagedCursorInfo()
                .setCursorsLedgerId(cursor.getCursorLedger())
                .setMarkDeleteLedgerId(persisted.getLedgerId())
                .setMarkDeleteEntryId(persisted.getEntryId())
                .setLastActive(0L);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean failed = new AtomicBoolean(false);
        cursor.recoverFromLedger(info, new VoidCallback() {
            @Override
            public void operationComplete() {
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                failed.set(true);
                latch.countDown();
            }
        });
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertFalse(failed.get());
        assertEquals(cursor.getMarkDeletedPosition().getEntryId(), -1L);
        assertTrue(cursor.getMarkDeletedPosition().isAcknowledgedLedgerBoundary());
        ledger.close();
    }

    @Test(timeOut = 30000)
    public void testResetCursorAcknowledgedLedgerBoundaryMarker() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(1);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setMaxUnackedRangesToPersistInMetadataStore(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "testResetCursorAcknowledgedLedgerBoundaryMarker", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        markEntriesAndAssertAcknowledgedLedgerBoundary(ledger, cursor, 4);

        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        trimmed.get(10, TimeUnit.SECONDS);

        cursor.resetCursor(PositionFactory.LATEST);
        Position latest = cursor.getMarkDeletedPosition();
        assertEquals(latest.getEntryId(), -1L);
        assertTrue(latest.isAcknowledgedLedgerBoundary());
        assertTrue(readCursorLedgerPositionInfo(cursor).isAcknowledgedLedgerBoundary());

        cursor.resetCursor(PositionFactory.EARLIEST);
        Position earliest = cursor.getMarkDeletedPosition();
        assertEquals(earliest.getEntryId(), -1L);
        assertFalse(earliest.isAcknowledgedLedgerBoundary());
        assertFalse(readCursorLedgerPositionInfo(cursor).isAcknowledgedLedgerBoundary());
        ledger.close();
    }

    @SuppressWarnings("try")
    class TestPulsarMockBookKeeper extends PulsarMockBookKeeper {
        Map<Long, Integer> ledgerErrors = new HashMap<>();

        @SuppressWarnings("try")
        public TestPulsarMockBookKeeper(OrderedExecutor orderedExecutor) throws Exception {
            super(orderedExecutor);
        }

        public void setErrorCodeMap(long ledgerId, int rc) {
            ledgerErrors.put(ledgerId, rc);
        }

        @Override
        public OpenBuilder newOpenLedgerOp() {
            OpenBuilder delegate = super.newOpenLedgerOp();
            return new OpenBuilderBase() {
                @Override
                public CompletableFuture<ReadHandle> execute() {
                    if (ledgerErrors.containsKey(ledgerId)) {
                        return CompletableFuture.failedFuture(BKException.create(ledgerErrors.get(ledgerId)));
                    }
                    return delegate
                            .withLedgerId(ledgerId)
                            .withDigestType(digestType)
                            .withPassword(password)
                            .withRecovery(recovery)
                            .withKeepUpdateMetadata(keepUpdateMetadata)
                            .execute();
                }
            };
        }
    }

    @Test(timeOut = 20000)
    void testResetCursorKeepsCursorProperties() throws Exception {
        ManagedLedger ledger = factory.open("reset_cursor_keeps_properties", defaultConfig());
        ManagedCursor c1 = ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        Map<String, Long> properties = Map.of("a", 1L, "rs", 1L);
        c1.markDelete(positions.get(1), properties);
        assertEquals(c1.getProperties(), properties);

        c1.resetCursor(positions.get(3));
        assertEquals(c1.getProperties(), properties, "cursor properties must survive resetCursor");

        ledger.close();
        ledger = factory.open("reset_cursor_keeps_properties", defaultConfig());
        c1 = ledger.openCursor("c1");
        assertEquals(c1.getProperties(), properties, "persisted cursor properties must survive resetCursor");
    }

}
